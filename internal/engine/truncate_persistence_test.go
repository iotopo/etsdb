package engine

import (
	"bytes"
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestTruncateBackupAndIncrementalReplication(t *testing.T) {
	t.Run("whole", func(t *testing.T) { testTruncateBackupAndIncrementalReplication(t) })
	t.Run("range", func(t *testing.T) {
		at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		testTruncateBackupAndIncrementalReplication(t, TruncateOptions{Since: &at, Until: new(at.Add(time.Hour))})
	})
}

func testTruncateBackupAndIncrementalReplication(t *testing.T, options ...TruncateOptions) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, name := range []string{"a", "b"} {
		if err := d.Write(ctx, name, nil, at, map[string]any{"v": 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	schema, err := d.Schema(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	baseDir := filepath.Join(t.TempDir(), "base")
	base, err := s.BackupStore(ctx, baseDir)
	if err != nil {
		t.Fatal(err)
	}
	replicaPath := filepath.Join(t.TempDir(), "replica")
	if _, err := Restore(ctx, baseDir, replicaPath); err != nil {
		t.Fatal(err)
	}
	replica, err := openStoreContextMonitoring(ctx, replicaPath, Options{}, modeOpen, false, false)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close(context.Background())
	if err := d.Truncate(ctx, options...); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{"a": d.state.resolveTable("a"), "b": d.state.resolveTable("b")}
	// A full backup must preserve the empty replacement incarnations, their
	// schemas and the retained tombstones, without reviving the old samples.
	backupDir := filepath.Join(t.TempDir(), "cleared")
	if _, err := s.BackupStore(ctx, backupDir); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(t.TempDir(), "restored")
	if _, err := Restore(ctx, backupDir, restoredPath); err != nil {
		t.Fatal(err)
	}
	restored, err := openStore(restoredPath, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close(context.Background())
	rd, err := LookupDatabase(ctx, restored, "app")
	if err != nil {
		t.Fatal(err)
	}
	for name, id := range ids {
		if rd.state.resolveTable(name) != id {
			t.Fatal("backup lost replacement identity", name)
		}
		if got, err := rd.Schema(ctx, name); err != nil || !reflect.DeepEqual(got, schema) {
			t.Fatal("backup lost schema", name, got, err)
		}
		if n, err := rd.Count(ctx, &Query{Table: name}); err != nil || n != 0 {
			t.Fatal("backup resurrected old data", name, n, err)
		}
	}
	wantDropped := 2
	if len(options) != 0 {
		wantDropped = 0
		if n := rangeMarkCount(t, rd); n != 1 {
			t.Fatal("backup lost database range marker", n)
		}
	}
	if len(rd.state.tables.dropped) != wantDropped {
		t.Fatal("backup lost old instance tombstones")
	}
	walked := 0
	if err := restored.walkRecovery(ctx, func(RecoverySample) error { walked++; return nil }); err != nil || walked != 0 {
		t.Fatal("recovery export included truncated samples", walked, err)
	}
	// Export truncation alone first, then a normal same-timestamp rewrite.
	// Both must become queryable through the existing native replication path.
	since := base.ReadVersion
	for pass := 0; pass < 2; pass++ {
		if pass == 1 {
			if err := d.Write(ctx, "a", nil, at, map[string]any{"v": 99}); err != nil {
				t.Fatal(err)
			}
		}
		var stream bytes.Buffer
		info, err := s.exportReplicationStream(ctx, since, &stream)
		if err != nil {
			t.Fatal(err)
		}
		if err := replica.applyReplicationStream(ctx, bytes.NewReader(stream.Bytes()), info.To); err != nil {
			t.Fatal(err)
		}
		since = info.To
		copyDB, err := LookupDatabase(ctx, replica, "app")
		if err != nil {
			t.Fatal(err)
		}
		for name, id := range ids {
			if copyDB.state.resolveTable(name) != id {
				t.Fatal("replica lost replacement identity", name)
			}
			want := int64(0)
			if name == "a" {
				want = int64(pass)
			}
			if n, err := copyDB.Count(ctx, &Query{Table: name}); err != nil || n != want {
				t.Fatal("replica mixed table generations", name, n, want, err)
			}
			if got, err := copyDB.Schema(ctx, name); err != nil || !reflect.DeepEqual(got, schema) {
				t.Fatal("replica lost schema", name, got, err)
			}
		}
		if pass == 1 {
			if p, err := copyDB.Get(t.Context(), "a"); err != nil || p.Fields["v"].I != 99 {
				t.Fatal("replica lost replacement write", p, err)
			}
		}
	}
}

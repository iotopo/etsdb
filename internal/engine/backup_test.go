package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNativeBackupWholeStoreRestore(t *testing.T) {
	s := lifecycleStore(t)
	a := mustDatabase(t, s, "a")
	b := mustDatabase(t, s, "b")
	at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, d := range []*Database{a, b} {
		for i := 0; i < 6; i++ {
			if e := d.Write(t.Context(), "t", map[string]string{"device": "one"}, at.Add(time.Duration(i)*time.Minute), map[string]any{"n": i, "s": "value", "time_field": at}); e != nil {
				t.Fatal(e)
			}
		}
		if e := d.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	if e := a.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(at.Add(2 * time.Minute)), Until: new(at.Add(3 * time.Minute))}); e != nil {
		t.Fatal(e)
	}
	if e := a.Write(t.Context(), "t", map[string]string{"device": "one"}, at.Add(3*time.Minute), map[string]any{"n": 99, "s": "replacement", "time_field": at}); e != nil {
		t.Fatal(e)
	}
	// Empty tables and complete schemas survive a whole-Store backup.
	if e := a.Write(t.Context(), "empty", nil, at, nil); e != nil {
		t.Fatal(e)
	}
	if e := a.Delete(t.Context(), DeleteOptions{Table: "empty"}); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "backup")
	info, e := s.BackupStore(t.Context(), dir)
	if e != nil {
		t.Fatal(e)
	}
	if len(info.Databases) != 3 || info.Databases[1].ID != a.ID() {
		t.Fatal(info)
	}
	if e = VerifyBackup(t.Context(), dir); e != nil {
		t.Fatal(e)
	}
	target := filepath.Join(t.TempDir(), "restored")
	if _, e = Restore(t.Context(), dir, target); e != nil {
		t.Fatal(e)
	}
	r, e := openStore(target, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	ra, e := LookupDatabase(t.Context(), r, "a")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = r.Database(t.Context(), "b"); e != nil {
		t.Fatal(e)
	}
	rows, e := ra.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 5 || rows[0].Fields["n"].I != 0 || rows[2].Fields["n"].I != 99 {
		t.Fatal(rows, e)
	}
	for _, p := range rows {
		if p.Fields["s"].S == "" || !p.Fields["time_field"].T.Equal(at) {
			t.Fatal(p)
		}
	}
	if ra.state.resolveTable("empty") == "" {
		t.Fatal("empty table lost")
	}
	newDB, e := r.CreateDatabase(t.Context(), "new", DatabaseOptions{})
	if e != nil || newDB.ID() <= b.ID() {
		t.Fatal(newDB, e)
	}
}
func TestBackupFullAndEmptyStore(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(map[bool]string{false: "populated", true: "empty"}[empty], func(t *testing.T) {
			s := lifecycleStore(t)
			if !empty {
				a := mustDatabase(t, s, "a")
				b := mustDatabase(t, s, "b")
				if e := a.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": 1}); e != nil {
					t.Fatal(e)
				}
				if e := b.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": 2}); e != nil {
					t.Fatal(e)
				}
			}
			dir := filepath.Join(t.TempDir(), "backup")
			if _, e := s.BackupStore(t.Context(), dir); e != nil {
				t.Fatal(e)
			}
			target := filepath.Join(t.TempDir(), "restored")
			if _, e := Restore(t.Context(), dir, target); e != nil {
				t.Fatal(e)
			}
			r, e := openStore(target, Options{}, modeOpen, false)
			if e != nil {
				t.Fatal(e)
			}
			defer r.Close(context.Background())
			list, e := r.ListDatabases(t.Context())
			want := 3
			if empty {
				want = 1
			}
			if e != nil || len(list) != want {
				t.Fatal(list, e)
			}
		})
	}
}
func TestCheckpointSurvivesWritesDeletesAndCompaction(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "snapshot")
	at := time.Now()
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	cp, e := s.checkpoint(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	defer cp.Close()
	if e = d.Write(t.Context(), "t", nil, at, map[string]any{"n": 2}); e != nil {
		t.Fatal(e)
	}
	if e = d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = s.DropDatabase(t.Context(), "snapshot"); e != nil {
		t.Fatal(e)
	}
	if e = s.cleanupDatabase(t.Context(), d); e != nil {
		t.Fatal(e)
	}
	dir := writeSnapshotBackup(t, cp)
	target := filepath.Join(t.TempDir(), "restored")
	if _, e = Restore(t.Context(), dir, target); e != nil {
		t.Fatal(e)
	}
	restored, e := openStore(target, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer restored.Close(context.Background())
	rd, e := LookupDatabase(t.Context(), restored, "snapshot")
	if e != nil {
		t.Fatal(e)
	}
	rows, e := rd.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 1 || rows[0].Fields["n"].I != 1 {
		t.Fatal(rows, e)
	}
}
func TestBackupValidationCancellationAndCorruption(t *testing.T) {
	s := lifecycleStore(t)
	mustDatabase(t, s, "a")
	base := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	target := filepath.Join(base, "cancelled")
	if _, e := s.BackupStore(ctx, target); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if _, e := os.Stat(target); !os.IsNotExist(e) {
		t.Fatal(e)
	}
	if _, e := s.BackupStore(t.Context(), filepath.Join(s.root, "nested")); e == nil {
		t.Fatal("nested backup accepted")
	}
	dir := filepath.Join(base, "valid")
	if _, e := s.BackupStore(t.Context(), dir); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(dir, "data.bin"), []byte("corrupt"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := VerifyBackup(t.Context(), dir); !errors.Is(e, ErrInvalidBackup) {
		t.Fatal(e)
	}
	target = filepath.Join(base, "restore")
	if _, e := Restore(t.Context(), dir, target); !errors.Is(e, ErrInvalidBackup) {
		t.Fatal(e)
	}
	if _, e := os.Stat(target); !os.IsNotExist(e) {
		t.Fatal(e)
	}
}
func TestDatabasePrecisionPersistsAcrossBackup(t *testing.T) {
	s := lifecycleStore(t)
	d, e := s.CreateDatabase(t.Context(), "seconds", DatabaseOptions{Precision: PrecisionSecond, CompressionWindow: time.Minute})
	if e != nil {
		t.Fatal(e)
	}
	at := time.Now().Truncate(time.Second)
	if e = d.Write(t.Context(), "t", nil, at, map[string]any{"n": int64(1 << 60)}); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "backup")
	if _, e = s.BackupStore(t.Context(), dir); e != nil {
		t.Fatal(e)
	}
	target := filepath.Join(t.TempDir(), "restore")
	if _, e = Restore(t.Context(), dir, target); e != nil {
		t.Fatal(e)
	}
	r, e := openStore(target, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	rd, e := r.Database(t.Context(), "seconds")
	if e != nil {
		t.Fatal(e)
	}
	p, e := rd.Get(t.Context(), "t")
	if e != nil || rd.TimestampResolution() != time.Second || p.Fields["n"].I != 1<<60 {
		t.Fatal(p, e)
	}
}

func TestBackupCheckpointCancellationAndExclusion(t *testing.T) {
	s := lifecycleStore(t)
	mustDatabase(t, s, "a")
	leave, e := s.changes.enter(t.Context(), true)
	if e != nil {
		t.Fatal(e)
	}
	defer leave()
	ctx, cancel := context.WithCancel(t.Context())
	dir := filepath.Join(t.TempDir(), "backup")
	done := make(chan error, 1)
	go func() { _, e := s.BackupStore(ctx, dir); done <- e }()
	deadline := time.Now().Add(time.Second)
	for {
		s.mu.Lock()
		active := s.backup != nil
		s.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("backup did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if _, e := s.BackupStore(t.Context(), filepath.Join(t.TempDir(), "second")); !errors.Is(e, ErrBackupInProgress) {
		t.Fatal(e)
	}
	cancel()
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("backup ignored cancellation")
	}
	if _, e := os.Stat(dir); !os.IsNotExist(e) {
		t.Fatal("cancelled backup was published", e)
	}
}
func TestBackupAllScalarKindsAndEmptyFields(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "scalars")
	at := time.Now().UTC()
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"int": int64(-1 << 63), "float": -2.5, "bool": false, "string": "a/b\x00text", "time": nil}); e == nil {
		t.Fatal("reserved field name accepted")
	}
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"int": int64(-1 << 63), "float": -2.5, "bool": false, "string": "a/b", "timestamp": at, "null": nil}); e != nil {
		t.Fatal(e)
	}
	if e := d.Write(t.Context(), "empty", nil, at, nil); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "backup")
	if _, e := s.BackupStore(t.Context(), dir); e != nil {
		t.Fatal(e)
	}
	target := filepath.Join(t.TempDir(), "restore")
	if _, e := Restore(t.Context(), dir, target); e != nil {
		t.Fatal(e)
	}
	r, e := openStore(target, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	rd, e := r.Database(t.Context(), "scalars")
	if e != nil {
		t.Fatal(e)
	}
	got, e := rd.Get(t.Context(), "t")
	if e != nil || got.Fields["int"].I != -1<<63 || got.Fields["float"].F != -2.5 || got.Fields["bool"].B || got.Fields["string"].S != "a/b" || !got.Fields["timestamp"].T.Equal(at) {
		t.Fatal(got, e)
	}
	if _, e = rd.Get(t.Context(), "empty"); e != nil {
		t.Fatal(e)
	}
}

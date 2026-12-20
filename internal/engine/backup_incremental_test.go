package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDatabaseIncrementalBackupChain(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "source")
	other := mustDatabase(t, s, "other")
	dir := t.TempDir()
	full := filepath.Join(dir, "full")
	first := filepath.Join(dir, "first")
	second := filepath.Join(dir, "second")
	at := time.Now().UTC().Truncate(time.Second)
	write := func(table string, offset int, value int) {
		t.Helper()
		if err := d.Write(ctx, table, nil, at.Add(time.Duration(offset)*time.Second), map[string]any{"v": value}); err != nil {
			t.Fatal(err)
		}
	}
	write("points", 0, 1)
	write("points", 3, 3)
	write("old", 0, 10)
	write("cleared", 0, 11)
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(dir, "legacy")
	if _, err := d.Backup(ctx, legacy, BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	legacyInfo, err := InspectBackup(ctx, legacy)
	if err != nil || legacyInfo.Chainable {
		t.Fatalf("default backup must use the original format: %+v, %v", legacyInfo, err)
	}
	fullInfo, err := d.Backup(ctx, full, BackupOptions{Chainable: true})
	if err != nil || !fullInfo.Chainable {
		t.Fatalf("full: %+v, %v", fullInfo, err)
	}
	write("points", 0, 2)
	write("points", -1, 4)
	if err := d.Delete(ctx, DeleteOptions{Table: "points", Since: new(at.Add(3 * time.Second)), Until: new(at.Add(4 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	if err := d.DropTable(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(ctx, TruncateOptions{Tables: []string{"cleared"}}); err != nil {
		t.Fatal(err)
	}
	if err := other.Write(ctx, "foreign", nil, at, map[string]any{"v": 99}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Backup(ctx, first, BackupOptions{BaseBackups: []string{full}, MaxScratchBytes: 1}); !errors.Is(err, ErrBackupScratchLimit) {
		t.Fatalf("expected scratch limit error: %v", err)
	}
	files, err := filepath.Glob(filepath.Join(dir, ".etsdb-*"))
	if err != nil || len(files) != 0 {
		t.Fatalf("scratch files leaked: %v, %v", files, err)
	}
	firstInfo, err := d.Backup(ctx, first, BackupOptions{BaseBackups: []string{full}})
	if err != nil || firstInfo.ParentSHA256 != fullInfo.Files[0].SHA256 {
		t.Fatalf("first: %+v, %v", firstInfo, err)
	}
	if err := d.Write(ctx, "old", nil, at, map[string]any{"text": "new schema"}); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	secondInfo, err := d.Backup(ctx, second, BackupOptions{BaseBackups: []string{full, first}})
	if err != nil || secondInfo.ParentSHA256 != firstInfo.Files[0].SHA256 {
		t.Fatalf("second: %+v, %v", secondInfo, err)
	}
	bad := filepath.Join(dir, "bad")
	if _, err := other.Backup(ctx, bad, BackupOptions{BaseBackups: []string{full}}); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("cross-database backup: %v", err)
	}
	scoped := filepath.Join(dir, "scoped")
	if _, err := d.Backup(ctx, scoped, BackupOptions{Since: &at}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Backup(ctx, bad, BackupOptions{BaseBackups: []string{scoped}}); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("scoped base: %v", err)
	}

	var joined bytes.Buffer
	var sizes []int64
	for _, path := range []string{full, first, second} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		joined.Write(data)
		sizes = append(sizes, int64(len(data)))
		if path == second {
			data[10] ^= 1
			if err := os.WriteFile(bad, data, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		base string
		more []string
	}{
		{first, nil}, {full, []string{second}}, {full, []string{second, first}},
		{full, []string{first, bad}}, {full, []string{first, first}},
	} {
		if _, err := s.Restore(ctx, tc.base, "invalid", RestoreOptions{Unlimited: true, AdditionalBackups: tc.more}); !errors.Is(err, ErrInvalidBackup) {
			t.Fatalf("invalid chain %v: %v", tc, err)
		}
		if _, err := s.Database(ctx, "invalid"); !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrNotExist) {
			t.Fatalf("failed restore exposed destination: %v", err)
		}
	}

	bundle := filepath.Join(dir, "joined")
	if err := os.WriteFile(bundle, joined.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	for name, opts := range map[string]RestoreOptions{
		"separate": {Unlimited: true, AdditionalBackups: []string{first, second}},
		"joined":   {Unlimited: true, PartSizes: sizes},
	} {
		path := full
		if name == "joined" {
			path = bundle
		}
		if _, err := s.Restore(ctx, path, name, opts); err != nil {
			t.Fatal(err)
		}
		r, err := s.Database(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		points, err := r.(*Database).queryPoints(&Query{Table: "points"})
		if err != nil || len(points) != 2 || points[0].Fields["v"].I != 4 || points[1].Fields["v"].I != 2 {
			t.Fatalf("points: %+v, %v", points, err)
		}
		points, err = r.(*Database).queryPoints(&Query{Table: "cleared"})
		if err != nil || len(points) != 0 {
			t.Fatalf("cleared: %+v, %v", points, err)
		}
		point, err := r.Get(ctx, "old")
		if err != nil || point == nil {
			t.Fatalf("recreated table: %+v, %v", point, err)
		}
		if _, ok := point.Fields["text"]; !ok {
			t.Fatalf("missing recreated schema: %+v", point)
		}
	}
}

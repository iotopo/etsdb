package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

func TestRestoreDatabaseAllowsConcurrentWrites(t *testing.T) {
	s := lifecycleStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	source := mustDatabase(t, s, "source")
	live := mustDatabase(t, s, "live")
	at := time.Now()
	const tablesWritten = 100
	for i := range tablesWritten {
		if err := source.Write(ctx, fmt.Sprintf("t_%d", i), nil, at, map[string]any{"v": i}); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "backup.bin")
	if _, err := source.Backup(ctx, path, BackupOptions{}); err != nil {
		t.Fatal(err)
	}

	const target = "recovered"
	nextBatch := make(chan struct{})
	resume := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		batch := 0
		_, err := s.restoreDatabase(ctx, path, target, (*badger.DB).Sync, func(ctx context.Context, _ int) error {
			batch++
			if batch != 2 {
				return nil
			}
			close(nextBatch)
			select {
			case <-resume:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		finished <- err
	}()
	select {
	case <-nextBatch:
	case err := <-finished:
		t.Fatalf("restore exited before second batch: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	if err := s.cleanupPendingRestore(ctx, s.cleanupConfig()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Database(ctx, target); !errors.Is(err, ErrNotExist) {
		t.Fatalf("target visible during restore: %v", err)
	}
	if _, err := s.CreateDatabase(ctx, target, DatabaseOptions{}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("target name reservation: %v", err)
	}
	if err := live.Write(ctx, "t", nil, at, map[string]any{"v": 42}); err != nil {
		t.Fatalf("write to another database during restore: %v", err)
	}
	point, err := live.Get(ctx, "t")
	if err != nil || point == nil || point.Fields["v"].I != 42 {
		t.Fatalf("read from another database during restore: %v, %v", point, err)
	}
	close(resume)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	recovered, err := s.Database(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := recovered.ListTables(ctx)
	if err != nil || len(tables) != tablesWritten {
		t.Fatalf("restored %d tables, want %d: %v", len(tables), tablesWritten, err)
	}
	for _, i := range []int{0, tablesWritten - 1} {
		point, err := recovered.Get(ctx, fmt.Sprintf("t_%d", i))
		if err != nil || point == nil || point.Fields["v"].I != int64(i) {
			t.Fatalf("restored point %d: %v, %v", i, point, err)
		}
	}
}

func TestRestoreDatabaseOptionsOverrideStoreRate(t *testing.T) {
	s, err := Create(filepath.Join(t.TempDir(), "store"), Options{RestoreBytesPerSecond: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	source := mustDatabase(t, s, "source")
	ctx := t.Context()
	if err := source.Write(ctx, "series", nil, time.Now(), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(t.TempDir(), "source.bin")
	if _, err := source.Backup(ctx, archive, BackupOptions{}); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		opts RestoreOptions
	}{
		{"limited", RestoreOptions{BytesPerSecond: 16 << 20}},
		{"unlimited", RestoreOptions{Unlimited: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := s.Restore(ctx, archive, tc.name, tc.opts); err != nil {
				t.Fatal(err)
			}
		})
	}
	for _, opts := range []RestoreOptions{
		{BytesPerSecond: -1},
		{BytesPerSecond: 1, Unlimited: true},
	} {
		if _, err := s.Restore(ctx, archive, "invalid", opts); err == nil {
			t.Fatalf("accepted invalid restore options %+v", opts)
		}
	}
}

func TestRestoreDatabaseVersionGrowth(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	source := mustDatabase(t, s, "source")
	at := time.Now()
	for i := 0; i <= 8; i++ {
		if err := source.Write(ctx, "t", nil, at, map[string]any{"v": i}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 4; i++ {
		archive := filepath.Join(t.TempDir(), "backup.bin")
		if _, err := source.Backup(ctx, archive, BackupOptions{}); err != nil {
			t.Fatal(err)
		}
		before := s.engine.version
		name := fmt.Sprintf("restored_%d", i)
		if _, err := s.Restore(ctx, archive, name, RestoreOptions{}); err != nil {
			t.Fatal(err)
		}
		if growth := s.engine.version - before; growth != 3 {
			t.Fatalf("restore advanced %d versions, want 3", growth)
		}
		var err error
		source, err = LookupDatabase(ctx, s, name)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := source.queryPoints(&Query{Table: "t"})
		if err != nil || len(rows) != 1 {
			t.Fatalf("restored rows: %v, %v", rows, err)
		}
		point, err := source.Get(ctx, "t")
		if err != nil || point == nil || point.Fields["v"].I != 8 {
			t.Fatalf("restored latest value: %v, %v", point, err)
		}
	}
}

func TestRestoreDatabaseCatalogSyncFailure(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	source := mustDatabase(t, s, "source")
	archive := filepath.Join(t.TempDir(), "backup.bin")
	if _, err := source.Backup(ctx, archive, BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	syncErr := errors.New("injected catalog sync failure")
	const target = "recovered"
	info, err := s.restoreDatabase(ctx, archive, target, func(*badger.DB) error { return syncErr }, paceRestoreBatch)
	if info == nil || !errors.Is(err, ErrRestoreDurabilityUncertain) || !errors.Is(err, syncErr) {
		t.Fatalf("restore result: %v, %v", info, err)
	}
	if _, err := s.Database(ctx, target); err != nil {
		t.Fatalf("committed database is missing: %v", err)
	}
	if _, err := s.Restore(ctx, archive, target, RestoreOptions{}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("retry result: %v", err)
	}
}

func TestRestoreDatabaseCleansFailedImportAfterReopen(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "store")
	opts := Options{Compaction: CompactionOptions{Disabled: true}, Retention: RetentionOptions{MaxKeys: 64}}
	s, err := openStore(root, opts, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	source := mustDatabase(t, s, "source")
	if err := source.Write(ctx, "t", nil, time.Now(), map[string]any{"v": 42}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < restoreBatchKeys+1; i++ {
		if err := source.Write(ctx, fmt.Sprintf("fixture_%d", i), nil, time.Now(), map[string]any{"v": i}); err != nil {
			t.Fatal(err)
		}
	}

	archive := filepath.Join(t.TempDir(), "backup.bin")
	if _, err := source.Backup(ctx, archive, BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	damaged, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	damaged[len(damaged)-1] ^= 1
	badPath := filepath.Join(t.TempDir(), "damaged.bin")
	if err := os.WriteFile(badPath, damaged, 0600); err != nil {
		t.Fatal(err)
	}
	const name = "recovered"
	if _, err := s.Restore(ctx, badPath, name, RestoreOptions{}); !errors.Is(err, ErrInvalidBackup) {
		t.Fatalf("restore damaged backup: %v", err)
	}
	if _, err := s.Database(ctx, name); !errors.Is(err, ErrNotExist) {
		t.Fatalf("failed restore published a database: %v", err)
	}

	failedID := source.ID() + 1
	inspect := func(store *Store) (pending bool, keys int, err error) {
		err = store.engine.view(ctx, func(tx *badger.Txn) error {
			if _, err := tx.Get(pendingRestoreKey(failedID)); err == nil {
				pending = true
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			prefix := namespacePrefix(failedID)
			it := tx.NewIterator(badger.IteratorOptions{Prefix: prefix})
			defer it.Close()
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				keys++
			}
			return nil
		})
		return
	}
	pending, keys, err := inspect(s)
	if err != nil || !pending || keys < 2 {
		t.Fatalf("failed import state: pending=%v keys=%d err=%v", pending, keys, err)
	}
	if err := s.cleanupPendingRestore(ctx, s.cleanupConfig()); err != nil {
		t.Fatal(err)
	}
	if pending, remaining, err := inspect(s); err != nil || !pending || remaining != keys-64 {
		t.Fatalf("first cleanup page: pending=%v keys=%d err=%v", pending, remaining, err)
	}

	if _, err := s.Restore(ctx, archive, name, RestoreOptions{}); err != nil {
		t.Fatalf("immediate retry: %v", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close(context.Background()) })

	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		reopened.notify()
		pending, keys, err = inspect(reopened)
		if err != nil {
			t.Fatal(err)
		}
		if !pending && keys == 0 {
			break
		}
		select {
		case <-deadline.Done():
			t.Fatalf("cleanup did not resume: pending=%v keys=%d", pending, keys)
		case <-ticker.C:
		}
	}
	for _, db := range []string{source.Name(), name} {
		database, err := reopened.Database(ctx, db)
		if err != nil {
			t.Fatal(err)
		}
		point, err := database.Get(ctx, "t")
		if err != nil || point == nil || point.Fields["v"].I != 42 {
			t.Fatalf("%s after cleanup: point=%v err=%v", db, point, err)
		}
	}
}

func TestBackupDatabaseSamplingRange(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	d, err := CreateDatabaseWithPrepare(ctx, s, "selected", DatabaseOptions{CompressionWindow: time.Hour, Retention: 10 * 365 * 24 * time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	other := mustDatabase(t, s, "other")
	at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	tick := func(minutes int) time.Time { return at.Add(time.Duration(minutes) * time.Minute) }
	insert := func(minutes ...int) {
		t.Helper()
		records := make([]Record, 0, len(minutes))
		for _, minute := range minutes {
			records = append(records, Record{Table: "points", Timestamp: tick(minute),
				Fields: map[string]any{"n": minute, "s": "sample"}})
		}
		if err := d.WriteBatch(ctx, records); err != nil {
			t.Fatal(err)
		}
	}
	insert(0, 10, 15, 20, 65, 75, 120, 130, 150, 155, 185)
	if err = d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	insert(5, 18, 66, 125, 135, 152)
	if err = d.Write(ctx, "points", nil, tick(18), map[string]any{"n": 180}); err != nil {
		t.Fatal(err)
	}
	if err = d.Delete(ctx, DeleteOptions{Table: "points", Since: new(tick(15)), Until: new(tick(16))}); err != nil {
		t.Fatal(err)
	}
	if err = d.Truncate(ctx, TruncateOptions{Since: new(tick(65)), Until: new(tick(66))}); err != nil {
		t.Fatal(err)
	}
	if err = d.Write(ctx, "old-only", nil, tick(-5), map[string]any{"n": 5}); err != nil {
		t.Fatal(err)
	}
	if err = other.Write(ctx, "points", nil, tick(10), map[string]any{"n": 999}); err != nil {
		t.Fatal(err)
	}
	since, until := tick(10), tick(150)
	coveredSince, coveredUntil := tick(0), tick(180)
	expected, err := d.queryPoints(&Query{Table: "points", Since: &coveredSince, Until: &coveredUntil})
	if err != nil || len(expected) != 14 {
		t.Fatalf("fixture query: %v, %v", expected, err)
	}
	if err = d.SetRetention(t.Context(), 20*365*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if d.record.Floor.IsZero() {
		t.Fatal("retention fixture did not advance the expiration floor")
	}
	backup := filepath.Join(t.TempDir(), "backup")
	info, err := d.Backup(ctx, backup, BackupOptions{Since: &since, Until: &until})
	if err != nil {
		t.Fatal(err)
	}
	if info.Database != d.name || len(info.Databases) != 1 || !info.Since.Equal(since) || !info.Until.Equal(until) {
		t.Fatalf("unexpected manifest: %+v", info)
	}
	if info.CoveredSince == nil || info.CoveredUntil == nil ||
		!info.CoveredSince.Equal(coveredSince) || !info.CoveredUntil.Equal(coveredUntil) {
		t.Fatalf("unexpected coverage: %+v", info)
	}
	if files, err := os.ReadDir(filepath.Dir(backup)); err != nil || len(files) != 1 || files[0].IsDir() || files[0].Name() != filepath.Base(backup) {
		t.Fatalf("unexpected published artifacts: %v, %v", files, err)
	}
	if err := VerifyBackup(ctx, backup); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "restored")
	r, err := Create(target, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { r.Close(ctx) }()
	neighbor := mustDatabase(t, r, "neighbor")
	if err = neighbor.Write(ctx, "points", nil, tick(10), map[string]any{"n": 777}); err != nil {
		t.Fatal(err)
	}
	const restoredName = "selected_recovered"
	if _, err = s.Restore(ctx, filepath.Join(t.TempDir(), "missing.bin"), d.name, RestoreOptions{}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("existing database should be rejected before opening the file: %v", err)
	}
	if _, err = s.Restore(ctx, backup, restoredName, RestoreOptions{}); err != nil {
		t.Fatalf("restore beside the source: %v", err)
	}
	source, err := LookupDatabase(ctx, s, d.name)
	if err != nil || source != d || source.state.resolveTable("old-only") == "" {
		t.Fatalf("source database after restore: %v", err)
	}
	if _, err = r.Restore(ctx, backup, restoredName, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Restore(ctx, backup, restoredName, RestoreOptions{}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("repeat restore: %v", err)
	}
	if err = r.Close(ctx); err != nil {
		t.Fatal(err)
	}
	r, err = openStore(target, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	neighbor, err = LookupDatabase(ctx, r, "neighbor")
	if err != nil {
		t.Fatal(err)
	}
	neighborRows, err := neighbor.queryPoints(&Query{Table: "points"})
	if err != nil || len(neighborRows) != 1 {
		t.Fatalf("neighbor rows after restore: %v, %v", neighborRows, err)
	}
	if _, err := r.Database(ctx, other.name); !errors.Is(err, ErrNotExist) {
		t.Fatalf("other database leaked: %v", err)
	}
	restored, err := LookupDatabase(ctx, r, restoredName)
	if err != nil {
		t.Fatal(err)
	}
	if restored.record.Options != info.Databases[0].Options || !restored.record.Floor.Equal(info.Databases[0].ExpiredBefore) {
		t.Fatalf("restored database metadata: %+v, backup: %+v", restored.record, info.Databases[0])
	}
	rows, err := restored.queryPoints(&Query{Table: "points"})
	if err != nil || !reflect.DeepEqual(rows, expected) {
		t.Fatalf("restored rows: %v, want %v, error %v", rows, expected, err)
	}
	empty, err := restored.queryPoints(&Query{Table: "old-only"})
	if err != nil || len(empty) != 0 {
		t.Fatalf("outside-range table: %v, %v", empty, err)
	}
	if err := restored.backend.View(func(tx *namespaceTxn) error {
		old := identifyID("old-only", restored.state.resolveTable("old-only"), nil)
		for _, key := range append(seriesIndexKeys(old), metadataKey(old.Key)) {
			if _, err := tx.Get([]byte(key)); !errors.Is(err, badger.ErrKeyNotFound) {
				return fmt.Errorf("out-of-range series key %q: %v", key, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if fields, err := restored.Schema(ctx, "old-only"); err != nil || len(fields) != 1 {
		t.Fatalf("outside-range table schema: %v, %v", fields, err)
	}
	if err = restored.Write(ctx, "new-table", nil, tick(10), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if restored.state.resolveTable("new-table") == restored.state.resolveTable("points") ||
		restored.state.resolveTable("new-table") == restored.state.resolveTable("old-only") {
		t.Fatal("table allocator reused an ID")
	}
}

func TestBackupDatabaseSinceOnly(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "selected")
	now := time.Now().UTC()
	since := now.Add(-30 * 24 * time.Hour)
	if err := d.Write(ctx, "t", nil, now.Add(-31*24*time.Hour), map[string]any{"n": 1}); err != nil {
		t.Fatal(err)
	}
	future := now.Add(time.Hour).Truncate(time.Millisecond)
	if err := d.Write(ctx, "t", nil, future, map[string]any{"n": 2}); err != nil {
		t.Fatal(err)
	}
	for _, opts := range []BackupOptions{
		{Since: &now, Until: &now},
	} {
		if _, err := d.Backup(ctx, filepath.Join(t.TempDir(), "invalid"), opts); err == nil {
			t.Fatalf("accepted %+v", opts)
		}
	}
	backup := filepath.Join(t.TempDir(), "backup")
	info, err := d.Backup(ctx, backup, BackupOptions{Since: &since})
	if err != nil {
		t.Fatal(err)
	}
	if info.Since == nil || !info.Since.Equal(since) || info.Until != nil {
		t.Fatalf("unexpected backup bounds: %+v", info)
	}
	target := filepath.Join(t.TempDir(), "restored")
	r, err := Create(target, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	if _, err = r.Restore(ctx, backup, d.name, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	restored, err := LookupDatabase(ctx, r, d.name)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := restored.queryPoints(&Query{Table: "t"})
	if err != nil || len(rows) != 1 || !rows[0].Timestamp.Equal(future) {
		t.Fatalf("unexpected restored range: %v, %v", rows, err)
	}
}

func TestBackupDatabaseRejectsDamagedFile(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	source := mustDatabase(t, s, "source")
	at := time.Now()
	if err := source.Write(ctx, "source_only", nil, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "backup.bin")
	if _, err := source.Backup(ctx, path, BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	valid, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body := valid[:len(valid)-databaseBackupTrailerSize]
	end := 0
	for i := 0; i < 4; i++ {
		end += 8 + int(binary.LittleEndian.Uint64(body[end:]))
	}
	badDigest := bytes.Clone(valid)
	badDigest[len(badDigest)-1] ^= 1
	badFrameSize := bytes.Clone(valid)
	binary.LittleEndian.PutUint64(badFrameSize, uint64(len(body)))
	badEntrySize := bytes.Clone(valid)
	badEntrySize[8], badEntrySize[9] = 0x0a, 0x7f
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"frame-boundary", body[:end]},
		{"truncated-trailer", valid[:len(valid)-1]},
		{"checksum-mismatch", badDigest},
		{"oversized-frame-length", badFrameSize},
		{"oversized-entry-length", badEntrySize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "damaged.bin")
			if err := os.WriteFile(path, tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := VerifyBackup(ctx, path); !errors.Is(err, ErrInvalidBackup) {
				t.Fatalf("verify damaged backup: %v", err)
			}
			if _, err := s.Restore(ctx, path, "target", RestoreOptions{}); !errors.Is(err, ErrInvalidBackup) {
				t.Fatalf("restore damaged backup: %v", err)
			}
			if _, err := s.Database(ctx, "target"); !errors.Is(err, ErrNotExist) {
				t.Fatalf("failed restore published the target: %v", err)
			}
		})
	}
}

func TestBackupDatabaseLargeNativeRecord(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "source")
	key := []byte("schema/backup-test")
	value := bytes.Repeat([]byte{0x5a}, 9<<20)
	if err := d.backend.update(ctx, func(tx *namespaceTxn) error { return tx.Set(key, value) }); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "large.bin")
	if _, err := d.Backup(ctx, path, BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := VerifyBackup(ctx, path); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Restore(ctx, path, "target", RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	target, err := LookupDatabase(ctx, s, "target")
	if err != nil {
		t.Fatal(err)
	}
	if err := target.backend.View(func(tx *namespaceTxn) error {
		item, err := tx.Get(key)
		if err != nil {
			return err
		}
		return item.Value(func(restored []byte) error {
			if !bytes.Equal(restored, value) {
				return errors.New("large value changed during restore")
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBackupDatabaseReadErrorScope(t *testing.T) {
	log := &backupReadLogger{Logger: &logger.NopLogger{}}
	prefix := []byte("window/")
	ctx, stop := log.watch(t.Context(), prefix, false)
	defer stop()
	first := errors.New("original read error")
	log.Errorf("Unable to read: Key: %v, Version : %v, meta: %v, userMeta: %v Error: %v",
		[]byte("unrelated/key"), uint64(1), byte(0), byte(0), first)
	if cause := context.Cause(ctx); cause != nil {
		t.Fatalf("unrelated key canceled backup: %v", cause)
	}
	log.Errorf("Unable to read: Key: %v, Version : %v, meta: %v, userMeta: %v Error: %v",
		[]byte("window/t"), uint64(1), byte(0), byte(0), first)
	log.Warningf("While reading key: %x, got error: %v", []byte("window/r"), errors.New("second error"))
	var dest bytes.Buffer
	if _, err := (backupStreamWriter{ctx: ctx, w: &dest}).Write([]byte("archive")); err != first || dest.Len() != 0 {
		t.Fatalf("write after read error: wrote %d bytes, error %v", dest.Len(), err)
	}
}

func TestBackupDatabaseCopiesExistingColumns(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "selected")
	if err := d.Write(ctx, "t", nil, time.Now(), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	var missing []byte
	if err := d.backend.update(ctx, func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.IteratorOptions{Prefix: []byte("b/")})
		defer it.Close()
		for it.Seek([]byte("b/")); it.ValidForPrefix([]byte("b/")); it.Next() {
			key := it.Item().KeyCopy(nil)
			if key[len(key)-1] == 't' {
				missing = key
				return tx.Delete(key)
			}
		}
		return errors.New("test column was not compacted")
	}); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "backup")
	if _, err := d.Backup(ctx, dir, BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "restored")
	restored, err := Create(target, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close(ctx)
	if _, err := restored.Restore(ctx, dir, d.name, RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	db, err := LookupDatabase(ctx, restored, d.name)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.backend.View(func(tx *namespaceTxn) error {
		if _, err := tx.Get(missing); !errors.Is(err, badger.ErrKeyNotFound) {
			t.Fatalf("missing column after restore: %v", err)
		}
		header := append(bytes.Clone(missing[:len(missing)-1]), 'h')
		_, err := tx.Get(header)
		return err
	}); err != nil {
		t.Fatalf("existing header was not restored: %v", err)
	}
}

func TestBackupDatabaseUsesCheckpointAfterConcurrentChanges(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	d, err := CreateDatabaseWithPrepare(ctx, s, "selected", DatabaseOptions{CompressionWindow: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2025, 1, 1, 0, 10, 0, 0, time.UTC)
	if err = d.Write(ctx, "t", nil, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if err = d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	cp, err := d.backupCheckpoint(ctx, BackupOptions{Since: &at, Until: new(at.Add(time.Minute))})
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Close()
	if err = d.Write(ctx, "t", nil, at, map[string]any{"v": 2}); err != nil {
		t.Fatal(err)
	}
	if err = d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err = d.DropTable(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	if err = cp.backupDatabase(ctx, &stream); err != nil {
		t.Fatal(err)
	}
	target := t.TempDir()
	raw, err := badger.OpenManaged(badgerOptions(target, logger.NopLogger{}))
	if err != nil {
		t.Fatal(err)
	}
	if err = errors.Join(raw.Load(&stream, 1), raw.Close()); err != nil {
		t.Fatal(err)
	}
	r, err := openStore(target, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(ctx)
	database, err := r.Database(ctx, d.name)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := database.Get(ctx, "t")
	if err != nil || restored == nil || restored.Fields["v"].I != 1 {
		t.Fatalf("restored checkpoint value: %v, %v", restored, err)
	}
}

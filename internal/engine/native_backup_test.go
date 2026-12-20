package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

func writeSnapshotBackup(t *testing.T, cp *backupSnapshot) string {
	t.Helper()
	dir := t.TempDir()
	var data bytes.Buffer
	if e := cp.backup(t.Context(), &data); e != nil {
		t.Fatal(e)
	}
	digest := sha256.Sum256(data.Bytes())
	info := cp.info
	info.Completed = time.Now().UTC()
	info.TotalBytes = int64(data.Len())
	info.Files = []BackupFile{{Path: "data.bin", Size: int64(data.Len()), SHA256: hex.EncodeToString(digest[:])}}
	b, e := json.Marshal(info)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, "manifest.json"), b, 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, "data.bin"), data.Bytes(), 0600); e != nil {
		t.Fatal(e)
	}
	return dir
}

type nativeValue struct {
	Data    string
	Version uint64
}

func nativeContents(t *testing.T, tx *badger.Txn) map[string]nativeValue {
	t.Helper()
	result := map[string]nativeValue{}
	it := tx.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		item := it.Item()
		value, e := item.ValueCopy(nil)
		if e != nil {
			t.Fatal(e)
		}
		result[string(item.KeyCopy(nil))] = nativeValue{string(value), item.Version()}
	}
	return result
}

func TestNativeBackupPreservesPhysicalKeysAndVersions(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "native")
	at := time.Now().UTC()
	for i := 0; i < 5; i++ {
		if e := d.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"v": i}); e != nil {
			t.Fatal(e)
		}
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 99}); e != nil {
		t.Fatal(e)
	}
	if e := d.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(at.Add(time.Second)), Until: new(at.Add(2 * time.Second))}); e != nil {
		t.Fatal(e)
	}
	cp, e := s.checkpoint(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	defer cp.Close()
	want := nativeContents(t, cp.read.tx)
	dir := writeSnapshotBackup(t, cp)
	// Native interoperability: feed data.bin directly to an independent Badger,
	// without ETSDB's Restore or any row/schema reconstruction.
	raw, e := badger.OpenManaged(badgerOptions(t.TempDir(), logger.NopLogger{}))
	if e != nil {
		t.Fatal(e)
	}
	defer raw.Close()
	f, e := os.Open(filepath.Join(dir, "data.bin"))
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	if e = raw.Load(f, 1); e != nil {
		t.Fatal(e)
	}
	tx := raw.NewTransactionAt(cp.info.ReadVersion, false)
	got := nativeContents(t, tx)
	tx.Discard()
	if !reflect.DeepEqual(got, want) {
		t.Fatal("native Load changed physical keys, values or versions")
	}
	target := filepath.Join(t.TempDir(), "restored")
	if _, e = Restore(t.Context(), dir, target); e != nil {
		t.Fatal(e)
	}
	restored, e := openStore(target, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer restored.Close(context.Background())
	if e = restored.engine.View(func(tx *badger.Txn) error {
		if !reflect.DeepEqual(nativeContents(t, tx), want) {
			t.Fatal("Restore reconstructed rather than preserved native data")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	rd, e := restored.Database(t.Context(), "native")
	if e != nil {
		t.Fatal(e)
	}
	if n, e := rd.Count(t.Context(), &Query{Table: "t"}); e != nil || n != 4 {
		t.Fatal(n, e)
	}
	// New commits must not reuse any version restored from the native stream.
	if e = rd.Write(t.Context(), "t", nil, at.Add(10*time.Second), map[string]any{"v": 100}); e != nil {
		t.Fatal(e)
	}
	if restored.engine.version <= cp.info.ReadVersion {
		t.Fatal("managed clock did not advance past restored versions")
	}
	if e = rd.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
}

func TestNativeBackupLargeTagsRestore(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "large-tags")
	at := time.Now().UTC()
	for i := 0; i < 64; i++ {
		tags := map[string]string{"device": fmt.Sprint(i) + strings.Repeat("x", 20000)}
		if e := d.Write(t.Context(), "t", tags, at, map[string]any{"v": i}); e != nil {
			t.Fatal(i, e)
		}
	}
	dir := filepath.Join(t.TempDir(), "backup")
	if _, e := s.BackupStore(t.Context(), dir); e != nil {
		t.Fatal(e)
	}
	if e := VerifyBackup(t.Context(), dir); e != nil {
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
	rd, e := r.Database(t.Context(), "large-tags")
	if e != nil {
		t.Fatal(e)
	}
	if n, e := rd.Count(t.Context(), &Query{Table: "t"}); e != nil || n != 64 {
		t.Fatal(n, e)
	}
}

func TestNativeBackupRecoversPendingJobsAndDeletion(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "live")
	gone := mustDatabase(t, s, "deleting")
	at := time.Now().UTC()
	for _, db := range []*Database{d, gone} {
		if e := db.Write(t.Context(), "t", nil, at, map[string]any{"v": 1}); e != nil {
			t.Fatal(e)
		}
	}
	if e := d.Write(t.Context(), "dropped", nil, at, map[string]any{"v": 2}); e != nil {
		t.Fatal(e)
	}
	if e := d.DropTable(t.Context(), "dropped"); e != nil {
		t.Fatal(e)
	}
	if e := s.DropDatabase(t.Context(), gone.Name()); e != nil {
		t.Fatal(e)
	}
	// Leave a frozen, unpublished compaction job, just as cancellation/crash can.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d.state.compactionHook = func(phase string) {
		if phase == "frozen" {
			cancel()
		}
	}
	if e := d.Compact(ctx); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	d.state.compactionHook = nil
	task := retentionTask{Cutoff: at.Add(-time.Hour)}
	if e := d.backend.Update(func(tx *namespaceTxn) error { return putObject(tx, "_retention_task", task) }); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(t.TempDir(), "backup")
	info, e := s.BackupStore(t.Context(), dir)
	if e != nil {
		t.Fatal(e)
	}
	if len(info.Databases) != 3 || info.Databases[1].State != "deleted" {
		t.Fatal(info.Databases)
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
	rd, e := LookupDatabase(t.Context(), r, "live")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = rd.Get(t.Context(), "t"); e != nil {
		t.Fatal("pending compaction lost data", e)
	}
	if e = rd.backend.View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		it.Seek([]byte("j/"))
		if it.ValidForPrefix([]byte("j/")) {
			t.Fatal("interrupted compaction job was not recovered")
		}
		var restoredTask retentionTask
		if e := getObject(tx, "_retention_task", &restoredTask); e != nil {
			return e
		}
		if !restoredTask.Cutoff.Equal(task.Cutoff) {
			t.Fatal("retention task lost")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if e = rd.cleanupDropped(t.Context()); e != nil {
		t.Fatal(e)
	}
	if len(rd.state.tables.dropped) != 1 {
		t.Fatal("table tombstone was not retained")
	}
	if e = rd.cleanupExpired(t.Context()); e != nil {
		t.Fatal(e)
	}
	if _, e = r.Database(t.Context(), "deleting"); !errors.Is(e, ErrNotExist) {
		t.Fatal(e)
	}
	newDB, e := r.CreateDatabase(t.Context(), "new", DatabaseOptions{})
	if e != nil || newDB.ID() <= gone.ID() {
		t.Fatal(newDB, e)
	}
}

type cancelBackupWriter struct{ cancel context.CancelFunc }

func (w cancelBackupWriter) Write(p []byte) (int, error) { w.cancel(); return len(p), nil }
func TestNativeBackupStreamCancellation(t *testing.T) {
	s := lifecycleStore(t)
	mustDatabase(t, s, "d")
	cp, e := s.checkpoint(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	defer cp.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if e = cp.backup(ctx, cancelBackupWriter{cancel: cancel}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if e = cp.backup(t.Context(), io.Discard); e != nil {
		t.Fatal("canceled backup poisoned engine", e)
	}
}
func TestNativeRestoreRetentionFloorAndValidation(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "retained")
	now := time.Now().UTC()
	for _, at := range []time.Time{now.Add(-2 * time.Hour), now} {
		if e := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 1}); e != nil {
			t.Fatal(e)
		}
	}
	if e := d.SetRetention(t.Context(), time.Hour); e != nil {
		t.Fatal(e)
	}
	if e := d.SetRetention(t.Context(), 0); e != nil {
		t.Fatal(e)
	}
	floor := d.record.Floor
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
	rd, e := LookupDatabase(t.Context(), r, "retained")
	if e != nil {
		t.Fatal(e)
	}
	if !rd.record.Floor.Equal(floor) || rd.Retention() != 0 {
		t.Fatal("retention policy or monotonic floor changed")
	}
	if n, e := rd.Count(t.Context(), &Query{Table: "t"}); e != nil || n != 1 {
		t.Fatal("expired data resurrected", n, e)
	}
	// Publication must never overwrite an existing Store or backup.
	if _, e = s.BackupStore(t.Context(), dir); !errors.Is(e, ErrAlreadyExists) {
		t.Fatal(e)
	}
	if _, e = Restore(t.Context(), dir, target); !errors.Is(e, ErrAlreadyExists) {
		t.Fatal(e)
	}
	manifestPath := filepath.Join(dir, "manifest.json")
	original, e := os.ReadFile(manifestPath)
	if e != nil {
		t.Fatal(e)
	}
	var info BackupInfo
	if e = json.Unmarshal(original, &info); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*BackupInfo){
		func(i *BackupInfo) { i.FormatVersion = 2 },
		func(i *BackupInfo) { i.ReadVersion = 1 },
		func(i *BackupInfo) { i.DatabaseSequence++ },
		func(i *BackupInfo) { i.Databases[0].Options.Retention = time.Hour },
	} {
		var changed BackupInfo
		if e = json.Unmarshal(original, &changed); e != nil {
			t.Fatal(e)
		}
		change(&changed)
		b, e := json.Marshal(changed)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(manifestPath, b, 0600); e != nil {
			t.Fatal(e)
		}
		parent := t.TempDir()
		invalidTarget := filepath.Join(parent, "invalid")
		if _, e = Restore(t.Context(), dir, invalidTarget); !errors.Is(e, ErrInvalidBackup) {
			t.Fatal("manifest mismatch accepted", e)
		}
		entries, e := os.ReadDir(parent)
		if e != nil || len(entries) != 0 {
			t.Fatal("failed restore left target or temporary data", entries, e)
		}
	}
	if e = os.WriteFile(manifestPath, original, 0600); e != nil {
		t.Fatal(e)
	}
	// A truncated native stream remains invalid even with a matching checksum.
	data, e := os.ReadFile(filepath.Join(dir, "data.bin"))
	if e != nil {
		t.Fatal(e)
	}
	data = data[:len(data)-1]
	digest := sha256.Sum256(data)
	info.Files[0].Size = int64(len(data))
	info.TotalBytes = int64(len(data))
	info.Files[0].SHA256 = hex.EncodeToString(digest[:])
	b, e := json.Marshal(info)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(manifestPath, b, 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(dir, "data.bin"), data, 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = Restore(t.Context(), dir, filepath.Join(t.TempDir(), "truncated")); !errors.Is(e, ErrInvalidBackup) {
		t.Fatal("truncated native stream accepted", e)
	}
}

func TestCloseCancelsBackupWaitingForCheckpoint(t *testing.T) {
	s := lifecycleStore(t)
	mustDatabase(t, s, "d")
	leave, e := s.changes.enter(t.Context(), true)
	if e != nil {
		t.Fatal(e)
	}
	defer leave()
	dir := filepath.Join(t.TempDir(), "backup")
	backupDone := make(chan error, 1)
	go func() { _, e := s.BackupStore(t.Context(), dir); backupDone <- e }()
	deadline := time.Now().Add(5 * time.Second)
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
	closeDone := make(chan error, 1)
	go func() { closeDone <- s.Close(t.Context()) }()
	select {
	case e := <-backupDone:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not cancel backup")
	}
	leave()
	select {
	case e := <-closeDone:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not finish")
	}
	if _, e = os.Stat(dir); !os.IsNotExist(e) {
		t.Fatal("canceled backup published", e)
	}
}

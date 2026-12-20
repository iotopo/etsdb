package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

func managedDBFixture(t *testing.T) *badgerDB {
	t.Helper()
	d, e := openBadgerDB(badgerOptions(t.TempDir(), logger.NopLogger{}).WithSyncWrites(true))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := d.Close(); e != nil {
			t.Error(e)
		}
	})
	return d
}
func managedSet(d *badgerDB, k, v string) error {
	return d.Update(func(tx *badger.Txn) error { return tx.Set([]byte(k), []byte(v)) })
}
func managedValue(tx *badger.Txn, k string) (string, error) {
	item, e := tx.Get([]byte(k))
	if e != nil {
		return "", e
	}
	v, e := item.ValueCopy(nil)
	return string(v), e
}
func TestManagedDBConcurrentReadModifyWrite(t *testing.T) {
	d := managedDBFixture(t)
	if e := managedSet(d, "n", "0"); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	fail := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 32 {
				if e := d.Update(func(tx *badger.Txn) error {
					v, e := managedValue(tx, "n")
					if e != nil {
						return e
					}
					var n int
					if _, e = fmt.Sscan(v, &n); e != nil {
						return e
					}
					return tx.Set([]byte("n"), fmt.Appendf(nil, "%d", n+1))
				}); e != nil {
					fail <- e
					return
				}
			}
		}()
	}
	wg.Wait()
	close(fail)
	for e := range fail {
		t.Fatal(e)
	}
	if e := d.View(func(tx *badger.Txn) error {
		v, e := managedValue(tx, "n")
		if v != "256" {
			t.Error(v)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
}
func TestManagedDBPublicationAndReadProtection(t *testing.T) {
	d := managedDBFixture(t)
	if e := managedSet(d, "x", "old"); e != nil {
		t.Fatal(e)
	}
	older, e := d.snapshot(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	defer older.Close()
	committed, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	commit := d.commit
	d.commit = func(tx *badger.Txn, v uint64) error { e := commit(tx, v); close(committed); <-resume; return e }
	go func() {
		done <- d.Update(func(tx *badger.Txn) error {
			if e := tx.Set([]byte("x"), []byte("new")); e != nil {
				return e
			}
			return tx.Set([]byte("y"), []byte("new"))
		})
	}()
	<-committed
	// Physical commit has completed, but the safe read watermark has not published.
	during, e := d.snapshot(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	defer during.Close()
	if got, e := managedValue(during.tx, "x"); e != nil || got != "old" {
		t.Fatalf("value=%q err=%v", got, e)
	}
	close(resume)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	if e = d.View(func(tx *badger.Txn) error {
		for _, k := range []string{"x", "y"} {
			v, e := managedValue(tx, k)
			if e != nil {
				return e
			}
			if v != "new" {
				t.Error(k, v)
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	during.Close()
	if d.discard != 0 {
		t.Fatalf("old snapshot lost protection: %d", d.discard)
	}
	if v, e := managedValue(older.tx, "x"); e != nil || v != "old" {
		t.Fatal(v, e)
	}
	older.Close()
	if d.discard != d.version-1 {
		t.Fatal(d.discard, d.version)
	}
}
func TestManagedDBCancellationAndCallbackFailure(t *testing.T) {
	d := managedDBFixture(t)
	sentinel := errors.New("callback failed")
	if e := d.Update(func(tx *badger.Txn) error { _ = tx.Set([]byte("x"), []byte("bad")); return sentinel }); !errors.Is(e, sentinel) {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	if e := d.update(ctx, func(tx *badger.Txn) error { cancel(); return tx.Set([]byte("x"), []byte("bad")) }); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	// Hold the commit permit to deterministically exercise cancellable queuing.
	if e := d.writePermit(t.Context()); e != nil {
		t.Fatal(e)
	}
	waiting, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- d.update(waiting, func(*badger.Txn) error { t.Error("cancelled callback ran"); return nil })
	}()
	stop()
	if e := <-done; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	<-d.writer
	if d.version != 0 || len(d.readers) != 0 {
		t.Fatal("failed operation leaked state")
	}
	if e := d.View(func(tx *badger.Txn) error {
		_, e := tx.Get([]byte("x"))
		if errors.Is(e, badger.ErrKeyNotFound) {
			return nil
		}
		return fmt.Errorf("failed update visible: %v", e)
	}); e != nil {
		t.Fatal(e)
	}
}
func TestManagedDBCloseWaitsForReaders(t *testing.T) {
	d := managedDBFixture(t)
	r, e := d.snapshot(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	d.mu.Lock()
	changed := d.changed
	d.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.CloseContext(ctx) }()
	<-changed
	if _, e = d.snapshot(t.Context()); !errors.Is(e, badger.ErrDBClosed) {
		t.Fatal(e)
	}
	if e = managedSet(d, "after-close", "denied"); !errors.Is(e, badger.ErrDBClosed) {
		t.Fatal(e)
	}
	cancel()
	if e = <-done; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	r.Close()
	r.Close()
	if e = d.CloseContext(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = managedSet(d, "x", "closed"); !errors.Is(e, badger.ErrDBClosed) {
		t.Fatal(e)
	}
}
func TestManagedDBCommitFailureAndRestart(t *testing.T) {
	path := t.TempDir()
	opts := badgerOptions(path, logger.NopLogger{}).WithSyncWrites(true)
	d, e := openBadgerDB(opts)
	if e != nil {
		t.Fatal(e)
	}
	if e = managedSet(d, "x", "old"); e != nil {
		t.Fatal(e)
	}
	commit := d.commit
	d.commit = func(tx *badger.Txn, v uint64) error { tx.Discard(); return commit(tx, v) }
	if e = managedSet(d, "x", "bad"); e == nil {
		t.Fatal("expected Badger commit precheck error")
	}
	if d.version != 1 {
		t.Fatal(d.version)
	}
	if e = d.View(func(*badger.Txn) error { return nil }); !errors.Is(e, errStorageFailed) {
		t.Fatal(e)
	}
	if e = managedSet(d, "x", "bad"); !errors.Is(e, errStorageFailed) {
		t.Fatal(e)
	}
	if e = d.Close(); e != nil {
		t.Fatal(e)
	}
	d, e = openBadgerDB(opts)
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	if e = d.View(func(tx *badger.Txn) error {
		v, e := managedValue(tx, "x")
		if v != "old" {
			t.Error(v)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if e = managedSet(d, "x", "new"); e != nil {
		t.Fatal(e)
	}
	d.mu.Lock()
	d.allocated = math.MaxUint64
	d.mu.Unlock()
	if e = managedSet(d, "x", "bad"); !errors.Is(e, errVersionExhausted) {
		t.Fatal(e)
	}
}
func managedGCOptions(path string) badger.Options {
	return badgerOptions(path, logger.NopLogger{}).WithSyncWrites(true).WithMemTableSize(2 << 20).WithBaseTableSize(1 << 20).WithBaseLevelSize(4 << 20).WithValueThreshold(32).WithValueLogFileSize(1 << 20)
}
func managedExpect(t *testing.T, r *badgerRead, k, want string) {
	t.Helper()
	v, e := managedValue(r.tx, k)
	if e != nil || v != want {
		t.Fatalf("snapshot key %s mismatch, err=%v", k, e)
	}
}
func TestManagedDBSnapshotSurvivesActualGC(t *testing.T) {
	// Create reclaimable value-log files before pinning the checkpoint. Versions
	// written after a pinned checkpoint are deliberately retained conservatively.
	oldValue := string(bytes.Repeat([]byte("old"), 20000))
	path := t.TempDir()
	d, err := openBadgerDB(managedGCOptions(path).WithCompactL0OnClose(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if e := d.Close(); e != nil {
			t.Error(e)
		}
	})
	for round := range 32 {
		if e := d.Update(func(tx *badger.Txn) error { return tx.Set([]byte("churn"), bytes.Repeat([]byte{byte(round)}, 128<<10)) }); e != nil {
			t.Fatal(e)
		}
	}
	if e := d.Update(func(tx *badger.Txn) error { return tx.Delete([]byte("churn")) }); e != nil {
		t.Fatal(e)
	}
	if e := d.Close(); e != nil {
		t.Fatal(e)
	}
	d, err = openBadgerDB(managedGCOptions(path).WithCompactL0OnClose(true))
	if err != nil {
		t.Fatal(err)
	}
	if e := d.Flatten(1); e != nil {
		t.Fatal(e)
	}
	if e := d.Update(func(tx *badger.Txn) error {
		for _, k := range []string{"a", "b"} {
			if e := tx.Set([]byte(k), []byte(oldValue)); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if e := d.Close(); e != nil {
		t.Fatal(e)
	}
	d, err = openBadgerDB(managedGCOptions(path).WithCompactL0OnClose(true))
	if err != nil {
		t.Fatal(err)
	}
	s, e := d.snapshot(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	for round := range 12 {
		if e = d.Update(func(tx *badger.Txn) error {
			if e := tx.Set([]byte("a"), bytes.Repeat([]byte{byte(round)}, 128<<10)); e != nil {
				return e
			}
			if e := tx.Delete([]byte("b")); e != nil {
				return e
			}
			return tx.Set([]byte("c"), []byte("later"))
		}); e != nil {
			t.Fatal(e)
		}
	}
	// Force memtable rotation while the checkpoint is pinned, so compaction
	// processes on-disk versions rather than testing only in-memory reads.
	for batch := range 40 {
		if e = d.Update(func(tx *badger.Txn) error {
			for i := range 100 {
				key := append(fmt.Appendf(nil, "filler/%04d/%03d/", batch, i), bytes.Repeat([]byte("k"), 1024)...)
				if e := tx.Set(key, []byte("v")); e != nil {
					return e
				}
			}
			return nil
		}); e != nil {
			t.Fatal(e)
		}
	}
	if e = d.Flatten(1); e != nil {
		t.Fatal(e)
	}
	gcSuccess := 0
	for range 8 {
		e = d.RunValueLogGC(0.1)
		if errors.Is(e, badger.ErrNoRewrite) {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		gcSuccess++
	}
	t.Logf("successful value-log GC rewrites=%d", gcSuccess)
	if gcSuccess == 0 {
		t.Fatal("GC protection test did not exercise a successful rewrite")
	}
	managedExpect(t, s, "a", oldValue)
	managedExpect(t, s, "b", oldValue)
	if e = d.View(func(tx *badger.Txn) error {
		_, e := tx.Get([]byte("b"))
		if !errors.Is(e, badger.ErrKeyNotFound) {
			return fmt.Errorf("delete invisible: %v", e)
		}
		v, e := managedValue(tx, "c")
		if v != "later" {
			t.Error(v)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
	oldDiscard := d.discard
	s.Close()
	if d.discard <= oldDiscard {
		t.Fatal("discard watermark did not advance")
	}
	if e = d.Flatten(1); e != nil {
		t.Fatal(e)
	}
}

package managedprobe

import (
	"bytes"
	"context"

	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/ristretto/v2/z"
)

var bg = context.Background()

func options(path string) badger.Options {
	return badger.DefaultOptions(path).WithLogger(nil).WithMemTableSize(2 << 20).WithBaseTableSize(1 << 20).WithBaseLevelSize(4 << 20).WithBlockCacheSize(4 << 20).WithIndexCacheSize(0).WithNumMemtables(2).WithSyncWrites(true).WithValueThreshold(32).WithValueLogFileSize(1 << 20)
}
func openTest(t *testing.T) *DB {
	t.Helper()
	d, e := Open(options(t.TempDir()))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := d.Close(bg); e != nil {
			t.Error(e)
		}
	})
	return d
}
func set(d *DB, k, v string) error {
	return d.Update(bg, func(tx *badger.Txn) error { return tx.Set([]byte(k), []byte(v)) })
}
func value(tx *badger.Txn, k string) (string, error) {
	i, e := tx.Get([]byte(k))
	if e != nil {
		return "", e
	}
	b, e := i.ValueCopy(nil)
	return string(b), e
}
func expect(t *testing.T, s *Snapshot, k, want string) {
	t.Helper()
	if e := s.Read(func(tx *badger.Txn) error {
		v, e := value(tx, k)
		if e == nil && v != want {
			return fmt.Errorf("%s=%q want %q", k, v, want)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
}
func TestConcurrentReadModifyWrite(t *testing.T) {
	d := openTest(t)
	if e := set(d, "n", "0"); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	failures := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 40 {
				if e := d.Update(bg, func(tx *badger.Txn) error {
					v, e := value(tx, "n")
					if e != nil {
						return e
					}
					var n int
					fmt.Sscan(v, &n)
					return tx.Set([]byte("n"), fmt.Appendf(nil, "%d", n+1))
				}); e != nil {
					failures <- e
					return
				}
			}
		}()
	}
	wg.Wait()
	close(failures)
	for e := range failures {
		t.Fatal(e)
	}
	s, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	expect(t, s, "n", "320")
	if d.water != 321 {
		t.Fatal(d.water)
	}
}
func TestPublicationAndCancellation(t *testing.T) {
	d := openTest(t)
	if e := set(d, "x", "old"); e != nil {
		t.Fatal(e)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- d.Update(bg, func(tx *badger.Txn) error {
			if e := tx.Set([]byte("x"), []byte("new")); e != nil {
				return e
			}
			close(entered)
			<-release
			return tx.Set([]byte("y"), []byte("new"))
		})
	}()
	<-entered
	s, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	expect(t, s, "x", "old")
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if e = d.Update(ctx, func(*badger.Txn) error { t.Error("cancelled callback ran"); return nil }); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	waiting, stop := context.WithCancel(bg)
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- d.Update(waiting, func(*badger.Txn) error { t.Error("waiting callback ran"); return nil })
	}()
	stop()
	if e = <-waitDone; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	close(release)
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	expect(t, s, "x", "old")
	if e = d.View(bg, func(tx *badger.Txn) error {
		for _, k := range []string{"x", "y"} {
			v, e := value(tx, k)
			if e != nil {
				return e
			}
			if v != "new" {
				return fmt.Errorf("partial commit")
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	before := d.water
	aborted, abort := context.WithCancel(bg)
	if e = d.Update(aborted, func(tx *badger.Txn) error { abort(); return tx.Set([]byte("x"), []byte("cancelled")) }); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	sentinel := errors.New("callback failure")
	if e = d.Update(bg, func(tx *badger.Txn) error { _ = tx.Set([]byte("x"), []byte("failed")); return sentinel }); !errors.Is(e, sentinel) {
		t.Fatal(e)
	}
	if d.water != before {
		t.Fatal("failed operation published")
	}
	if e = d.View(bg, func(tx *badger.Txn) error {
		v, e := value(tx, "x")
		if v != "new" {
			t.Error(v)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
}
func TestCommitFailureAndReopen(t *testing.T) {
	path := t.TempDir()
	d, e := Open(options(path))
	if e != nil {
		t.Fatal(e)
	}
	if e = set(d, "x", "old"); e != nil {
		t.Fatal(e)
	}
	fail := errors.New("injected before CommitAt")
	d.commit = func(*badger.Txn, uint64) error { return fail }
	if e = set(d, "x", "bad"); !errors.Is(e, fail) {
		t.Fatal(e)
	}
	if d.water != 1 {
		t.Fatal(d.water)
	}
	if e = set(d, "x", "bad"); !errors.Is(e, ErrPoisoned) {
		t.Fatal(e)
	}
	if _, e = d.Snapshot(bg); !errors.Is(e, ErrPoisoned) {
		t.Fatal(e)
	}
	if e = d.Close(bg); e != nil {
		t.Fatal(e)
	}
	d, e = Open(options(path))
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close(bg)
	if e = d.View(bg, func(tx *badger.Txn) error {
		v, e := value(tx, "x")
		if v != "old" {
			t.Error(v)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if e = set(d, "x", "good"); e != nil {
		t.Fatal(e)
	}
}
func TestLifecycleAndOverflow(t *testing.T) {
	path := t.TempDir()
	var previous uint64
	for round := range 4 {
		d, e := Open(options(path))
		if e != nil {
			t.Fatal(e)
		}
		if d.water != previous {
			t.Fatalf("reopen %d != %d", d.water, previous)
		}
		s, e := d.Snapshot(bg)
		if e != nil {
			t.Fatal(e)
		}
		if e = d.Close(bg); !errors.Is(e, ErrSnapshots) {
			t.Fatal(e)
		}
		s.Close()
		s.Close()
		if len(d.active) != 0 {
			t.Fatal(d.active)
		}
		if e = set(d, "x", fmt.Sprint(round)); e != nil {
			t.Fatal(e)
		}
		previous = d.water
		if e = d.Close(bg); e != nil {
			t.Fatal(e)
		}
		if e = set(d, "x", "closed"); !errors.Is(e, badger.ErrDBClosed) {
			t.Fatal(e)
		}
	}
	a, b := openTest(t), openTest(t)
	if e := set(a, "x", "a"); e != nil {
		t.Fatal(e)
	}
	if b.water != 0 {
		t.Fatal("shared clock")
	}
	a.mu.Lock()
	a.allocated = math.MaxUint64
	a.mu.Unlock()
	if e := set(a, "x", "overflow"); !errors.Is(e, ErrOverflow) {
		t.Fatal(e)
	}
}
func TestAtomicBatchAndSizeLimit(t *testing.T) {
	d := openTest(t)
	entries := []*badger.Entry{badger.NewEntry([]byte("a"), []byte("1")), badger.NewEntry([]byte("b"), []byte("2"))}
	if e := d.Batch(bg, entries); e != nil {
		t.Fatal(e)
	}
	if d.water != 1 {
		t.Fatal(d.water)
	}
	entries = []*badger.Entry{badger.NewEntry([]byte("partial"), []byte("bad"))}
	for i := range 50000 {
		entries = append(entries, badger.NewEntry(fmt.Appendf(nil, "large/%d", i), bytes.Repeat([]byte("v"), 128)))
	}
	if e := d.Batch(bg, entries); !errors.Is(e, badger.ErrTxnTooBig) {
		t.Fatal(e)
	}
	if e := d.View(bg, func(tx *badger.Txn) error {
		_, e := tx.Get([]byte("partial"))
		if !errors.Is(e, badger.ErrKeyNotFound) {
			return fmt.Errorf("partial batch: %v", e)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if d.water != 1 {
		t.Fatal(d.water)
	}
}
func TestSnapshotStreamCompactionAndGC(t *testing.T) {
	// Create reclaimable value-log files before pinning the checkpoint. Versions
	// written after a pinned checkpoint are deliberately retained conservatively.
	oldValue := string(bytes.Repeat([]byte("old"), 20000))
	path := t.TempDir()
	d, err := Open(options(path).WithCompactL0OnClose(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if e := d.Close(bg); e != nil {
			t.Error(e)
		}
	})
	for round := range 32 {
		if e := d.Update(bg, func(tx *badger.Txn) error { return tx.Set([]byte("churn"), bytes.Repeat([]byte{byte(round)}, 128<<10)) }); e != nil {
			t.Fatal(e)
		}
	}
	if e := d.Update(bg, func(tx *badger.Txn) error { return tx.Delete([]byte("churn")) }); e != nil {
		t.Fatal(e)
	}
	if e := d.Close(bg); e != nil {
		t.Fatal(e)
	}
	d, err = Open(options(path).WithCompactL0OnClose(true))
	if err != nil {
		t.Fatal(err)
	}
	if e := d.raw.Flatten(1); e != nil {
		t.Fatal(e)
	}
	if e := d.Update(bg, func(tx *badger.Txn) error {
		for _, k := range []string{"a", "b"} {
			if e := tx.Set([]byte(k), []byte(oldValue)); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if e := d.Close(bg); e != nil {
		t.Fatal(e)
	}
	d, err = Open(options(path).WithCompactL0OnClose(true))
	if err != nil {
		t.Fatal(err)
	}
	s, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	for round := range 12 {
		if e = d.Update(bg, func(tx *badger.Txn) error {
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
		if e = d.Update(bg, func(tx *badger.Txn) error {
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
	if e = d.raw.Flatten(1); e != nil {
		t.Fatal(e)
	}
	gcSuccess := 0
	for range 8 {
		e = d.raw.RunValueLogGC(0.1)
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
	expect(t, s, "a", oldValue)
	expect(t, s, "b", oldValue)
	got := map[string]string{}
	e = s.Stream(bg, func(st *badger.Stream) {
		st.Send = func(buf *z.Buffer) error {
			list, e := badger.BufferToKVList(buf)
			if e != nil {
				return e
			}
			for _, kv := range list.Kv {
				if !kv.StreamDone {
					got[string(kv.Key)] = string(kv.Value)
				}
			}
			return nil
		}
	})
	if e != nil {
		t.Fatal(e)
	}
	if len(got) != 2 || got["a"] != oldValue || got["b"] != oldValue {
		t.Fatalf("stream %v", got)
	}
	if e = d.View(bg, func(tx *badger.Txn) error {
		_, e := tx.Get([]byte("b"))
		if !errors.Is(e, badger.ErrKeyNotFound) {
			return fmt.Errorf("delete invisible: %v", e)
		}
		v, e := value(tx, "c")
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
	if e = d.raw.Flatten(1); e != nil {
		t.Fatal(e)
	}
}
func TestStreamCancellationAndEmptySnapshot(t *testing.T) {
	d := openTest(t)
	s, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	if e = set(d, "later", "v"); e != nil {
		t.Fatal(e)
	}
	called := false
	if e = s.Stream(bg, func(*badger.Stream) { called = true }); e != nil || called {
		t.Fatalf("empty stream: %v %v", e, called)
	}
	s.Close()
	s, e = d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if e = s.Stream(ctx, func(st *badger.Stream) { st.Send = func(*z.Buffer) error { return nil } }); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
func TestSynchronousCommitOutcomeWinsCancellation(t *testing.T) {
	d := openTest(t)
	real := d.commit
	entered, release := make(chan struct{}), make(chan struct{})
	d.commit = func(tx *badger.Txn, ts uint64) error { close(entered); <-release; return real(tx, ts) }
	ctx, cancel := context.WithCancel(bg)
	done := make(chan error, 1)
	go func() {
		done <- d.Update(ctx, func(tx *badger.Txn) error { return tx.Set([]byte("x"), []byte("committed")) })
	}()
	<-entered
	cancel()
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	s, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	expect(t, s, "x", "committed")
}

func TestOldestSnapshotControlsDiscard(t *testing.T) {
	d := openTest(t)
	if e := set(d, "x", "one"); e != nil {
		t.Fatal(e)
	}
	first, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer first.Close()
	if e = set(d, "x", "two"); e != nil {
		t.Fatal(e)
	}
	second, e := d.Snapshot(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer second.Close()
	if e = set(d, "x", "three"); e != nil {
		t.Fatal(e)
	}
	held := d.discard
	second.Close()
	if d.discard != held {
		t.Fatal("younger release passed older snapshot")
	}
	expect(t, first, "x", "one")
	first.Close()
	if d.discard != d.water-1 {
		t.Fatalf("discard=%d water=%d", d.discard, d.water)
	}
}

func TestBadgerCommitPrecheckFailure(t *testing.T) {
	d := openTest(t)
	if e := set(d, "x", "old"); e != nil {
		t.Fatal(e)
	}
	commit := d.commit
	d.commit = func(tx *badger.Txn, ts uint64) error { tx.Discard(); return commit(tx, ts) }
	if e := set(d, "x", "uncommitted"); e == nil || e.Error() != "Trying to commit a discarded txn" {
		t.Fatal(e)
	}
	if d.water != 1 {
		t.Fatal("failed Badger commit published a watermark")
	}
	tx := d.raw.NewTransactionAt(1, false)
	defer tx.Discard()
	if got, e := value(tx, "x"); e != nil || got != "old" {
		t.Fatalf("value=%q err=%v", got, e)
	}
}

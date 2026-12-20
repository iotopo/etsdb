package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestRetentionPruneAndNamespaceWriterUseSameLockOrder(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	if err := d.SetRetention(t.Context(), time.Hour); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := s.engine.writePermit(ctx); err != nil {
		t.Fatal(err)
	}
	held := true
	defer func() {
		if held {
			<-s.engine.writer
		}
	}()
	writer, prune := make(chan error, 1), make(chan error, 1)
	go func() { writer <- d.Write(ctx, "t", nil, time.Now(), nil) }()
	// A writer owns columns.mu only after its initial catalog checks. Keep
	// the managed permit occupied until this real Write is queued first.
	deadline := time.Now().Add(time.Second)
	queued := false
	for time.Now().Before(deadline) {
		if !d.columns.mu.TryLock() {
			queued = true
			break
		}
		d.columns.mu.Unlock()
		time.Sleep(time.Millisecond)
	}
	if !queued {
		cancel()
		<-s.engine.writer
		held = false
		<-writer
		t.Fatal("writer did not reach managed admission")
	}
	started := make(chan struct{})
	go func() {
		leave, err := d.changes.enter(ctx, false)
		if err != nil {
			prune <- err
			return
		}
		defer leave()
		close(started)
		prune <- d.pruneExpiredSampleMarks(ctx)
	}()
	<-started
	// Give pruning time to queue its cutoff write while the writer is paused.
	// The old implementation held Store.mu throughout this wait.
	time.Sleep(30 * time.Millisecond)
	available := s.mu.TryLock()
	if available {
		s.mu.Unlock()
	}
	<-s.engine.writer
	held = false
	werr, perr := <-writer, <-prune
	if !available || werr != nil || perr != nil {
		t.Fatalf("cutoff persistence blocked namespace writer: catalogAvailable=%v write=%v prune=%v", available, werr, perr)
	}
	s.mu.Lock()
	floor := d.record.Floor
	s.mu.Unlock()
	if floor.IsZero() {
		t.Fatal("retention floor was not persisted")
	}
}

func TestRetentionFloorCommitFailureReleasesCatalog(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	if err := d.SetRetention(t.Context(), time.Hour); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("injected cutoff commit failure")
	commit := s.engine.commit
	s.engine.commit = func(*badger.Txn, uint64) error { return failure }
	err := s.persistCutoff(t.Context(), d)
	s.engine.commit = commit
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if !s.mu.TryLock() {
		t.Fatal("failed cutoff commit retained the catalog lock")
	}
	defer s.mu.Unlock()
	if !d.record.Floor.IsZero() {
		t.Fatal("uncommitted retention floor was published", d.record.Floor)
	}
}

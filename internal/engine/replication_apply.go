package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

// applyReplicationStream imports one already-authenticated Badger stream while
// excluding all Store transactions. Callers must persist an applying marker
// before calling and publish the acknowledged position only after success.
// Any Load failure leaves the engine fenced until it is closed and rebuilt.
func (s *Store) applyReplicationStream(ctx context.Context, r io.Reader, expectedTo uint64) error {
	s = s.replicationCurrent()
	if r == nil {
		return fmt.Errorf("replication stream reader is required")
	}
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	if !s.engine.replicationApplying.CompareAndSwap(false, true) {
		return ErrReplicationApplyIncomplete
	}
	complete := false
	loadStarted := false
	defer func() {
		if complete || !loadStarted {
			s.engine.replicationApplying.Store(false)
		}
	}()
	if err = s.engine.writePermit(ctx); err != nil {
		return err
	}
	writerHeld := true
	defer func() {
		if writerHeld {
			<-s.engine.writer
		}
	}()
	for {
		s.engine.mu.Lock()
		if s.engine.closing || s.engine.closed {
			s.engine.mu.Unlock()
			return ErrClosed
		}
		if s.engine.failure != nil {
			err = errors.Join(errStorageFailed, s.engine.failure)
			s.engine.mu.Unlock()
			return err
		}
		if len(s.engine.readers) == 0 {
			s.engine.mu.Unlock()
			break
		}
		changed := s.engine.changed
		s.engine.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if expectedTo < s.engine.version {
		return fmt.Errorf("replication target version %d precedes local version %d", expectedTo, s.engine.version)
	}
	loadStarted = true
	if err = s.engine.raw.Load(r, 1); err != nil {
		return errors.Join(ErrReplicationApplyIncomplete, err)
	}
	if err = ctx.Err(); err != nil {
		return errors.Join(ErrReplicationApplyIncomplete, err)
	}
	maxVersion := s.engine.raw.MaxVersion()
	if maxVersion > expectedTo {
		return fmt.Errorf("replication stream version %d exceeds manifest target %d", maxVersion, expectedTo)
	}
	s.engine.mu.Lock()
	if expectedTo > s.engine.allocated {
		s.engine.allocated = expectedTo
	}
	if expectedTo > s.engine.version {
		s.engine.version = expectedTo
	}
	s.engine.advanceDiscard()
	s.engine.mu.Unlock()
	complete = true
	s.engine.replicationApplying.Store(false)
	<-s.engine.writer
	writerHeld = false
	if err = s.refreshReplicationCatalog(ctx); err != nil {
		s.engine.replicationApplying.Store(true)
		complete = false
		return err
	}
	return nil
}

// restoreReplicationStream constructs a new private Store generation from a
// verified full stream. The target directory is atomically published only
// after Badger Load and ETSDB catalog validation succeed.
func restoreReplicationStream(ctx context.Context, r io.Reader, target string, expectedTo uint64, opts Options) (*Store, error) {
	return restoreReplicationStreamWithFloor(ctx, r, target, expectedTo, 0, opts)
}

// restoreReplicationStreamWithFloor installs the source's durable history
// floor before opening the imported generation, so startup cannot discard a
// version needed by the next incremental pull.
func restoreReplicationStreamWithFloor(ctx context.Context, r io.Reader, target string, expectedTo, historyFloor uint64, opts Options) (*Store, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("replication stream reader is required")
	}
	if historyFloor > expectedTo {
		return nil, fmt.Errorf("replication history floor exceeds target version")
	}
	final, err := newTarget(target)
	if err != nil {
		return nil, err
	}
	tmp, err := os.MkdirTemp(filepath.Dir(final), ".etsdb-replica-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	raw, err := badger.OpenManaged(opts.badgerOptions(tmp, logger.NopLogger{}).WithSyncWrites(true))
	if err != nil {
		return nil, err
	}
	rawClosed := false
	defer func() {
		if !rawClosed {
			_ = raw.Close()
		}
	}()
	if err = raw.Load(contextReader{ctx: ctx, r: r}, 1); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Join(ErrReplicationApplyIncomplete, err)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if raw.MaxVersion() > expectedTo {
		return nil, fmt.Errorf("replication stream version %d exceeds target %d", raw.MaxVersion(), expectedTo)
	}
	if err = raw.Close(); err != nil {
		return nil, err
	}
	rawClosed = true
	if historyFloor > 0 {
		var pin [8]byte
		binary.BigEndian.PutUint64(pin[:], historyFloor)
		if err = os.WriteFile(filepath.Join(tmp, "replication.floor"), pin[:], 0600); err != nil {
			return nil, err
		}
	}
	check, err := openStoreContextMonitoring(ctx, tmp, opts, modeOpen, false, false)
	if err != nil {
		return nil, errors.Join(ErrReplicationApplyIncomplete, err)
	}
	if err = check.Close(ctx); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = publishDirectory(tmp, final); err != nil {
		return nil, err
	}
	result, err := OpenForReplication(final, opts)
	if err != nil {
		return nil, err
	}
	result.engine.mu.Lock()
	if expectedTo > result.engine.version {
		result.engine.version = expectedTo
	}
	if expectedTo > result.engine.allocated {
		result.engine.allocated = expectedTo
	}
	result.engine.mu.Unlock()
	return result, nil
}

// refreshReplicationCatalog rebuilds in-memory namespace handles after a
// replicated catalog update. The caller holds exclusive change admission.
func (s *Store) refreshReplicationCatalog(ctx context.Context) error {
	fresh := make(map[string]*Database)
	err := s.engine.view(ctx, func(tx *badger.Txn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek([]byte{3}); it.ValidForPrefix([]byte{3}); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			var r databaseRecord
			if err := it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &r) }); err != nil {
				return err
			}
			if (r.System && r.Name != internalDatabaseName) || r.ID == 0 || validDatabaseName(r.Name) != nil || (r.State != "active" && r.State != "deleting" && r.State != "deleted") {
				return ErrInvalidDatabase
			}
			if r.State == "deleted" {
				continue
			}
			d, err := s.newDatabase(r)
			if err != nil {
				return err
			}
			if fresh[r.Name] != nil {
				return ErrInvalidDatabase
			}
			fresh[r.Name] = d
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, d := range fresh {
		if err = d.state.loadTables(); err != nil {
			return err
		}
	}
	s.mu.Lock()
	previous := s.databases
	s.databases = fresh
	s.mu.Unlock()
	if err = s.validateCatalog(); err != nil {
		s.mu.Lock()
		s.databases = previous
		s.mu.Unlock()
		return err
	}
	for _, d := range fresh {
		var pending sampleDeleteTask
		if err = d.db().View(func(tx *namespaceTxn) error { return getObject(tx, "_sample_delete_task", &pending) }); err != nil {
			return err
		}
		if pending.TableID != "" {
			d.state.deletePending.Store(true)
		}
	}
	return nil
}

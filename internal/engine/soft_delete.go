package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/dgraph-io/badger/v4"
)

var ErrDeleteInProgress = errors.New("sample deletion is incomplete; reopen to recover")

type sampleDeleteTask struct {
	Options  DeleteOptions
	TableID  string
	From, To int64
}

// resumeSampleDelete runs with exclusive change admission (or before startup).
// A durable predicate is safe here because no intervening business writes are
// admitted until the task completes. Only existing rows become point tombstones.
func (s *Database) resumeSampleDelete(ctx context.Context) error {
	rootState := s.state
	if err := s.checkBase(ctx); err != nil {
		return err
	}
	// Internal recovery must read and write while the public namespace remains
	// closed. Use a private namespace view without the public check hook; all
	// work is serialized by the caller's exclusive change admission (or startup).
	work := s.viewAt(s.currentCutoff())
	backend := *s.backend
	backend.database = nil
	work.backend = &backend
	work.kv = newbadgerKVStore(&backend)
	work.indexStore = newbadgerIndexStore(&backend)
	work.state = &databaseState{
		tables:      tableCatalog{active: s.state.tables.active, dropped: s.state.tables.dropped},
		meta:        &backend,
		cache:       s.state.cache,
		windowTicks: s.state.windowTicks,
		compact:     s.state.compact,
	}
	s = work
	var task sampleDeleteTask
	if e := s.db().view(ctx, func(tx *namespaceTxn) error {
		e := getObject(tx, "_sample_delete_task", &task)
		if errors.Is(e, badger.ErrKeyNotFound) {
			return nil
		}
		return e
	}); e != nil {
		return e
	}
	completed := false
	defer func() {
		if completed || task.TableID == "" {
			rootState.deletePending.Store(false)
		} else {
			rootState.deletePending.Store(true)
		}
	}()
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	if task.TableID == "" {
		s.state.deletePending.Store(false)
		return nil
	}
	// Keep ordinary readers behind the barrier until every tombstone and the
	// task completion marker commit.
	if e := s.db().update(ctx, func(tx *namespaceTxn) error {
		i, e := tx.Get([]byte("_sample_delete_task"))
		if e != nil {
			return e
		}
		return i.Value(func(b []byte) error { return decodeMsg(b, &task) })
	}); e != nil {
		return e
	}
	series, e := s.selectSeriesForDelete(ctx, &Query{Table: task.Options.Table, tableID: task.TableID, Tags: task.Options.Tags, SeriesID: task.Options.SeriesID})
	if e != nil {
		return fmt.Errorf("delete select series: %w", e)
	}
	marks := make([]deleteMark, 0, 128)
	flush := func() error {
		if len(marks) == 0 {
			return nil
		}
		s.columns.mu.Lock()
		defer s.columns.mu.Unlock()
		e := s.db().update(ctx, func(tx *namespaceTxn) error {
			rev, e := nextRevision(tx)
			if e != nil {
				return e
			}
			for _, mark := range marks {
				mark.Revision = rev
				key := pointTombstoneKey(mark.SeriesID, mark.From)
				if e = putObject(tx, key, mark); e != nil {
					return e
				}
			}
			if e = tx.Set([]byte("_delete_revision"), binary.BigEndian.AppendUint64(nil, rev)); e != nil {
				return e
			}
			return tx.Set([]byte("_delete_dirty"), []byte{1})
		})
		if e == nil {
			marks = marks[:0]
		}
		return e
	}
	for _, m := range series {
		after := ""
		for {
			key, e := s.nextWindow(ctx, m.Key, task.From, task.To, false, after)
			if e != nil {
				return fmt.Errorf("delete next window: %w", e)
			}
			if key == "" {
				break
			}
			after = key
			for row, e := range s.readWindowMode(ctx, m, key, task.From, task.To, false, nil, false) {
				if e != nil {
					return fmt.Errorf("delete read window: %w", e)
				}
				marks = append(marks, deleteMark{TableID: m.TableID, SeriesID: m.Key, From: row.ts, To: row.ts})
				if len(marks) == cap(marks) {
					if e = flush(); e != nil {
						return e
					}
				}
			}
		}
	}
	if e = flush(); e != nil {
		return e
	}
	if e = s.db().update(ctx, func(tx *namespaceTxn) error { return tx.Delete([]byte("_sample_delete_task")) }); e != nil {
		return e
	}
	completed = true
	s.state.deletePending.Store(false)
	return nil
}

// Point and range tombstones outlive compaction. Only an irrevocable retention
// cutoff can make them unnecessary. A later normal write wins by its revision.
func (s *Database) pruneExpiredSampleMarks(ctx context.Context) error {
	cutoff := s.currentCutoff()
	if cutoff.IsZero() {
		return nil
	}
	// Manual compaction also reaches this path without the maintenance worker's
	// periodic cutoff flush. Persist the floor before removing recovery barriers;
	// reopening after a clock rollback must never make their old samples live.
	s.owner.mu.Lock()
	live := s.owner.databases[s.name]
	s.owner.mu.Unlock()
	if live == nil || live.id != s.id {
		return ErrDatabaseDropped
	}
	if err := s.owner.persistCutoff(ctx, live); err != nil {
		return err
	}
	s.columns.mu.Lock()
	defer s.columns.mu.Unlock()
	if s.columns.pins > 0 {
		return nil
	}
	for {
		n := 0
		e := s.db().update(ctx, func(tx *namespaceTxn) error {
			it := tx.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			for it.Seek([]byte("x/")); it.ValidForPrefix([]byte("x/")) && n < 128; it.Next() {
				if e := ctx.Err(); e != nil {
					return e
				}
				var mark deleteMark
				if e := it.Item().Value(func(b []byte) error { return decodeMsg(b, &mark) }); e != nil {
					return e
				}
				if mark.To != math.MaxInt64 && s.clock.decode(mark.To).Before(cutoff) {
					if e := tx.Delete(it.Item().KeyCopy(nil)); e != nil {
						return e
					}
					n++
				}
			}
			return nil
		})
		if e != nil {
			return e
		}
		if n < 128 {
			return nil
		}
	}
}

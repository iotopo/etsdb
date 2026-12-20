package engine

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/dgraph-io/badger/v4"
)

type MaintenanceStats struct {
	Compaction      CompactionStats
	Retention       RetentionStats
	ValueLogGC      ValueLogGCStats
	TableCleanup    TableCleanupStats
	DatabaseCleanup TableCleanupStats
}
type TableCleanupStats struct {
	Runs, Errors              uint64
	Running                   bool
	LastStarted, LastFinished time.Time
	TotalDuration             time.Duration
	LastError                 string
	Pending                   int
	DeletedKeys, Completed    uint64
}
type RetentionStats struct {
	TotalDuration                                   time.Duration
	Runs, DeletedWindows, Errors, BudgetExhaustions uint64
	Running, Pending                                bool
	LastStarted, LastFinished                       time.Time
	LastDuration                                    time.Duration
	LastError                                       string
}
type ValueLogGCStats struct {
	TotalDuration                                        time.Duration
	Runs, Rewrites, NoRewrite, Errors, BudgetExhaustions uint64
	Running                                              bool
	LastStarted, LastFinished                            time.Time
	LastDuration                                         time.Duration
	LastError                                            string
}

func (d *Database) MaintenanceStats() MaintenanceStats {
	d.maintenanceMu.Lock()
	r := d.maintenance
	d.maintenanceMu.Unlock()
	d.owner.cache.mu.Lock()
	r.Compaction.CacheHits = d.owner.cache.hits
	r.Compaction.CacheMisses = d.owner.cache.misses
	r.Compaction.DecodedColumns = d.owner.cache.decoded
	r.Compaction.CacheBytes = uint64(d.owner.cache.used)
	d.owner.cache.mu.Unlock()
	d.state.tables.mu.RLock()
	r.TableCleanup.Pending = 0
	d.state.tables.mu.RUnlock()
	return r
}
func (s *Store) MaintenanceStats() MaintenanceStats {
	s = s.replicationCurrent()
	s.mu.Lock()
	ds := make([]*Database, 0, len(s.databases))
	for _, d := range s.databases {
		ds = append(ds, d)
	}
	s.mu.Unlock()
	s.maintenanceMu.Lock()
	r := s.maintenance
	s.maintenanceMu.Unlock()
	for _, d := range ds {
		v := d.MaintenanceStats()
		// Only current gauges come from live databases. Cumulative values are
		// published as deltas when database maintenance counters change.
		r.Compaction.Running = r.Compaction.Running || v.Compaction.Running
		r.Compaction.PendingWindows += v.Compaction.PendingWindows
		r.Compaction.DeleteMarkers += v.Compaction.DeleteMarkers
		r.Compaction.RetiredGenerations += v.Compaction.RetiredGenerations
		r.Retention.Running = r.Retention.Running || v.Retention.Running
		r.Retention.Pending = r.Retention.Pending || v.Retention.Pending
		r.TableCleanup.Running = r.TableCleanup.Running || v.TableCleanup.Running
		r.TableCleanup.Pending += v.TableCleanup.Pending
		s.mu.Lock()
		if d.record.State == "deleted" {
			r.DatabaseCleanup.Pending++
		}
		s.mu.Unlock()
	}
	s.cache.mu.Lock()
	r.Compaction.CacheBytes = uint64(s.cache.used)
	r.Compaction.CacheHits = s.cache.hits
	r.Compaction.CacheMisses = s.cache.misses
	r.Compaction.DecodedColumns = s.cache.decoded
	s.cache.mu.Unlock()
	return r
}
func gcDefaults(c ValueLogGCConfig) ValueLogGCConfig {
	if c.Interval == 0 {
		c.Interval = 10 * time.Minute
	}
	if c.DiscardRatio == 0 {
		c.DiscardRatio = .5
	}
	if c.MaxRuns == 0 {
		c.MaxRuns = 1
	}
	if c.MaxRunDuration == 0 {
		c.MaxRunDuration = time.Second
	}
	return c
}
func (s *Store) cleanupConfig() RetentionOptions {
	c := s.opts.Retention
	d := DefaultRetentionOptions()
	if c.Interval == 0 {
		c.Interval = d.Interval
	}
	if c.MaxRunDuration == 0 {
		c.MaxRunDuration = d.MaxRunDuration
	}
	if c.MaxKeys == 0 {
		c.MaxKeys = d.MaxKeys
	}
	if c.MaxBytes == 0 {
		c.MaxBytes = d.MaxBytes
	}
	return c
}
func (s *Store) runMaintenance() {
	defer close(s.done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastCompact, lastGC time.Time
	lastRetention := map[uint64]time.Time{}
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.wake:
		case <-ticker.C:
		}
		now := time.Now()
		rc := s.cleanupConfig()
		compact := now.Sub(lastCompact) >= compactionDefaults(s.opts.Compaction).Interval
		if compact {
			lastCompact = now
		}
		s.mu.Lock()
		ds := make([]*Database, 0, len(s.databases))
		for _, d := range s.databases {
			ds = append(ds, d)
		}
		s.mu.Unlock()
		sort.Slice(ds, func(i, j int) bool { return ds[i].ID() < ds[j].ID() })
		if len(ds) > 0 {
			offset := s.next % len(ds)
			ds = append(ds[offset:], ds[:offset]...)
			s.next++
		}
		// One total cleanup budget per scheduler turn, independent of database count.
		ctx, cancel := context.WithTimeout(s.ctx, rc.MaxRunDuration)
		s.logMaintenance(s.cleanupPendingRestore(ctx, rc))
		for _, d := range ds {
			if ctx.Err() != nil {
				break
			}
			s.mu.Lock()
			state := d.record.State
			s.mu.Unlock()
			if state == "deleted" {
				continue
			}
			retention := now.Sub(lastRetention[d.ID()]) >= rc.Interval || d.retentionPending.Load()
			if retention {
				leave, e := s.changes.enter(ctx, true)
				if e != nil {
					break
				}
				e = s.persistCutoff(ctx, d)
				leave()
				if e != nil {
					s.logMaintenance(e)
					continue
				}
			}
			leave, e := d.changes.enter(ctx, true)
			if e != nil {
				break
			}
			// Dropped table generations remain as recovery tombstones.
			e = d.cleanupDropped(ctx)
			if e == nil && retention && !s.opts.Retention.Paused {
				e = d.cleanupExpired(ctx)
				if e == nil && !d.retentionPending.Load() {
					lastRetention[d.ID()] = now
				}
			}
			leave()
			s.logMaintenance(e)
		}
		cancel()
		if compact && !s.opts.Compaction.Disabled {
			ctx, cancel := context.WithTimeout(s.ctx, compactionDefaults(s.opts.Compaction).MaxRunDuration)
			for _, d := range ds {
				if ctx.Err() != nil {
					break
				}
				if d.check(ctx) == nil {
					s.logMaintenance(d.compactColumns(ctx, false))
				}
			}
			cancel()
		}
		gc := gcDefaults(s.opts.ValueLogGC)
		if s.opts.ValueLogGC.Enabled && now.Sub(lastGC) >= gc.Interval {
			lastGC = now
			gcStarted := time.Now()
			for i := 0; i < gc.MaxRuns && s.ctx.Err() == nil && time.Since(gcStarted) < gc.MaxRunDuration; i++ {
				e := s.runGC(gc.DiscardRatio)
				if errors.Is(e, badger.ErrNoRewrite) {
					break
				}
				if e != nil {
					s.logMaintenance(e)
					break
				}
			}
		}
	}
}
func (s *Store) logMaintenance(e error) {
	if e != nil && !errors.Is(e, context.Canceled) && !errors.Is(e, context.DeadlineExceeded) && !errors.Is(e, ErrClosed) && !errors.Is(e, ErrDatabaseDeleting) {
		s.logger.Errorf("maintenance: %v", e)
	}
}

// cleanupPendingRestore removes one bounded page per scheduler turn. The
// marker remains until an empty page confirms all namespace keys were deleted.
func (s *Store) cleanupPendingRestore(ctx context.Context, cfg RetentionOptions) error {
	leave, err := s.changes.enter(ctx, false)
	if err != nil {
		return err
	}
	defer leave()

	var marker []byte
	markerPrefix := []byte{pendingRestorePrefix}
	opts := badger.IteratorOptions{Prefix: markerPrefix, PrefetchValues: false}
	if err := s.engine.view(ctx, func(tx *badger.Txn) error {
		s.mu.Lock()
		var activeID uint64
		if s.restore != nil {
			activeID = s.restore.id.Load()
		}
		s.mu.Unlock()
		it := tx.NewIterator(opts)
		defer it.Close()
		for it.Seek(markerPrefix); it.ValidForPrefix(markerPrefix); it.Next() {
			key := it.Item().Key()
			if activeID != 0 && len(key) == 9 && decodeUint64(key[1:]) == activeID {
				continue
			}
			marker = it.Item().KeyCopy(nil)
			break
		}
		return nil
	}); err != nil || marker == nil {
		return err
	}
	if len(marker) != 9 || decodeUint64(marker[1:]) == 0 {
		return ErrInvalidDatabase
	}

	id := decodeUint64(marker[1:])
	prefix := namespacePrefix(id)
	return s.engine.update(ctx, func(tx *badger.Txn) error {
		// Refuse to reclaim a namespace that has a catalog record.
		if _, err := tx.Get(databaseMetaKey(id)); !errors.Is(err, badger.ErrKeyNotFound) {
			if err != nil {
				return err
			}
			return ErrInvalidDatabase
		}

		it := tx.NewIterator(badger.IteratorOptions{Prefix: prefix, PrefetchValues: false})
		defer it.Close()
		count, size := 0, int64(0)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := it.Item().KeyCopy(nil)
			if count >= cfg.MaxKeys || (count > 0 && size+int64(len(key)) > cfg.MaxBytes) {
				return nil
			}
			if err := tx.Delete(key); err != nil {
				if count > 0 && errors.Is(err, badger.ErrTxnTooBig) {
					return nil
				}
				return err
			}
			count++
			size += int64(len(key))
		}
		if count == 0 {
			return tx.Delete(marker)
		}
		return nil
	})
}

// Deleted namespaces remain on disk as recovery evidence.
func (s *Store) cleanupDatabase(ctx context.Context, d *Database) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	// Keep the deleted handle in the live map until shutdown. This prevents
	// another create from reusing a namespace name while its metadata remains.
	_ = d
	return nil
}

func (s *Store) runGC(ratio float64) (failure error) {
	started := time.Now()
	s.maintenanceMu.Lock()
	s.maintenance.ValueLogGC.Runs++
	s.maintenance.ValueLogGC.Running = true
	s.maintenance.ValueLogGC.LastStarted = started
	s.maintenanceMu.Unlock()
	defer func() {
		s.maintenanceMu.Lock()
		defer s.maintenanceMu.Unlock()
		v := &s.maintenance.ValueLogGC
		v.Running = false
		v.LastFinished = time.Now()
		v.LastDuration = time.Since(started)
		v.TotalDuration += v.LastDuration
		v.LastError = ""
		if errors.Is(failure, badger.ErrNoRewrite) {
			v.NoRewrite++
		} else if failure != nil {
			v.Errors++
			v.LastError = failure.Error()
		} else {
			v.Rewrites++
		}
	}()
	return s.engine.RunValueLogGC(ratio)
}

type StorageStats struct{ LSMBytes, ValueLogBytes int64 }

func (s *Store) StorageStats(ctx context.Context) (StorageStats, error) {
	s = s.replicationCurrent()
	var st StorageStats
	if s.closedFlag.Load() {
		return st, ErrClosed
	}
	e := s.engine.view(ctx, func(*badger.Txn) error { st.LSMBytes, st.ValueLogBytes = s.engine.raw.Size(); return nil })
	return st, e
}

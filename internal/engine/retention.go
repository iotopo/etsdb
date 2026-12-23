package engine

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func DefaultRetentionOptions() RetentionOptions {
	return RetentionOptions{Interval: time.Hour, MaxRunDuration: time.Second, MaxKeys: 1024, MaxBytes: 128 << 10}
}
func (d *Database) Retention() time.Duration { return time.Duration(d.retentionNanos.Load()) }
func (d *Database) currentCutoff() time.Time {
	if d.cutoff != nil {
		return *d.cutoff
	}
	d.owner.mu.Lock()
	floor := d.record.Floor
	ret := d.record.Options.Retention
	d.owner.mu.Unlock()
	cutoff := floor
	if ret > 0 {
		t := time.Now().UTC().Add(-ret)
		if t.After(cutoff) {
			cutoff = t
		}
	}
	if n := d.observed.Load(); n != math.MinInt64 {
		observed := time.Unix(0, n).UTC()
		if observed.After(cutoff) {
			cutoff = observed
		}
	}
	if !cutoff.IsZero() {
		n := cutoff.UnixNano()
		for {
			old := d.observed.Load()
			if old >= n {
				if old != math.MinInt64 && time.Unix(0, old).After(cutoff) {
					cutoff = time.Unix(0, old).UTC()
				}
				break
			}
			if d.observed.CompareAndSwap(old, n) {
				break
			}
		}
	}
	return cutoff
}
func (d *Database) queryView() *Database {
	if d.cutoff != nil {
		return d
	}
	cutoff := d.currentCutoff()
	return d.viewAt(cutoff)
}
func (d *Database) timeBounds(since, until *time.Time) (int64, int64, error) {
	from, to, e := d.rawTimeBounds(since, until)
	if e != nil {
		return 0, 0, e
	}
	cutoff := d.currentCutoff()
	if !cutoff.IsZero() {
		n, e := d.clock.checked(cutoff)
		if e != nil {
			return 0, 0, e
		}
		if d.clock.decode(n).Before(cutoff) {
			if n == math.MaxInt64 {
				return 1, 0, nil
			}
			n++
		}
		from = max(from, n)
	}
	return from, to, nil
}

// SetRetention changes the database's retention duration.
func (d *Database) SetRetention(ctx context.Context, retention time.Duration) error {
	if d.name == internalDatabaseName {
		return ErrSystemDatabase
	}
	if retention < 0 {
		return invalidArgumentf("retention must not be negative")
	}
	leave, e := d.changes.enter(ctx, true)
	if e != nil {
		return e
	}
	defer leave()
	if e = d.check(ctx); e != nil {
		return e
	}
	cutoff := d.currentCutoff()
	d.owner.mu.Lock()
	r := d.record
	d.owner.mu.Unlock()
	r.Options.Retention = retention
	if cutoff.After(r.Floor) {
		r.Floor = cutoff
	}
	b, _ := json.Marshal(r)
	if e = d.owner.engine.update(ctx, func(tx *badger.Txn) error { return tx.Set(databaseMetaKey(r.ID), b) }); e != nil {
		return e
	}
	d.owner.mu.Lock()
	d.record = r
	d.owner.mu.Unlock()
	d.retentionNanos.Store(int64(retention))
	d.retentionPending.Store(true)
	d.owner.notify()
	return nil
}
func timeIndexKey(base string) string {
	sid, w, ok := strings.Cut(base, "/")
	if !ok {
		return "invalid/" + base
	}
	return "time/" + w + "/" + sid
}
func timeIndexBase(key string) (string, int64, error) {
	parts := strings.Split(strings.TrimPrefix(key, "time/"), "/")
	if len(parts) != 2 {
		return "", 0, ErrInvalidDatabase
	}
	w, e := parseTick(parts[0])
	return parts[1] + "/" + parts[0], w, e
}
func (s *Store) persistCutoff(ctx context.Context, d *Database) error {
	cutoff := d.currentCutoff()
	s.mu.Lock()
	needed := d.record.State == "active" && cutoff.After(d.record.Floor)
	s.mu.Unlock()
	if !needed {
		return nil
	}
	// Namespace writers take the managed writer permit before checking Store.mu.
	// Use that same order, including when compaction holds only shared admission.
	// Keep the catalog locked through commit and publication of the durable floor.
	locked, changed := false, false
	defer func() {
		if locked {
			s.mu.Unlock()
		}
	}()
	var r databaseRecord
	err := s.engine.update(ctx, func(tx *badger.Txn) error {
		s.mu.Lock()
		locked = true
		if d.record.State != "active" || !cutoff.After(d.record.Floor) {
			return nil
		}
		r = d.record
		r.Floor = cutoff
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		changed = true
		return tx.Set(databaseMetaKey(r.ID), b)
	})
	if err == nil && changed {
		d.record = r
	}
	return err
}

type retentionTask struct {
	Cutoff time.Time
	After  string
}

func (d *Database) cleanupExpired(ctx context.Context) (failure error) {
	started := time.Now()
	publishMaintenance := d.lockMaintenance()
	d.maintenance.Retention.Runs++
	d.maintenance.Retention.Running = true
	d.maintenance.Retention.LastStarted = started
	publishMaintenance()
	d.retentionPending.Store(true)
	defer func() {
		publishMaintenance := d.lockMaintenance()
		defer publishMaintenance()
		st := &d.maintenance.Retention
		st.Running = false
		st.LastFinished = time.Now()
		st.LastDuration = time.Since(started)
		st.TotalDuration += st.LastDuration
		st.Pending = d.retentionPending.Load()
		st.LastError = ""
		if failure != nil {
			st.LastError = failure.Error()
			if errors.Is(failure, context.DeadlineExceeded) {
				st.BudgetExhaustions++
			} else if !errors.Is(failure, context.Canceled) {
				st.Errors++
			}
		}
	}()
	var task retentionTask
	if e := d.backend.View(func(tx *namespaceTxn) error { return getObject(tx, "_retention_task", &task) }); e != nil {
		return e
	}
	if task.Cutoff.IsZero() {
		task.Cutoff = d.currentCutoff()
		if task.Cutoff.IsZero() {
			d.retentionPending.Store(false)
			return nil
		}
		if e := d.backend.update(ctx, func(tx *namespaceTxn) error {
			if e := putObject(tx, "_retention_task", task); e != nil {
				return e
			}
			cutoff := d.record.Floor
			if task.Cutoff.After(cutoff) {
				cutoff = task.Cutoff
			}
			if cutoff.After(d.record.Floor) {
				r := d.record
				r.Floor = cutoff
				b, _ := json.Marshal(r)
				if e := tx.raw.Set(databaseMetaKey(r.ID), b); e != nil {
					return e
				}
				d.owner.mu.Lock()
				d.record = r
				d.owner.mu.Unlock()
			}
			return nil
		}); e != nil {
			return e
		}
	}
	finish := func() error {
		e := d.backend.update(ctx, func(tx *namespaceTxn) error { return tx.Delete([]byte("_retention_task")) })
		if e == nil {
			d.retentionPending.Store(false)
		}
		return e
	}
	for {
		var key, base string
		var w int64
		e := d.backend.view(ctx, func(tx *namespaceTxn) error {
			it := tx.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			seek := []byte("time/")
			if task.After != "" {
				seek = append([]byte(task.After), 0)
			}
			it.Seek(seek)
			if !it.ValidForPrefix([]byte("time/")) {
				return nil
			}
			key = string(it.Item().Key())
			var e error
			base, w, e = timeIndexBase(key)
			return e
		})
		if e != nil {
			return e
		}
		if key == "" {
			return finish()
		}
		if w > math.MaxInt64-d.state.windowTicks || d.clock.decode(w+d.state.windowTicks).After(task.Cutoff) {
			if !d.clock.decode(w).Before(task.Cutoff) {
				return finish()
			}
			if !d.owner.compactionMu.TryLock() {
				return nil
			}
			if !d.columns.compact.TryLock() {
				d.owner.compactionMu.Unlock()
				return nil
			}
			sid, _, _ := strings.Cut(base, "/")
			m, e := d.loadSeries(sid)
			var rev uint64
			if e == nil {
				e = d.recoverColumnJobs(ctx)
			}
			if e == nil {
				e = d.backend.View(func(tx *namespaceTxn) error { var e error; rev, e = revision(tx); return e })
			}
			if e == nil {
				e = d.compactWindow(ctx, d, m, base, rev)
			}
			d.columns.compact.Unlock()
			d.owner.compactionMu.Unlock()
			if e != nil {
				return e
			}
			task.After = key
			if e = d.backend.update(ctx, func(tx *namespaceTxn) error { return putObject(tx, "_retention_task", task) }); e != nil {
				return e
			}
			continue
		}
		done, e := d.eraseWindowPage(ctx, base, key)
		if e != nil {
			return e
		}
		if !done {
			return nil
		}
		task.After = key
		publishMaintenance := d.lockMaintenance()
		d.maintenance.Retention.DeletedWindows++
		publishMaintenance()
	}
}
func (d *Database) eraseWindowPage(ctx context.Context, base, index string) (bool, error) {
	d.columns.mu.Lock()
	defer d.columns.mu.Unlock()
	if d.columns.pins > 0 {
		return false, nil
	}
	cfg := d.owner.cleanupConfig()
	done := false
	e := d.backend.update(ctx, func(tx *namespaceTxn) error {
		var manifest windowManifest
		if e := getObject(tx, "w/"+base, &manifest); e != nil {
			return e
		}
		manifest.Deleting = true
		if e := putObject(tx, "w/"+base, manifest); e != nil {
			return e
		}
		count, bytes := 0, 0
		budgeted := false
	physical:
		for _, prefix := range []string{"d/" + base + "/", "p/" + base + "/", "b/" + base + "/"} {
			it := tx.NewIterator(badger.DefaultIteratorOptions)
			for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); it.Next() {
				k := it.Item().KeyCopy(nil)
				if count >= cfg.MaxKeys || int64(bytes) >= cfg.MaxBytes {
					budgeted = true
					it.Close()
					break physical
				}
				bytes += len(k)
				count++
				if e := tx.Delete(k); e != nil {
					it.Close()
					return e
				}
			}
			it.Close()
		}
		// Keep a tombstoned manifest until every physical key is gone. Readers
		// and compaction skip it while subsequent pages remove the old blocks.
		if budgeted {
			return nil
		}
		for _, k := range []string{"w/" + base, "q/" + base, "j/" + base, index} {
			if e := tx.Delete([]byte(k)); e != nil {
				return e
			}
		}
		sid, _, _ := strings.Cut(base, "/")
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		it.Seek([]byte("w/" + sid + "/"))
		empty := !it.ValidForPrefix([]byte("w/" + sid + "/"))
		it.Close()
		if empty {
			item, e := tx.Get([]byte(metadataKey(sid)))
			if e == nil {
				var m seriesMeta
				if e = item.Value(func(b []byte) error { return json.Unmarshal(b, &m) }); e != nil {
					return e
				}
				for _, k := range append(seriesIndexKeys(m), metadataKey(sid)) {
					if e = tx.Delete([]byte(k)); e != nil {
						return e
					}
				}
			} else if !errors.Is(e, badger.ErrKeyNotFound) {
				return e
			}
		}
		var task retentionTask
		if e := getObject(tx, "_retention_task", &task); e != nil {
			return e
		}
		if !task.Cutoff.IsZero() {
			task.After = index
			if e := putObject(tx, "_retention_task", task); e != nil {
				return e
			}
		}
		done = true
		return nil
	})
	if done {
		d.owner.cache.removeDatabase(d.columns)
	}
	return done, e
}

// viewAt shares immutable handles and the namespace state without copying mutexes
// or atomics from the live Database.
func (d *Database) viewAt(cutoff time.Time) *Database {
	d.owner.mu.Lock()
	record := d.record
	d.owner.mu.Unlock()
	v := &Database{metrics: d.metrics, owner: d.owner, id: d.id, name: d.name, record: record, backend: d.backend, state: d.state, columns: d.columns, clock: d.clock, location: d.location, changes: d.changes, cutoff: &cutoff, kv: d.kv, indexStore: d.indexStore}
	v.retentionNanos.Store(d.retentionNanos.Load())
	return v
}

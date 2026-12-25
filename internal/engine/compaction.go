package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/internal/column"
	"github.com/iotopo/etsdb/point"
)

type columnJob struct {
	Base                string
	Old, New            uint64
	Through             uint64
	Published           bool
	ReclaimStarted      bool
	OldManifestCaptured bool
	OldManifest         windowManifest
}
type CompactionStats struct {
	DeferredWindows, PressureWindows, MaxDelayWindows                       uint64
	SkippedBlockRows, MaterializedBlockColumns                              uint64
	ReclaimScannedKeys, ReclaimScannedBytes                                 uint64
	Phases                                                                  CompactionPhases
	TotalDuration                                                           time.Duration
	StagedTransactions, ReclaimTransactions, ReclaimedKeys                  uint64
	CacheHits, CacheMisses, DecodedColumns, CacheBytes                      uint64
	Runs, Windows, Rows, InputBytes, OutputBytes, Errors, BudgetExhaustions uint64
	Running                                                                 bool
	PendingWindows, DeleteMarkers, RetiredGenerations                       uint64
	LastError                                                               string
	LastStarted, LastFinished                                               time.Time
}

func compactionDefaults(c CompactionOptions) CompactionOptions {
	if c.MinDeltaRatio == 0 {
		c.MinDeltaRatio = 0.1
	}
	if c.DeltaRows == 0 {
		c.DeltaRows = 16384
	}
	if c.DeltaBytes == 0 {
		c.DeltaBytes = 8 << 20
	}
	if c.Interval == 0 {
		c.Interval = 10 * time.Second
	}
	if c.Idle == 0 {
		c.Idle = time.Minute
	}
	if c.MaxDelay == 0 {
		c.MaxDelay = max(10*time.Minute, c.Idle)
	}
	if c.MaxRunDuration == 0 {
		c.MaxRunDuration = time.Second
	}
	if c.BlockRows == 0 {
		c.BlockRows = 4096
	}
	c.BlockRows = min(c.BlockRows, column.MaxRows)
	if c.ColumnBytes == 0 {
		c.ColumnBytes = 256 << 10
	}
	if c.MemoryBytes == 0 {
		c.MemoryBytes = 64 << 20
	}
	if c.CacheBytes == 0 {
		c.CacheBytes = 32 << 20
	}
	return c
}

// Compact processes this database, freezing a revision upper bound for the pass.
// Concurrent new writes remain in the delta.
// Cancellation preserves already published blocks; interrupted builds are recoverable.
func (s *Database) Compact(ctx context.Context) error {
	if s.name == internalDatabaseName {
		return ErrSystemDatabase
	}
	return s.compactColumns(ctx, true)
}
func (s *Database) compactColumns(ctx context.Context, force bool) (failure error) {
	leave, err := s.changes.enter(ctx, false)
	if err != nil {
		return err
	}
	defer leave()

	if e := ctx.Err(); e != nil {
		return e
	}
	// Manual and scheduled compactions share one memory budget. Waiting remains cancellable.
	for !s.owner.compactionMu.TryLock() {
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	defer s.owner.compactionMu.Unlock()
	metrics := &compactionMetrics{}
	ctx = context.WithValue(ctx, compactionMetricsKey{}, metrics)
	totalStarted := time.Now()
	publishMaintenance := s.lockMaintenance()
	s.maintenance.Compaction.Runs++
	s.maintenance.Compaction.PendingWindows = 0
	s.maintenance.Compaction.DeleteMarkers = 0
	s.maintenance.Compaction.RetiredGenerations = 0
	s.maintenance.Compaction.Running = true
	s.maintenance.Compaction.LastStarted = time.Now()
	publishMaintenance()
	defer func() {
		publishMaintenance := s.lockMaintenance()
		defer publishMaintenance()
		st := &s.maintenance.Compaction
		st.Phases.add(metrics.phases)
		st.DeferredWindows += metrics.deferredWindows
		st.PressureWindows += metrics.pressureWindows
		st.MaxDelayWindows += metrics.maxDelayWindows
		st.SkippedBlockRows += metrics.skippedBlockRows
		st.MaterializedBlockColumns += metrics.materializedBlockColumns
		st.ReclaimScannedKeys += metrics.reclaimScannedKeys
		st.ReclaimScannedBytes += metrics.reclaimScannedBytes
		st.TotalDuration += time.Since(totalStarted)
		st.StagedTransactions += metrics.stagedTransactions
		st.ReclaimTransactions += metrics.reclaimedTransactions
		st.ReclaimedKeys += metrics.reclaimedKeys
		st.Running = false
		st.LastFinished = time.Now()
		st.LastError = ""
		if failure != nil {
			if errors.Is(failure, context.DeadlineExceeded) {
				st.BudgetExhaustions++
			} else {
				st.Errors++
			}
			st.LastError = failure.Error()
		}
	}()
	if e := s.check(ctx); e != nil {
		return e
	}
	if e := s.compactWindows(ctx, s, force); e != nil {
		return e
	}
	return s.refreshCompactionStats(ctx, s)
}

func (s *Database) compactWindows(ctx context.Context, owner *Database, force bool) error {
	if !s.columns.compact.TryLock() {
		return nil
	}
	defer s.columns.compact.Unlock()
	if e := s.recoverColumnJobs(ctx); e != nil {
		return e
	}
	var cutoff uint64
	var deleteRevision uint64
	deleteDirty := false
	e := s.db().view(ctx, func(tx *namespaceTxn) error {
		var e error
		cutoff, e = revision(tx)
		if e != nil {
			return e
		}
		_, e = tx.Get([]byte("_delete_dirty"))
		deleteDirty = e == nil
		if e != nil && !errors.Is(e, badger.ErrKeyNotFound) {
			return e
		}
		if deleteDirty {
			deleted, e := getBytes(tx, "_delete_revision")
			if e != nil {
				return e
			}
			if len(deleted) != 8 {
				return ErrInvalidDatabase
			}
			deleteRevision = binary.BigEndian.Uint64(deleted)
		}
		return nil
	})
	if e != nil {
		return e
	}
	prefix := "q/"
	if deleteDirty {
		prefix = "w/"
	}
	after := ""
	if !force && s.columns.scanPrefix == prefix {
		after = s.columns.scanAfter
	}
	s.columns.scanPrefix = prefix
	for {
		if e := ctx.Err(); e != nil {
			return e
		}
		var key string
		var manifest windowManifest
		e = s.db().view(ctx, func(tx *namespaceTxn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			it := tx.NewIterator(opts)
			defer it.Close()
			seek := []byte(prefix)
			if after != "" {
				seek = append([]byte(after), 0)
			}
			it.Seek(seek)
			if it.ValidForPrefix([]byte(prefix)) {
				key = string(it.Item().Key())
				return getObject(tx, "w/"+strings.TrimPrefix(key, prefix), &manifest)
			}
			return nil
		})
		if e != nil {
			return e
		}
		if key == "" {
			s.columns.scanAfter = ""
			break
		}
		after = key
		if !force {
			s.columns.scanAfter = key
		}
		if manifest.Deleting {
			continue
		}
		if !manifest.Dirty && !deleteDirty {
			continue
		}
		if !force && !deleteDirty {
			reason := scheduleWindow(manifest, s.state.compact, time.Now())
			if metrics := metricsFor(ctx); metrics != nil {
				switch reason {
				case scheduleDefer:
					metrics.deferredWindows++
				case schedulePressure:
					metrics.pressureWindows++
				case scheduleMaxDelay:
					metrics.maxDelayWindows++
				}
			}
			if reason == scheduleDefer {
				continue
			}
		}
		base := strings.TrimPrefix(key, prefix)
		sid := strings.Split(base, "/")[0]
		meta, e := s.loadSeries(sid)
		if errors.Is(e, ErrNotFound) {
			continue
		}
		if e != nil {
			return e
		}
		if !s.state.tableVisible(meta.Table, meta.TableID) {
			continue
		}
		if e = s.compactWindow(ctx, owner, meta, base, cutoff); e != nil {
			return e
		}
	}
	if deleteDirty {
		// Deletions use the exclusive change gate, while this compaction holds
		// shared admission. Only clear the wakeup bit if the revision is still
		// the one whose windows were included in this pass.
		if e := s.db().update(ctx, func(tx *namespaceTxn) error {
			deleted, e := getBytes(tx, "_delete_revision")
			if e != nil {
				return e
			}
			if len(deleted) != 8 {
				return ErrInvalidDatabase
			}
			if binary.BigEndian.Uint64(deleted) == deleteRevision {
				return tx.Delete([]byte("_delete_dirty"))
			}
			return nil
		}); e != nil {
			return e
		}
	}
	return s.pruneMarkers(ctx)
}
func (s *Database) compactWindow(ctx context.Context, owner *Database, m seriesMeta, base string, cutoff uint64) error {
	var old windowManifest
	job := columnJob{Base: base}
	already := false
	metrics := metricsFor(ctx)
	freezeStarted := time.Now()
	s.columns.mu.Lock()
	e := s.db().update(ctx, func(tx *namespaceTxn) error {
		if _, e := tx.Get([]byte("j/" + base)); e == nil {
			already = true
			return nil
		} else if !errors.Is(e, badger.ErrKeyNotFound) {
			return e
		}
		if e := getObject(tx, "w/"+base, &old); e != nil {
			return e
		}
		if old.Deleting {
			already = true
			return nil
		}
		current, e := revision(tx)
		if e != nil {
			return e
		}
		job.Through = min(current, cutoff)
		if job.Through < old.Through {
			already = true
			return nil
		}
		gen, e := nextRevision(tx)
		if e != nil {
			return e
		}
		job.Old, job.New = old.Gen, gen
		job.OldManifestCaptured = true
		job.OldManifest = old
		return putObject(tx, "j/"+base, job)
	})
	if e == nil && !already {
		s.columns.pins++
	}
	s.columns.mu.Unlock()
	if metrics != nil {
		metrics.phases.Freeze += time.Since(freezeStarted)
	}
	if e != nil || already {
		return e
	}
	if s.state.compactionHook != nil {
		s.state.compactionHook("frozen")
	}
	pinned := true
	defer func() {
		if pinned {
			s.columns.mu.Lock()
			s.columns.pins--
			s.columns.mu.Unlock()
		}
	}()
	buildStarted := time.Now()
	var oldEncode, oldStage time.Duration
	if metrics != nil {
		oldEncode, oldStage = metrics.phases.Encode, metrics.phases.Stage
	}
	building := true
	finishBuild := func() {
		if building {
			building = false
			if metrics != nil {
				metrics.phases.ScanAndBuffer += time.Since(buildStarted) - (metrics.phases.Encode - oldEncode) - (metrics.phases.Stage - oldStage)
			}
		}
	}
	defer finishBuild()
	fields, e := s.state.schemaID(m.TableID)
	if e != nil {
		return e
	}
	encoder := column.Encoder{MaxRetainedBytes: int(min(1<<20, max(1, s.state.compact.MemoryBytes/16)))}
	buffer := newCompactionBuffer(len(fields))
	rowValues := make([]point.Value, len(fields))
	var projector compactionRowProjector
	var used int64
	var blocks uint32
	var rows uint64
	var inputBytes int64
	flush := func() error {
		if len(buffer.times) == 0 {
			return nil
		}
		encodeStarted := time.Now()
		var stageStarted time.Time
		defer func() {
			if metrics != nil {
				if stageStarted.IsZero() {
					metrics.phases.Encode += time.Since(encodeStarted)
				} else {
					metrics.phases.Encode += stageStarted.Sub(encodeStarted)
					metrics.phases.Stage += time.Since(stageStarted)
				}
			}
		}()
		prefix := blockPrefix(base, job.New) + fmt.Sprintf("%08x/", blocks)
		h := blockHeader{Min: buffer.times[0].I, Max: buffer.times[len(buffer.times)-1].I, Rows: len(buffer.times)}
		encoded := map[string][]byte{}
		b, e := encoder.Encode(buffer.times, point.KindInt)
		if e != nil {
			return e
		}
		encoded[prefix+"t"] = b
		b, e = encoder.Encode(buffer.revisions, point.KindInt)
		if e != nil {
			return e
		}
		encoded[prefix+"r"] = b
		for fieldIndex, f := range fields {
			values := buffer.columns[fieldIndex]
			nonnull := buffer.nonNull[fieldIndex]
			if nonnull == 0 {
				continue
			}
			b, e = encoder.Encode(values, f.Kind)
			if e != nil {
				return e
			}
			encoded[prefix+fmt.Sprintf("f/%08x", f.ID)] = b
			summary := columnSummary{Count: int64(nonnull), First: -1, Last: -1}
			for i, v := range values {
				if v.Kind == point.KindNull {
					continue
				}
				if summary.First < 0 {
					summary.First = i
					summary.Min = v
					summary.Max = v
					summary.FirstTime = buffer.times[i].I
				}
				summary.Last = i
				summary.LastTime = buffer.times[i].I
				if f.Kind == point.KindInt {
					if v.I < summary.Min.I {
						summary.Min = v
					}
					if v.I > summary.Max.I {
						summary.Max = v
					}
				} else if f.Kind == point.KindFloat {
					if v.F < summary.Min.F {
						summary.Min = v
					}
					if v.F > summary.Max.F {
						summary.Max = v
					}
				}
			}
			if f.Kind != point.KindInt && f.Kind != point.KindFloat {
				summary.Min = point.NewNull()
				summary.Max = point.NewNull()
			}
			h.Stats = append(h.Stats, summary)
			h.Fields = append(h.Fields, f.ID)
			h.Nulls = append(h.Nulls, len(buffer.times)-nonnull)
		}
		stageStarted = time.Now()
		// Bounded transactions stage complete column values. The manifest remains
		// the sole publication point, including when a block spans transactions.
		header, e := encodeMsg(h)
		if e != nil {
			return e
		}
		encoded[prefix+"h"] = header
		var output uint64
		for key, b := range encoded {
			if key != prefix+"h" {
				output += uint64(len(key) + len(b))
			}
		}
		if e = s.stageColumns(ctx, encoded); e != nil {
			return e
		}
		publishMaintenance := owner.lockMaintenance()
		owner.maintenance.Compaction.OutputBytes += output
		publishMaintenance()
		if s.state.compactionHook != nil {
			s.state.compactionHook("block")
		}
		blocks++
		buffer.reset()
		used = 0
		return nil
	}
	colSizes := make([]int, len(fields))
	retentionFrom, _, e := s.timeBounds(nil, nil)
	if e != nil {
		return e
	}
	for row, e := range s.mergeWindowMode(ctx, m, base, old, job.Through, retentionFrom, math.MaxInt64, false, fields, false) {
		if e != nil {
			return e
		}
		if e = projector.values(row, fields, rowValues); e != nil {
			return e
		}
		cost := int64(128)
		var stringBytes int64
		split := false
		for i, v := range rowValues {
			if v.Kind == point.KindNull {
				continue
			}
			n := 256 + len(v.S)
			cost += int64(n)
			stringBytes += int64(len(v.S))
			if colSizes[i]+n > s.state.compact.ColumnBytes {
				split = true
			}
		}
		// Account for dense Null cells as well as values. The factor of two
		// allows slice growth; a single oversized row remains a soft-budget exception.
		memoryCost := max(cost, 2*compactionValueBytes*int64(2+len(fields))+stringBytes)
		if len(buffer.times) > 0 && (len(buffer.times) >= s.state.compact.BlockRows || used+memoryCost > s.state.compact.MemoryBytes/4 || split) {
			if e = flush(); e != nil {
				return e
			}
			clear(colSizes)
		}
		inputBytes += cost
		buffer.append(row, rowValues)
		used += memoryCost
		for i, v := range rowValues {
			if v.Kind != point.KindNull {
				colSizes[i] += 256 + len(v.S)
			}
		}
		rows++
	}
	if e = flush(); e != nil {
		return e
	}
	finishBuild()
	// Do not make a generation visible until every header and column can be
	// read back from Badger. Staging may span transactions; the manifest is the
	// publication point and must only name a complete generation.
	if e = s.validateColumnGeneration(ctx, base, job.New, blocks); e != nil {
		return fmt.Errorf("validate staged column generation %s gen=%d: %w", base, job.New, e)
	}
	publishStarted := time.Now()
	s.columns.mu.Lock()
	e = s.db().update(ctx, func(tx *namespaceTxn) error {
		if e := ctx.Err(); e != nil {
			return e
		}
		var current windowManifest
		if e := getObject(tx, "w/"+base, &current); e != nil {
			return e
		}
		if current.Gen != old.Gen {
			return fmt.Errorf("window generation changed")
		}
		current.Gen = job.New
		current.Through = job.Through
		current.Blocks = blocks
		current.PackedRows = rows
		var lastDelete uint64
		deleted, e := getBytes(tx, "_delete_revision")
		if e == nil {
			if len(deleted) != 8 {
				return ErrInvalidDatabase
			}
			lastDelete = binary.BigEndian.Uint64(deleted)
		} else if !errors.Is(e, badger.ErrKeyNotFound) {
			return e
		}
		current.Dirty = current.LastWrite > job.Through || lastDelete > job.Through
		if !current.Dirty {
			current.PendingRows, current.PendingBytes, current.PendingSince = 0, 0, 0
			if e := tx.Delete([]byte("q/" + base)); e != nil {
				return e
			}
		}
		job.Published = true
		if e := putObject(tx, "w/"+base, current); e != nil {
			return e
		}
		return putObject(tx, "j/"+base, job)
	})
	s.columns.pins--
	pinned = false
	s.columns.mu.Unlock()
	if metrics != nil {
		metrics.phases.Publish += time.Since(publishStarted)
	}
	if e != nil {
		return e
	}
	publishMaintenance := owner.lockMaintenance()
	owner.maintenance.Compaction.Windows++
	owner.maintenance.Compaction.Rows += rows
	owner.maintenance.Compaction.InputBytes += uint64(inputBytes)
	publishMaintenance()
	if s.state.compactionHook != nil {
		s.state.compactionHook("published")
	}
	return s.recoverColumnJobs(ctx)
}

// validateColumnGeneration reads every staged key through Badger and verifies
// the block structure before a manifest can publish it. This catches failed
// or incomplete staging while the old generation is still authoritative.
func (s *Database) validateColumnGeneration(ctx context.Context, base string, gen uint64, blocks uint32) error {
	for i := uint32(0); i < blocks; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		prefix := blockPrefix(base, gen) + fmt.Sprintf("%08x/", i)
		var h blockHeader
		if err := s.db().view(ctx, func(tx *namespaceTxn) error {
			b, err := getBytes(tx, prefix+"h")
			if err != nil {
				return err
			}
			return decodeMsg(b, &h)
		}); err != nil {
			return fmt.Errorf("block %08x header: %w", i, err)
		}
		if h.Rows <= 0 || h.Rows > column.MaxRows || h.Min > h.Max || len(h.Fields) != len(h.Stats) || len(h.Fields) != len(h.Nulls) {
			return fmt.Errorf("block %08x has invalid header: %w", i, ErrInvalidDatabase)
		}
		for _, suffix := range []string{"t", "r"} {
			if err := s.validateStagedColumn(ctx, prefix+suffix, h.Rows); err != nil {
				return fmt.Errorf("block %08x column %s: %w", i, suffix, err)
			}
		}
		for _, id := range h.Fields {
			if err := s.validateStagedColumn(ctx, prefix+fmt.Sprintf("f/%08x", id), h.Rows); err != nil {
				return fmt.Errorf("block %08x field %08x: %w", i, id, err)
			}
		}
	}
	return nil
}

func (s *Database) validateStagedColumn(ctx context.Context, key string, rows int) error {
	var b []byte
	if err := s.db().view(ctx, func(tx *namespaceTxn) error {
		var err error
		b, err = getBytes(tx, key)
		return err
	}); err != nil {
		return err
	}
	values, err := column.Decode(b, max(64<<20, len(b)*1024))
	if err != nil {
		return err
	}
	if len(values) != rows {
		return fmt.Errorf("decoded rows=%d header rows=%d: %w", len(values), rows, ErrInvalidDatabase)
	}
	return nil
}

func (s *Database) recoverColumnJobs(ctx context.Context) error {
	defer timeReclaim(ctx)()
	for {
		s.columns.mu.Lock()
		if s.columns.pins > 0 {
			s.columns.mu.Unlock()
			return nil
		}
		var job columnJob
		found := false
		e := s.db().view(ctx, func(tx *namespaceTxn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			it := tx.NewIterator(opts)
			defer it.Close()
			it.Seek([]byte("j/"))
			if it.ValidForPrefix([]byte("j/")) {
				found = true
				return it.Item().Value(func(b []byte) error { return decodeMsg(b, &job) })
			}
			return nil
		})
		// At admission no reader can still hold these retired inputs. New
		// readers capture the published manifest, so reclamation need not keep
		// the write/publication mutex locked across I/O or multiple pages.
		s.columns.mu.Unlock()
		if e != nil {
			return e
		}
		if !found {
			return nil
		}
		if job.Published {
			var current windowManifest
			e = s.db().view(ctx, func(tx *namespaceTxn) error {
				return getObject(tx, "w/"+job.Base, &current)
			})
			if e != nil {
				return e
			}
			if current.Gen != job.New {
				return fmt.Errorf("published compaction job does not match window %s: %w", job.Base, ErrInvalidDatabase)
			}
			if s.state.compactionHook != nil {
				s.state.compactionHook("validate-published")
			}
			if e = s.validateColumnGeneration(ctx, job.Base, job.New, current.Blocks); e != nil {
				if errors.Is(e, context.Canceled) || errors.Is(e, context.DeadlineExceeded) {
					return e
				}
				if job.ReclaimStarted {
					return fmt.Errorf("published generation %d is incomplete after old-data reclamation started; preserving compaction job: %w", job.New, e)
				}
				if !job.OldManifestCaptured {
					return fmt.Errorf("published generation %d is incomplete and the compaction job has no rollback snapshot; preserving compaction job: %w", job.New, e)
				}
				// The old generation is the rollback copy. Keep it authoritative and
				// only discard the damaged new generation after confirming the old
				// one is still complete.
				if job.OldManifest.Gen != job.Old {
					return fmt.Errorf("published generation %d is incomplete and the prior generation metadata is unavailable; preserving compaction job: %w", job.New, ErrInvalidDatabase)
				}
				if s.state.compactionHook != nil {
					s.state.compactionHook("validate-rollback")
				}
				if oldErr := s.validateColumnGeneration(ctx, job.Base, job.OldManifest.Gen, job.OldManifest.Blocks); oldErr != nil {
					if errors.Is(oldErr, context.Canceled) || errors.Is(oldErr, context.DeadlineExceeded) {
						return oldErr
					}
					return fmt.Errorf("published generation %d is incomplete (%v), and rollback generation %d is incomplete (%v): %w", job.New, e, job.OldManifest.Gen, oldErr, ErrInvalidDatabase)
				}
				if rollbackErr := s.db().update(ctx, func(tx *namespaceTxn) error {
					var latest windowManifest
					if err := getObject(tx, "w/"+job.Base, &latest); err != nil {
						return err
					}
					if latest.Gen != job.New {
						return fmt.Errorf("window generation changed during rollback")
					}
					latest.Gen = job.OldManifest.Gen
					latest.Through = job.OldManifest.Through
					latest.Blocks = job.OldManifest.Blocks
					latest.PackedRows = job.OldManifest.PackedRows
					// Publication may have cleared the old pending counters, while
					// concurrent writes may already have added new ones. Conservatively
					// add the snapshot back; overcounting only schedules compaction sooner.
					latest.PendingRows += job.OldManifest.PendingRows
					latest.PendingBytes += job.OldManifest.PendingBytes
					if since := job.OldManifest.PendingSince; since != 0 && (latest.PendingSince == 0 || since < latest.PendingSince) {
						latest.PendingSince = since
					}
					latest.Dirty = true
					job.Published = false
					if err := putObject(tx, "w/"+job.Base, latest); err != nil {
						return err
					}
					if err := tx.Set([]byte("q/"+job.Base), nil); err != nil {
						return err
					}
					return putObject(tx, "j/"+job.Base, job)
				}); rollbackErr != nil {
					return fmt.Errorf("rollback incomplete generation: %w", rollbackErr)
				}
				continue
			}
			if !job.ReclaimStarted {
				// Publish this phase before deleting any old blocks or deltas. After
				// this commit a failed new generation must fail closed: the old copy
				// may already be only partially present.
				if e = s.db().update(ctx, func(tx *namespaceTxn) error {
					var latest columnJob
					if err := getObject(tx, "j/"+job.Base, &latest); err != nil {
						return err
					}
					if !latest.Published || latest.New != job.New {
						return fmt.Errorf("compaction job changed before reclaim")
					}
					latest.ReclaimStarted = true
					if err := putObject(tx, "j/"+job.Base, latest); err != nil {
						return err
					}
					job = latest
					return nil
				}); e != nil {
					return e
				}
			}
		}
		gen := job.New
		if job.Published {
			gen = job.Old
		}
		if s.state.compactionHook != nil {
			s.state.compactionHook("reclaim")
		}
		if gen != 0 {
			if e = s.erasePrefix(ctx, blockPrefix(job.Base, gen), nil); e != nil {
				return e
			}
		}
		if job.Published {
			revisionOffset := len("d/"+job.Base+"/") + 17
			filter := func(key []byte) bool {
				if len(key) != revisionOffset+16 {
					return false
				}
				rev, ok := storedRevision(key[revisionOffset:])
				return ok && rev <= job.Through
			}
			for _, prefix := range []string{"d/" + job.Base + "/"} {
				if e = s.erasePrefix(ctx, prefix, filter); e != nil {
					return e
				}
			}
			prefix := "p/" + job.Base + "/"
			if e = s.erasePrefix(ctx, prefix, func(key []byte) bool {
				suffix := key[len(prefix):]
				if len(suffix) != 50 || suffix[16] != '/' || suffix[33] != '/' {
					return false
				}
				rev, ok := storedRevision(suffix[:16])
				return ok && rev <= job.Through
			}); e != nil {
				return e
			}
		}
		if e = s.db().update(ctx, func(tx *namespaceTxn) error { return tx.Delete([]byte("j/" + job.Base)) }); e != nil {
			return e
		}
	}
}
func (s *Database) pruneMarkers(ctx context.Context) error {
	return s.pruneExpiredSampleMarks(ctx)
}

func (s *Database) refreshCompactionStats(ctx context.Context, owner *Database) error {
	var pending, marks, jobs uint64
	err := s.db().view(ctx, func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := tx.NewIterator(opts)
		defer it.Close()
		for _, prefix := range []string{"w/", "x/", "j/"} {
			for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); it.Next() {
				if e := ctx.Err(); e != nil {
					return e
				}
				switch prefix {
				case "w/":
					var m windowManifest
					if e := it.Item().Value(func(b []byte) error { return decodeMsg(b, &m) }); e != nil {
						return e
					}
					if m.Dirty {
						pending++
					}
				case "x/":
					marks++
				case "j/":
					jobs++
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	publishMaintenance := owner.lockMaintenance()
	owner.maintenance.Compaction.PendingWindows += pending
	owner.maintenance.Compaction.DeleteMarkers += marks
	owner.maintenance.Compaction.RetiredGenerations += jobs
	publishMaintenance()
	return nil
}

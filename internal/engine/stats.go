package engine

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

var latencyBounds = [...]time.Duration{time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 500 * time.Millisecond, time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second, 60 * time.Second}

// LatencyStats contains cumulative buckets, including a final +Inf bucket.
// Bounds and Buckets are owned by the returned snapshot. Iteration latency includes consumer time.
type LatencyStats struct {
	Bounds  []time.Duration
	Buckets []uint64
	Count   uint64
	SumNS   uint64
}
type histogram struct {
	buckets    [12]atomic.Uint64
	count, sum atomic.Uint64
}

func (h *histogram) observe(d time.Duration) {
	h.count.Add(1)
	h.sum.Add(uint64(d))
	for i, bound := range latencyBounds {
		if d <= bound {
			h.buckets[i].Add(1)
			return
		}
	}
	h.buckets[len(latencyBounds)].Add(1)
}
func (h *histogram) snapshot() LatencyStats {
	r := LatencyStats{Bounds: append([]time.Duration(nil), latencyBounds[:]...), Buckets: make([]uint64, 12), Count: h.count.Load(), SumNS: h.sum.Load()}
	var cumulative uint64
	for i := range r.Buckets {
		cumulative += h.buckets[i].Load()
		r.Buckets[i] = cumulative
	}
	return r
}

type OperationStats struct {
	RequestsTotal            uint64       `json:"requests_total"`
	SuccessTotal             uint64       `json:"success_total"`
	ErrorsTotal              uint64       `json:"errors_total"`
	PrepareErrorsTotal       uint64       `json:"prepare_errors_total"`
	SubmittedRecordsTotal    uint64       `json:"submitted_records_total"`
	CommittedRecordsTotal    uint64       `json:"committed_records_total"`
	StreamsStartedTotal      uint64       `json:"streams_started_total"`
	CompletedTotal           uint64       `json:"completed_total"`
	StoppedTotal             uint64       `json:"stopped_total"`
	CanceledTotal            uint64       `json:"canceled_total"`
	ReturnedRowsTotal        uint64       `json:"returned_rows_total"`
	ReturnedSeriesTotal      uint64       `json:"returned_series_total"`
	DurationNSTotal          uint64       `json:"duration_ns_total"`
	PrepareDurationNSTotal   uint64       `json:"prepare_duration_ns_total"`
	IterationDurationNSTotal uint64       `json:"iteration_duration_ns_total"`
	Active                   int64        `json:"active"`
	Latency                  LatencyStats `json:"latency" metric:"-"`
	PrepareLatency           LatencyStats `json:"prepare_latency" metric:"-"`
}
type operationCounter struct {
	requests, success, errors, prepareErrors, submitted, committed, started, completed, stopped, canceled, rows, series, duration, prepareDuration, iterationDuration atomic.Uint64
	active                                                                                                                                                            atomic.Int64
	latency, prepareLatency                                                                                                                                           histogram
}

func (c *operationCounter) snapshot() OperationStats {
	return OperationStats{RequestsTotal: c.requests.Load(),
		SuccessTotal:             c.success.Load(),
		ErrorsTotal:              c.errors.Load(),
		PrepareErrorsTotal:       c.prepareErrors.Load(),
		SubmittedRecordsTotal:    c.submitted.Load(),
		CommittedRecordsTotal:    c.committed.Load(),
		StreamsStartedTotal:      c.started.Load(),
		CompletedTotal:           c.completed.Load(),
		StoppedTotal:             c.stopped.Load(),
		CanceledTotal:            c.canceled.Load(),
		ReturnedRowsTotal:        c.rows.Load(),
		ReturnedSeriesTotal:      c.series.Load(),
		DurationNSTotal:          c.duration.Load(),
		PrepareDurationNSTotal:   c.prepareDuration.Load(),
		IterationDurationNSTotal: c.iterationDuration.Load(),
		Active:                   c.active.Load(),
		Latency:                  c.latency.snapshot(),
		PrepareLatency:           c.prepareLatency.snapshot()}
}

var operationNames = [...]string{"write", "write_batch", "query", "count", "get", "get_at"}

type operationMetrics struct{ counters [6]operationCounter }

func (m *operationMetrics) snapshot() map[string]OperationStats {
	r := make(map[string]OperationStats, 6)
	if m != nil {
		for i, n := range operationNames {
			r[n] = m.counters[i].snapshot()
		}
	}
	return r
}
func (d *Database) operation(op int) []*operationCounter {
	if d.name == internalDatabaseName || d.metrics == nil || d.owner.monitoring == nil {
		return nil
	}
	return []*operationCounter{&d.metrics.counters[op], &d.owner.monitoring.operations.counters[op]}
}
func (d *Database) observedWrite(ctx context.Context, op string, records []Record) (err error) {
	if d.name == internalDatabaseName {
		return ErrSystemDatabase
	}
	idx := 0
	if op == "write_batch" {
		idx = 1
	}
	counters := d.operation(idx)
	start := time.Now()
	for _, c := range counters {
		c.requests.Add(1)
		c.submitted.Add(uint64(len(records)))
		c.active.Add(1)
	}
	defer func() {
		elapsed := time.Since(start)
		for _, c := range counters {
			c.active.Add(-1)
			c.duration.Add(uint64(elapsed))
			c.latency.observe(elapsed)
			if err != nil {
				c.errors.Add(1)
			} else {
				c.success.Add(1)
				c.committed.Add(uint64(len(records)))
			}
		}
	}()
	return d.writeRecords(ctx, records)
}
func finishRead(counters []*operationCounter, start time.Time, err error, rows uint64) {
	elapsed := time.Since(start)
	for _, c := range counters {
		c.active.Add(-1)
		c.duration.Add(uint64(elapsed))
		c.latency.observe(elapsed)
		c.rows.Add(rows)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				c.canceled.Add(1)
			} else {
				c.errors.Add(1)
			}
		} else {
			c.success.Add(1)
			c.completed.Add(1)
		}
	}
}

// Query counts preparation independently of lazy iteration. An unconsumed result is never active.
func (d *Database) Query(ctx context.Context, q *Query) (*Result, error) {
	counters := d.operation(2)
	start := time.Now()
	for _, c := range counters {
		c.requests.Add(1)
	}
	r, err := d.query(ctx, q, counters)
	elapsed := time.Since(start)
	for _, c := range counters {
		c.prepareDuration.Add(uint64(elapsed))
		c.prepareLatency.observe(elapsed)
		if err != nil {
			c.prepareErrors.Add(1)
			c.errors.Add(1)
		}
	}
	return r, err
}

// queryObservation is local to one native iteration: no per-row wrappers or atomics.
type queryObservation struct {
	counters     []*operationCounter
	begin        time.Time
	rows, series uint64
	failure      error
	stopped      bool
}

func (o *queryObservation) start(counters []*operationCounter) {
	o.counters = counters
	o.begin = time.Now()
	for _, c := range counters {
		c.started.Add(1)
		c.active.Add(1)
	}
}
func (o *queryObservation) finish(ctx context.Context) {
	elapsed := time.Since(o.begin)
	for _, c := range o.counters {
		c.active.Add(-1)
		c.rows.Add(o.rows)
		c.series.Add(o.series)
		c.iterationDuration.Add(uint64(elapsed))
		c.latency.observe(elapsed)
		switch {
		case o.failure != nil:
			if errors.Is(o.failure, context.Canceled) || errors.Is(o.failure, context.DeadlineExceeded) {
				c.canceled.Add(1)
			} else {
				c.errors.Add(1)
			}
		case ctx.Err() != nil:
			c.canceled.Add(1)
		case o.stopped:
			c.stopped.Add(1)
		default:
			c.completed.Add(1)
			c.success.Add(1)
		}
	}
}

type DatabaseStorageStats struct {
	EstimatedStorageBytes uint64    `json:"estimated_storage_bytes"`
	MatchedSSTs           uint64    `json:"matched_ssts"`
	ObservedAt            time.Time `json:"observed_at"`
	Valid                 bool      `json:"valid"`
}
type DatabaseStats struct {
	ID                 uint64
	Name, State, RunID string
	System, Closed     bool
	SnapshotAt         time.Time
	Operations         map[string]OperationStats
	Storage            DatabaseStorageStats
	Maintenance        MaintenanceStats
}
type CacheStats struct{ HitsTotal, MissesTotal, DecodedColumnsTotal, UsedBytes, CapacityBytes uint64 }
type CapacityStats struct {
	LSMBytes, ValueLogBytes                         int64
	UnattributedEstimatedBytes, TableEstimatedBytes uint64
	ObservedAt                                      time.Time
	Valid                                           bool
}
type BackupStats struct {
	StartedTotal, CompletedTotal, FailedTotal, CanceledTotal, DurationNSTotal, BytesWrittenTotal uint64
	Running                                                                                      bool
	LastSuccess                                                                                  time.Time
	Latency                                                                                      LatencyStats `json:"latency" metric:"-"`
}
type MonitorStats struct {
	AttemptsTotal, SuccessTotal, ErrorsTotal, SkippedTicksTotal, RecordsWrittenTotal, SampleDurationNSTotal uint64
	LastSuccess                                                                                             time.Time
	LastError                                                                                               string
}
type StoreStats struct {
	RunID                        string
	OpenedAt, SnapshotAt         time.Time
	Uptime                       time.Duration
	Closed                       bool
	Databases, DeletingDatabases int
	Operations                   map[string]OperationStats
	Capacity                     CapacityStats
	Cache                        CacheStats
	Maintenance                  MaintenanceStats
	Backup                       BackupStats
	Monitor                      MonitorStats
}

func (d *Database) Stats() DatabaseStats {
	r := DatabaseStats{ID: d.id, Name: d.name, SnapshotAt: time.Now().UTC(), Closed: d.owner.closedFlag.Load(), Operations: d.metrics.snapshot()}
	d.owner.mu.Lock()
	r.State = d.record.State
	r.System = d.record.System
	d.owner.mu.Unlock()
	if m := d.owner.monitoring; m != nil {
		m.mu.Lock()
		r.RunID = m.runID
		r.Storage = m.storage[d.id]
		m.mu.Unlock()
	}
	r.Maintenance = d.MaintenanceStats()
	r.Maintenance.Compaction.CacheHits = 0
	r.Maintenance.Compaction.CacheMisses = 0
	r.Maintenance.Compaction.CacheBytes = 0
	r.Maintenance.Compaction.DecodedColumns = 0
	return r
}
func (s *Store) Stats() StoreStats {
	s = s.replicationCurrent()
	r := StoreStats{SnapshotAt: time.Now().UTC(), Closed: s.closedFlag.Load()}
	m := s.monitoring
	if m == nil {
		return r
	}
	m.mu.Lock()
	r.RunID = m.runID
	r.OpenedAt = m.opened
	r.Capacity = m.capacity
	r.Backup = m.backup
	r.Backup.Latency = m.backupLatency.snapshot()
	r.Monitor = m.stats
	m.mu.Unlock()
	r.Uptime = r.SnapshotAt.Sub(r.OpenedAt)
	r.Operations = m.operations.snapshot()
	s.mu.Lock()
	r.Backup.Running = s.backup != nil
	for _, d := range s.databases {
		if !d.record.System {
			r.Databases++
			if d.record.State == "deleted" {
				r.DeletingDatabases++
			}
		}
	}
	s.mu.Unlock()
	s.cache.mu.Lock()
	r.Cache = CacheStats{s.cache.hits, s.cache.misses, s.cache.decoded, uint64(s.cache.used), uint64(s.cache.limit)}
	s.cache.mu.Unlock()
	r.Maintenance = s.MaintenanceStats()
	return r
}

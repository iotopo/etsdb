package engine

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestMonitoringConfigAndSystemProtection(t *testing.T) {
	s := lifecycleStore(t)
	ctx := t.Context()
	cfg := s.MonitoringConfig()
	if cfg != DefaultMonitoringConfig() {
		t.Fatal(cfg)
	}
	d, err := s.Database(ctx, internalDatabaseName)
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{d.Write(t.Context(), "x", nil, time.Now(), nil), d.WriteBatch(t.Context(), nil), d.Delete(ctx, DeleteOptions{Table: "x"}), d.DropTable(ctx, "x"), d.SetRetention(ctx, time.Hour), d.Compact(ctx), s.DropDatabase(ctx, internalDatabaseName)} {
		if !errors.Is(err, ErrSystemDatabase) {
			t.Fatal(err)
		}
	}
	if _, err = s.CreateDatabase(ctx, internalDatabaseName, DatabaseOptions{}); !errors.Is(err, ErrSystemDatabase) {
		t.Fatal(err)
	}
	if _, err = s.CreateDatabaseIfNotExist(ctx, internalDatabaseName, DatabaseOptions{}); !errors.Is(err, ErrSystemDatabase) {
		t.Fatal(err)
	}
	invalid := cfg
	invalid.Interval = 0
	if err = s.SetMonitoringConfig(ctx, invalid); err == nil || s.MonitoringConfig() != cfg {
		t.Fatal(err)
	}
	invalid = cfg
	invalid.Retention = time.Second
	if err = s.SetMonitoringConfig(ctx, invalid); err == nil {
		t.Fatal("accepted retention shorter than interval")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	next := cfg
	next.Interval = 2 * time.Second
	next.Retention = time.Hour
	if err = s.SetMonitoringConfig(canceled, next); !errors.Is(err, context.Canceled) || s.MonitoringConfig() != cfg {
		t.Fatal(err)
	}
	next.Enabled = false
	if err = s.SetMonitoringConfig(ctx, next); err != nil {
		t.Fatal(err)
	}
	run := s.Stats().RunID
	root := s.root
	if err = s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if !s.Stats().Closed {
		t.Fatal("missing closed state")
	}
	if err = s.SetMonitoringConfig(ctx, cfg); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	s2, err := openStore(root, Options{Monitoring: &cfg}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close(context.Background())
	if s2.MonitoringConfig() != next || s2.Stats().RunID == run {
		t.Fatal(s2.MonitoringConfig())
	}
	sys, _ := s2.Database(ctx, internalDatabaseName)
	if sys.Retention() != next.Retention {
		t.Fatal(sys.Retention())
	}
}
func TestMonitoringWritesAndCountersSurviveDrop(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "business")
	at := time.Now()
	if err := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if err := d.WriteBatch(t.Context(), []Record{{Table: "t", Timestamp: at, Fields: map[string]any{"v": 2}}, {Table: "t", Timestamp: at, Fields: map[string]any{"v": 3}}}); err != nil {
		t.Fatal(err)
	}
	if err := d.Write(t.Context(), "t", nil, at, map[string]any{"v": "conflict"}); err == nil {
		t.Fatal("missing schema failure")
	}
	v := d.Stats().Operations
	if v["write"].RequestsTotal != 2 || v["write"].SuccessTotal != 1 || v["write"].ErrorsTotal != 1 || v["write_batch"].CommittedRecordsTotal != 2 {
		t.Fatal(v)
	}
	if v["write"].Active != 0 || v["write"].Latency.Count != 2 || v["write"].Latency.Buckets[11] != 2 {
		t.Fatal(v)
	}
	before := s.Stats().Operations
	if err := s.DropDatabase(t.Context(), d.name); err != nil {
		t.Fatal(err)
	}
	if err := s.cleanupDatabase(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, s.Stats().Operations) {
		t.Fatal("store counters changed after removal")
	}
	replacement := mustDatabase(t, s, "business")
	if replacement.id == d.id || replacement.Stats().Operations["write"].RequestsTotal != 0 {
		t.Fatal(replacement.Stats())
	}
}
func TestMonitoringQueryLifecycle(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "queries")
	at := time.Now()
	for i := 0; i < 4; i++ {
		if err := d.Write(t.Context(), "t", nil, at.Add(time.Duration(i)), map[string]any{"v": i}); err != nil {
			t.Fatal(err)
		}
	}
	stats := func() OperationStats { return d.Stats().Operations["query"] }
	unused, err := d.Query(t.Context(), &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	_ = unused
	if v := stats(); v.Active != 0 || v.StreamsStartedTotal != 0 || v.RequestsTotal != 1 {
		t.Fatal(v)
	}
	r, err := d.Query(t.Context(), &Query{Table: "t", Offset: 1, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	for group, err := range r.Series {
		if err != nil {
			t.Fatal(err)
		}
		if stats().Active != 1 {
			t.Fatal(stats())
		}
		for _, err := range group.Rows {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if v := stats(); v.Active != 0 || v.CompletedTotal != 1 || v.ReturnedRowsTotal != 2 || v.ReturnedSeriesTotal != 1 {
		t.Fatal(v)
	}
	// Duplicate consumption reports an error without creating a second operation.
	for _, err := range r.Series {
		if err == nil {
			t.Fatal("reused stream accepted")
		}
	}
	r, _ = d.Query(t.Context(), &Query{Table: "t"})
	for g, e := range r.Series {
		if e != nil {
			t.Fatal(e)
		}
		for range g.Rows {
			break
		}
	}
	if v := stats(); v.StoppedTotal != 1 {
		t.Fatal(v)
	}
	r, _ = d.Query(t.Context(), &Query{Table: "t"})
	for range r.Series {
		break
	}
	if v := stats(); v.StoppedTotal != 2 {
		t.Fatal(v)
	}
	ctx, cancel := context.WithCancel(t.Context())
	r, _ = d.Query(ctx, &Query{Table: "t"})
	cancel()
	for range r.Series {
	}
	if v := stats(); v.CanceledTotal != 1 || v.Active != 0 {
		t.Fatal(v)
	}
	if _, err = d.Query(t.Context(), nil); err == nil {
		t.Fatal("nil query accepted")
	}
	if v := stats(); v.PrepareErrorsTotal != 1 {
		t.Fatal(v)
	}
	before := stats().RequestsTotal
	if n, err := d.Count(t.Context(), &Query{Table: "t"}); err != nil || n != 4 {
		t.Fatal(n, err)
	}
	if _, err := d.Get(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := d.GetAt(t.Context(), "t", at); err != nil {
		t.Fatal(err)
	}
	if stats().RequestsTotal != before {
		t.Fatal("delegation double counted")
	}
	for _, op := range []string{"count", "get", "get_at"} {
		v := d.Stats().Operations[op]
		if v.RequestsTotal != 1 || v.CompletedTotal != 1 || v.Active != 0 {
			t.Fatal(op, v)
		}
	}
}
func TestMonitoringStorageClassification(t *testing.T) {
	key := func(id uint64) []byte { return append(namespacePrefix(id), 1) }
	tables := []badger.TableInfo{{Left: key(1), Right: key(1), OnDiskSize: 100}, {Left: key(1), Right: key(2), OnDiskSize: 200}, {Left: key(2), Right: key(2), OnDiskSize: 300}, {Left: []byte{1}, Right: key(1), OnDiskSize: 400}, {Left: key(99), Right: key(99), OnDiskSize: 500}}
	now := time.Now()
	v, u, total := classifyStorage(tables, map[uint64]bool{1: true, 2: true, 3: true}, now)
	if v[1].EstimatedStorageBytes != 100 || v[2].EstimatedStorageBytes != 300 || !v[3].Valid || v[3].EstimatedStorageBytes != 0 || u != 1100 || total != 1500 {
		t.Fatal(v, u, total)
	}
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "estimate")
	if d.Stats().Storage.Valid {
		t.Fatal("premature observation")
	}
	s.observeResources(t.Context())
	if !d.Stats().Storage.Valid {
		t.Fatal("missing observation")
	}
	var sum uint64
	for _, x := range s.monitoring.storage {
		sum += x.EstimatedStorageBytes
	}
	c := s.Stats().Capacity
	if sum+c.UnattributedEstimatedBytes != c.TableEstimatedBytes {
		t.Fatal(c)
	}
}
func TestMonitoringHistoryAndNoRecursion(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "history")
	if err := d.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	s.observeResources(t.Context())
	before := s.Stats().Operations
	if err := s.sampleMetrics(t.Context()); err != nil {
		t.Fatal(err)
	}
	sys, _ := s.Database(t.Context(), internalDatabaseName)
	for _, table := range []string{"store", "database", "write", "query", "compaction", "cache", "maintenance", "backup", "monitor", "latency"} {
		n, err := sys.Count(t.Context(), &Query{Table: table})
		if err != nil || n == 0 {
			t.Fatal(table, n, err)
		}
	}
	r, err := sys.Query(t.Context(), &Query{Table: "write", Tags: map[string]string{"database": "history", "operation": "write"}})
	if err != nil {
		t.Fatal(err)
	}
	collected, err := r.Collect()
	if err != nil || len(collected.Series) != 1 {
		t.Fatal(collected, err)
	}
	if !reflect.DeepEqual(before, s.Stats().Operations) {
		t.Fatal("internal operations recursively counted")
	}
	if v := s.Stats(); v.Monitor.SuccessTotal != 1 || v.Monitor.RecordsWrittenTotal == 0 {
		t.Fatal(v)
	}
	if n, err := sys.Count(t.Context(), &Query{Table: "runtime"}); err != nil || n != 0 {
		t.Fatal("unexpected runtime history", n, err)
	}
	// Histograms are independent copies, including nested slices.
	snap := d.Stats()
	snap.Operations["write"].Latency.Buckets[0] = math.MaxUint64
	if d.Stats().Operations["write"].Latency.Buckets[0] == math.MaxUint64 {
		t.Fatal("aliased snapshot")
	}
}
func TestMonitoringPartialRoundAndTimestampFence(t *testing.T) {
	s := lifecycleStore(t)
	mustDatabase(t, s, "partial")
	ctx, cancel := context.WithCancel(t.Context())
	original := s.engine.commit
	commits := 0
	s.engine.commit = func(tx *badger.Txn, version uint64) error {
		err := original(tx, version)
		commits++
		if commits == 2 {
			cancel()
		}
		return err
	}
	err := s.sampleMetrics(ctx)
	s.engine.commit = original
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	sys, _ := s.Database(t.Context(), internalDatabaseName)
	n, err := sys.Count(t.Context(), &Query{Table: "store"})
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	n, err = sys.Count(t.Context(), &Query{Table: "monitor"})
	if err != nil || n != 0 {
		t.Fatal(n, err)
	}
	// Reserve a future timestamp as if the clock moved backwards.
	future := time.Now().Add(time.Hour).UnixNano()
	s.monitoring.lastTimestamp = future
	if err = s.sampleMetrics(t.Context()); err != nil {
		t.Fatal(err)
	}
	root := s.root
	reserved := s.monitoring.lastTimestamp
	if err = s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(root, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	if reopened.monitoring.lastTimestamp != reserved {
		t.Fatal(reopened.monitoring.lastTimestamp, reserved)
	}
	if err = reopened.sampleMetrics(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reopened.monitoring.lastTimestamp <= reserved {
		t.Fatal("overwrote historical timestamp")
	}
}
func TestMonitoringRetentionAndDisabledHistory(t *testing.T) {
	s := lifecycleStore(t)
	sys, _ := LookupDatabase(t.Context(), s, internalDatabaseName)
	old := time.Now().Add(-2 * time.Hour)
	if err := sys.writeRecords(t.Context(), []Record{{Table: "test", Timestamp: old, Fields: map[string]any{"v": 1}}}); err != nil {
		t.Fatal(err)
	}
	cfg := s.MonitoringConfig()
	cfg.Enabled = false
	cfg.Retention = time.Hour
	if err := s.SetMonitoringConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	n, err := sys.Count(t.Context(), &Query{Table: "test"})
	if err != nil || n != 0 {
		t.Fatal(n, err)
	}
	cfg.Retention = 24 * time.Hour
	if err = s.SetMonitoringConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	n, err = sys.Count(t.Context(), &Query{Table: "test"})
	if err != nil || n != 0 {
		t.Fatal("expired data resurrected", n, err)
	}
	if err = sys.cleanupExpired(t.Context()); err != nil {
		t.Fatal(err)
	}
}
func TestMonitoringBackgroundConfigAndConcurrency(t *testing.T) {
	cfg := DefaultMonitoringConfig()
	cfg.Enabled = false
	cfg.Interval = time.Second
	s, err := Create(t.TempDir(), Options{Monitoring: &cfg})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	d := mustDatabase(t, s, "concurrent")
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for n := 0; n < 3; n++ {
		wg.Go(func() {
			for i := 0; i < 20; i++ {
				switch n {
				case 0:
					if err := d.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": i}); err != nil {
						errs <- err
						return
					}
				case 1:
					if err := s.SetMonitoringConfig(t.Context(), cfg); err != nil {
						errs <- err
						return
					}
				case 2:
					_ = s.Stats()
					_ = d.Stats()
					s.observeResources(t.Context())
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	cfg.Enabled = true
	if err = s.SetMonitoringConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for s.Stats().Monitor.SuccessTotal == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if v := s.Stats().Monitor; v.SuccessTotal != 1 || v.ErrorsTotal != 0 {
		t.Fatal(v)
	}
	cfg.Enabled = false
	if err = s.SetMonitoringConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	count := s.Stats().Monitor.SuccessTotal
	time.Sleep(1100 * time.Millisecond)
	if s.Stats().Monitor.SuccessTotal != count {
		t.Fatal("disabled sampling continued")
	}
}
func TestMonitoringLegacyUpgradeAndConflict(t *testing.T) {
	for _, conflict := range []bool{false, true} {
		t.Run(map[bool]string{false: "upgrade", true: "conflict"}[conflict], func(t *testing.T) {
			root := t.TempDir()
			s, err := openStoreContextMonitoring(t.Context(), root, Options{}, modeCreate, false, false)
			if err != nil {
				t.Fatal(err)
			}
			if conflict {
				if _, err = s.createDatabase(t.Context(), internalDatabaseName, DatabaseOptions{}, false); err != nil {
					t.Fatal(err)
				}
			} else {
				mustDatabase(t, s, "legacy")
			}
			// A legacy native backup restores before the first normal open initializes monitoring.
			backup := filepath.Join(t.TempDir(), "backup")
			if _, err = s.BackupStore(t.Context(), backup); err != nil {
				t.Fatal(err)
			}
			if !conflict {
				target := filepath.Join(t.TempDir(), "restored")
				if _, err = Restore(t.Context(), backup, target); err != nil {
					t.Fatal(err)
				}
			}
			if err = s.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			r, err := Open(root, Options{})
			if conflict {
				if !errors.Is(err, ErrSystemDatabaseConflict) {
					if r != nil {
						r.Close(context.Background())
					}
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			if _, err = r.Database(t.Context(), "legacy"); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestMonitoringFlattenOverflowAndHistogram(t *testing.T) {
	v := flattenMetric(struct {
		Counter   uint64
		LastError string
	}{math.MaxUint64, "secret"})
	if v["counter"] != int64(math.MaxInt64) || v["overflow"] != true || v["last_error"] != nil {
		t.Fatal(v)
	}
	var h histogram
	h.observe(time.Millisecond)
	h.observe(2 * time.Minute)
	snap := h.snapshot()
	if snap.Buckets[0] != 1 || snap.Buckets[11] != 2 || snap.Count != 2 {
		t.Fatal(snap)
	}
}
func TestMonitoringBackupRestoresConfigurationAndHistory(t *testing.T) {
	s := lifecycleStore(t)
	cfg := s.MonitoringConfig()
	cfg.Interval = 3 * time.Second
	cfg.Retention = 48 * time.Hour
	cfg.Enabled = false
	if err := s.SetMonitoringConfig(t.Context(), cfg); err != nil {
		t.Fatal(err)
	}
	if err := s.sampleMetrics(t.Context()); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "backup")
	if _, err := s.BackupStore(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "restored")
	if _, err := Restore(t.Context(), dir, target); err != nil {
		t.Fatal(err)
	}
	r, err := openStore(target, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close(context.Background())
	if r.MonitoringConfig() != cfg || r.Stats().RunID == s.Stats().RunID {
		t.Fatal(r.MonitoringConfig())
	}
	sys, _ := r.Database(t.Context(), internalDatabaseName)
	if n, err := sys.Count(t.Context(), &Query{Table: "monitor"}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if v := s.Stats().Backup; v.CompletedTotal != 1 || v.BytesWrittenTotal == 0 || v.Running {
		t.Fatal(v)
	}
}
func TestMonitoringConfigCommitFailureLeavesOldState(t *testing.T) {
	s := lifecycleStore(t)
	before := s.MonitoringConfig()
	next := before
	next.Interval = time.Second
	boom := errors.New("injected commit failure")
	s.engine.commit = func(*badger.Txn, uint64) error { return boom }
	if err := s.SetMonitoringConfig(t.Context(), next); !errors.Is(err, boom) {
		t.Fatal(err)
	}
	if s.MonitoringConfig() != before {
		t.Fatal("published uncommitted configuration")
	}
	sys := s.databases[internalDatabaseName]
	if sys.Retention() != before.Retention {
		t.Fatal(sys.Retention())
	}
}

func TestMonitoringStreamingFailureAndEmptyResult(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "failure")
	at := time.Now()
	if err := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	r, err := d.Query(t.Context(), &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.DropDatabase(t.Context(), d.name); err != nil {
		t.Fatal(err)
	}
	for group, e := range r.Series {
		if e != nil {
			break
		}
		for _, e := range group.Rows {
			if e != nil {
				break
			}
		}
	}
	if v := d.Stats().Operations["query"]; v.Active != 0 || v.ErrorsTotal != 1 || v.CompletedTotal != 0 {
		t.Fatal(v)
	}
	empty := mustDatabase(t, s, "empty")
	r, err = empty.Query(t.Context(), &Query{Table: "missing"})
	if err != nil {
		t.Fatal(err)
	}
	for _, err := range r.Series {
		if err != nil {
			t.Fatal(err)
		}
	}
	if v := empty.Stats().Operations["query"]; v.CompletedTotal != 1 || v.ReturnedRowsTotal != 0 || v.Active != 0 {
		t.Fatal(v)
	}
}
func TestMonitoringCanceledSampleAndCloseRetry(t *testing.T) {
	cfg := DefaultMonitoringConfig()
	cfg.Interval = time.Second
	s, err := Create(t.TempDir(), Options{Monitoring: &cfg})
	if err != nil {
		t.Fatal(err)
	}
	s.engine.writer <- struct{}{}
	deadline := time.Now().Add(3 * time.Second)
	for s.Stats().Monitor.AttemptsTotal == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	err = s.Close(ctx)
	cancel()
	<-s.engine.writer
	// A canceled cooperative write may stop before the deadline; otherwise retry.
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err = s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s.monitoring.done:
	default:
		t.Fatal("sampler not stopped")
	}
}

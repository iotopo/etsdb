package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
)

var acronymBoundary = regexp.MustCompile(`([A-Z]+)([A-Z][a-z])`)
var wordBoundary = regexp.MustCompile(`([a-z0-9])([A-Z])`)

func metricName(s string) string {
	switch s {
	case "TotalDuration":
		return "duration_ns_total"
	case "LastDuration":
		return "last_duration_ns"
	case "Freeze", "ScanAndBuffer", "Encode", "Stage", "Publish", "Reclaim":
		return strings.ToLower(wordBoundary.ReplaceAllString(s, "${1}_${2}")) + "_ns_total"
	}
	name := strings.ToLower(wordBoundary.ReplaceAllString(acronymBoundary.ReplaceAllString(s, "${1}_${2}"), "${1}_${2}"))
	switch s {
	case "Runs", "Errors", "DeletedKeys", "Completed", "DeletedWindows", "Rewrites", "NoRewrite", "BudgetExhaustions", "Rows", "Windows", "InputBytes", "OutputBytes", "DeferredWindows", "PressureWindows", "MaxDelayWindows", "SkippedBlockRows", "MaterializedBlockColumns", "StagedTransactions", "ReclaimTransactions", "ReclaimedKeys", "ReclaimScannedKeys", "ReclaimScannedBytes":
		name += "_total"
	}
	return name
}

// flattenMetric never emits error strings, slices, or unchecked uint64 conversions.
func flattenMetric(value any) map[string]any {
	fields := map[string]any{}
	overflow := false
	var visit func(reflect.Value, string)
	visit = func(v reflect.Value, prefix string) {
		t := v.Type()
		for i := 0; i < v.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() || f.Tag.Get("metric") == "-" {
				continue
			}
			name := f.Tag.Get("json")
			if name == "-" {
				continue
			}
			if name == "" {
				name = metricName(f.Name)
			}
			if f.Name == "Pending" && v.Field(i).Kind() == reflect.Bool {
				name = "pending_work"
			}
			name = prefix + name
			x := v.Field(i)
			if f.Name == "LastError" {
				continue
			}
			if x.Type() == reflect.TypeOf(time.Time{}) {
				tm := x.Interface().(time.Time)
				if !tm.IsZero() {
					fields[name] = tm
				}
				continue
			}
			if x.Type() == reflect.TypeOf(time.Duration(0)) {
				if !strings.HasSuffix(name, "_ns") && !strings.HasSuffix(name, "_ns_total") {
					name += "_ns"
				}
				fields[name] = x.Int()
				continue
			}
			switch x.Kind() {
			case reflect.Struct:
				visit(x, name+"_")
			case reflect.Bool:
				fields[name] = x.Bool()
			case reflect.String:
				fields[name] = x.String()
			case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
				fields[name] = x.Int()
			case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
				n := x.Uint()
				if n > math.MaxInt64 {
					fields[name] = int64(math.MaxInt64)
					overflow = true
				} else {
					fields[name] = int64(n)
				}
			}
		}
	}
	visit(reflect.ValueOf(value), "")
	fields["overflow"] = overflow
	return fields
}
func latencyFields(h LatencyStats) map[string]any {
	fields := map[string]any{"count_total": h.Count, "sum_ns_total": h.SumNS}
	for i, n := range h.Buckets {
		name := "bucket_inf_total"
		if i < len(h.Bounds) {
			name = fmt.Sprintf("bucket_%d_ns_total", h.Bounds[i])
		}
		fields[name] = n
	}
	return fields
}
func normalizeMetricFields(fields map[string]any) {
	overflow, _ := fields["overflow"].(bool)
	for k, v := range fields {
		if n, ok := v.(uint64); ok {
			if n > math.MaxInt64 {
				fields[k] = int64(math.MaxInt64)
				overflow = true
			} else {
				fields[k] = int64(n)
			}
		}
	}
	fields["overflow"] = overflow
}
func (s *Store) sampleMetrics(ctx context.Context) (failure error) {
	started := time.Now()
	m := s.monitoring
	defer func() {
		elapsed := time.Since(started)
		logFailure := false
		m.mu.Lock()
		m.stats.SampleDurationNSTotal += uint64(elapsed)
		if failure != nil {
			m.stats.ErrorsTotal++
			m.stats.LastError = failure.Error()
			if time.Since(m.lastLog) >= time.Minute && s.ctx.Err() == nil {
				m.lastLog = time.Now()
				logFailure = true
			}
		}
		m.mu.Unlock()
		if logFailure {
			s.logger.Warningf("ETSDB monitoring sample failed: %v", failure)
		}
	}()
	m.mu.Lock()
	m.stats.AttemptsTotal++
	m.sequence++
	seq := m.sequence
	if m.lastTimestamp == math.MaxInt64 {
		m.mu.Unlock()
		return fmt.Errorf("monitoring timestamp exhausted")
	}
	stamp := max(time.Now().UTC().UnixNano(), m.lastTimestamp+1)
	m.lastTimestamp = stamp
	run := m.runID
	m.mu.Unlock()
	// Persist a high-water mark before data so even a partial round cannot be overwritten after restart.
	if err := s.engine.update(ctx, func(tx *badger.Txn) error {
		return tx.Set(monitoringTimeKey, binary.BigEndian.AppendUint64(nil, uint64(stamp)))
	}); err != nil {
		return err
	}
	now := time.Unix(0, stamp).UTC()
	s.mu.Lock()
	internal := s.databases[internalDatabaseName]
	ds := make([]*Database, 0, len(s.databases))
	for _, d := range s.databases {
		if d.record.State == "active" {
			ds = append(ds, d)
		}
	}
	s.mu.Unlock()
	var pending []Record
	var records, groups uint64
	flush := func() error {
		for len(pending) > 0 {
			n := min(len(pending), 16)
			if err := internal.writeRecords(ctx, pending[:n]); err != nil {
				return err
			}
			records += uint64(n)
			groups++
			m.mu.Lock()
			m.stats.RecordsWrittenTotal += uint64(n)
			m.mu.Unlock()
			pending = pending[n:]
		}
		return nil
	}
	add := func(table string, tags map[string]string, fields map[string]any) {
		normalizeMetricFields(fields)
		fields["run_id"] = run
		fields["schema_version"] = int64(1)
		if seq > math.MaxInt64 {
			fields["sample_seq"] = int64(math.MaxInt64)
			fields["overflow"] = true
		} else {
			fields["sample_seq"] = int64(seq)
		}
		pending = append(pending, Record{Table: table, Tags: tags, Timestamp: now, Fields: fields})
	}
	addOps := func(ops map[string]OperationStats, tags map[string]string) {
		for _, op := range operationNames {
			v, ok := ops[op]
			if !ok {
				continue
			}
			t := make(map[string]string, len(tags)+1)
			for k, x := range tags {
				t[k] = x
			}
			t["operation"] = op
			table := "query"
			if op == "write" || op == "write_batch" {
				table = "write"
			}
			add(table, t, flattenMetric(v))
			add("latency", t, latencyFields(v.Latency))
			if op == "query" {
				prep := make(map[string]string, len(t))
				for k, x := range t {
					prep[k] = x
				}
				prep["operation"] = "query_prepare"
				add("latency", prep, latencyFields(v.PrepareLatency))
			}
		}
	}
	addTask := func(task string, tags map[string]string, value any) {
		t := make(map[string]string, len(tags)+1)
		for k, x := range tags {
			t[k] = x
		}
		t["task"] = task
		add("maintenance", t, flattenMetric(value))
	}
	st := s.Stats()
	storeFields := flattenMetric(st.Capacity)
	storeFields["uptime_ns"] = int64(st.Uptime)
	storeFields["databases"] = int64(st.Databases)
	storeFields["deleting_databases"] = int64(st.DeletingDatabases)
	add("store", nil, storeFields)
	add("cache", nil, flattenMetric(st.Cache))
	backup := flattenMetric(st.Backup)
	add("backup", nil, backup)
	add("latency", map[string]string{"scope": "store", "operation": "backup"}, latencyFields(st.Backup.Latency))
	storeTags := map[string]string{"scope": "store"}
	addOps(st.Operations, storeTags)
	addTask("value_log_gc", storeTags, st.Maintenance.ValueLogGC)
	addTask("database_cleanup", storeTags, st.Maintenance.DatabaseCleanup)
	if err := flush(); err != nil {
		return err
	}
	for _, d := range ds {
		if err := ctx.Err(); err != nil {
			return err
		}
		v := d.Stats()
		tags := map[string]string{"database_id": strconv.FormatUint(d.id, 10), "database": d.name, "scope": "database"}
		add("database", tags, flattenMetric(v.Storage))
		if !v.System {
			addOps(v.Operations, tags)
			compaction := flattenMetric(v.Maintenance.Compaction)
			for _, key := range []string{"cache_hits", "cache_misses", "cache_bytes", "decoded_columns"} {
				delete(compaction, key)
			}
			add("compaction", tags, compaction)
			addTask("retention", tags, v.Maintenance.Retention)
			addTask("table_cleanup", tags, v.Maintenance.TableCleanup)
		}
		if err := flush(); err != nil {
			return err
		}
	}
	status := flattenMetric(s.Stats().Monitor)
	cfg := s.MonitoringConfig()
	status["enabled"] = cfg.Enabled
	status["interval_ns"] = int64(cfg.Interval)
	status["retention_ns"] = int64(cfg.Retention)
	status["groups"] = groups
	status["records"] = records
	add("monitor", nil, status)
	if err := flush(); err != nil {
		return err
	}
	m.mu.Lock()
	m.stats.SuccessTotal++
	m.stats.LastSuccess = time.Now().UTC()
	m.stats.LastError = ""
	m.mu.Unlock()
	return nil
}

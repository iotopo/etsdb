# ETSDB monitoring

English | [简体中文](monitoring.zh-CN.md)

## API and configuration

`Store.Stats()` returns RunID, OpenedAt, SnapshotAt, Uptime, Closed, Databases, DeletingDatabases, Operations, Capacity, Cache, Maintenance, Backup, and Monitor. `Database.Stats()` returns ID, Name, State, System, Closed, RunID, SnapshotAt, Operations, Storage, and Maintenance. Operations has fixed keys write/write_batch/query/count/get/get_at with OperationStats values. Returned maps, histogram bounds, and buckets are independent copies.

Stats scans neither data nor disk. Capacity refreshes every 60 seconds; Valid is false before the first observation. ObservedAt is the actual observation time, not the historical row's sample time. Concurrent snapshots are not transactionally consistent across metrics. Cumulative snapshots remain readable after closure; configuration updates return ErrClosed.

```go
cfg := etsdb.DefaultMonitoringConfig() // History enabled, 10-second interval, 7-day retention
cfg.Enabled = false
engine, err := etsdb.OpenOrCreate("./data", etsdb.Options{Monitoring: &cfg})
if err != nil { return err }
defer engine.Close(context.Background())
cfg = engine.MonitoringConfig()
cfg.Enabled = true
cfg.Interval = 30 * time.Second
cfg.Retention = 14 * 24 * time.Hour
if err := engine.SetMonitoringConfig(ctx, cfg); err != nil { return err }
```

Configuration is replaced in full and persisted. Reopening prefers the saved value; nil selects defaults only at initialization. Interval must be at least one second, Retention at least Interval, and unlimited retention is unsupported. Invalid settings have no effect. Monitoring configuration and system-database retention commit in one transaction and are not published on failure. Changing the interval resets the timer; an already started round may finish. Enabled=false neither clears history nor disables live statistics. Global Retention.Paused still controls automatic expiry cleanup. Shorter retention immediately filters subsequent queries while physical cleanup proceeds in batches; longer retention does not recover expired data.

## Measurement semantics

Cumulative values reset on each Store open, with a new run_id; do not take deltas across runs. Store business and maintenance counters are independent and do not decrease when databases are deleted. Recreated names have new Database IDs. Error text appears only in live LastError and rate-limited logs, never historical fields or Tags.

Write/WriteBatch count each public call once. submitted counts input records; committed increases after the entire transaction succeeds. Duplicate timestamps and overwrites count input records, not net growth. An empty batch is a successful call committing zero records.

Returning from Query means preparation is complete. streams_started/active increase only when the outer iterator is first consumed; active decreases on exit. Unconsumed results are not tracked. completed/stopped/canceled/errors are mutually exclusive; preparation failure increments both prepare_errors and errors. Reaching Limit is completed; skipping a group or breaking early is stopped. Execution errors take precedence over cancellation and stopping. Repeated consumption returns the single-use iteration error without a second statistics entry. Returned rows exclude Offset-skipped rows. Count values are not returned-row counts. Get/GetAt internal traversal does not count as Query.

Query iteration time includes caller work performed during yield: it is wall-clock time, not pure engine execution. Row totals accumulate locally and publish on exit, so in-flight queries may not yet contribute returned counts.

LatencyStats.Bounds are 1/5/10/50/100/500 ms and 1/5/10/30/60 s. Buckets are cumulative <= bound counts plus a final +Inf bucket. Count/SumNS are cumulative. Writes, synchronous reads, and backups measure entire calls; Query provides PrepareLatency and Latency separately. Concurrent atomic reads may briefly disagree; at rest, Count equals +Inf.

## System database and metric dictionary

`_internal` uses fixed nanosecond precision and one-hour compression windows. ListDatabases reports System=true. Opening, querying, and reading schema are allowed. Creating that name, Write/WriteBatch, Delete, DropTable, DropDatabase, direct SetRetention, and public Compact return ErrSystemDatabase. Internal tasks use private entry points.

Common fields on every row: run_id string, schema_version int64 (currently 1), sample_seq int64, and overflow bool. time is the sample timestamp. Integers use int64; out-of-range uint64 values saturate at MaxInt64 and set overflow, after which rate calculation is unreliable. Time fields use time.Time and booleans remain bool. Zero-valued last-task timestamps are omitted.

Database tags are scope=database, database_id, and database. Store operation summaries and maintenance use scope=store, plus fixed operation/task tags. run_id, devices, SeriesID, paths, query text, and errors are never tags. The database table includes system-database space, but no system-database business-operation, compaction, or cleanup series are generated.

### Capacity and cache

| Table | Fields |
| --- | --- |
| store | uptime_ns, databases (including business databases being deleted), deleting_databases, lsm_bytes, value_log_bytes, table_estimated_bytes, unattributed_estimated_bytes, observed_at, valid |
| database | estimated_storage_bytes, matched_ssts, observed_at, valid |
| cache | hits_total, misses_total, decoded_columns_total, used_bytes, capacity_bytes |

Each round fetches Tables() once. An SST is attributed to a database only if its first and last keys belong to the same valid namespace; otherwise it is unattributed. Database estimates plus unattributed equal table_estimated_bytes for that round, not necessarily LSM+ValueLog file totals.

This follows current Badger EstimateSize(prefix) semantics: unflushed memory is excluded, mixed SSTs are not attributed, zero does not mean empty, and estimates may jump after compaction. OnDiskSize includes lengths of ValueLog records attributed to that SST, not complete ValueLog/WAL file sizes or all garbage and shared overhead. Do not use it for exact billing or hard quotas. There are no per-key scans, full-value reads, or long-lived read-version pins.

### Reads, writes, and latency

write/query share these fields; inapplicable fields are zero:

| Field | Meaning |
| --- | --- |
| requests_total, success_total, errors_total | Public calls, successes, and failures |
| submitted_records_total, committed_records_total | Input and successfully committed write records |
| active | Active calls or Query streams being consumed |
| prepare_errors_total, prepare_duration_ns_total | Query preparation errors and cumulative wall time |
| streams_started_total | Queries whose consumption started |
| completed_total, stopped_total, canceled_total | Normal completion, early stop, and cancellation; synchronous reads use completion/cancellation |
| returned_rows_total, returned_series_total | Exposed rows/series; Get counts a point as one row, Count does not count rows |
| duration_ns_total, iteration_duration_ns_total | Cumulative synchronous-call time and Query iteration wall time |

write uses operation=write/write_batch; query uses operation=query/count/get/get_at. Both have Store summaries and individual business-database series.

latency uses operation=write/write_batch/query/query_prepare/count/get/get_at/backup. query measures iteration, query_prepare preparation, and backup uses scope=store. Fields are count_total, sum_ns_total, bucket_<upper-bound-in-nanoseconds>_ns_total, and bucket_inf_total.

### Compaction and maintenance

compaction is recorded per business database:

- Cumulative: runs_total, errors_total, windows_total, rows_total, input_bytes_total, output_bytes_total, budget_exhaustions_total, duration_ns_total.
- Cumulative scheduling/read/reclamation: deferred_windows_total, pressure_windows_total, max_delay_windows_total, skipped_block_rows_total, materialized_block_columns_total, staged_transactions_total, reclaim_transactions_total, reclaimed_keys_total, reclaim_scanned_keys_total, reclaim_scanned_bytes_total.
- Cumulative phase nanoseconds: phases_freeze_ns_total, phases_scan_and_buffer_ns_total, phases_encode_ns_total, phases_stage_ns_total, phases_publish_ns_total, phases_reclaim_ns_total.
- Current/latest observations: running bool, pending_windows, delete_markers, retired_generations, last_started, last_finished. Backlogs use the maintenance-statistics refresh schedule; Stats does not rescan them.

Inapplicable maintenance fields are omitted:

| task / scope | Fields |
| --- | --- |
| retention / database | runs_total, errors_total, deleted_windows_total, budget_exhaustions_total, duration_ns_total, last_duration_ns, running, pending_work bool, last_started, last_finished |
| table_cleanup / database | runs_total, errors_total, deleted_keys_total, completed_total, duration_ns_total, running, pending int64, last_started, last_finished |
| database_cleanup / store | Same as table cleanup; pending counts databases being deleted |
| value_log_gc / store | runs_total, errors_total, rewrites_total, no_rewrite_total, budget_exhaustions_total, duration_ns_total, last_duration_ns, running, last_started, last_finished |

Shared cache is attributed only to the Store. CompactionStats.Cache* and DecodedColumns reused by Database.Stats are unpopulated and omitted from historical compaction. Engine capacity, shared cache, and total Store maintenance include actual system-database overhead. Maintenance counts and budgets follow task semantics, not exact resource accounting.

### Backup and sampling

backup: started_total, completed_total, failed_total, canceled_total, duration_ns_total, bytes_written_total, running, last_success. bytes_written_total accumulates only successful backup data.bin sizes, excluding in-flight or failed files.

monitor: attempts_total, success_total, errors_total, skipped_ticks_total, records_written_total, sample_duration_ns_total, last_success, plus enabled, interval_ns, retention_ns, groups, and records. This is the final completion marker written in a round; groups/records count batches/records committed before it. Live success increases after marker commit, so historical success, duration, and last-success can lag one round. Committed records from failed rounds still count toward records_written_total.

## Query examples, errors, and compatibility

```go
internal, err := engine.Database(ctx, "_internal")
if err != nil { return err }
result, err := internal.Query(ctx, &etsdb.Query{
    Table: "write",
    Tags: map[string]string{"scope": "database", "database": "factory", "operation": "write_batch"},
    Fields: []etsdb.QueryField{{Name: "run_id"}, {Name: "committed_records_total"}},
    Since: new(time.Now().Add(-time.Hour)), Until: new(time.Now()),
})
if err != nil { return err }
for series, err := range result.Series {
    if err != nil { return err }
    for row, err := range series.Rows {
        if err != nil { return err }
        fmt.Println(row)
    }
}
```

Rate = counter delta divided by actual elapsed time within the same Database ID/run_id. Break the series on restart, overflow, nonpositive elapsed time, or decreasing counters. Error rate = Δerrors/Δrequests; hit rate = Δhits/(Δhits+Δmisses). A zero denominator yields no data. Estimate P95/P99 from bucket deltas; do not average cumulative counters or percentiles.

The first sample task runs after one interval. Each round has a one-second cooperative context budget; synchronous lock waits and commits already underway are not forcibly interrupted. Missed time slots are skipped, without an unbounded retry backlog. Writes are grouped by database into atomic batches of at most 16 rows. Any failure stops the round while keeping committed batches. Match cross-table complete rounds using the monitor completion marker's run_id/sample_seq.

Each round persists a timestamp high watermark before writing samples, using max(current UTC nanoseconds, watermark+1). The watermark includes partially failed rounds, preventing restart or clock rollback from overwriting history. Closure cancels and waits for sampling without forcing a final sample. Runtime sampling failures do not block business operations. The live API keeps errors, last success, and counters; collection-error logging is limited to once per minute.

Backups include committed history and configuration. Restoration does not sample; normal opening afterward creates a new run_id and resets in-memory counters. Compatible older backups without monitoring metadata can be restored; the system database initializes on the next normal open. An existing ordinary business database named `_internal` returns ErrSystemDatabaseConflict and is neither taken over, migrated, nor deleted. Export and rename it with the old version first.

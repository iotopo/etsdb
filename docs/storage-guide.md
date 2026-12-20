# Storage and backup

English | [简体中文](storage-guide.zh-CN.md)

This guide covers Store configuration, columnar compression, maintenance, backup, and restoration.

## Store value-log configuration

See [storage and memory tuning](tuning.md) for preallocation, memory budgets, configuration examples, and tuning.

`etsdb.Options` provides these Store-wide parameters. Zero selects ETSDB defaults. They apply only to the current open instance and are not persisted. All logical Databases share one Badger engine.

| Parameter | Default | Description |
| --- | --- | --- |
| `ValueLogFileBytes` | 64 MiB | Vlog rotation size; explicit values must satisfy `1 MiB <= value < 2 GiB`. Badger preallocates new active files at twice this size, so the default active `.vlog` starts at about 128 MiB. Smaller values rotate more often and create more files. This is not a Store capacity limit. |
| `ValueThresholdBytes` | 1 MiB | Size threshold for storing values in vlog instead of LSM, preserving the original Badger default. Explicit values must be positive and at most 1 MiB. Lower values move more values into vlog; evaluate with your workload. Badger also checks against MemTable-derived transaction capacity. |

```go
engine, err := etsdb.OpenOrCreate("./data/edge", etsdb.Options{
    ValueLogFileBytes:   64 << 20,
    ValueThresholdBytes: 1 << 20,
})
if err != nil {
    return err
}
defer engine.Close(context.Background())
```

Normal opens and temporary replication engines use the same settings. `Restore` variants without Options use these defaults. Existing v9 directories can reopen with new values without changing storage format or immediately recompressing historical data. Compared with the previous roughly 2 GiB preallocation, a default active vlog now starts at about 128 MiB. On clean closure, Badger truncates it to the actual write position; reopening creates a new active file. File length and allocated disk blocks depend on the filesystem and differ from live business data size.

`ValueLogFileBytes` also limits the maximum individual Badger value length. Its default decreased from about 1 GiB to 64 MiB; applications writing very large values must increase it accordingly. `ValueLogGC` remains disabled by default. Reclaiming old files and preallocating active files are different mechanisms. `ValueLogMaxEntries` retains Badger's one-million-entry default and has no public option.

## Store memory configuration

`etsdb.Options` for `etsdb.Open` / `etsdb.OpenOrCreate` provides these memory settings. Zero selects defaults and negative values fail. Settings apply only to the current open and are not stored in the database. All logical Databases share a Store's single Badger engine; multiple Stores allocate independently.

| Parameter | Default | Tuning guidance |
| --- | --- | --- |
| `MemTableBytes` | 16 MiB | Target size per Badger memtable. Smaller values reduce write buffering but flush more often; larger values increase memory and work per flush. |
| `NumMemtables` | 2 | Number allowed before stalling writes; explicit values must be at least two. Try 3–4 for bursts, but this does not fix sustained disk-throughput shortages. |
| `BlockCacheBytes` | 8 MiB | Badger SST data-block cache budget. Increase for random reads; retain defaults initially for sequential scans. |
| `IndexCacheBytes` | 4 MiB | SST index and Bloom-filter cache budget. Evaluate increases when more tables slow random lookups. |

Zero in either Cache setting means ETSDB's default, not disabled caching or Badger's zero semantics. In particular, native Badger `IndexCacheSize=0` keeps all indexes resident; ETSDB uses a bounded index cache. Compression is enabled by default and requires a nonzero block cache.

For example, increase random-read caches while preserving default write buffers:

```go
engine, err := etsdb.OpenOrCreate("./data/edge", etsdb.Options{
    MemTableBytes:   16 << 20,
    NumMemtables:   2,
    BlockCacheBytes: 32 << 20,
    IndexCacheBytes: 8 << 20,
})
if err != nil {
    return err
}
defer engine.Close(context.Background())
```

Start with `etsdb.Options{}`, then change one parameter at a time using actual data volume, concurrency, write latency, and cache-hit observations. Examine steady and peak loads. For low-memory systems, try `MemTableBytes: 8 << 20` with `NumMemtables: 2` and evaluate ETSDB's column-cache and compaction budgets below. Smaller MemTables also reduce Badger transaction capacity, approximately 15% of MemTableBytes including keys and internal overhead. Previously successful large batches may return `badger.ErrTxnTooBig`; reduce batches and test real data. Very small settings may fail on open because the default ValueThreshold exceeds transaction capacity.

`MemTableBytes × NumMemtables + BlockCacheBytes + IndexCacheBytes` compares major configuration sizes; it is neither preallocation nor a total memory cap. Badger additionally uses arenas, compaction, and transaction buffers; resident mmap pages and OS file caches affect memory. `Compaction.CacheBytes` defaults to 32 MiB and estimates the Store-wide decoded-column cache capacity. `Compaction.MemoryBytes` defaults to 64 MiB and is a soft building-batch budget. Reserve memory for queries, retained results, and host application work.

The Store does not allocate as a proportion of total machine memory or change process-wide Go memory settings. Plan across device/container limits and Store count. Validate with RSS, Go heap, and read/write latency; these options do not guarantee a hard RSS cap. See [Badger's memory guidance](https://dgraph-io.github.io/badger/quickstart.html#memory-usage); concrete options follow the Badger v4 version used here.

## Columnar compression and maintenance

The current storage format is v9, compatible with existing v9 directories but not earlier development formats. Built-in identities have an independent metadata version and do not change the Store format. `StorageFormatVersion()` remains 9. All metadata, deltas, and compressed blocks reside in Badger; there is no separate block-file engine. See [identity management](auth.md) for identity persistence and backup behavior.

`WriteBatch` sorts and encodes records within each series/compression window into immutable columnar delta blocks, committing them with indexes and window manifests in one transaction. Single-record writes still use full-row deltas. Queries merge batch deltas, single-row deltas, and compressed column blocks by revision. Background compaction merges by `Series + CompressionWindow` into immutable column blocks. `DatabaseOptions.CompressionWindow` is persisted on first creation, defaults to one hour, and must be a positive integer multiple of the precision. Windows align to the epoch without clipping at partition boundaries. `CompressionWindow()` returns the persisted duration.

Each column stores type, null bitmap, codec, raw length, and CRC32. Timestamps, revisions, and individual fields are encoded independently. Integers/times try constant, fixed-delta, Simple8b, and ZSTD encoding; floats try Gorilla XOR; booleans use bitmap/RLE; strings try dictionary/Snappy. Compression is lossless. Candidate encodings replace raw encoding only when saving at least 10%; random data can fall back to raw. Field projection decodes only requested columns.

```go
opts := etsdb.Options{
    Compaction: etsdb.CompactionOptions{
        Interval: 10*time.Second,
        Idle: time.Minute,
        MinDeltaRatio: 0.1,
        MaxDelay: 10*time.Minute,
        DeltaRows: 16384,
        DeltaBytes: 8<<20,
        MaxRunDuration: time.Second,
        BlockRows: 4096,
        ColumnBytes: 256<<10,
        MemoryBytes: 64<<20,
        CacheBytes: 32<<20,
    },
}
// Pass opts when creating or opening. Zero values use the defaults above.
// Compaction.Disabled disables automatic compaction, not manual calls.
err := db.Compact(ctx)
stats := db.MaintenanceStats().Compaction
```

Windows without column blocks become eligible after Idle. Windows with existing blocks also require pending writes to reach MinDeltaRatio of the previous published row count, default 10%, allowing small patches to accumulate. Hot windows do not rewrite solely because they reach that ratio. DeltaRows/DeltaBytes pressure or the oldest pending write reaching MaxDelay, default max(10 minutes, Idle), bypasses both idle and ratio checks. Deletion cleanup and explicit Compact still run immediately. Counts approximate delta write volume, including overwrites. Concurrent writes during publication conservatively preserve counts and oldest-wait time and can trigger the next merge earlier. Thresholds determine eligibility; they neither block writes nor impose hard backlog or completion-time limits. Processing also depends on scheduling, run budgets, I/O, and active readers. Background and manual compaction share a serial execution gate to bound simultaneous building memory. BlockRows is capped at 4096; ColumnBytes and MemoryBytes split batches. These soft budgets do not bound a single oversized scalar or Badger's own memory. CacheBytes estimates a Store-wide decoded-column LRU and excludes retained caller results and active read blocks.

Compaction persists a staging job, writes blocks, then publishes the manifest in a final transaction. Readers pin the old version, so publication does not interrupt the current window. Old blocks, absorbed deltas, and deletion markers are reclaimed in pages after readers release them. Interruptions/restarts reclaim unpublished blocks and resume old-data cleanup for published versions. Scheduling rotates across Databases and windows. Unfinished builds exceeding run budgets retry; if a large window repeatedly times out, increase MaxRunDuration or run Compact with a wider budget. Manual Compact fixes the current Database revision bound without waiting for all ongoing writes to stop.

`Options.SyncWrites` defaults to nil, equivalent to true, making data transactions synchronous. Explicit false reduces sync overhead but may lose unflushed data after crashes or power loss. Metadata always persists synchronously. Compact completion means logical blocks were published. Active readers can delay old-version reclamation, and disk size may decrease only after later Badger compaction.

Compaction `Phases` and `TotalDuration` report cumulative phase wall times. `StagedTransactions`, `ReclaimTransactions`, and `ReclaimedKeys` expose staging and paged-reclamation cost. Raw deltas are read in pages of at most 256 rows and an estimated 256 KiB, also bounded by MemoryBytes/16, and yielded after releasing the transaction. Column blocks stage in batches that fit transaction capacity; old-input reclamation does not hold the commit lock throughout.

Statistics include runs, published windows/rows, errors, budget exhaustion, cache hits, and decoded columns. DeferredWindows, PressureWindows, and MaxDelayWindows accumulate scheduling decisions, not unique current windows or successful publications. InputBytes estimates decoded work in published windows. OutputBytes accumulates staged column keys and payloads, including abandoned builds and excluding block headers. They cannot measure disk compression ratios. PendingWindows/DeleteMarkers/RetiredGenerations reflect the last successful inspection's pending windows, markers, and staging/reclamation jobs, not live sample counts.

See [columnar storage validation](../specs/column-storage.md) for methods and limitations and [benchmarks](../specs/benchmarks/README.md) for optimization reports.

## Backup and restoration

```go
info, err := engine.BackupStore(ctx, "./backups/edge-001")
err = etsdb.VerifyBackup(ctx, "./backups/edge-001")
info, err = etsdb.Restore(ctx, "./backups/edge-001", "./data/restored-edge")
```

Backups use Badger's native backup stream. In managed mode they pin the checkpoint read version while business writes continue. `data.bin` is the native Badger Protobuf stream from `Stream.Backup`. Use `db.Backup` for one database, optionally with a sample-time range, and `BackupStore` for a whole Store.

A Store snapshot preserves all namespaces, configuration, expiry watermarks, table directories/schemas, series/tag indexes, ID allocators, column blocks, deltas, deletion markers, and unfinished compaction/cleanup jobs, including Databases in deleted state. Physically retained data already logically deleted or expired can also appear. Restored queries still apply deletion markers and expiry watermarks.

The following Go example backs up the last 30 days of samples in the `telemetry` database and restores them as `telemetry_recovered`. Both `source` and `target` are open `etsdb.Store` instances; restoration creates a new database in `target`.

```go
until := time.Now().UTC()
since := until.Add(-30 * 24 * time.Hour)
backupFile := "./backups/telemetry-30d.bin"
db, err := source.Database(ctx, "telemetry")
if err != nil {
    return err
}
if _, err := db.Backup(ctx, backupFile, etsdb.BackupOptions{
    Since:    &since,
    Until:    &until,
}); err != nil {
    return err
}
if _, err := target.Restore(ctx, backupFile, "telemetry_recovered", etsdb.RestoreOptions{}); err != nil {
    return err
}
```

`Since` and `Until` are independently optional lower and upper sample-time bounds. Single-database backups retain entire compression windows intersecting `[Since, Until)`, including their column blocks, deltas, and query metadata. A backup starting at 10:30 may therefore restore samples from 10:00–10:30 in the same window. Manifest `CoveredSince` and `CoveredUntil` describe the outer selected-window boundaries, with possible gaps between windows. A ranged backup keeps all table directories and schemas, but exports series metadata/indexes only for series associated with selected windows. Backup writes the native stream directly from source Badger. Restored queries still enforce database retention and deletion markers.

Only one backup runs per Store. Its managed read-version pin permits background compaction and deletion, but prevents reclamation of needed history, increasing disk use and competing for CPU, disk, and cache. The backup stream uses one scanning worker and does not hold the column-building gate. The output writer observes cancellation on subsequent stream writes; underlying scans may not stop immediately. Canceled/failed backups do not publish the final target directory. Close cancels and waits for backups.

Whole-Store backups retain native Badger scan-error behavior: unreadable keys may be logged and skipped. Single-database backups check read errors during construction/export and fail on them.

Single-database backup files contain a native Badger stream plus a 48-byte verification trailer holding a format marker, native-stream length, and SHA-256. Source database ID, configuration, and expiry watermark are read from the database directory inside the stream. `InspectBackup` and `VerifyBackup` accept the file path and validate stream structure/checksum. Requested bounds and covered-window boundaries are returned by the backup call. Restore a database with `store.Restore(ctx, backupFile, database, opts)`; empty `etsdb.RestoreOptions{}` inherits the Store import rate. Native Badger `KVLoader` imports data and publishes the new database under the requested name after validation. One restore runs per Store. Import batches contain at most 512 entries or about 1 MiB; oversized individual records use their own batch. Default throttling is about 64 MiB/s, configurable through `Options.RestoreBytesPerSecond` or CLI `--bytes-per-second`. Other databases remain usable but share disk resources. The new database retains backup configuration, including `Retention`, and its expiry watermark. Its name may differ from the source; an existing target name returns `ErrAlreadyExists`. After import/validation failure, the name can be retried immediately. Background cleanup removes unpublished data by database ID in batches and resumes after restart. If disk sync fails after directory commit, `Restore` returns both backup information and `ErrRestoreDurabilityUncertain`, detectable with `errors.Is`. The new database is visible in the current instance, but survival across restart depends on directory durability. Existing handles can use `db.Backup(ctx, backupFile, opts)`. Older single-database backups without the verification trailer are rejected. Whole-Store backups use a directory and SHA-256 manifest and restore to a new directory through package-level `etsdb.Restore`.

CLI backup and restore both require `--database`, identifying the source and target respectively. Restore's `--data-dir` points to an existing Store, and `--database` names the database to create. Time parameters use RFC3339.

Each restore can override the Store rate limit. Set an import-byte rate for online restoration or `Unlimited: true` to skip inter-batch throttling during offline/maintenance work. Empty options inherit the Store setting. A positive rate and unlimited mode are mutually exclusive.

```go
// Online restore, limited to 16 MiB/s.
if _, err := target.Restore(ctx, backupFile, "telemetry_online", etsdb.RestoreOptions{
    BytesPerSecond: 16 << 20,
}); err != nil {
    return err
}

// Restore during a maintenance window without throttling.
if _, err := target.Restore(ctx, backupFile, "telemetry_offline", etsdb.RestoreOptions{
    Unlimited: true,
}); err != nil {
    return err
}
```

Corresponding CLI options are `--bytes-per-second 16777216` and `--unlimited`.

```sh
go run ./cmd/etsdb backup --data-dir ./data/edge --out ./backups/telemetry-nov.bin --database telemetry --since 2026-11-01T00:00:00Z --until 2026-12-01T00:00:00Z
go run ./cmd/etsdb backup verify ./backups/telemetry-nov.bin
go run ./cmd/etsdb restore --from ./backups/telemetry-nov.bin --data-dir ./data/recovery --database telemetry_recovered --unlimited
```

Offline commands open the source Store exclusively and fail while an application uses it. Backup/restore target parent directories must exist; source and target cannot contain each other. Publication supports Windows/Linux, but Windows directory-entry durability under sudden power loss is not guaranteed. Abnormal exits can leave `.etsdb-backup-*`, `.etsdb-restore-*`, or publication locks. Clean them only after confirming no task uses them.

See [storage design](../specs/storage-design.md) for layout and lifecycle details.

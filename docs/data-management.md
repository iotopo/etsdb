# Data management

English | [简体中文](data-management.zh-CN.md)

This guide describes deletion, truncation, retention, and background cleanup.

## Latest values, point-in-time reads, and deletion

| Method | Description |
| --- | --- |
| `Get(ctx, table, tags...)` | Return the latest sample among matching series |
| `GetAt(ctx, table, at, tags...)` | Return the latest sample no later than at |
| `Delete(ctx, DeleteOptions)` | Logically delete by optional `[Since,Until)`, Tags, and SeriesID; return only an error |
| `Truncate(ctx, options...)` | Quickly clear all data or a time range, optionally for specified tables; default to all tables in the database and preserve table names and schemas |
| `DropTable(ctx, table)` | Delete all data and indexes belonging to a table |

`DeleteOptions.Since` and `Until` follow query semantics: nil means no bound on that side. Omitting both deletes all matching Tags and SeriesID in the table while keeping the table. When both are provided, `Since < Until` is required.

The optional `tags...` argument is a complete tag set for exact series identification. Omitting it covers all tag combinations. In contrast, `Query.Tags` supports partial tag filtering.

### Fast truncation

```go
err := db.Truncate(ctx) // All active tables and all times in this Database
err = db.Truncate(ctx, etsdb.TruncateOptions{
    Since: &from, Until: &to, // [from, to) across all tables
})
err = db.Truncate(ctx, etsdb.TruncateOptions{
    Tables: []string{"telemetry", "events"},
    Since: &from, Until: &to,
})
err = db.Truncate(ctx, etsdb.TruncateOptions{
    Tables: []string{"telemetry"}, Until: &to, // Selected tables, samples before to
})
```

`Truncate` accepts zero or one `TruncateOptions`. Empty `Tables` selects all active tables in the database. An explicit empty table name is invalid; nonexistent tables are ignored, and duplicates are processed once. `Since/Until` use the half-open range `[Since,Until)`; nil leaves that side unbounded. Both supplied bounds require `Since < Until`. A range containing no representable sample times at the storage precision is a no-op. `Delete` still requires a table name and supports Tags and SeriesID; `Truncate` accepts neither filter.

Supplying either time bound writes range tombstones with logical version watermarks in one durable transaction. **Table IDs, SeriesIDs, and schemas remain unchanged.** Without a table list, one database-level range marker is written without enumerating tables; with a table list, one marker is written per target table instance. Neither path scans series, windows, or samples or writes per-sample tombstones. Commit work is independent of sample count. Repeating an identical scope and range updates the watermark without adding a marker. Overlapping ranges use the highest deletion version applicable to each segment.

Range tombstones hide only samples preceding their watermark. Later ordinary `Write/WriteBatch` calls can write into the same range, including existing points, previously absent points, new series, and new tables, subject to retention and field-type rules. Queries atomically capture each window's manifest, visible version, and range markers and index range watermarks in memory. Per-point tombstones are read in pages of at most 128 and merged with the sample stream without loading or sorting all tombstones. Lightweight version pins retain overwritten marker values across pages; no transaction or mutex spans user iteration. Pins are released on completion, early termination, or error, and idle pins do not block Store closure. A window already being read keeps its captured view; later windows can observe newer changes. The entire query does not share one snapshot. Partially covered uncompacted windows require per-row filtering and may make aggregation fall back to scanning. Once compaction applies tombstones, clean blocks can use summary fast paths again.

Omitting both time bounds uses whole-table truncation: one transaction replaces all target table instances and copies their schemas unchanged, preserving field IDs and types. **Table IDs and SeriesIDs change.** Old data and indexes become inactive, and old disaster-recovery samples are rejected because their instance identities differ. As with `DropTable`, old instances, schemas, data, and indexes remain and are not automatically reclaimed. Repeated full truncation accumulates disk usage. Cost grows with target table count, directory sorting, and schema size.

The operation affects only the current database; system databases cannot be truncated. It waits for ongoing mutations in that database and exclusively holds mutation access during commit. Failure, cancellation, or exceeding Badger's transaction size limit causes no partial truncation. Requests involving many tables or large schemas may return `badger.ErrTxnTooBig`. Callers may split requests, but separate groups are not atomic together. Database ID, instance identity, retention, and compression window remain unchanged.

Range markers survive ordinary compaction to prevent old-primary recovery from reinserting missing points within the range. Recovery records have no comparable divergent write version, so reconciliation also skips previously absent points in the range. Ordinary writes are unaffected by this recovery barrier. A marker can be reclaimed only when its entire range precedes the durable, irreversible retention watermark and no reading window pins the old view. Markers without `Until` cannot be reclaimed using a finite expiry watermark.

Truncation does not immediately release disk space. Background compaction can remove range-deleted samples; final reclamation also depends on Badger LSM compaction and value-log GC. Range tombstones reuse the existing deletion-marker key family and encoding; the disk format remains v9. Existing v9 data and backups can be opened or restored directly. See the [local benchmark and test conditions](../specs/benchmarks/truncate/README.md).

## Exact retention and automatic cleanup

Each Database has independent `Retention` and `CompressionWindow` settings. Defaults are unlimited retention and a one-hour compression window. Windows are compaction and cleanup units, not separate engines or partitions. Precision and compression window cannot change after creation; the window must be a positive integer multiple of the precision.

```go
err := db.SetRetention(ctx, 30 * 24 * time.Hour)
```

Queries capture an expiry cutoff at their start. Samples before it are hidden; samples exactly at it remain visible. Query, Count, Get, and GetAt behave consistently. Aggregation and filling use the clipped effective range, with aggregation windows starting at the effective Since. Expired writes return `ErrExpired`; one expired record rejects the entire batch.

The expiry watermark only advances. Extending retention or setting it to zero does not restore data already behind the watermark or allow writes there. Before a policy change, the old policy and highest observed cutoff are persisted; restarts restore that watermark. A substantial system-clock rollback may affect observed boundaries not yet persisted before restart. Keep deployment clocks correct.

By default, background expiry cleanup runs hourly: fully expired windows are cleaned in batches, and boundary windows are compacted to rewrite valid rows. `Options.Retention` controls Paused, Interval, MaxRunDuration, MaxKeys, and MaxBytes. Pausing stops physical cleanup without relaxing read or write rules. Store-wide round-robin scheduling handles cleanup, table deletion, database deletion, and compaction without creating a worker per Database.

Logical deletion does not imply released disk space. Reclamation also depends on Badger LSM compaction and value-log GC. `Options.ValueLogGC` controls GC and is disabled by default. `db.MaintenanceStats()` reports database maintenance and shared global cache statistics; `engine.MaintenanceStats()` reports Store totals. `engine.StorageStats(ctx)` reports Badger's LSM/value-log byte counts, not filesystem-allocated blocks. Cache and column-building budgets belong to the Store and do not multiply with Database count.

## Explicit time-range deletion

```go
err := db.Delete(ctx, etsdb.DeleteOptions{
    Table: "telemetry",
    Tags: map[string]string{"device_id": "pump-001"},
    Since: new(from), Until: new(to),
})
err = db.DropTable(ctx, "telemetry")
```

Time bounds are optional; if both are supplied, from must precede to, and the interval is half-open. Tags use partial AND matching; nil selects all series in the table. Delete returns no count. It tombstones only valid samples present at execution time, creating no barrier for absent timestamps; later writes remain allowed. Large deletions use durable tasks to write per-sample tombstones in batches. The Database rejects access until the task completes and resumes the task after a crash before serving requests. Business mutations are rejected during deletion to prevent new samples entering the target set.

`DeleteOptions.SeriesID` selects an exact series and intersects with Tags when both are supplied. To delete one stored timestamp, use `[ts, ts.Add(db.TimestampResolution()))`. `DropTable` accepts no tag or time filters and succeeds for nonexistent tables. It waits for old-table writes to finish, then writes a tombstone; subsequent queries cannot see that instance. Writing the same table name allocates a new Table ID. Old directories, schemas, and data remain for disaster recovery. Sample-level `Delete` tombstones only existing samples, and ordinary writes can revive the same timestamp. Queries filter tombstones before pagination and aggregation; compaction preserves them, and physical reclamation can follow confirmation by the expiry watermark. Large deletions use durable tasks, reject database access until completion, and resume before serving after restart.

Internally, series identity is `TableID + Tags`. Table is a reusable user-facing name; Table ID identifies one created table version. Metadata keeps active-table mappings and deleted-instance tombstones. Deleted-instance data remains for recovery and is not automatically reclaimed. The current storage format has been upgraded and is incompatible with older formats.

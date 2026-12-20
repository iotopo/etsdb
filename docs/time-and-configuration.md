# Initialization, precision, and time zones

English | [简体中文](time-and-configuration.zh-CN.md)

This page covers initialization, configuration, precision, time zones, and logging.

## Initialization, precision, and logging

`Create(path, Options)` creates an empty Store and returns `ErrAlreadyExists` if it exists. `Open(path, Options)` opens an existing Store; `OpenOrCreate(path, Options)` creates it if needed. The Store root directly contains the files of its single Badger instance. The current disk format is v9 and backup format v4. Built-in identity metadata has its own version and does not change either format. Other disk formats require migration. Check `etsdb.StorageFormatVersion()` and the backup manifest for format versions.

```go
db, err := engine.CreateDatabase(ctx, "factory", databaseOptions)
db, err = engine.CreateDatabaseIfNotExist(ctx, "factory", databaseOptions)
db, err = engine.Database(ctx, "factory")
infos, err := engine.ListDatabases(ctx)
err = engine.DropDatabase(ctx, "factory")
```

`Database(ctx, name)` looks up an existing logical database and returns `ErrNotExist` if absent; it never creates one implicitly. Use `CreateDatabase` or `CreateDatabaseIfNotExist` to create one.

Database handles provide database-level reads, writes, and maintenance. Each handle binds to one database instance. After a replication switch, if an operation returns `ErrStaleGeneration`, obtain a new handle with `engine.Database(ctx, name)`.

```go
err = db.Write(ctx, "telemetry", tags, timestamp, fields)
err = db.WriteBatch(ctx, records)
result, err := db.Query(ctx, query)
count, err := db.Count(ctx, query)
latest, err := db.Get(ctx, "telemetry", tags)
err = db.SetRetention(ctx, 30*24*time.Hour)
stats := db.Stats()
```

`CreateDatabase` fails if the name already exists. `CreateDatabaseIfNotExist` returns the existing handle and ignores creation options in favor of persisted configuration. It validates options and creates atomically only when absent. Concurrent creation produces one ID. Deletion releases the name immediately; recreating it allocates a new instance identity and invalidates old handles. Database names are case-sensitive, contain 1–255 bytes of valid UTF-8 without control characters, and are neither trimmed nor normalized.

Successful `DropDatabase` means logical deletion. Existing handles and subsequent stream reads fail; directory tombstones and data remain for recovery. The name can immediately be recreated with a new ID. Deleting a nonexistent database succeeds. Tables, schemas, series, indexes, and caches are isolated by Database, but Databases do not provide separate engine resource pools or fault isolation.

Badger runs in managed mode. One global transaction adapter manages commit versions, short read snapshots, and historical-version reclamation. Ordinary queries use live streaming traversal without a long-lived whole-database snapshot; online backups pin one global read version. `Store.Close(ctx)` cancels background maintenance and backups, rejects new reads and writes, and closes the single engine. It can be retried after a timeout.

Configuration is passed through the API; configuration-file loading is not provided. `DatabaseOptions.Precision` applies when a Database is first created and defaults to `ms`:

| Constant | Time unit |
| --- | --- |
| `etsdb.PrecisionNanosecond` | ns |
| `etsdb.PrecisionMicrosecond` | us |
| `etsdb.PrecisionMillisecond` | ms |
| `etsdb.PrecisionSecond` | s |

Writes, queries, and returned times use `time.Time`. Internally they become integer timestamps at the configured precision, truncating finer components. Precision is persisted in Database directory metadata and loaded automatically on reopen. It cannot change at runtime. `TimestampPrecision()` returns the precision and `TimestampResolution()` the time resolution.

### Database time zones

`DatabaseOptions.Timezone` is a `*time.Location` defining the database's default time-parsing and query-output time zone. nil defaults to `time.UTC`. Use `time.Local` for the current machine's local zone, an IANA zone from `time.LoadLocation`, or a fixed offset from `time.FixedZone`. IANA time-zone data is embedded, supporting Windows and containers without system time-zone files.

```go
loc, err := time.LoadLocation("Asia/Shanghai")
if err != nil { return err }
db, err := engine.CreateDatabase(ctx, "factory", etsdb.DatabaseOptions{
    Timezone: loc,
})
if err != nil { return err }

// Parse an unzoned string in the database time zone (Asia/Shanghai).
at, err := db.ParseTime("2006-01-02 15:04:05", "2026-12-15 08:00:00")
if err != nil { return err }
err = db.Write(ctx, "telemetry", nil, at, map[string]any{"temperature": 24.5})
```

Time zone is immutable after creation and persists through reopening, backup restoration, and replication. IANA zones store their name and restore daylight-saving rules; fixed zones store their name and offset in seconds. `time.Local` persists as the `Local` policy, using the current machine's local zone on reopen, restore, or replication to another machine. Choose an IANA zone for consistent cross-machine rules. `Location()` returns `*time.Location`; call `.String()` for its name. `ParseTime(layout, value)` uses Go time layouts: unzoned input uses the database zone, while explicit offsets are honored. `time.Time` values passed to `Write`, `Query.Since/Until`, and other Go APIs always represent their actual instant. HTTP JSON `timezone` accepts an IANA name or `"Local"`, parsed into `*time.Location` at the API boundary.

If unzoned input falls in a nonexistent interval caused by a daylight-saving jump, `ParseTime` returns `ErrInvalidArgument` and HTTP returns 400; the time is not shifted automatically. For overlapping times during a backward transition, specify a numeric offset to distinguish the instants.

Storage uses Unix timestamps without preserving the input time zone. Go methods such as `Unix()` and `UnixMilli()` are time-zone-independent; calling `.UTC()` first is unnecessary. Public `Query`, `Get`, and `GetAt` convert sample timestamps and time-valued fields to the database zone, and JSON includes its offset. The sample above returns `2026-12-15T08:00:00+08:00`, the same instant as `2026-12-15T00:00:00Z`. Metadata times for retention, backups, and operations retain their existing rules.

Some historical offsets include seconds, whereas RFC3339 represents only whole-minute offsets. For such cases, ETSDB encodes JSON in UTC to preserve the exact instant through serialization and parsing. Go query values retain the full database time zone.

`Interval` remains a fixed duration starting at `Since`; `1d` means 24 hours. A configured time zone does not turn it into calendar days, months, or other calendar windows. Days across daylight-saving transitions can last 23 or 25 hours; callers currently calculate their own boundaries.

`Options.Logger` accepts an external logger that must support concurrent calls:

```go
type Logger interface {
    Errorf(string, ...interface{})
    Warningf(string, ...interface{})
    Infof(string, ...interface{})
    Debugf(string, ...interface{})
}
```

The default logger is a no-op. Integrate standard-library slog with `logger.SlogLogger{Logger: slog.Default()}`. ETSDB does not directly use logr or OpenTelemetry, although Badger's indirect dependencies may include them.

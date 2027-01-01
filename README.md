# ETSDB

English | [简体中文](README.zh-CN.md)

ETSDB is an embedded time-series database for Go, built on Badger v4. It is designed for industrial sensor readings, device telemetry, and application metrics. Embed it in your Go application to write, query, and manage data directly, or run it as a standalone HTTP service for clients.

**Embedding or building from source requires Go 1.26 or later; prebuilt binaries do not require Go.** In embedded mode, your application manages the data directory, configuration, logging, and service lifecycle.

## Features

| Feature | Capabilities |
| --- | --- |
| Multiple databases | Manage multiple logical databases in one Store, each with its own timestamp precision, time zone, and retention period |
| Time-series writes | Single and atomic batch writes, field-level merging of duplicate points, and automatic creation of tables, field schemas, and tag indexes |
| Queries and aggregation | Filter by time and tags; select fields; use pagination, streaming results, time-window aggregation, gap filling, and transformations such as differences |
| Data management | Conditional deletion, range truncation, table and database deletion, and automatic retention cleanup |
| Data compression | Compress historical samples into columnar blocks by time window to reduce storage usage |
| Backup and maintenance | Back up and restore entire Stores or individual databases, with background storage maintenance |
| HTTP API | Multi-database JSON API and streaming queries over NDJSON |
| Primary–replica replication | Synchronization, planned switchover, and failover; see the [replication guide](docs/replication.md) |
| Monitoring | Live Store and Database statistics, plus historical operational metrics stored in a system database |

## Benchmarks

Measured through the public Go API: Intel Core Ultra 9 285H (16 logical CPUs), 63.5 GiB RAM, NVMe SSD, Windows 11 / amd64, Go 1.26.0. Production source: `6a28a0e`. Synchronous writes enabled; background ETSDB compaction and monitoring disabled. Each case ran 10 times with `-benchtime=3s`; results show medians and observed min–max ranges.

| Scenario | Workload | Median | Observed range |
| --- | --- | ---: | ---: |
| Single-point write | 1 series, 1 point/call | 32,068 points/s | 24,715–35,545 points/s |
| Batch write | 1 series, 100 points/batch | 394,421 points/s | 311,613–432,633 points/s |
| Multi-series batch write | 64 series round-robin, 100 points/batch | 62,946 points/s | 55,809–77,065 points/s |
| Query | 1 series, 1,024 returned rows | 0.101 ms/query | 0.085–0.132 ms/query |
| Query | 8 series, 8,192 returned rows | 0.703 ms/query | 0.691–0.714 ms/query |
| Query | 64 series, 65,536 returned rows | 16.414 ms/query | 16.159–17.637 ms/query |

Each point contains a timestamp and two fields. Queries project one field and fully consume results after cache warm-up. Write timing excludes explicit compaction; query fixtures are compacted before timing. These measure foreground embedded API calls, not HTTP capacity or sustained ingestion alongside background maintenance.

A separate [batch-size sweep](specs/benchmarks/batch-size-20261221.md) covers 1–5,000 points/batch with 1 or 64 series. Larger batches reduced allocations per point, but throughput did not increase monotonically; compare batch duration as well as points/s when choosing a size.

In a separate storage test, 65,536 single-series points occupied a median **2.06 MiB, or 32.94 bytes/point**, across the entire Store directory after compaction and clean close (10 runs). This includes indexes and management files. It measures file lengths rather than peak online usage or allocated filesystem blocks; results depend on data distribution and series count.

Reproduce read/write measurements from the repository root (requires Go and Python 3):

```sh
python scripts/benchmark_report.py --packages . --bench '^BenchmarkReadme' --benchtime 3s --count 10
```

See the [benchmark report](specs/benchmarks/readme-20261221.md) for full conditions, every run, and storage commands, or the [benchmark index](specs/benchmarks/README.md) for other workloads.

## Quick start

Choose [embedded mode](#embedded-mode) to integrate ETSDB into a Go application, or [standalone mode](#standalone-mode) to run an HTTP service for Studio or other clients.

### Embedded mode

#### 1. Install

Add the dependency to an existing Go project:

```sh
go get github.com/iotopo/etsdb
```

For a new project, run `go mod init example.com/etsdb-demo` first.

#### 2. Write and query a sample

Save the following code as `main.go` and run `go run .`. The example creates a data directory at `./data/edge`, writes a temperature sample to the `factory` database, and queries it by device and time.

```go
package main

import (
    "context"
    "fmt"
    "time"

    "github.com/iotopo/etsdb"
)

func main() {
    ctx := context.Background()

    // Open or create the data directory; close the Store on exit.
    store, err := etsdb.OpenOrCreate("./data/edge", etsdb.Options{})
    if err != nil {
        panic(err)
    }
    defer store.Close(context.Background())

    // Create the database explicitly; tables and fields are created on the first write.
    db, err := store.CreateDatabaseIfNotExist(ctx, "factory", etsdb.DatabaseOptions{
        Precision: etsdb.PrecisionMillisecond,
        Retention: 30 * 24 * time.Hour,
    })
    if err != nil {
        panic(err)
    }

    now := time.Now().UTC().Truncate(time.Millisecond)
    err = db.Write(ctx, "telemetry",
        map[string]string{"device_id": "pump-001"},
        now,
        map[string]any{"temperature": 25.6},
    )
    if err != nil {
        panic(err)
    }

    end := now.Add(time.Second)
    result, err := db.Query(ctx, &etsdb.Query{
        Table:  "telemetry",
        Tags:   map[string]string{"device_id": "pump-001"},
        Since:  &now,
        Until:  &end,
        Fields: []etsdb.QueryField{{Name: "temperature"}},
    })
    if err != nil {
        panic(err)
    }

    // Results are grouped by series. Each row contains the time followed by the selected fields.
    for series, err := range result.Series {
        if err != nil {
            panic(err)
        }
        fmt.Println(series.Columns)
        for row, err := range series.Rows {
            if err != nil {
                panic(err)
            }
            fmt.Println(row[0].ToValue(), row[1].ToValue())
        }
    }
}
```

Example output, with the timestamp of your write:

```text
[time temperature]
2026-12-20 08:00:00 +0000 UTC 25.6
```

If the database already exists, `CreateDatabaseIfNotExist` keeps its saved configuration. Close the Store when your application exits; Database handles do not need to be closed separately.

### Standalone mode

#### 1. Start the server

Prebuilt archives are published to GitHub Releases for Windows, Linux and macOS
(darwin), with amd64 and arm64 variants and SHA-256 checksums. Pushing a tag
automatically tests, builds and publishes that version. Use `etsdb version`
or `etsdb --version` to inspect the tag, commit and build time. See the
[CLI guide](cmd/etsdb/README.md) for downloads and release instructions.

After extracting an archive, run `./etsdb serve` (Windows PowerShell: `.\etsdb.exe serve`).

Alternatively, build and start it from the repository root (Linux / macOS):

```sh
go build -o etsdb ./cmd/etsdb
./etsdb serve --data-dir ./data/etsdb --addr 127.0.0.1:8381
```

Windows PowerShell:

```powershell
go build -o etsdb.exe ./cmd/etsdb
.\etsdb.exe serve --data-dir ./data/etsdb --addr 127.0.0.1:8381
```

For development, run `go run ./cmd/etsdb serve` directly from the repository root. The server runs in the foreground; press Ctrl+C to stop it.

`serve` opens or creates the Store directory. Defaults are `--data-dir ./data/etsdb`, `--addr 127.0.0.1:8381`, and `--shutdown-timeout 30s`. Use `etsdb serve --help` for all flags. Create logical databases through the HTTP API; startup does not create a user database.

#### 2. Check the service

Check health in another terminal (use `curl.exe` in Windows PowerShell):

```sh
curl --fail http://127.0.0.1:8381/etsdb/api/v1/health
```

A successful response is `{"status":"ok"}`.

#### 3. Create a database, write, and query

These requests use Bash quoting and line continuations. Run them in order against a new Store:

```sh
curl --fail -X POST http://127.0.0.1:8381/etsdb/api/v1/databases \
  -H 'Content-Type: application/json' \
  -d '{"name":"factory","precision":"ms","retention":"30d"}'

curl --fail -X POST http://127.0.0.1:8381/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"fields":{"temperature":25.6}}'

curl --fail -X POST http://127.0.0.1:8381/etsdb/api/v1/databases/factory/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"fields":[{"name":"temperature"}]}'
```

Database creation returns HTTP 201, writing returns HTTP 204, and the query result includes a `temperature` value of `25.6`. Omitting `timestamp` uses the current server time. See the [HTTP API documentation](docs/http-api.md) for the full reference.

The requests above assume a new Store without an initialized administrator. After initialization, add an `Authorization: Bearer <TOKEN>` header to every request. In Studio, connect to `http://127.0.0.1:8381`.

`serve` always uses built-in Store-backed identities. New Stores allow anonymous business access. Connect anonymously in Studio and create the first administrator to enable Bearer authentication; Studio displays the one-time Token and uses it for the current session. You can also initialize locally with `etsdb auth init --data-dir ./data/etsdb --name admin`. Authentication state is persisted in the Store. Manage users, roles and multiple Tokens in Studio without restarting. Embedded applications opt in with `httpapi.Options.UseBuiltinAuth`; custom callbacks remain supported by default. See [identity management](docs/auth.md) and the [CLI guide](cmd/etsdb/README.md). Identity metadata has its own version; enabling it preserves storage format v9.

On interrupt or SIGTERM, the server stops accepting connections, waits up to `--shutdown-timeout` for HTTP requests, then closes the Store. This timeout applies to HTTP shutdown, not storage cleanup. The standalone service does not provide TLS; use an HTTPS reverse proxy for remote access. The existing `backup` and `restore` commands remain available; offline commands require the service using that data directory to be stopped.

The HTTP service, including embedded `httpapi.NewHandler` instances, uses `etsdb/http-staging` under the user cache directory for backup and restore uploads, retained async backup files, and task metadata. On Linux, the cache defaults to `$XDG_CACHE_HOME`, or `$HOME/.cache` when unset; if no user cache directory is available, staging falls back to the system temporary directory. The service account needs read/write access and enough disk space for backups and restores. For Linux deployments, set `XDG_CACHE_HOME` in the service or container environment to a writable absolute path, such as `/var/cache/etsdb` (giving a staging path of `/var/cache/etsdb/etsdb/http-staging`). Keep the staging path unchanged across restarts to recover retained async backups; external cleanup removes those backup files. Ordinary reads, writes, and queries do not use this directory, but handler initialization checks it. See the [HTTP API documentation](docs/http-api.md#gui-management-api) for cleanup and retention rules.

Set `etsdb serve --staging-dir /var/lib/etsdb-staging`, or `httpapi.Options{StagingDir: "/var/lib/etsdb-staging"}` in embedded mode, to override these defaults. The configured root is used directly without an `etsdb/http-staging` suffix. Relative paths are resolved when the handler is constructed; missing directories are created, and invalid paths return errors. See the [CLI guide](cmd/etsdb/README.md#http-暂存目录) for deployment examples.

## Data model

```text
Store: one data directory with shared storage resources
└── Database: a logical database with its own precision, time zone, and retention
    └── Table: a category of data, such as telemetry
        └── Series: Table + complete Tags, such as device_id=pump-001
            └── Point: timestamp + Fields, such as temperature=25.6
```

- **Tags identify and filter series.** Use `map[string]string` for attributes such as device IDs and production lines. Tag filters use exact matches combined with AND. Tag order does not affect series identity.
- **Fields hold sample values.** Writes accept `map[string]any` with integers, floating-point numbers, strings, booleans, timestamps, and `nil`. Query results use `point.Value`; call `ToValue()` to get native Go values.
- **Tables and fields are created automatically.** Within a table, the first non-null value determines a field's type. Conflicting types return `ErrFieldTypeConflict`. You can add fields or omit fields from a write.
- **Duplicate points merge by field.** Points with the same table, complete tag set, and timestamp truncated to the database precision are treated as one point. Missing or `nil` fields preserve existing values; non-null fields update them.

More tag combinations mean more series and index overhead. Frequently changing values such as request IDs usually belong in Fields. Fields are not automatically indexed. See [write semantics](docs/write-semantics.md) for details.

## Common operations

These snippets reuse `ctx` and `db` from the embedded quick start.

### Batch writes

```go
err := db.WriteBatch(ctx, []etsdb.Record{
    {
        Table:     "telemetry",
        Tags:      map[string]string{"device_id": "pump-001"},
        Timestamp: time.Now(),
        Fields:    map[string]any{"temperature": 25.6, "pressure": 5.2},
    },
    {
        Table:     "telemetry",
        Tags:      map[string]string{"device_id": "pump-002"},
        Timestamp: time.Now(),
        Fields:    map[string]any{"temperature": 26.1, "pressure": 5.4},
    },
})
if err != nil {
    panic(err)
}
```

A batch belongs to one database and can span tables and time windows. It commits atomically: validation errors or transaction capacity limits fail the entire batch without automatically splitting it. Exceeding transaction capacity returns `ErrWriteBatchTooLarge`.

### Time-window aggregation

Query the average and maximum temperature for each device in five-minute windows over the past hour:

```go
until := time.Now()
since := until.Add(-time.Hour)
result, err := db.Query(ctx, &etsdb.Query{
    Table:    "telemetry",
    Since:    &since,
    Until:    &until,
    Interval: 5 * time.Minute,
    Fields: []etsdb.QueryField{
        {Name: "temperature", Aggregate: etsdb.AggregateAvg, Alias: "avg_temperature"},
        {Name: "temperature", Aggregate: etsdb.AggregateMax, Alias: "max_temperature"},
    },
})
if err != nil {
    panic(err)
}
// Iterate over result.Series and series.Rows as shown in the quick start.
```

Omitting Tags queries all series in the table; results remain grouped by series. Consume each series' Rows before moving to the next series. Both iterators can be consumed only once. See the [query guide](docs/query-guide.md) for more examples of queries, pagination, gap filling, and transformations.

### Serve an HTTP API

To integrate with your own Go service, create a handler with `httpapi.NewHandler(store, httpapi.Options{})` and mount it at `httpapi.PathPrefix` (`/etsdb/api/v1/`). The API supports database creation, writes, batch writes, queries, counts, deletion, and schema operations. Your application manages the listener, TLS, authentication, and authorization.

See the [HTTP example](examples/httpserver/README.md) and [HTTP API documentation](docs/http-api.md) for requests and the full API reference.

## Documentation

Each guide is available in English and Simplified Chinese. Use the language links at the top of each document to switch.

| Topic | Guide |
| --- | --- |
| Creating and opening databases, timestamp precision, and time zones | [Initialization and time zones](docs/time-and-configuration.md) |
| Field types, batch writes, and duplicate-point merging | [Write semantics](docs/write-semantics.md) |
| Queries, aggregation, gap filling, transformations, and pagination | [Query guide](docs/query-guide.md) |
| Deletion, truncation, table deletion, and retention | [Data management](docs/data-management.md) |
| Backup, restore, compression, and background maintenance | [Storage and backup](docs/storage-guide.md) |
| Memory and storage tuning | [Tuning guide](docs/tuning.md) |
| Primary–replica synchronization, switchover, and failover | [Replication guide](docs/replication.md) · [Operations manual (Chinese)](docs/replication-operations.md) |
| Live statistics and historical operational metrics | [Monitoring](docs/monitoring.md) |
| Monitoring overhead and resource measurements | [Monitoring performance](docs/monitoring-performance.md) |
| Historical replication review and remediation | [Production design review](docs/replication-production-review.md) |
| Storage internals | [Storage design](specs/storage-design.md) |

## More examples and development checks

Run these commands from the repository root:

```sh
# Industrial sensors: device tags, multiple fields, time queries, and streaming downsampling.
go run ./examples/industrial -precision ms -data-dir ./data/industrial

# Application metrics collection.
go run ./examples/apm
```

The replication example requires two terminals. See the [two-process replication example](examples/replication/README.md) for startup instructions.

The core API lives in the root package, `github.com/iotopo/etsdb`. Use `httpapi` for HTTP, `replication` for replication, `point` for sample value types, and `logger` for logging adapters. The core implementation lives in `internal/engine`.

Development checks:

```sh
go test ./...
go test -race ./...
go vet ./...
```

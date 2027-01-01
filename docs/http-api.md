# ETSDB native HTTP API

English | [简体中文](http-api.zh-CN.md)

ETSDB provides a Store-level `net/http` handler that manages and accesses multiple Databases. Inspired by InfluxDB's batch-write and streaming-query capabilities, it uses ETSDB's native JSON protocol and is not compatible with InfluxDB clients, line protocol, InfluxQL, or Flux.

## Integration and lifecycle

```go
// import "github.com/iotopo/etsdb"
// import "github.com/iotopo/etsdb/httpapi"

engine, err := etsdb.OpenOrCreate("./data/http", etsdb.Options{})
if err != nil { return err }
defer engine.Close(context.Background())

handler, err := httpapi.NewHandler(engine, httpapi.Options{})
if err != nil { return err }
mux := http.NewServeMux()
mux.Handle(httpapi.PathPrefix, handler)
server := &http.Server{
    Addr: ":8080", Handler: mux, ReadHeaderTimeout: 10 * time.Second,
}
```

`httpapi.PathPrefix` is fixed at `/etsdb/api/v1/`, including the trailing slash. The handler uses complete paths; mounting does not require `StripPrefix`. The host application creates listeners, configures connection/request timeouts, concurrency, TLS, and authorization. Stop HTTP service and wait for requests before closing the Store. The handler neither creates nor closes the Store and creates no default Database. Configure authentication and principal resolution through `httpapi.Options.Principal`, and per-request authorization through `Authorize`. Without `Principal`, anonymous access is allowed.

Optional configuration:

Set `httpapi.Options.StagingDir` to use a custom backup/restore staging root, for example `httpapi.Options{StagingDir: "/var/lib/etsdb-staging"}`. The path is used directly without an `etsdb/http-staging` suffix. Relative paths are resolved against the working directory when the handler is constructed; missing directories are created with mode `0700` (before umask, where supported). An invalid configured path returns an error without falling back. Empty selects the user cache, then the system temporary directory. The standalone service exposes the same setting as `etsdb serve --staging-dir /var/lib/etsdb-staging`. All staging paths described below are relative to this root when configured. Keep it stable across restarts to recover retained async backups.

```go
handler, err := httpapi.NewHandler(engine, httpapi.Options{
    MaxRequestBytes:      8 << 20,
    MaxRestoreBytes:      1 << 30,
    MaxJSONResponseBytes: 32 << 20,
    StreamChunkRows:      256,
})
if err != nil { return err }
mux.Handle(httpapi.PathPrefix, handler)
```

Zero selects the defaults shown above; negative values return configuration errors wrapping `etsdb.ErrInvalidArgument`. Ordinary body limits include trailing whitespace; restore uploads use a separate `MaxRestoreBytes`. JSON response limits cover queries, history, and other successful JSON responses. Database-creation responses are encoded and checked before commit; exceeding the limit returns 422 without creating the database. NDJSON has no total response-byte limit, with each frame limited to the configured row count. An individual row can still be large, so hosts should set workload-appropriate write and concurrency budgets. Request cancellation or response-write failure stops query iteration.

Each request resolves the current Database, supporting same-name recreation and Store replication generation changes. When replication roles block business access, reads, writes, and health checks return 503. Health is not an independent process-liveness probe. The business API does not forward requests to the primary.

## Built-in identity management

Set `UseBuiltinAuth: true` to select optional Store-backed users and roles. The default remains host-controlled authentication. Built-in mode cannot be combined with `Principal` or `Authorize`; conflicting configuration returns an error. Selecting this provider does not initialize identities. Standalone `etsdb serve` always selects it. New Stores permit anonymous business requests and first-administrator initialization through `POST /auth/initialize`; other identity management requires an authenticated administrator.

`GET /capabilities` reports `user_management.builtin` and `authentication.provider`; built-in mode also reports `authentication.required`. `GET /permissions` reports the caller's actions. Show user management only when the capability is true and actions includes `auth.users.read`. Management routes are absent in host mode. A 404 capability response indicates an unsupported endpoint; other failures should be surfaced. These requests follow the configured authentication policy.

Built-in routes cover `POST /auth/initialize` (JSON `{name}`, 201 `{user,token,secret}`, only before initialization), `GET /auth/me`, user listing/creation at `/auth/users`, user detail/update/deletion at `/auth/users/{user}`, grant replacement at `/auth/users/{user}/grants`, and Token listing/creation/revocation beneath `/auth/users/{user}/tokens`. User updates and deletion require the current version; conflicts return409. Token creation returns plaintext only once. See [identity management](auth.md) for payloads, permissions and persistence.

## Routes

All paths use the `/etsdb/api/v1/` prefix. `D` means `databases/{database}`.

| Method and path | Request and response |
| --- | --- |
| `GET /health` | 200, `{"status":"ok"}` |
| `GET /databases` | 200, `{"databases":[...]}`, sorted by name and including system databases |
| `POST /databases` | Create a logical database; 201 with database information and Location, or 409 for a duplicate name |
| `GET /D` | 200 with database information |
| `PATCH /D` | `{"retention":"14d"}`; 204 on success |
| `DELETE /D` | Delete a logical database; 204, including when absent |
| `POST /D/write` | One sample object; 204 on success |
| `POST /D/write/batch` | `{"points":[sample,...]}`; atomic commit, 204 on success |
| `POST /D/query` | Query object; 200 grouped JSON or NDJSON selected through Accept |
| `POST /D/count` | Query object; 200, `{"count":123}` |
| `POST /D/delete` | Conditional-deletion object; 204 on success |
| `GET /D/tables/{table}` | 200 with the latest sample, or 404 when no sample exists |
| `GET /D/tables/{table}/history` | History pagination; 200, `{"items":[...],"next":"..."}` |
| `GET /D/tables` | Table-name cursor pagination; 200, `{"tables":[...],"next":"..."}` |
| `GET /D/tables/{table}/schema` | 200, `{"fields":[{"id":1,"name":"n","type":"int"}]}` |
| `DELETE /D/tables/{table}` | Delete the table and its data; 204, including when absent |

Database and Table names are case-sensitive and encoded as individual URL path segments. For example, `plant/A` becomes `plant%2FA`. Encode names `.` and `..` as `%2E` and `%2E%2E` to avoid path normalization. Location uses this encoding. Ordinary access to a missing database returns 404 without creating it. Unknown routes return 404; unsupported methods return 405 with Allow.

`_internal` supports queries and schema reads; mutations follow core system-database restrictions. Replication uses the separate `/etsdb/replication/v1/` prefix and can share the mux.

## GUI management API

| Method and path | Request and response | Authorization action |
| --- | --- | --- |
| `GET /stats` | 200, instance statistics, LSM/Value Log bytes, operation counts, and maintenance state | `store.stats` |
| `GET /D/stats` | 200, database identity/state, operation counts, maintenance state, and storage estimates | `database.stats` |
| `GET /monitoring` | 200, sampling configuration | `monitoring.read` |
| `PUT /monitoring` | Replace sampling configuration in full; 204 on success | `monitoring.configure` |
| `GET /permissions` | 200, actions granted to the principal on the requested resource | Calculated by the same authorization callback |
| `POST /D/truncate` | Clear selected samples while preserving schema; 204 | `maintenance.truncate` |
| `POST /D/compact` | 202 with task ID; Location points to status | `maintenance.compact` |
| `GET /D/compact/{task}` | 200, task status | `maintenance.compact` |
| `GET /D/backup` | 200, download a native single-database backup | `database.backup` |
| `POST /D/backups` | 202, start full/incremental backup and return backup_id; Location points to task status | `database.backup` |
| `GET /D/backups` | 200, `{"backups":[...]}` with unexpired tasks for the current database instance, newest first | `database.backup` |
| `GET /D/backups/{backup_id}` | 200, task status | `database.backup` |
| `GET /D/backups/{backup_id}/file` | 200 for the full file, 206 for a byte range | `database.backup` |
| `HEAD /D/backups/{backup_id}/file` | 200, file length and ETag | `database.backup` |
| `POST /D/restore` | Upload native backup and create target database; 201 with its Location | `database.restore` |
| `POST /D/restore/uploads` | Submit `{"size_bytes":123}`, optionally part_sizes; 201 with upload Location | `database.restore` |
| `HEAD /D/restore/uploads/{upload_id}` | 204, upload state and received offset | `database.restore` |
| `PATCH /D/restore/uploads/{upload_id}` | Append binary chunk; 204 with new offset | `database.restore` |
| `DELETE /D/restore/uploads/{upload_id}` | Release session and staging files; 204 | `database.restore` |
| `POST /D/restore/uploads/{upload_id}/complete` | Validate and restore a new database; 201 with its Location | `database.restore` |

Statistics include `run_id` and `snapshot_at`; use run_id to distinguish process lifetimes. Database `storage.estimated_storage_bytes` is an estimate, `observed_at` its observation time, and `valid` whether an estimate is available. Query authorized `_internal` tables through the existing API for history; see [monitoring](monitoring.md).

Update monitoring with `{"enabled":true,"interval":"10s","retention":"7d"}`. Interval must be at least one second, and retention at least the interval.

Truncation requires explicit `{"all_tables":true}` or `{"tables":["telemetry"]}`. Optional since/until define a half-open range with omitted sides unbounded. Full truncation replaces selected table instances and preserves schemas; later maintenance reclaims disk space.

Compaction states are `running`, `succeeded`, and `failed`, with error_code on failure. Each handler accepts one manual compaction task at a time and retains up to 64 recent task states.

Synchronous backups/restores finish within the request. Downloads use `application/octet-stream`; restoration uploads raw bytes with the same type. Server-side temporary files provide staging, and clients interpret client paths. Restore creates a new logical database; a duplicate name or active same-kind operation returns 409, invalid backup content 400, and oversized uploads 413. Whole-instance restoration has a separate storage lifecycle.

An empty async-backup request or `{"kind":"full"}` creates a backward-compatible full backup. `{"kind":"full","chainable":true}` creates a full backup usable as an incremental baseline; the response echoes chainable: true. Use `{"kind":"incremental","base_backup_id":"<previous backup ID>"}` for an increment. Poll Location for running/succeeded/failed. Success includes size_bytes, download, and expires_at; failure includes error_code. Incremental tasks echo base_backup_id, which must reference a chainable full backup or an increment. The entire chain must belong to the same source-database instance, have succeeded, and remain on the server. Download and retain every chain file. Resume the same download with `Range: bytes=<saved-byte-count>-` and the previously received `If-Range: <ETag>`. Append on 206; overwrite from the beginning on 200.

Each handler runs one asynchronous backup task, for at most one hour. Up to eight ordinary full backups are retained for one hour. Chainable full and incremental backups share a 128-file limit and default to 48 hours from each successful completion, configurable through `Options.BackupChainRetention`. Creating another increment requires the oldest chain file to remain unexpired. Expired files cannot start new downloads or incremental references, but active operations can continue. Capacity is released after successful staging cleanup; failed cleanup retries automatically. Capacity exhaustion or files not yet ready return 409. Task metadata is persisted, and unexpired records and cleanup timers are recovered after restart. Backup IDs bind to source-database instances; deleting and recreating a name makes old IDs return 404.

Async backup files and metadata reside under `etsdb/http-staging/backups/<store-path-digest>/backup-<ID>/` in the service account's user cache. The digest identifies the absolute Store path. Restart with the same account and Store path restores completed downloads and incremental-chain references while preserving expiration times. Tasks interrupted during execution become `failed` with `backup_interrupted` and are retained for at most one hour from recovery. Missing files, non-regular files, or size mismatches become `failed` with `backup_file_unavailable`. Invalid or unsupported metadata remains on disk for inspection and is omitted from the list. External cache deletion removes the corresponding backups. Backups created before metadata persistence was introduced cannot be recovered through the list.

The list includes running, succeeded, and failed tasks, and returns `{"backups":[]}` when empty. Task responses include `created_at` and, for completed tasks, `completed_at`, using UTC RFC 3339 timestamps. The list uses the same `database.backup` permission and database-instance checks as individual task requests. Clients can load the list on reconnection and resume polling running tasks.

Restore upload sessions bind to the target name. PATCH the creation response's Location with consecutive native-backup bytes, `Content-Type: application/octet-stream`, and `Upload-Offset`. After disconnects or offset conflicts, HEAD returns the confirmed Upload-Offset from which to resume. Call /complete once the offset reaches Upload-Length. After successful restoration, repeating complete within session lifetime still returns 201.

To restore an incremental chain, concatenate full, first increment, second increment, and so on. Create the upload with `{"size_bytes":1230,"part_sizes":[1000,150,80]}`, using each file's actual byte length. At most 128 parts are accepted, and their sum must equal size_bytes. Upload-Offset addresses the concatenated stream; PATCH may cross file boundaries. /complete validates each part's content, source, and preceding-file digest before publishing the database. Older full files and sample-time-ranged backups can be restored alone. An incremental chain requires an explicitly chainable full backup without a time range.

In Go, create a baseline with `db.Backup(ctx, "full.etsdb", etsdb.BackupOptions{Chainable: true})`, then the first increment with `db.Backup(ctx, "delta.etsdb", etsdb.BackupOptions{BaseBackups: []string{"full.etsdb"}})`. For later increments, BaseBackups lists the full backup and all preceding parts in order. Restore with `store.Restore(ctx, "full.etsdb", "restored", etsdb.RestoreOptions{AdditionalBackups: []string{"delta.etsdb"}})`. Increment generation compares the current snapshot with a temporary on-disk index of the chain in a streaming manner. Its default maximum is 8 GiB, configurable through Go `BackupOptions.MaxScratchBytes` or HTTP `Options.MaxBackupScratchBytes`. Exceeding it fails the task with HTTP task code `backup_scratch_limit`. Incremental files contain changed records, deletions, and required metadata only.

Sessions last one hour from creation; Upload-Expires reports expiry. Each handler permits at most four uploads occupying staging space and 128 session records. Successful restoration releases the upload slot immediately while retaining the record for retries. DELETE abandons an upload and releases its slot and record. Each session is limited by MaxRestoreBytes. Restart requires a new session.

Synchronous backup and restore staging directories use `etsdb/http-staging/transfer-*`. If the service account has no user cache directory (for example, neither `XDG_CACHE_HOME` nor `HOME` is defined on Linux), HTTP staging falls back to `etsdb/http-staging` under the system temporary directory (`os.TempDir()`). This also applies to async backups and their metadata. Keep the resolved staging path unchanged across restarts to recover retained backups; system temporary-directory cleanup can remove them. On Linux, set `XDG_CACHE_HOME` to a writable absolute path for a stable cache location. Expired async backups are cleaned in the background after startup, with failed cleanup retried every minute. Directories with missing metadata are rechecked after a one-hour creation grace period. Each recheck reacquires the file lock and rereads metadata before removal. A valid record published during the grace period is recovered as a normal task.

```sh
curl --fail -o factory.etsdb http://localhost:8080/etsdb/api/v1/databases/factory/backup
curl --fail -H 'Content-Type: application/octet-stream' --data-binary @factory.etsdb \
  http://localhost:8080/etsdb/api/v1/databases/factory_copy/restore
```

## Database creation and writes

These commands use shell single-quoted JSON:

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases \
  -H 'Content-Type: application/json' \
  -d '{"name":"factory","precision":"ms","retention":"30d","compression_window":"1h"}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","timestamp":"2026-12-11T08:00:00Z","tags":{"device_id":"pump-001","line":"A"},"fields":{"temperature":24.5,"pressure":5.2}}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write/batch \
  -H 'Content-Type: application/json' \
  -d '{"points":[{"table":"telemetry","tags":{"device_id":"pump-001"},"fields":{"temperature":25.0}},{"table":"telemetry","tags":{"device_id":"pump-002"},"fields":{"temperature":26.0}}]}'
```

Creation defaults: precision `ms`, timezone `"UTC"`, retention `"0"` (unlimited), and compression_window `"1h"`. Precision supports ns/us/ms/s. Timezone accepts IANA names such as `"Asia/Shanghai"` or `"America/New_York"`, or `"Local"` for the server's local zone; invalid names return 400. Local uses the destination machine's local zone after reopening/restoring/replicating and remains "Local" in database information. Precision and timezone cannot change after creation. PATCH accepts only required retention. Durations support Go Duration, including `"1.5s"`, and integer d/w extensions such as `"1h30m"` and `"14d"`. `"0"` means zero; zero compression window on creation uses the core default. Database information formats durations as Go Duration strings, zero as "0", and includes id, name, precision, timezone, retention, compression_window, state, system, and expired_before.

Sample table is required, tags is a string map, and fields accepts JSON scalars and null. Integers preserve int64 precision and floats use float64. Arrays, objects, out-of-range integers, and invalid field names return 400. Field types are fixed within a table; conflicts return 409. Omitted/null timestamp uses the current time captured once for the request. Explicit times follow the rules below, then truncate to Database precision. See [duplicate-point writes](#duplicate-point-writes).

timestamp and since/until in queries, counts, deletions, and history share these string formats:

| Format | Interpretation |
| --- | --- |
| RFC3339Nano, e.g. `2026-12-15T00:00:00Z` or `2026-12-15T08:00:00+08:00` | Honor the explicit offset |
| `YYYY-MM-DD HH:MM:SS` or `YYYY-MM-DDTHH:MM:SS`, with optional fractional seconds | Parse in the Database timezone |
| `YYYY-MM-DD` | Midnight in the Database timezone |

Query, latest-value, and history timestamps use the database zone, encoded as RFC3339Nano with an offset; UTC uses Z. With `{"name":"factory","timezone":"Asia/Shanghai"}`, inputs `"2026-12-15 08:00:00"` and `"2026-12-15T00:00:00Z"` denote the same instant and both return `"2026-12-15T08:00:00+08:00"`. URL-encode spaces, plus signs, and similar query-parameter characters. Configuration persists through backup and replication; older databases default to UTC. interval remains fixed-duration, with 1d meaning 24 hours.

Unzoned input falling in a nonexistent daylight-saving interval returns 400 without automatic shifting. Explicit numeric offsets are always honored and can distinguish repeated times during backward transitions. Historical offsets containing seconds are encoded in UTC to avoid RFC3339's whole-minute offset limitation changing the instant.

write/batch belongs to one Database, may span tables and compression windows, and calls WriteBatch once. All data, schemas, and indexes commit or fail together. Callers choose batch size, but it must fit one underlying transaction. There is no fixed record-count cap; capacity depends on content, indexes, and storage settings. Exceeding transaction/body limits returns 413 without splitting or partial commit. Empty batches succeed. Requests accept known fields only and must contain exactly one JSON object. Successful writes return 204 without rereading samples or returning series_id.

### Duplicate-point writes

Within one Database, identical table, complete tags, and precision-truncated timestamp identify one point. Tag order is irrelevant; adding or omitting any tag creates another series. At millisecond precision, .123100Z and .123900Z truncate to the same millisecond and merge within the same series.

Merging preserves omitted/null fields, updates matching fields with non-null values, and adds new fields. Zero, false, and empty strings are valid updates. Empty, null, or omitted fields preserve an existing point's fields or create an empty-field sample if absent. See [Go duplicate-point semantics](write-semantics.md#duplicate-point-writes).

This example assumes an existing factory database and an initially absent point:

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":20.0,"humidity":60.0,"enabled":true,"state":"running"}}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":21.0,"humidity":null,"pressure":1.2,"enabled":false,"state":""}}'
```

Both writes return 204. The final fields are:

```json
{"temperature":21.0,"humidity":60.0,"pressure":1.2,"enabled":false,"state":""}
```

In write/batch, points are processed in array order and the last non-null value wins per field. Continuing to write the same point:

```json
{
  "points": [
    {"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":22.0}},
    {"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"humidity":65.0}},
    {"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":null,"pressure":2.0}}
  ]
}
```

The result has temperature=22.0, humidity=65.0, pressure=2.0, and other saved fields preserved. Any type conflict returns 409 with no records committed. Concurrent updates to different fields preserve both; same-field updates follow commit order. Deleted/truncated samples do not participate in merging, and rewriting does not restore their former fields. Table-schema constraints still apply.

Retries should reuse the original timestamp and complete tags. Omitted timestamps use the server time of the current request. Records omitting timestamps in the same batch share that time and can merge if table/tags match. To retain multiple samples, provide timestamps distinguishable at storage precision.

#### Keeping two samples

Following the [InfluxDB duplicate-point guidance](https://docs.influxdata.com/influxdb/v2/write-data/best-practices/duplicate-points/), use different tags or timestamps. For a millisecond-precision factory database, this write/batch body stores two points in one series, preserving each point's fields:

```json
{
  "points": [
    {"table":"preserve_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00.000Z","fields":{"temperature":20.0}},
    {"table":"preserve_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00.001Z","fields":{"temperature":21.0}}
  ]
}
```

To retain identical timestamps, use `{"device_id":"pump-001","uniq":"1"}` and `{"device_id":"pump-001","uniq":"2"}` as tags, creating separate series. Adding a distinguishing tag only to the new point also works. Every tag combination adds series/index overhead. Putting uniq in fields still merges the points.

Timestamps must differ after truncation. Add one nanosecond, microsecond, millisecond, or second for ns/us/ms/s precision respectively. One nanosecond may still merge at millisecond precision. Avoid occupied timestamps and reuse adjusted timestamps and complete tags for retries. See [keeping two samples](write-semantics.md#keeping-two-samples); null follows the merge rules above.

## Queries, aggregation, and counts

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"since":"2026-12-11T08:00:00Z","until":"2026-12-11T09:00:00Z","interval":"5m","fields":[{"name":"temperature","aggregate":"avg"},{"name":"temperature","aggregate":"max","alias":"peak"}],"fill":"null","limit":100}'
```

The default response is application/json:

```json
{"series":[{"table":"telemetry","series_id":"...","tags":{"device_id":"pump-001"},"columns":["time","temperature_avg","peak"],"values":[["2026-12-11T08:00:00Z",24.5,26.0]]}]}
```

- table is required. tags uses partial exact AND matching; series_id further narrows the selection.
- since/until follow the time-string rules above and define `[since, until)`; omitted/null means unbounded on that side.
- Without interval or aggregate fields, queries return raw data. Aggregate fields without interval aggregate the whole range into one result per series; omitted bounds are inferred from valid selected-field samples. A supplied interval enables fixed-window downsampling and requires since < until and reverse=false. Aggregates include avg/mean/min/max/first/last/sum/count/spread/stddev/median; alias names columns. mean equals avg, stddev is sample standard deviation, and median returns null with fewer than two samples.
- Field transform supports diff (difference), derivative, non_negative_diff (non_negative_difference), and non_negative_derivative on raw values or aggregated-and-filled values. Optional unit, such as 1m, is allowed only for derivatives and defaults to one second or the aggregate interval. Transform queries must ascend. The first valid point emits no difference; transformed rows with all output fields empty are filtered. max_median_samples adjusts the default 1,000,000-value median buffer cap; exceeding it returns 422, query_limit_exceeded.
- fill supports none (default), null, number, previous, and linear. number requires numeric fill_value. Semantics match Go Query.
- limit/offset are nonnegative int64 values. Skip offset across series, then return at most limit rows. limit=0 is unlimited, with no HTTP default truncation. Series sort by SeriesID ascending; reverse affects only times within each series.
- No matches returns `{"series":[]}`. JSON is encoded row by row into a bounded buffer and sent only after complete success. Exceeding its limit returns 422, result_too_large; use pagination or NDJSON.
- POST /count accepts the same object but ignores limit, offset, and reverse. It returns the unpaginated row count after fill, transforms, and empty-row filtering. With transform it executes the same pipeline, including aggregation/median. Without transform it optimizes using row/window counts, does not compute median/stddev, and does not check median sample limits. Count and Query share no cross-request snapshot.

## NDJSON streaming queries

```sh
curl -N -X POST http://localhost:8080/etsdb/api/v1/databases/factory/query \
  -H 'Content-Type: application/json' -H 'Accept: application/x-ndjson' \
  -d '{"table":"telemetry","since":"2026-12-11T08:00:00Z"}'
```

Each line is a JSON object: one series metadata frame, then row-batch frames, then the next series. There is one terminal frame for the whole query:

```json
{"type":"series","table":"telemetry","series_id":"...","tags":{"device_id":"pump-001"},"columns":["time","temperature"]}
{"type":"rows","values":[["2026-12-11T08:00:00Z",24.5],["2026-12-11T08:00:01Z",25.0]]}
{"type":"end"}
```

Rows belong to the most recent series frame; values follow that series' columns. Batches are sent and flushed without collecting the whole query or series. Empty queries produce only end. Accept supports JSON, NDJSON, wildcards, and q weights. Equal preferences select JSON; unsupported formats return 406.

Failure during preparation or before the first frame returns a normal HTTP error status and JSON error object. After output starts, HTTP 200 cannot change. Execution failure emits a terminal error frame and no end:

```json
{"type":"error","error":{"code":"unavailable","message":"store is closed"}}
```

Clients must receive end to confirm complete success. HTTP 200, EOF, or some rows alone do not prove success. Disconnects, cancellation, or transport failure may prevent an error frame; missing end means incomplete. Host timeouts must accommodate expected stream duration.

## History pagination and conditional deletion

`GET /etsdb/api/v1/databases/{database}/tables` accepts prefix, contains, order, limit, and cursor. For example:

```sh
curl --get 'http://localhost:8080/etsdb/api/v1/databases/factory/tables' \
  --data-urlencode 'prefix=device-001.' \
  --data-urlencode 'contains=temperature' \
  --data-urlencode 'order=asc' \
  --data-urlencode 'limit=200'
```

Responses use `{"tables":["..."],"next":"..."}`. Pass next back as cursor while retaining filters/order. Pages default to 100 names, at most 1000. A call scans at most 10,000 metadata entries, so sparse matches may yield short or empty pages with next. prefix locates an ordered key range; contains scans within it. Cursors bind to database instance, filters, and order. Pagination is live traversal, without a shared snapshot across pages.

```sh
curl 'http://localhost:8080/etsdb/api/v1/databases/factory/tables/telemetry/history?limit=100&reverse=true'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/delete \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"since":"2026-12-11T08:00:00Z","until":"2026-12-11T09:00:00Z"}'
```

History accepts since, until, reverse, limit, cursor, tags, and series_id. tags is a URL-encoded JSON string map. limit defaults to 100, must be positive, and must leave integer headroom for one probe record. Response items contain table, series_id, tags, timestamp, and fields; next appears when more data exists. URL-encode next and pass it as cursor, keeping other filters; limit may change.

Cursors bind to logical database instance, table instance, and query conditions. Cross-database use, recreated databases/tables, or changed filters return 400. Cursors are not authorization credentials. Pagination is live and provides no cross-request snapshot or snapshot stability under writes. JSON size limits also apply to history.

Conditional deletion requires table. Tags and series_id intersect if both supplied. Bounds are optional and define `[since,until)`. Success returns 204 without a count. Deletion, table/database drops, subsequent writes, and disk reclamation follow the core Go API.

## Errors and host authorization

Errors have the form `{"error":{"code":"invalid_argument","message":"..."}}`:

| HTTP | code | Meaning |
| --- | --- | --- |
| 400 | invalid_argument | Invalid JSON, parameters, or core input |
| 401 | unauthorized | Authentication callback rejected access; includes Bearer and Basic WWW-Authenticate challenges |
| 403 | forbidden | Authorize denied the principal's action/resource |
| 403 | system_database_read_only | System-database mutation prohibited |
| 404 | not_found | Unknown route/database or no latest sample |
| 405 | method_not_allowed | Unsupported method; includes Allow |
| 406 | not_acceptable | Unsupported query response format |
| 409 | already_exists / field_type_conflict | Duplicate database or field type conflict |
| 413 | request_too_large | Body or write transaction too large |
| 422 | sample_expired / result_too_large | Sample precedes retention watermark or JSON result is too large |
| 503 | unavailable | Closed Store, stale generation, replication-blocked access, or temporarily unavailable database |
| 504 | timeout | Request context timed out |
| 500 | internal_error | Other failure; underlying storage error text is not exposed |

Use `errors.Is(err, etsdb.ErrInvalidArgument)` for related Go validation errors. HTTP classification does not match error strings. Canceled requests stop processing without attempting a response to a disconnected client.

Principal receives the original `*http.Request`. The host decides credential sources and verification and returns a principal and authentication status. It runs before route matching; failure returns 401. Authorize receives the request, principal, and Permission and evaluates the action and actual resource; denial returns 403. The host owns roles, principal storage, and policy.

Database listing first checks database.list, then filters each database by database.read. Table listing first checks database-scoped data.read, then filters individual tables with that action. Follow next even for pages emptied by filtering. Query, count, conditional deletion, and write authorization check tables specified in request bodies; any denied batch target fails the entire batch. Whole-database truncation requires database-scoped maintenance.truncate. Creation authorizes the target name from the body.

GET /permissions returns `{"actions":[...]}`. No query parameters selects instance scope; ?database=factory selects database scope; ?database=factory&table=telemetry selects table scope. Policies should use Permission because listing and permission queries also invoke the callback. Action lists can control GUI buttons, but actual operations authorize again and perform core validation.

Principal-resolution and authorization example:

```go
handler, err := httpapi.NewHandler(engine, httpapi.Options{
    Principal: func(r *http.Request) (any, bool) {
        token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
        user, ok := identityProvider.Lookup(token)
        return user, ok
    },
    Authorize: func(_ *http.Request, principal any, permission httpapi.Permission) bool {
        user := principal.(User)
        return accessControl.Allowed(user, permission.Action, permission.Database, permission.Table)
    },
})
```

Permission.Action currently includes health.read, database.list, database.create, database.read, database.configure, database.drop, data.read, data.write, and data.delete. Unknown routes return 404 before authorization. Basic uses the standard username/password format. This example accepts both Bearer tokens and Basic credentials:

```go
bearerToken := os.Getenv("ETSDB_BEARER_TOKEN")
basicUsername := os.Getenv("ETSDB_BASIC_USERNAME")
basicPassword := os.Getenv("ETSDB_BASIC_PASSWORD")
if bearerToken == "" || basicUsername == "" || basicPassword == "" {
    return errors.New("HTTP API credentials are required")
}

handler, err := httpapi.NewHandler(engine, httpapi.Options{
    Principal: func(r *http.Request) (any, bool) {
        authorization := strings.Fields(r.Header.Get("Authorization"))
        if len(authorization) != 2 {
            return nil, false
        }

        switch strings.ToLower(authorization[0]) {
        case "bearer":
            ok := subtle.ConstantTimeCompare(
                []byte(authorization[1]), []byte(bearerToken),
            ) == 1
            return "token-user", ok
        case "basic":
            username, password, ok := r.BasicAuth()
            if !ok {
                return nil, false
            }
            userMatches := subtle.ConstantTimeCompare(
                []byte(username), []byte(basicUsername),
            ) == 1
            passwordMatches := subtle.ConstantTimeCompare(
                []byte(password), []byte(basicPassword),
            ) == 1
            return username, userMatches && passwordMatches
        default:
            return nil, false
        }
    },
})
if err != nil { return err }
mux.Handle(httpapi.PathPrefix, handler)
```

Import crypto/subtle, errors, net/http, os, and strings. Clients can send `Authorization: Bearer <token>` or standard Basic credentials, for example `curl -H "Authorization: Bearer $ETSDB_BEARER_TOKEN" http://localhost:8080/etsdb/api/v1/health` or `curl -u "$ETSDB_BASIC_USERNAME:$ETSDB_BASIC_PASSWORD" http://localhost:8080/etsdb/api/v1/health`. Database authorization remains the host callback's or surrounding middleware's responsibility. Database directories and backup formats are unchanged. Old HTTP-example root paths such as /points, /query, and /tables/... have no aliases. Use the versioned routes above, including /write and /write/batch.

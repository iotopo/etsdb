# Queries and table operations

English | [简体中文](query-guide.zh-CN.md)

This guide expands on the README's query, aggregation, and table-name pagination examples.

## Table-name pagination and iteration

`ListTablesPage` reads a page of ordered table metadata. `IterTables` returns `iter.Seq2[string, error]` for use with Go range loops. Prefix queries locate a range of names; `Contains` scans that prefix range. Each page scans at most 10,000 metadata records, so sparse keyword matches may yield fewer than limit records or an empty page that still has `Next`. Pages do not share a snapshot.

```go
opts := etsdb.TableListOptions{
    Prefix:   "device-001.",
    Contains: "temperature",
    Order:    etsdb.TableOrderAsc,
    Limit:    200,
}

// Read page by page, retaining and returning the cursor.
for {
    page, err := db.ListTablesPage(ctx, opts)
    if err != nil { return err }
    for _, table := range page.Tables {
        if err := inspectTable(ctx, db, table); err != nil { return err }
    }
    if page.Next == "" { break }
    opts.Cursor = page.Next
}

// Alternatively, iterate with iter.Seq2; errors are the second yielded value.
for table, err := range db.IterTables(ctx, opts) {
    if err != nil { return err }
    if err := inspectTable(ctx, db, table); err != nil { return err }
}
```

For very large databases, use Database pagination or iterators. `db.ListTables(ctx)` returns the complete table-name list.

## Queries and streaming reads

Every public query must specify `Table`. `Tags` can select multiple series in the table, and `SeriesID` can narrow the selection to one series.

| Method | Return type | Purpose |
| --- | --- | --- |
| `Query(ctx, q)` | `*Result, error` | Streaming query grouped by series |
| `Count(ctx, q)` | `int64, error` | Number of output rows for the same conditions, without pagination |

`Query` is the only public general-purpose streaming query entry point. By default, it returns all matching samples in the time range. `QueryIter`, `QueryPoints`, and the old collection-based query APIs have been removed; the `Get` and `GetAt` convenience APIs remain.

```go
stream, err := db.Query(ctx, &etsdb.Query{
    Table: "telemetry",
    Fields: []etsdb.QueryField{{Name: "temperature"}},
})
if err != nil { return err }
for series, err := range stream.Series {
    if err != nil { return err }
    fmt.Println(series.SeriesID, series.Tags, series.Columns)
    for row, err := range series.Rows {
        if err != nil { return err }
        fmt.Println(row[0].ToValue(), row[1].ToValue())
    }
}
```

Series are returned in ascending SeriesID order, with rows ordered by time within each group. Raw queries support Reverse. `Limit` and `Offset` are nonnegative `int64` values: skip Offset rows across series, then return at most Limit rows. Offset defaults to zero, and Limit zero means unlimited. Each group contains Table, SeriesID, complete Tags, and Columns; rows do not repeat series_id. Without Fields, raw-query columns are `time` followed by the table schema at query start, ordered by field name. Specifying Fields uses projection order; aggregation columns are `time` followed by the aggregate columns.

```go
stream, err := db.Query(ctx, &etsdb.Query{
    Table: "telemetry",
    Offset: 100,
    Limit: 50,
})
```

Pagination follows this combined series/time order, rather than applying independently to every series. Groups entirely skipped by Offset are omitted. Skipping remains streaming without preallocating result memory from Limit or Offset, but deep pagination still traverses skipped records. Use cursors for consecutive pages. Pagination follows live traversal semantics; concurrent changes can affect page positions.

Consume the current group's Rows inside the outer iteration before moving to the next group. Both iterators are single-use, and a group's Rows cannot be read after leaving it. An inner break skips that group's remaining rows; an outer break ends the query. Context cancellation also applies. No lock or transaction is held while yielding to the caller.

```go
result, err := stream.Collect() // Collect a small result set at once
// result.Series[i]: Table, SeriesID, Tags, Columns, Values
```

Collect consumes the entire stream and uses memory proportional to result size. On error, it returns the partial result collected so far and the error. Streaming retains only matching-series metadata and necessary read state; memory does not grow with the total historical record count. A matching series may have no rows in the selected time range.

## Tabular output and field selection

```go
type CollectedResult struct {
    Series []CollectedSeries
}
type CollectedSeries struct {
    Table    string
    SeriesID string
    Tags     map[string]string
    Columns  []string
    Values   [][]point.Value
}
```

Tags are stored once per group. Columns starts with time and then follows Query.Fields order. For example:

```json
{"series":[{
  "table":"telemetry",
  "series_id":"<series hash>",
  "tags":{"device_id":"pump-001"},
  "columns":["time","temperature_avg","temperature_max"],
  "values":[["2026-12-11T08:00:00Z",24.2,27.1]]
}]}
```

For raw queries, use `Fields: []etsdb.QueryField{{Name: "temperature"}, {Name: "metadata.line", Alias: "line"}}` to project fields. `Name` is literal: `metadata.line` is one field name, not a nested path. Raw fields retain their names by default.

Missing fields use `KindNull`, and the time column uses `KindTime`. Read `I`, `F`, `S`, `T`, etc. according to `Kind`, or call `ToValue()` for native Go values; integers remain `int64`. `json.Marshal(result)` emits native tabular JSON. To serialize a cell alone, use `json.Marshal(cell.ToValue())`.

## Downsampling

`Query.Since` and `Query.Until` are `*time.Time`. All time ranges are `[Since, Until)`: Since is included, Until excluded. `nil` leaves that side unbounded; both nil query all time. Providing both requires `Since < Until`. An explicit zero time is not a missing bound and is checked against the representable range at the database precision. Streaming queries copy their time bounds; changing the original pointers after return does not change the query.

Setting a positive `Interval time.Duration` enables fixed-window downsampling. A finite `Since < Until` range and ascending order are required. Windows start at Since, use `[start, end)`, and the last may be shorter than Interval. Processing proceeds block by block. For clean compressed blocks entirely inside one aggregate window, count/min/max/spread use block summaries and first/last decode only the relevant fields. Boundary blocks and windows with deltas or deletion markers fall back to per-sample processing. sum/avg/mean/stddev/median preserve sample order to retain summation and overflow semantics.

With zero `Interval` and aggregate functions in `Fields`, the selected range is treated as one window, producing one aggregate result per series. Explicit `Since` and `Until` define the range; omitted bounds are inferred from valid samples of the selected fields. Without aggregate fields, zero `Interval` still requests raw records.

count/first/last support all scalar types. avg/mean/min/max/sum/spread/stddev/median require numeric fields. Go callers use `etsdb.AggregateAvg`; HTTP also accepts `mean`. Integer min/max/sum/spread preserve int64, and integer sum/spread overflow returns an error. stddev is sample standard deviation and returns null with fewer than two numeric samples. median averages the middle two values for even sample counts. Exact median sorts samples and buffers at most 1,000,000 numeric samples by default; adjust Query.MaxMedianSamples as needed. Exceeding it returns ErrQueryLimitExceeded. Aggregate is configured per field and supports `avg`, `mean`, `min`, `max`, `sum`, `spread`, `stddev`, `median`, `count`, `first`, and `last`. A field may occur multiple times. Default output names are `field_aggregate`, such as `temperature_avg`; Alias overrides them. Output column names must be unique.

QueryField.Transform optionally configures `diff`, `derivative`, `non_negative_diff`, or `non_negative_derivative`. HTTP also accepts `difference` and `non_negative_difference`; default column names retain the requested spelling. Transformations apply to raw samples or after aggregation and Fill, such as taking differences of averages. diff subtracts the previous valid value from the current value. derivative normalizes by actual elapsed time to a rate per unit; the default is per second for raw samples and per Interval for aggregates. State is independent per series. The first valid point establishes a reference and emits no result; missing values do not reset it. Queries run in ascending order and use the current sample/window timestamp for output. A non_negative transform omits its value when the difference is negative, then uses the current value as the next reference. Rows with all transformed output fields empty are omitted. Offset, Limit, and Count apply after filtering. HTTP transform units are duration strings, such as `"1m"`.

Aggregation is independent per series and does not merge devices with different Tags. Results are ordered by series and window time. Aggregation and filling precede Offset and Limit. Source samples are consumed incrementally, without first collecting all of them in memory.

`Query.Fill` replaces the former empty-window flag and applies to fixed-window downsampling or whole-range aggregation:

| Fill | Behavior |
| --- | --- |
| `FillNone` (default) | Omit windows where all selected fields are missing |
| `FillNull` | Include windows, using null for missing aggregates; empty count results are integer zero |
| `FillNumber` | Use `FillValue` for missing aggregates, including count columns with no valid samples |
| `FillPrevious` | Reuse the preceding actual valid value of the same aggregate column in the same series; null if absent |
| `FillLinear` | Interpolate between preceding and following actual valid aggregate values; never extrapolate, and use null if either endpoint is absent |

`FillNumber` requires `FillValue any` containing a native integer, floating-point value, or `json.Number`, such as `FillValue: 0`, `FillValue: int64(0)`, or `FillValue: 0.5`. nil means unset and differs from numeric zero. Query and Count share validation and convert the value once into a private numeric value at entry. Strings, booleans, containers, pointers including typed nil, point.Value, non-finite floats, and integers outside int64 are rejected. Integers preserve int64 precision and floats become float64. Mutating the query after Query returns does not alter the stream's fill value. `FillLinear` interpolation returns floats while actual aggregate values retain their original types. These two fill modes require numeric output columns. For string, boolean, and time fields, use count aggregation or null/previous filling. Filling is independent per column, does not treat zero as missing, does not cross series, and does not read reference values outside Since/Until.

Linear interpolation uses a separate sparse aggregate cursor for each output column, retaining only the two adjacent reference values and active decoded blocks instead of buffering an entire gap. It may require repeated scans. Memory grows with selected-column count and active-block size, not the number of empty windows. Filled rows participate in pagination; no result group is created when no series matches.

```go
q := &etsdb.Query{
    Table: "telemetry", Since: &since, Until: &until,
    Interval: time.Minute, Fill: etsdb.FillPrevious,
    Fields: []etsdb.QueryField{{Name: "temperature", Aggregate: etsdb.AggregateAvg}},
    Offset: 100, Limit: 50,
}
total, err := db.Count(ctx, q) // Ignores Limit, Offset, and Reverse
```

Count uses the same Table, Tags, SeriesID, time range, Fields, Interval, and Fill conditions. Raw queries count sample rows; downsampled queries count filled window rows, counting different series at the same time separately. With Transform, Count counts after transformation and empty-row filtering, so it actually computes aggregates and transformations and observes the median buffer limit. Without Transform, non-none filling computes the number of windows directly for matching series; none checks valid-sample distribution in selected fields without calculating sum/avg and similar numeric aggregates. Overflow of the total int64 count returns an error. Count and Query are independent live reads; concurrent changes can affect their results, and they do not share a snapshot.

The Go API uses fixed durations such as `5*time.Minute`. `etsdb.ParseInterval("1w")` parses integer duration combinations such as `1h30m`, plus `d` and `w`. A day is always 24 hours and a week seven days; calendar months and years are unsupported.

To read one exact stored timestamp, query a range one precision unit wide:

```go
since := ts.Truncate(db.TimestampResolution())
until := since.Add(db.TimestampResolution())
result, err := db.Query(ctx, &etsdb.Query{
    Table: "telemetry", Tags: tags,
    Since: &since, Until: &until,
})
```

No match returns an empty result. Multiple matching series are returned separately. Tags is a partial filter; use SeriesID when exact identification is needed.

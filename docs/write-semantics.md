# Write semantics

English | [简体中文](write-semantics.zh-CN.md)

This guide explains duplicate-point merging and how to distinguish samples with tags or timestamps.

## Duplicate-point writes

Within a Database, points are identical when **the Table, complete tag set, and timestamp truncated to the database precision are identical**. Tag order does not affect identity. Adding, removing, or changing any tag creates a different series. For example, at millisecond precision, both `08:00:00.123100Z` and `08:00:00.123900Z` become `08:00:00.123Z` and merge when written to the same series.

Duplicate points merge by field, leaving one sample at that timestamp in the series. `Write`, `WriteBatch`, and the [HTTP write API](http-api.md#duplicate-point-writes) use the same rules:

| Incoming write | Effect on an existing sample |
| --- | --- |
| Field omitted | Keep its existing value |
| Non-null value for an existing field | Update its value; the type must still match the table schema |
| New field name with a non-null value | Add the field and preserve other existing fields |
| `nil`, or `null` in HTTP JSON | Treat as missing, preserve the existing value, and do not establish a new field type |
| `0`, `false`, or an empty string | Update the field with this valid value |
| Top-level Fields is `nil` or an empty map | Preserve fields of an existing point; create an empty-field sample if the point does not exist |

This example assumes the point does not exist initially. Both writes use identical tags and timestamps:

```go
tags := map[string]string{"device_id": "pump-001"}
ts := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)

if err := db.Write(ctx, "telemetry", tags, ts, map[string]any{
    "temperature": 20.0, "humidity": 60.0, "enabled": true, "state": "running",
}); err != nil { return err }

if err := db.Write(ctx, "telemetry", tags, ts, map[string]any{
    "temperature": 21.0, "humidity": nil, "pressure": 1.2,
    "enabled": false, "state": "",
}); err != nil { return err }
```

The resulting fields are:

```json
{"temperature":21.0,"humidity":60.0,"pressure":1.2,"enabled":false,"state":""}
```

Within one `WriteBatch`, duplicate points merge in input order: **the last non-null value wins separately for each field**, before merging with the committed visible sample. For example, given `{temperature: 21.0, humidity: 60.0}`, a batch writing `{temperature: 22.0}`, `{humidity: 65.0}`, then `{temperature: nil}` produces `{temperature: 22.0, humidity: 65.0}`. A type conflict, expired sample, or other write error in any record fails the entire batch.

Merging and commit are atomic. Concurrent updates to different fields do not lose each other's values; updates to the same field follow actual commit order. Samples deleted by `Delete` or `Truncate` do not participate in merging. Writing again at that timestamp starts with the incoming fields, subject to the table's field-type constraints. Fields removed by whole-row overwrites in older versions are not recovered.

### Keeping two samples

To preserve the fields and values of both writes, distinguish the points using either method below. These approaches follow the [InfluxDB duplicate-point guidance](https://docs.influxdata.com/influxdb/v2/write-data/best-practices/duplicate-points/); ETSDB timestamps must differ at the database precision, and its `nil` / `null` behavior follows the rules above.

| Method | Example | Stored result |
| --- | --- | --- |
| Add a distinguishing tag | At the same time, use `{device_id: "pump-001", uniq: "1"}` and `{device_id: "pump-001", uniq: "2"}` | One point in each of two series |
| Use different timestamps | With millisecond precision and identical tags, write at `08:00:00.000Z` and `08:00:00.001Z` | Two points in one series |

You can add `uniq` only to the new point so its complete tag set differs from the original. Each new tag combination adds series and tag-index overhead; choose based on your data model. Adding a Field alone does not change point identity.

When adjusting timestamps, the two values must remain different after truncation to the database precision. Add one precision unit, for example:

```go
nextTS := ts.Add(db.TimestampResolution())
if err := db.Write(ctx, "telemetry", tags, nextTS, map[string]any{
    "temperature": 22.0,
}); err != nil { return err }
```

The units for `ns`, `us`, `ms`, and `s` are one nanosecond, microsecond, millisecond, and second respectively. Do not blindly add one nanosecond: coarser precision may still merge the points. Ensure the adjusted timestamp is unoccupied, and reuse the same timestamp and complete tags on retries to avoid creating extra samples.

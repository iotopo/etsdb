# 写入语义

[English](write-semantics.md) | 简体中文

本文说明重复点合并规则，以及如何通过标签或时间戳区分采样。

## 重复点写入

在同一个 Database 中，**Table 相同、完整 Tags 集合相同、按数据库精度截断后的时间戳相同**，就视为同一个点。Tags 的排列顺序不影响身份；增加、删除或改变任一标签会形成另一条序列。例如毫秒精度下，`08:00:00.123100Z` 和 `08:00:00.123900Z` 都会落在 `08:00:00.123Z`，对同一序列写入时会合并。

重复点按字段合并，同一序列在该时间戳仍只有一条采样。`Write`、`WriteBatch` 以及 [HTTP 写入接口](http-api.zh-CN.md#重复点写入) 使用相同规则：

| 本次写入 | 对已有采样的影响 |
| --- | --- |
| 未提供某个字段 | 保留该字段的旧值 |
| 提供同名字段的非空值 | 用新值更新该字段，类型仍须与表 schema 一致 |
| 提供新的字段名及非空值 | 增加该字段，保留其他已有字段 |
| 字段值为 `nil`，或 HTTP JSON 的 `null` | 按缺失处理，保留旧值，不建立新的字段类型 |
| 字段值为 `0`、`false` 或空字符串 | 作为有效值更新对应字段 |
| 顶层 Fields 为 `nil` 或空 map | 已有点的字段保持不变；原本不存在的点会写入一条空字段采样 |

以下示例假定该点原本不存在，两次写入使用相同的 Tags 和时间戳：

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

最终该点的字段为：

```json
{"temperature":21.0,"humidity":60.0,"pressure":1.2,"enabled":false,"state":""}
```

同一 `WriteBatch` 中的重复点按记录输入顺序合并，**每个字段分别以最后一个非空值为准**，再与已提交的可见采样合并。例如已有 `{temperature: 21.0, humidity: 60.0}`，批内依次写入 `{temperature: 22.0}`、`{humidity: 65.0}`、`{temperature: nil}`，最终为 `{temperature: 22.0, humidity: 65.0}`。批内任一记录发生类型冲突、过期或其他写入错误时，整个批次失败。

合并与提交原子执行，并发补写不同字段不会互相丢失；不同请求更新同名字段时，以实际提交顺序为准。已通过 `Delete` 或 `Truncate` 删除的旧采样不参与合并，再次向相同时间点写入会从本次字段重新开始。表 schema 的字段类型约束仍然生效。升级前已被旧版整行覆盖清掉的字段不会恢复。

### 保留两条采样

如果需要保留两次写入各自的字段和值，可以通过以下任一方式区分点。这与 [InfluxDB 的重复点处理说明](https://docs.influxdata.com/influxdb/v2/write-data/best-practices/duplicate-points/) 中的做法一致；ETSDB 的时间戳须按数据库精度区分，`nil` / `null` 的处理以本节规则为准。

| 方式 | 示例 | 存储结果 |
| --- | --- | --- |
| 增加区分标签 | 同一时刻分别使用 `{device_id: "pump-001", uniq: "1"}` 和 `{device_id: "pump-001", uniq: "2"}` | 两条不同序列各保存一个点 |
| 使用不同时间戳 | 毫秒精度下，同一 Tags 分别写入 `08:00:00.000Z` 和 `08:00:00.001Z` | 同一序列保存两个点 |

增加区分标签时，也可以只给新点增加 `uniq`，使它与原点的完整 Tags 集合不同。每种新标签组合都会增加序列和标签索引开销，应根据数据模型选择；仅增加一个 Field 不会改变点的身份。

调整时间戳时，两条采样按数据库精度截断后必须不同。在原时间戳上增加一个精度单位即可，例如：

```go
nextTS := ts.Add(db.TimestampResolution())
if err := db.Write(ctx, "telemetry", tags, nextTS, map[string]any{
    "temperature": 22.0,
}); err != nil { return err }
```

`ns`、`us`、`ms`、`s` 精度对应的单位分别为 1 纳秒、1 微秒、1 毫秒和 1 秒。不要直接照搬增加 1 纳秒的示例：在较粗精度下，它可能仍与原点合并。还应确保调整后的时间戳未被其他采样占用，并在重试时复用同一时间戳和完整 Tags，避免产生额外采样。

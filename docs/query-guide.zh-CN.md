# 查询与表名操作

[English](query-guide.md) | 简体中文

本指南补充 README 中的查询、聚合和表名分页说明。


## 表名分页与迭代

`ListTablesPage` 从有序表元数据中读取一页，`IterTables` 返回 `iter.Seq2[string, error]`，可直接用于 Go range 循环。前缀查询可定位表名范围；`Contains` 会扫描前缀范围。每次分页最多扫描 10,000 条元数据，所以关键字匹配稀疏时，一页可能少于 limit 或为空，但仍带有 `Next`。分页之间不共享快照。

```go
opts := etsdb.TableListOptions{
    Prefix:   "device-001.",
    Contains: "temperature",
    Order:    etsdb.TableOrderAsc,
    Limit:    200,
}

// 逐页读取，需要自行保留并传回游标。
for {
    page, err := db.ListTablesPage(ctx, opts)
    if err != nil { return err }
    for _, table := range page.Tables {
        if err := inspectTable(ctx, db, table); err != nil { return err }
    }
    if page.Next == "" { break }
    opts.Cursor = page.Next
}

// 或使用 iter.Seq2 遍历，错误通过第二个返回值交付。
for table, err := range db.IterTables(ctx, opts) {
    if err != nil { return err }
    if err := inspectTable(ctx, db, table); err != nil { return err }
}
```

超大库建议使用 Database 的分页或迭代器。完整表名列表可用 `db.ListTables(ctx)` 获取。

## 查询与流式读取

所有公开查询均须指定 `Table`；`Tags` 可选择同一张表中的多个序列，`SeriesID` 可进一步定位单条序列。

| 方法 | 返回值 | 用途 |
| --- | --- | --- |
| `Query(ctx, q)` | `*Result, error` | 按序列分组的流式查询 |
| `Count(ctx, q)` | `int64, error` | 同一条件下、不分页的输出行数 |

`Query` 是唯一公开的通用流式查询入口，默认返回时间范围内的全部匹配采样。`QueryIter`、`QueryPoints` 和旧的收集型查询接口已移除；`Get`、`GetAt` 便捷接口继续保留。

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

序列按 SeriesID 升序输出；组内按时间排序，原始查询支持 Reverse。`Limit` 和 `Offset` 均为 `int64`，不能为负数：先跨序列跳过 Offset 行，再返回最多 Limit 行；Offset 默认为 0，Limit 为 0 表示不限制。每组带 Table、SeriesID、完整 Tags、Columns，行中不重复包含 series_id。普通查询不指定 Fields 时，列为 `time` 加查询开始时的 Table schema 字段，字段按名称排序；指定字段后按投影顺序，聚合查询为 `time` 加聚合列。

```go
stream, err := db.Query(ctx, &etsdb.Query{
    Table: "telemetry",
    Offset: 100,
    Limit: 50,
})
```

分页按上述序列与时间顺序计算，不是对每个序列单独应用；完全被 Offset 跳过的组不输出。跳过过程保持流式读取，不按 Limit 或 Offset 预分配结果内存，但深分页仍需遍历被跳过的记录，连续翻页建议使用游标。分页沿用实时遍历语义，多次查询之间的数据变更可能影响页的位置。

在外层迭代中消费当前组的 Rows，再进入下一组。两个迭代器都只允许消费一次；离开当前组后不能再读取其 Rows。内层 break 跳过该组余下记录，外层 break 结束查询；context 取消同样生效。yield 期间不持有锁或事务。

```go
result, err := stream.Collect() // 小结果集一次收集
// result.Series[i]: Table, SeriesID, Tags, Columns, Values
```

Collect 消费整个 stream，内存随结果数量增长。出错时返回已经收集的部分结果及错误。流式接口只保留匹配序列元数据和必要读取状态，内存不随历史记录总数增长。某个匹配序列在时间范围内可能没有记录，此时该组 Rows 为空。

## 表格输出与字段选择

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

标签在每组保存一次，Columns 第一列为 time，后续按 Query.Fields 顺序输出。例如：

```json
{"series":[{
  "table":"telemetry",
  "series_id":"<series hash>",
  "tags":{"device_id":"pump-001"},
  "columns":["time","temperature_avg","temperature_max"],
  "values":[["2026-12-11T08:00:00Z",24.2,27.1]]
}]}
```

普通查询可使用 `Fields: []etsdb.QueryField{{Name: "temperature"}, {Name: "metadata.line", Alias: "line"}}` 投影字段。`Name` 为字面字段名，例如 `metadata.line` 是单独字段，不会解析为嵌套路径；普通字段默认输出原名。

缺失字段用 `KindNull`，时间列用 `KindTime`。根据 `Kind` 读取 `I`、`F`、`S`、`T` 等字段，或用 `ToValue()` 转为原生 Go 值；整数保留为 `int64`。`json.Marshal(result)` 自动输出原生表格 JSON；单独序列化单元格时使用 `json.Marshal(cell.ToValue())`。

## 降采样

`Query.Since` 和 `Query.Until` 均为 `*time.Time`，时间范围统一为 `[Since, Until)`：包含 Since，不包含 Until。`nil` 表示该侧不设边界，两者均为 nil 时查询所有时间；同时提供时必须满足 `Since < Until`。显式传入零值时间不表示缺省，仍按数据库时间精度检查其可表示范围。流式查询会复制时间边界，返回后修改原指针不会改变本次查询。

在同一个 Query 中设置正值 `Interval time.Duration` 即启用固定窗口降采样。必须给出有限的 `Since < Until` 时间范围并使用升序。窗口从 Since 开始，采用 `[start, end)`，最后一个窗口可不足 Interval。降采样逐块处理；干净压缩块完全落在单个聚合窗口时，count/min/max/spread 使用块摘要，first/last 只需解码相应字段。边界块、有增量或删除标记的窗口回退到逐样本处理；sum/avg/mean/stddev/median 保持逐样本顺序，避免改变求和与溢出语义。

当 `Interval` 为零且 `Fields` 指定了聚合函数时，引擎会把选定范围作为一个整体，每条序列输出一个聚合结果。显式提供 `Since`、`Until` 时使用该范围；省略一侧或两侧边界时，引擎根据所选字段的有效采样推断范围。没有聚合字段时，`Interval` 为零仍表示查询原始记录。

count/first/last 支持所有标量；avg/mean/min/max/sum/spread/stddev/median 要求数值字段。Go 调用使用 `etsdb.AggregateAvg`，HTTP 也接受 `mean`。整数 min/max/sum/spread 保留 int64，整数 sum/spread 溢出报错。stddev 使用样本标准差，少于两个数值样本时结果为 null；median 对偶数样本取中间两值的平均。median 精确排序，默认最多缓存 1,000,000 个数值样本，可通过 Query.MaxMedianSamples 调整，超限返回 ErrQueryLimitExceeded。每个字段单独配置 Aggregate，支持 `avg`、`mean`、`min`、`max`、`sum`、`spread`、`stddev`、`median`、`count`、`first`、`last`。同一字段可出现多次；默认输出名为 `字段名_聚合名`，例如 `temperature_avg`，Alias 可覆盖名称。输出列名必须唯一。

QueryField.Transform 可选配置 `diff`、`derivative`、`non_negative_diff` 和 `non_negative_derivative`。HTTP 也接受 `difference` 和 `non_negative_difference`，默认列名沿用请求中的名称。它可以直接变换原始采样，也可以在聚合和 Fill 后变换结果，例如求平均后再求差。diff 求当前值减前一个有效值；derivative 按实际时间差折算为每单位速率，原始采样默认每秒，聚合结果默认每个 Interval。变换按序列独立计算，首个有效点作为参考值且不产生结果；缺失值不会重置参考值。查询按升序处理，输出采用当前采样或当前窗口的时间。non_negative 在负差时省略该变换值，并继续用当前值作为后续比较基准。变换后全部输出字段均为空的行不返回；Offset、Limit 和 Count 根据过滤后的结果执行。HTTP 的 Transform 单位使用时长字符串（例如 `"1m"`）。

聚合按序列独立计算，不会合并不同 Tags 的设备。结果按序列、窗口时间输出，先聚合和填充，再应用 Offset 和 Limit。计算逐条消费源数据，不先把所有采样收集到内存。

`Query.Fill` 替代原来的空窗口开关，用于固定窗口降采样或全范围聚合：

| Fill | 行为 |
| --- | --- |
| `FillNone`（默认） | 不输出所有所选字段都缺失的窗口 |
| `FillNull` | 补齐窗口，缺失聚合值为 null；count 的空结果为整数 0 |
| `FillNumber` | 缺失聚合值使用 `FillValue`，包括没有有效采样的 count 列 |
| `FillPrevious` | 同一序列、同一聚合列使用前一个实际有效值，缺少前值时为 null |
| `FillLinear` | 用前后实际有效聚合值线性插值，不外推，缺少任一端时为 null |

`FillNumber` 必须设置 `FillValue any`，直接传入原生整数、浮点数或 `json.Number`，例如 `FillValue: 0`、`FillValue: int64(0)` 或 `FillValue: 0.5`。nil 表示未设置，与数值 0 区分。Query 和 Count 共用校验，在入口转换一次为私有数值；字符串、布尔、容器、指针（含 typed nil）、point.Value、非有限浮点数及超出 int64 的整数均被拒绝。整数保留 int64 精度，浮点数转为 float64；调用方在 Query 返回后修改查询对象不会改变已创建流的填充值。`FillLinear` 的插值结果为 float，原始聚合值保留原类型。这两种模式只允许数值输出列；对字符串、布尔和时间字段可用 count 聚合，或选择 null/previous 填充。填充按列独立进行，不把 0 当成缺失值，不跨序列，也不读取 Since 之前或 Until 之后的参考值。

线性插值每个输出列使用独立的稀疏聚合游标，仅保留相邻两个参考值及活动解码块，不缓存整个缺口；代价是可能重复扫描。其内存随所选列数与活动块大小增长，不随空窗口数量增长。所有补出的行都参与分页；没有匹配序列时不创建结果组。

```go
q := &etsdb.Query{
    Table: "telemetry", Since: &since, Until: &until,
    Interval: time.Minute, Fill: etsdb.FillPrevious,
    Fields: []etsdb.QueryField{{Name: "temperature", Aggregate: etsdb.AggregateAvg}},
    Offset: 100, Limit: 50,
}
total, err := db.Count(ctx, q) // 忽略 Limit、Offset、Reverse
```

Count 使用同一 Table、Tags、SeriesID、时间范围、Fields、Interval 和 Fill 条件。普通查询统计采样行；降采样统计填充后的窗口行，同一时间的不同序列分别计数。含 Transform 时，Count 按变换和空行过滤后的结果行数计数，因而会实际计算聚合与变换，并遵守 median 缓存上限。无 Transform 的非 none 填充直接计算匹配序列的窗口数；none 模式只检查所选字段的有效采样分布，不执行 sum/avg 等数值计算。返回总数溢出 int64 时报错。Count 和 Query 是两次独立实时读取，并发变更可能影响结果，Count 不提供与 Query 共享的快照。

Go API 使用 `5*time.Minute` 等固定时长。`etsdb.ParseInterval("1w")` 可转换字符串，支持整数时长组合（如 `1h30m`）及 `d`、`w`，一天固定为 24 小时，一周为 7 天；不支持自然月或年。

精确读取某个存储时间点时，使用一个时间精度单位的查询区间：

```go
since := ts.Truncate(db.TimestampResolution())
until := since.Add(db.TimestampResolution())
result, err := db.Query(ctx, &etsdb.Query{
    Table: "telemetry", Tags: tags,
    Since: &since, Until: &until,
})
```

未命中时返回空结果，命中多个序列时分别返回各序列；Tags 是部分匹配条件，必要时使用 SeriesID 精确定位。

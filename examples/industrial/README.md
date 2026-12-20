# 工业传感器示例

```sh
go run ./examples/industrial -precision ms -data-dir ./data/industrial
```

使用独立的 Badger 数据目录，`readings` 表保存单指标采样，Tags 中的 `device_id`、`line`、`metric` 区分设备和指标；`telemetry` 表保存多字段设备快照。示例写入 360 条指标采样和 60 条设备快照，展示最新值、指定时刻、时间范围、标签筛选和流式降采样。

当前数据库保留期为 30 天，数据库精度可选择 ns/us/ms/s。重新打开时采用持久化的精度。重复运行追加新的时间采样。

查询均指定 Table。普通查询默认读取范围内全部采样；降采样设置 Interval，并为每个字段选择 Aggregate。每组携带 Table、SeriesID 和 Tags；第一列为 time，随后为字段，单元格类型为 point.Value，可通过 ToValue() 获取原生值。

`downsample.go` 封装了按设备、指标和质量标签筛选的流式降采样，`downsample_test.go` 验证窗口边界、标签隔离和空窗口。

时间分区由核心库自动管理，默认时长按保留期确定。跨分区查询和降采样自动合并结果；批量写入必须位于同一分区。自动保留期清理只删除整体过期的分区。

示例使用 `OpenOrCreate` 打开一个 Store，再用 `CreateDatabaseIfNotExist` 绑定逻辑库。Database 创建参数仅首次生效，已有精度、压缩窗口和保留期从元数据加载。

字段仅支持标量及 null，同一 Table 内同名字段类型固定。默认查询输出 time 加按名称排序的 schema 字段；显式 fields 按请求顺序投影。后台自动合并列块，可使用核心库的 Compact 手动触发。

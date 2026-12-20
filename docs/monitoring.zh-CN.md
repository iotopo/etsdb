# ETSDB 指标监测

[English](monitoring.md) | 简体中文

## API 与配置

`Store.Stats()` 返回 RunID、OpenedAt、SnapshotAt、Uptime、Closed、Databases、DeletingDatabases、Operations、Capacity、Cache、Maintenance、Backup、Monitor。`Database.Stats()` 返回 ID、Name、State、System、Closed、RunID、SnapshotAt、Operations、Storage、Maintenance。Operations 的键固定为 write/write_batch/query/count/get/get_at，值为 OperationStats。返回的 map、直方图边界和桶均为独立副本。

Stats 不扫描数据或磁盘。容量每 60 秒更新，初次采集前 Valid=false；ObservedAt 为实际观测时间，不是历史行的采样时间。并发快照不承诺跨指标事务一致性。关闭后可读累计快照；配置修改返回 ErrClosed。

```go
cfg := etsdb.DefaultMonitoringConfig() // 开启历史，10 秒，7 天
cfg.Enabled = false
engine, err := etsdb.OpenOrCreate("./data", etsdb.Options{Monitoring: &cfg})
if err != nil { return err }
defer engine.Close(context.Background())
cfg = engine.MonitoringConfig()
cfg.Enabled = true
cfg.Interval = 30 * time.Second
cfg.Retention = 14 * 24 * time.Hour
if err := engine.SetMonitoringConfig(ctx, cfg); err != nil { return err }
```

配置完整替换并持久化，重开优先使用已有值；nil 只在首次初始化选择默认值。Interval >= 1 秒，Retention >= Interval，不提供无限保留。非法配置不生效；监测配置与系统库保留期同事务提交，失败不发布。修改周期重置计时，已开始的一轮允许完成。Enabled=false 不清空历史、不关闭实时统计；全局 Retention.Paused 仍控制自动过期清理。缩短保留期立即过滤后续查询，物理清理分批完成；延长不恢复已经过期的数据。

## 统计口径

累计值随本次 Store 打开重置，run_id 每次变化；不能跨运行段求差。Store 业务及维护累计计数独立维护，不随删库下降；同名重建使用新 Database ID。错误文本只在实时 LastError 和限频日志，不进入历史字段或 Tags。

Write/WriteBatch 每次公开调用只计一次。submitted 为输入记录数，committed 在整个事务成功后增加；重复时间点和覆盖写按输入记录计，不表示存量增长；空批次是成功调用、提交零条。

Query 返回只表示准备完成，首次消费外层迭代器才增加 streams_started/active，退出减一。未消费结果不追踪。completed/stopped/canceled/errors 互斥，准备失败同时增加 prepare_errors 与 errors。Limit 达成是 completed；跳过组或提前 break 是 stopped；执行错误优先于取消和停止。重复消费仍报单次迭代错误，不产生第二次统计。返回行不含 Offset 跳过行；Count 数值不算返回行；Get/GetAt 内部遍历不计 Query。

Query 迭代耗时包含调用方 yield 中处理结果的时间，明确是墙钟而非纯引擎执行时间。返回行数在查询局部累计，退出后汇总，在途查询可能尚未发布返回量。

LatencyStats.Bounds 为 1/5/10/50/100/500ms、1/5/10/30/60s；Buckets 为对应 <= 上界的累计桶及最后的 +Inf。Count/SumNS 累计。写入、同步读取、备份统计整次调用耗时，Query 分别提供 PrepareLatency/Latency。并发读原子值可能短暂不一致，静止时 Count 等于 +Inf。

## 系统库与指标字典

`_internal` 固定纳秒精度、1 小时压缩窗口。ListDatabases 含 System=true。允许打开、查询、schema 读取；创建同名库、Write/WriteBatch、Delete、DropTable、DropDatabase、直接 SetRetention 和公开 Compact 返回 ErrSystemDatabase；内部任务使用私有入口。

每行公共字段：run_id string、schema_version int64（当前 1）、sample_seq int64、overflow bool；time 为采样时间。整数统一 int64，uint64 超出范围饱和到 MaxInt64 并标记 overflow，不可继续可靠求速率。时间字段使用 time.Time，bool 保留 bool；零值的最近任务时间不写入。

数据库级 Tags 为 scope=database、database_id、database；Store 操作汇总和维护用 scope=store；另外使用固定 operation/task。run_id、设备、SeriesID、路径、查询文本和错误均不作为 Tag。database 表包含系统库空间，但不生成系统库业务、压缩和清理系列。

### 容量及缓存

| 表 | 字段 |
| --- | --- |
| store | uptime_ns、databases（含删除中业务库）、deleting_databases、lsm_bytes、value_log_bytes、table_estimated_bytes、unattributed_estimated_bytes、observed_at、valid |
| database | estimated_storage_bytes、matched_ssts、observed_at、valid |
| cache | hits_total、misses_total、decoded_columns_total、used_bytes、capacity_bytes |

每轮只获取一次 Tables()；SST 首尾 key 均在同一有效 namespace 才归属该库，其他计入 unattributed。各库估算加 unattributed 等于该轮 table_estimated_bytes，不要求等于 LSM+ValueLog 文件总量。

此口径与当前 Badger EstimateSize(prefix) 一致：不含未刷盘内存数据，混合 SST 漏计，零值不表示空库，压缩后可跳变。OnDiskSize 含归属该 SST 的 ValueLog 记录长度，不是完整 ValueLog/WAL 文件大小，不包含全部垃圾与共享开销；不能用于精确计费或硬配额。不做逐 key 扫描、不读完整 value、不固定长读版本。

### 读写与延迟

write/query 使用相同字段，不适用项为零：

| 字段 | 含义 |
| --- | --- |
| requests_total、success_total、errors_total | 公开调用总数、成功和失败 |
| submitted_records_total、committed_records_total | 写入输入与成功提交记录数 |
| active | 当前调用或正在消费的 Query 数 |
| prepare_errors_total、prepare_duration_ns_total | Query 准备错误与累计墙钟 |
| streams_started_total | 已开始消费的 Query 数 |
| completed_total、stopped_total、canceled_total | 正常完成、提前停止、取消；同步读取使用完成/取消 |
| returned_rows_total、returned_series_total | 对外暴露的行/序列；Get 点算一行，Count 不算行 |
| duration_ns_total、iteration_duration_ns_total | 同步调用累计耗时、Query 迭代累计墙钟 |

write 的 operation=write/write_batch；query 的 operation=query/count/get/get_at。两者都有 Store 汇总及各业务库系列。

latency 的 operation=write/write_batch/query/query_prepare/count/get/get_at/backup；query 是迭代，query_prepare 是准备，backup 用 scope=store。字段为 count_total、sum_ns_total、bucket_<上界纳秒>_ns_total、bucket_inf_total。

### 压缩与维护

compaction 按业务库：

- 累计：runs_total、errors_total、windows_total、rows_total、input_bytes_total、output_bytes_total、budget_exhaustions_total、duration_ns_total。
- 调度/读取/回收累计：deferred_windows_total、pressure_windows_total、max_delay_windows_total、skipped_block_rows_total、materialized_block_columns_total、staged_transactions_total、reclaim_transactions_total、reclaimed_keys_total、reclaim_scanned_keys_total、reclaim_scanned_bytes_total。
- 阶段累计纳秒：phases_freeze_ns_total、phases_scan_and_buffer_ns_total、phases_encode_ns_total、phases_stage_ns_total、phases_publish_ns_total、phases_reclaim_ns_total。
- 当前及最近观测：running bool、pending_windows、delete_markers、retired_generations、last_started、last_finished。积压沿用维护统计刷新时机，不在 Stats 中重扫。

maintenance 不适用字段不写：

| task / scope | 字段 |
| --- | --- |
| retention / database | runs_total、errors_total、deleted_windows_total、budget_exhaustions_total、duration_ns_total、last_duration_ns、running、pending_work bool、last_started、last_finished |
| table_cleanup / database | runs_total、errors_total、deleted_keys_total、completed_total、duration_ns_total、running、pending int64、last_started、last_finished |
| database_cleanup / store | 同表清理，pending 是删除中库数 |
| value_log_gc / store | runs_total、errors_total、rewrites_total、no_rewrite_total、budget_exhaustions_total、duration_ns_total、last_duration_ns、running、last_started、last_finished |

共享缓存仅归 Store，Database.Stats 复用的 CompactionStats.Cache* 与 DecodedColumns 不填充，历史 compaction 省略。引擎容量、共享缓存及 Store 维护总负载包含系统库真实开销。维护计数和预算字段沿用任务语义，不是精确资源计费。

### 备份与采集

backup：started_total、completed_total、failed_total、canceled_total、duration_ns_total、bytes_written_total、running、last_success。bytes_written_total 仅累计成功备份 data.bin 大小，不含在途/失败文件。

monitor：attempts_total、success_total、errors_total、skipped_ticks_total、records_written_total、sample_duration_ns_total、last_success；附 enabled、interval_ns、retention_ns、groups、records。它是该轮最后写入的完成标记；groups/records 为该标记之前成功写入的批组/记录数。实时 success 在标记提交后增加，历史 success/耗时/最近成功允许滞后一轮。失败轮已提交记录仍计入 records_written_total。


## 查询示例、异常与兼容

```go
internal, err := engine.Database(ctx, "_internal")
if err != nil { return err }
result, err := internal.Query(ctx, &etsdb.Query{
    Table: "write",
    Tags: map[string]string{"scope": "database", "database": "factory", "operation": "write_batch"},
    Fields: []etsdb.QueryField{{Name: "run_id"}, {Name: "committed_records_total"}},
    Since: new(time.Now().Add(-time.Hour)), Until: new(time.Now()),
})
if err != nil { return err }
for series, err := range result.Series {
    if err != nil { return err }
    for row, err := range series.Rows {
        if err != nil { return err }
        fmt.Println(row)
    }
}
```

速率=同一 Database ID/run_id 下累计差值/实际时间差。重启、overflow、非正时间差、累计倒退时断开。错误率=Δerrors/Δrequests，命中率=Δhits/(Δhits+Δmisses)，分母为零返回无数据。P95/P99 根据桶差值估算，不对累计计数直接取平均，不平均分位数。

单个采样任务首次在一个周期后运行，单轮有 1 秒协作式 context 预算；同步锁等待和已开始的提交不承诺强制中断。处理落后的时隙不补采，不积压无限重试。按数据库分组、每批最多 16 条原子写入；失败即停止本轮、已提交部分保留。跨表完整轮次按 run_id/sample_seq 匹配 monitor 完成标记。

每轮先持久化时间高水位，再写采样；取 max(当前 UTC 纳秒, 高水位+1)。高水位覆盖部分失败轮次，防止重启或回拨覆盖历史。关闭取消并等待采集，不强制最后落库。运行时采集失败不阻断业务，实时 API 保留错误、最近成功和计数；采集错误日志最多每分钟一次。

备份含已提交历史和配置，恢复阶段不采样；恢复后正常打开使用新 run_id，内存计数归零。兼容格式范围内的旧备份无监测元数据也可恢复，下次正常打开初始化系统库。已有普通业务 `_internal` 返回 ErrSystemDatabaseConflict，不接管、迁移或删除；需先使用旧版本导出并更名。

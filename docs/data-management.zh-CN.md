# 数据管理

[English](data-management.md) | 简体中文

本指南说明删除、清空、保留期和后台清理行为。


## 最新值、指定时刻和删除

| 方法 | 说明 |
| --- | --- |
| `Get(ctx, table, tags...)` | 返回匹配序列中最新的一条采样 |
| `GetAt(ctx, table, at, tags...)` | 返回不晚于 at 的最新采样 |
| `Delete(ctx, DeleteOptions)` | 按可选的 `[Since,Until)`、Tags 和 SeriesID 逻辑删除，仅返回 error |
| `Truncate(ctx, options...)` | 快速清空全部或指定时间范围；可指定表列表，默认当前库全部表，保留表名和 schema |
| `DropTable(ctx, table)` | 删除表的全部数据及索引 |

`DeleteOptions.Since` 和 `Until` 与查询一致：nil 表示该侧不设边界，同时省略时删除表内所有匹配 Tags、SeriesID 的数据，保留表。两者同时提供时必须满足 `Since < Until`。

可选的 `tags...` 参数是一个完整标签集合，用于精确定位序列；不传时覆盖所有标签组合。`Query.Tags` 则支持部分标签筛选。

### 快速清空数据

```go
err := db.Truncate(ctx) // 当前 Database 全部活动表、全部时间
err = db.Truncate(ctx, etsdb.TruncateOptions{
    Since: &from, Until: &to, // 全部表的 [from, to)
})
err = db.Truncate(ctx, etsdb.TruncateOptions{
    Tables: []string{"telemetry", "events"},
    Since: &from, Until: &to,
})
err = db.Truncate(ctx, etsdb.TruncateOptions{
    Tables: []string{"telemetry"}, Until: &to, // 指定表、早于 to 的数据
})
```

`Truncate` 接受零个或一个 `TruncateOptions`。`Tables` 为空表示当前库全部活动表；显式空表名返回错误，不存在的表忽略，重复表名只处理一次。`Since/Until` 与查询一样采用左闭右开的 `[Since,Until)`，nil 表示该侧无限制，同时提供时必须满足 `Since < Until`；按存储精度换算后没有采样时间点的范围是无操作。`Delete` 仍要求表名，支持 Tags 和 SeriesID；`Truncate` 不接受这两种筛选。

提供任一时间条件时，在一个持久化事务中写入带逻辑版本水位的范围墓碑，**Table ID、SeriesID 和 schema 不变**。不指定表时只写一条库级范围标记，不枚举表；指定表时每个目标表实例写一条标记。两种情况均不扫描序列、窗口或采样，不写逐采样墓碑；提交工作量与采样数量无关。相同作用域和完全相同范围的再次清空会覆盖更新水位，不增加标记数量；重叠范围按每段最高删除版本判断。

范围墓碑只隐藏水位之前的采样，之后普通 `Write/WriteBatch` 可以向同一时间范围补写，已有点、原先不存在的点、新序列及新表都适用，仍受保留期和字段类型约束。查询按窗口原子捕获 manifest、可见版本和范围标记，在内存中索引范围水位；逐点墓碑每页最多 128 条，与采样流归并，不全量加载或排序。跨页通过轻量版本固定保留被覆盖的旧标记值，不持有事务或互斥锁跨越用户迭代；结束、提前停止或遇到错误时释放，空闲版本固定不阻塞 Store 关闭。正在读取的窗口保留已捕获的视图，之后开始的窗口可看到新修改；不是整个查询共享一个快照。部分覆盖的未整理窗口需要逐行过滤，聚合可能退回扫描；压缩应用墓碑后，已整理块可恢复汇总快路径。

两个时间条件都省略时，沿用整表快速清空：在一个事务中替换所有目标表实例，并原样复制 schema（字段 ID 和类型保留）。**Table ID 和 SeriesID 会变化**，旧实例的数据和索引整体失效，旧灾备采样因实例不匹配而被拒绝。旧实例、schema、数据及索引与 `DropTable` 一样保留，不自动回收；反复全量清空会积累磁盘占用。该路径的成本随目标表数量、目录排序及 schema 字节数增长。

操作只影响当前库，系统库禁止清空。它等待该库正在执行的修改结束，并在一次提交期间独占修改权限。失败、取消或超过 Badger 单事务大小限制时不会部分清空；超多表、超大 schema 的请求可能返回 `badger.ErrTxnTooBig`，调用方可分组执行，但组间不保证原子性。Database ID、实例身份、保留期及压缩窗口均不变。

范围标记在普通压缩后仍保留，用于阻止故障回补从旧主机重新写入范围内的缺失点。灾备记录没有可比较的分叉写入版本，因此回补也会跳过范围内原先不存在的点。普通写入不受此恢复屏障限制。只有当整个标记区间早于已持久化、不可逆的保留期水位，且没有读取窗口仍固定旧视图时，才可回收该标记。未设 `Until` 的标记不会按有限过期水位回收。

清空不等于立即释放磁盘空间：范围删除的旧采样可在后台压缩中移除，最终空间回收还依赖 Badger LSM compaction 和 value-log GC。范围墓碑复用现有删除标记的键族与编码，磁盘格式保持 v9；已有 v9 数据和备份可直接打开或恢复。[本机基准结果与测试条件](../specs/benchmarks/truncate/README.md)。

## 精确保留期与自动清理

Database 配置独立的 `Retention` 和 `CompressionWindow`，默认永久保留、1 小时压缩窗口。窗口是压缩和清理单元，不是独立引擎或分区。精度和压缩窗口创建后不可修改；窗口必须是精度的正整数倍。

```go
err := db.SetRetention(ctx, 30 * 24 * time.Hour)
```

查询开始时固定过期截止值，隐藏早于截止值的采样，等于截止值的采样仍可见；Query、Count、Get 和 GetAt 一致。聚合和填充使用截断后的有效范围，聚合窗口从有效 Since 开始。过期写入返回 `ErrExpired`，批次中任一记录过期则整体拒绝。

过期水位只前进。延长保留期或设置 0 不会恢复已经越过水位的数据，也不允许重新写回该区间。修改策略之前持久化旧策略及已观察到的最高截止值；重启恢复该水位。系统时间严重回拨可能影响重启前尚未持久化的观察边界，部署应保持正确时钟。

后台默认每小时处理过期数据：完整过期窗口分批清理，边界窗口通过压缩重写有效行。`Options.Retention` 控制 Paused、Interval、MaxRunDuration、MaxKeys 和 MaxBytes；暂停只停止物理过期清理，不放宽查询或写入规则。清理、删表、删库和压缩由 Store 统一轮转调度，不按 Database 启动线程。

逻辑删除不代表空间已经释放；磁盘回收还依赖 Badger LSM compaction 和 value-log GC。`Options.ValueLogGC` 控制 GC，默认关闭。`db.MaintenanceStats()` 返回该库维护状态和全局共享缓存统计；`engine.MaintenanceStats()` 返回 Store 汇总。`engine.StorageStats(ctx)` 返回 Badger 报告的 LSM/value-log 字节数，不等于操作系统实际分配块数。缓存与列式构建预算都属于 Store，不随 Database 数量倍增。


## 按时间范围显式删除

```go
err := db.Delete(ctx, etsdb.DeleteOptions{
    Table: "telemetry",
    Tags: map[string]string{"device_id": "pump-001"},
    Since: new(from), Until: new(to),
})
err = db.DropTable(ctx, "telemetry")
```

时间条件可省略；同时提供时要求 from < to，范围左闭右开。tags 为部分标签 AND 匹配，nil 表示表内全部序列。Delete 不返回删除数量；它只为执行时已存在的有效采样写入墓碑，范围内当时不存在的时间点不建立删除屏障，后续可以正常写入。大范围删除通过持久化任务分批写入逐采样墓碑；任务完成前该 Database 拒绝访问，崩溃后重启先恢复任务。删除期间不接受业务修改，避免新采样混入删除目标。

`DeleteOptions.SeriesID` 可精确限定序列，与 Tags 同时设置时取交集。删除单个采样时间点可用 `[ts, ts.Add(db.TimestampResolution()))`。`DropTable` 不接受标签或时间条件；不存在的表返回成功。它等待旧表写入完成后写入墓碑，之后查询看不到旧实例。同名写入分配全新 Table ID，旧目录、schema 和数据保留用于灾备恢复。采样 `Delete` 仅墓碑化执行时存在的采样；范围内不存在的时间点不创建墓碑，普通写入同一时间点可以复活。查询在分页和聚合前过滤墓碑；压缩保留墓碑；过期水位确认后可以物理回收。大范围删除使用持久化任务，任务完成前该库拒绝访问，重启先恢复任务。

内部序列身份为 `TableID + Tags`；Table 是用户可复用的名称，Table ID 标识一次创建的表版本。metadata 保存活动表映射和已删除实例墓碑；删除实例数据保留用于恢复，不自动回收。当前存储格式已升级，不兼容旧格式。

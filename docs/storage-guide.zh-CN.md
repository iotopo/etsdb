# 存储与备份

[English](storage-guide.md) | 简体中文

本指南说明 Store 配置、列式压缩、维护及备份恢复。


## Store value-log 配置

关于文件预分配、内存预算、配置示例及调优方法，参见[存储与内存调优指南](tuning.zh-CN.md)。

`etsdb.Options` 提供以下 Store 级参数。`0` 选用 ETSDB 默认值；参数仅影响本次打开，不持久化，所有逻辑 Database 共享同一个 Badger 引擎。

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `ValueLogFileBytes` | 64 MiB | vlog 文件轮换大小，显式值必须满足 `1 MiB <= 值 < 2 GiB`。Badger 新建活动文件时按两倍大小预分配，因此默认活动 `.vlog` 初始约 128 MiB。调小会更频繁轮换、产生更多文件；这不是 Store 总容量上限。 |
| `ValueThresholdBytes` | 1 MiB | 值进入 vlog 而不是 LSM 的大小阈值，保持原 Badger 默认行为。显式值必须大于 0 且不超过 1 MiB；降低它会让更多值进入 vlog，需结合读写负载评估。Badger 还会检查该值是否超过 MemTable 对应的单事务容量。 |

```go
engine, err := etsdb.OpenOrCreate("./data/edge", etsdb.Options{
    ValueLogFileBytes:   64 << 20,
    ValueThresholdBytes: 1 << 20,
})
if err != nil {
    return err
}
defer engine.Close(context.Background())
```

普通打开和复制临时引擎使用同一套配置；不接受 Options 的 `Restore` 使用上述默认值。已有 v9 目录可用新参数重新打开，不改变存储格式，也不会立即压缩历史有效数据。相比此前约 2 GiB 的默认预分配，新建活动 vlog 默认约 128 MiB；正常关闭时 Badger 会将活动文件截断到实际写入位置，重新打开时再新建活动文件。文件长度和实际磁盘分配块数取决于文件系统，均不等于有效业务数据量。

`ValueLogFileBytes` 同时约束 Badger 单个 value 的最大长度；默认从约 1 GiB 降为 64 MiB，写入超大值的应用需相应调大。`ValueLogGC` 仍默认关闭，回收旧文件与活动文件预分配是不同机制。`ValueLogMaxEntries` 保留 Badger 默认的 100 万条，不提供公开选项。

## Store 内存配置

`etsdb.Open` / `etsdb.OpenOrCreate` 的 `etsdb.Options` 提供以下内存参数。零值选用 ETSDB 默认值，负值返回错误；参数仅影响本次打开，不写入数据库。每个 Store 只有一个 Badger 引擎，所有逻辑 Database 共享这些资源；多个 Store 则分别占用资源。

| 参数 | 默认值 | 调整建议 |
| --- | --- | --- |
| `MemTableBytes` | 16 MiB | 每张 Badger memtable 的目标大小。调小可降低写缓冲规模，但更频繁刷盘；调大可减少刷盘频率，同时增加内存和单次刷盘工作量。 |
| `NumMemtables` | 2 | 写入停顿前允许保留的 memtable 数量；显式设置至少为 2。写入突发时可尝试 3–4，但无法解决持续磁盘吞吐不足。 |
| `BlockCacheBytes` | 8 MiB | Badger SST 数据块缓存预算；随机读较多时可增加，顺序扫描为主时先保留默认值。 |
| `IndexCacheBytes` | 4 MiB | Badger SST 索引与 Bloom Filter 缓存预算；表数量增加且随机查找变慢时可评估增加。 |

这里两个 Cache 参数的 `0` 均表示使用 ETSDB 默认值，不表示关闭缓存，也不透传 Badger 的零值语义。特别是原生 Badger 的 `IndexCacheSize=0` 表示所有索引驻留内存；ETSDB 保留有限索引缓存。默认启用压缩，需要非零 Block Cache。

例如，在保留默认写缓冲规模的同时，为随机读取增加缓存：

```go
engine, err := etsdb.OpenOrCreate("./data/edge", etsdb.Options{
    MemTableBytes:   16 << 20,
    NumMemtables:   2,
    BlockCacheBytes: 32 << 20,
    IndexCacheBytes: 8 << 20,
})
if err != nil {
    return err
}
defer engine.Close(context.Background())
```

建议先从 `etsdb.Options{}` 开始，结合实际数据量、并发、写入延迟和缓存命中情况，每次调整一项并观察稳定负载与峰值负载。小内存环境可先尝试 `MemTableBytes: 8 << 20`，保持 `NumMemtables: 2`，并同时评估下述 ETSDB 列缓存和压缩预算。减小 MemTable 也会降低 Badger 单事务容量（约为 MemTableBytes 的 15%，还需计入键和内部开销），可能使原本成功的大批次写入返回 `badger.ErrTxnTooBig`；应缩小调用批次并验证真实数据。过小的值也可能因 Badger 默认 ValueThreshold 与事务容量不兼容而在打开时报错。

`MemTableBytes × NumMemtables + BlockCacheBytes + IndexCacheBytes` 只能用来比较主要配置规模，不能视为预分配量或总内存上限。Badger 还会使用额外 arena、压缩合并和事务缓冲；mmap 驻留页面及系统文件缓存也会影响实际内存占用。ETSDB 的 `Compaction.CacheBytes` 默认 32 MiB，是 Store 共享的解码列缓存估算容量；`Compaction.MemoryBytes` 默认 64 MiB，是构建批次的软预算。此外还需为查询、调用方持有的结果和宿主业务预留空间。

Store 不自动按整机内存比例分配资源，也不修改进程级 Go 内存设置。应用应根据容器/设备限制及 Store 数量统一规划，使用实际进程 RSS、Go 堆和读写延迟验证配置；这些选项不能保证 RSS 硬上限。Badger 内存机制可参考[官方说明](https://dgraph-io.github.io/badger/quickstart.html#memory-usage)，具体选项以本仓库使用的 Badger v4 为准。

## 列式压缩与维护

当前存储格式为 v9，兼容已有 v9 目录，不兼容更早的开发格式。内置身份元数据独立版本化，启用后不改变 Store 格式；`StorageFormatVersion()` 仍返回9。所有元数据、增量和压缩块均保存在 Badger 中，没有独立块文件引擎。身份持久化和备份行为见[身份管理](auth.zh-CN.md)。

`WriteBatch` 将同一序列、同一压缩窗口内的多条记录排序并编码成不可变列式增量块，在单一事务中与索引和窗口清单一起提交；单记录仍使用完整行增量。查询按修订号合并批量增量块、单行增量和已压缩列块。后台按 `Series + CompressionWindow` 合并为不可变列块。`DatabaseOptions.CompressionWindow` 在首次创建时持久化，默认 1 小时，必须为精度的正整数倍。窗口按 epoch 对齐，不存在分区边界裁剪。`CompressionWindow()` 返回实际持久化时长。

每列保存类型、空值位图、codec、原始长度和 CRC32；时间、修订号及各字段独立编码。整数/时间尝试常量、固定差值、Simple8b、ZSTD；浮点数尝试 Gorilla XOR；布尔值使用位图/RLE，字符串尝试字典/Snappy。所有压缩无损，候选编码至少节省 10% 才替代原始编码，随机数据可回退。字段投影仅解码请求列。

```go
opts := etsdb.Options{
    Compaction: etsdb.CompactionOptions{
        Interval: 10*time.Second,
        Idle: time.Minute,
        MinDeltaRatio: 0.1,
        MaxDelay: 10*time.Minute,
        DeltaRows: 16384,
        DeltaBytes: 8<<20,
        MaxRunDuration: time.Second,
        BlockRows: 4096,
        ColumnBytes: 256<<10,
        MemoryBytes: 64<<20,
        CacheBytes: 32<<20,
    },
}
// 创建或打开时传入 opts。零值使用上述默认值。
// Compaction.Disabled 关闭自动压缩，不影响手动调用。
err := db.Compact(ctx)
stats := db.MaintenanceStats().Compaction
```

首次生成列块的窗口空闲达到 Idle 时进入压缩。已有列块的窗口还要求待合并写入数达到上次发布行数的 MinDeltaRatio（默认 10%），让小补丁先积累；尚未空闲的热窗口不会仅因达到该比例而提前重写。达到 DeltaRows/DeltaBytes 压力阈值，或最早待合并写入达到 MaxDelay（默认 max(10 分钟, Idle)），均可绕过比例和空闲条件。删除清理和显式 Compact 继续立即处理。计数是近似增量写入量，包含覆盖写入；发布期间发生并发写入时保守保留计数和最早等待时间，可能提前触发下一次合并。这些阈值提供调度资格，不阻断写入，也不是增量数或完成时间的硬上限；实际处理还受轮转、运行预算、I/O 与活跃读者影响。后台与手动压缩共享串行执行门，控制同时构建的内存；BlockRows 上限 4096，ColumnBytes 和 MemoryBytes 控制批次拆分，单个超大标量及 Badger 自身内存不受这些软预算限制。CacheBytes 为 Store 级共享解码列 LRU 的估算容量，调用方持有的结果和活动读取块不计入缓存预算。

压缩先持久化 staging job，再写块，最后一个事务发布 manifest。读取者固定旧版本，发布不会中断正在消费的窗口；旧块、已吸收增量和删除标记在读取者释放后按页回收。中断或重启会回收未发布块、继续已发布版本的旧数据清理。后台调度在 Database 及窗口之间轮转；超出运行预算的未完成构建会重试，大窗口若反复超时，应增加 MaxRunDuration 或使用更宽预算的 Compact。手动 Compact 固定当前 Database 的修订上界，不等待持续写入全部结束。

`Options.SyncWrites` 默认 nil，相当于 true，数据事务同步持久化；显式 false 可降低同步开销，但崩溃或断电可能丢失尚未刷盘的数据。metadata 始终同步持久化。Compact 完成表示逻辑块已发布；活跃读取者可推迟旧版本回收，磁盘大小也可能要等 Badger 后续 compaction 才下降。

Compaction 的 `Phases`、`TotalDuration` 提供累计阶段墙钟耗时，`StagedTransactions`、`ReclaimTransactions` 和 `ReclaimedKeys` 用于观察暂存与分页回收成本。原始增量每页最多读取 256 行、估算 256 KiB（同时受 MemoryBytes/16 约束）；释放事务后再输出。列块按事务容量合批暂存，旧输入回收不全程占用提交锁。

Compaction 统计包含运行次数、已发布窗口/行数、错误、预算耗尽、缓存命中和解码列数。DeferredWindows、PressureWindows、MaxDelayWindows 分别累计后台扫描中延后、压力触发、等待时间触发的决策次数，不代表当前唯一窗口数，也不保证构建已成功发布。InputBytes 是已发布窗口的估算解码工作量，OutputBytes 是累计暂存列键及 payload 字节（含后来放弃的构建，不含块头）；两者不能作为磁盘压缩率。PendingWindows/DeleteMarkers/RetiredGenerations 是最近成功巡检的待处理窗口、删除标记和 staging/回收任务数量，不是实时采样数。

测量方法与测试限制见[列式存储验证](../specs/column-storage.md)，历次优化结果见[性能基准](../specs/benchmarks/README.md)。

## 备份与恢复

```go
info, err := engine.BackupStore(ctx, "./backups/edge-001")
err = etsdb.VerifyBackup(ctx, "./backups/edge-001")
info, err = etsdb.Restore(ctx, "./backups/edge-001", "./data/restored-edge")
```

备份使用 Badger 原生备份流。在 managed 模式下固定检查点的读版本，随后允许业务继续写入。`data.bin` 是 `Stream.Backup` 生成的 Badger 原生 Protobuf 流。单库备份使用 `db.Backup`，可选填采样时间范围。整 Store 备份使用 `BackupStore`。

整 Store 快照保留所有 namespace、配置、过期水位、表目录与 schema、序列与标签索引、ID 分配器、列块、delta、删除标记以及未完成的压缩／清理任务，包括 deleted 状态的 Database。逻辑删除或过期后尚未回收的物理数据也可能包含在整 Store 备份中。恢复后的查询仍应用删除标记和过期水位。

下面的 Go 示例备份 `telemetry` 库最近 30 天的采样，并将它恢复为 `telemetry_recovered`。`source` 和 `target` 都是已打开的 `etsdb.Store`，恢复会在 `target` 中创建新库。

```go
until := time.Now().UTC()
since := until.Add(-30 * 24 * time.Hour)
backupFile := "./backups/telemetry-30d.bin"
db, err := source.Database(ctx, "telemetry")
if err != nil {
    return err
}
if _, err := db.Backup(ctx, backupFile, etsdb.BackupOptions{
    Since:    &since,
    Until:    &until,
}); err != nil {
    return err
}
if _, err := target.Restore(ctx, backupFile, "telemetry_recovered", etsdb.RestoreOptions{}); err != nil {
    return err
}
```

`Since` 和 `Until` 是可分别省略的采样时间下界和上界。单库备份保留与请求范围 `[Since, Until)` 相交的完整压缩窗口，含窗口的列块、delta 和查询所需的元数据。比如从 10:30 开始备份，恢复后可能查到同一窗口内 10:00–10:30 的采样。清单的 `CoveredSince` 和 `CoveredUntil` 记录所选窗口最外侧的边界，窗口之间可能有空档。指定时间范围时，备份保留所有表目录与 schema，序列元数据及索引仅导出与所选窗口关联的序列。备份直接从源 Badger 写出原生流，恢复后仍应用数据库保留期和删除标记。

一个 Store 同时只执行一个备份。备份持有 managed 读版本，允许后台压缩及删除继续执行，但该快照需要的历史版本不能回收，会增加磁盘占用并竞争 CPU、磁盘和缓存。备份流使用一个扫描 worker，不占用列压缩构建门。取消会由输出 writer 在后续流写入时响应；底层扫描不保证立即停止。取消或失败不会发布最终目标目录；Close 会取消并等待备份。

整 Store 备份沿用 Badger 原生扫描错误语义，读取失败的键可能被记录并跳过。单库备份会检查构建和导出期间的读取错误，遇到此类错误时返回失败。

单库备份文件由 Badger 原生流和 48 字节校验尾部组成。尾部记录格式标识、原生流长度和 SHA-256。源库 ID、配置和过期水位直接从流内的库目录读取。`InspectBackup` 和 `VerifyBackup` 接收该文件路径并验证流结构和校验和。请求时间范围和窗口覆盖边界由备份调用返回。单库恢复调用 `store.Restore(ctx, backupFile, database, opts)`，其中 `etsdb.RestoreOptions{}` 沿用 Store 的导入速率。恢复时使用 Badger 原生 `KVLoader` 导入，校验通过后以指定库名发布新库。同一 Store 同时执行一个恢复。导入按最多 512 条或约 1 MiB 分批写入，单条超大记录独占一批，默认按导入数据量限速至约 64 MiB/s，可通过 `Options.RestoreBytesPerSecond` 或 CLI 的 `--bytes-per-second` 调整。其他库可继续读写，仍与恢复共享磁盘。新库沿用备份时的数据库配置（含 `Retention`）和过期水位。库名可以与源库不同，同名库已存在时返回 `ErrAlreadyExists`。导入或校验失败后可立即用同一库名重试，后台会按库 ID 分批清理未发布的数据，重启后继续。目录提交后如果磁盘同步失败，`Restore` 会同时返回备份信息和 `ErrRestoreDurabilityUncertain`（可用 `errors.Is` 判断）。此时新库在当前实例可见，重启后是否仍存在取决于目录是否已落盘。已有库句柄可调用 `db.Backup(ctx, backupFile, opts)`。旧的无校验尾部单库备份会被拒绝。整 Store 备份使用目录和 SHA-256 清单，通过包级 `etsdb.Restore` 恢复到新目录。

CLI 的备份和恢复都要求 `--database`，分别指定源库和目标库。恢复的 `--data-dir` 指向已有 Store，`--database` 指定要创建的库名。时间参数使用 RFC3339 格式。

单次恢复可以覆盖 Store 的限速配置。在线恢复可设定本次的每秒导入字节数，离线或维护窗口可用 `Unlimited: true` 跳过批次间的限速等待。空选项继承 Store 的限速。正数限速与不限速选项互斥。

```go
// 在线恢复，限速 16 MiB/s。
if _, err := target.Restore(ctx, backupFile, "telemetry_online", etsdb.RestoreOptions{
    BytesPerSecond: 16 << 20,
}); err != nil {
    return err
}

// 维护窗口恢复，不限速。
if _, err := target.Restore(ctx, backupFile, "telemetry_offline", etsdb.RestoreOptions{
    Unlimited: true,
}); err != nil {
    return err
}
```

CLI 对应选项为 `--bytes-per-second 16777216` 和 `--unlimited`。

```sh
go run ./cmd/etsdb backup --data-dir ./data/edge --out ./backups/telemetry-nov.bin --database telemetry --since 2026-11-01T00:00:00Z --until 2026-12-01T00:00:00Z
go run ./cmd/etsdb backup verify ./backups/telemetry-nov.bin
go run ./cmd/etsdb restore --from ./backups/telemetry-nov.bin --data-dir ./data/recovery --database telemetry_recovered --unlimited
```

离线命令独占打开源 Store，正在被应用使用时失败。备份和恢复的目标父目录必须存在，源与目标不得互相嵌套。发布支持 Windows/Linux；Windows 不承诺突然掉电时目录项的持久性。异常退出可能留下 `.etsdb-backup-*`、`.etsdb-restore-*` 或发布锁，确认无任务使用后可清理。

具体布局及生命周期见 [存储设计](../specs/storage-design.md)。

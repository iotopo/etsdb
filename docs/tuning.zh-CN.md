# 存储与内存调优指南

[English](tuning.md) | 简体中文

本文适用于 ETSDB 原生 `Options`。容量选项的单位为字节，`1 << 20` 表示 1 MiB，`1 << 10` 表示 1 KiB。零值选用 ETSDB 默认值；参数仅影响本次打开，不持久化。

先使用默认值，再根据设备限制和实际瓶颈调整。以下建议是起点，尚不是生产负载的性能测试结论。同一个 Store 内的所有逻辑 Database 共享这些预算；多个 Store 则各自占用资源。

## 区分文件预分配与内存占用

| 文件 | 决定初始大小的参数 | 默认初始文件长度 |
| --- | --- | --- |
| 新建活动 `.vlog` | `2 × ValueLogFileBytes` bytes | 128 MiB |
| 每个新建 `.mem`（MemTable WAL） | `2 × MemTableBytes` bytes | 32 MiB |

默认这两个新建文件的长度合计约 160 MiB，另外还有 SST、元数据及已有日志等文件。文件长度、操作系统实际分配块数、有效数据量和进程 RSS 是不同指标，不能互相代替。内存映射文件也不代表全部文件内容立即进入物理内存。

`NumMemtables` 控制 MemTable 数量和写入停顿条件，不决定单个 `.mem` 文件的大小。刷盘和恢复过程中可以同时存在多个 `.mem`，因此 32 MiB 不是整个数据目录中这类文件的总上限。

若主要目标是降低启动文件占用，可先把 `ValueLogFileBytes` 从 `64 << 20` 降到 `16 << 20`，新活动 vlog 的预分配从约 128 MiB 降到 32 MiB。更小的轮换值会产生更多文件和轮换工作，且必须能容纳应用要写入的最大单个 value。

## 规划内存预算

先为宿主业务、Go 运行时、查询结果、并发写入批次和操作系统留出空间，再配置 Store。以下公式只用于比较配置规模，不能当作预分配量、实际 RSS 或内存硬上限：

```text
主要配置规模（bytes）≈
  MemTableBytes × NumMemtables
  + BlockCacheBytes + IndexCacheBytes
  + Compaction.CacheBytes + Compaction.MemoryBytes
```

默认配置代入约为 140 MiB。Badger 还有额外 arena、LSM 合并和事务缓冲；内存映射的驻留页、查询持有的数据也会影响实际内存。`Compaction.MemoryBytes` 是软预算，单个大标量等情况仍可超出。应使用真实进程 RSS 和设备/容器限制验证，不能据此判断某个内存规格一定够用。

## 两组起步配置

下表为便于阅读而以 MiB/KiB 展示，传入 Options 时需转换为字节。

| 参数 | 通用默认值 | 较小内存、较小启动文件的起点 |
| --- | --- | --- |
| `ValueLogFileBytes`（MiB） | 64 | 16 |
| `ValueThresholdBytes`（KiB） | 1024 | 1024 |
| `MemTableBytes`（MiB） | 16 | 8 |
| `NumMemtables`（数量） | 2 | 2 |
| `BlockCacheBytes`（MiB） | 8 | 4 |
| `IndexCacheBytes`（MiB） | 4 | 2 |
| `Compaction.CacheBytes`（MiB） | 32 | 8 |
| `Compaction.MemoryBytes`（MiB） | 64 | 16 |

右列代入上述公式约为 46 MiB，新活动 vlog 和单个新 `.mem` 的初始文件长度分别约为 32 MiB、16 MiB。这组配置会减少缓存、增加刷盘或压缩批次，必须验证真实批量写入、查询延迟和后台维护期间的峰值；不表示进程只占 46 MiB。

不建议仅为了降低启动文件占用就把所有参数压到最小。尤其 `MemTableBytes` 会改变单事务容量，右列先保留 8 MiB，避免在默认阈值下使用过小的 MemTable。

## 原生 Options 示例

下面对应较小内存配置。片段在返回 error 的函数中使用，调用方需导入 context 和 ETSDB 包。

```go
opts := etsdb.Options{
    ValueLogFileBytes:   16 << 20,
    ValueThresholdBytes: 1 << 20,
    MemTableBytes:       8 << 20,
    NumMemtables:        2,
    BlockCacheBytes:     4 << 20,
    IndexCacheBytes:     2 << 20,
    Compaction: etsdb.CompactionOptions{
        CacheBytes:  8 << 20,
        MemoryBytes: 16 << 20,
    },
}
engine, err := etsdb.OpenOrCreate("./data/edge", opts)
if err != nil {
    return err
}
defer engine.Close(context.Background())
```

## 根据瓶颈逐项调整

- **持续写入慢或磁盘繁忙**：先检查磁盘吞吐和后台合并压力。增加 MemTable 或数量只能吸收突发，不能解决持续 I/O 不足。若只是短时突发，可先试 `MemTableBytes: 32 << 20`，再按需要试 `NumMemtables: 3`，同时观察内存峰值。
- **随机读取多、SST 数据缓存命中低**：先增加 `BlockCacheBytes`；若索引和 Bloom Filter 加载成为瓶颈，再评估 `IndexCacheBytes`。顺序扫描不一定能从更大缓存受益。
- **同一批列块被反复查询、解码缓存命中低**：评估增加 `Compaction.CacheBytes`。它与 Badger 的数据块缓存不同，不需要把两者机械地设为同一个值。
- **列式压缩构建占用过高**：先降低 `Compaction.MemoryBytes`，观察维护进度和增量数据是否积压。预算过小可能增加构建和暂存批次。
- **想改变值存放的位置**：保留 `ValueThresholdBytes: 1 << 20` 作为基线；有测试依据时再尝试 256 或 64 KiB。调低会让更多值进入 vlog，改变读写和垃圾回收成本，不能保证总磁盘占用更小。启动 vlog 预分配由 `ValueLogFileBytes` 调整。

`ValueThresholdBytes` 不应超过 `MemTableBytes × 15%`；Badger 会在打开时校验。单事务还有键和内部开销，因此该关系通过并不代表任意批次都能写入。降低 `MemTableBytes` 后若出现 `badger.ErrTxnTooBig`，需减少实际调用批次或恢复更大的 MemTable。不要只按平均单点大小估算。

## 验证与磁盘回收

1. 用接近实际的序列数量、字段类型、单值大小、调用批次和查询方式记录默认配置的基线。
2. 每次只改一个参数，记录写入与查询的 P95/P99 延迟、写入错误、RSS、Go 堆、磁盘 I/O 和目录增长。
3. 覆盖启动、持续写入、突发、后台压缩、过期清理及重启恢复，观察稳定状态和峰值。
4. 吞吐、延迟和维护进度均可接受时再保留配置；缓存调大后若收益很小，应把预算留给业务和操作系统。

文件轮换、逻辑删除和空间回收是不同过程。过期数据的物理回收还依赖 LSM 合并以及需要时的 value-log GC。`Options.ValueLogGC` 默认关闭；若大量覆盖、删除或过期的值位于 vlog，应另行配置并评估 GC。单纯减小 `ValueLogFileBytes` 不会自动回收历史 vlog。

## 参考实现

当前行为以使用的 Badger v4.9.6 为准，可对照以下源码核实参数关系：

- [MemTable WAL 初始大小](https://github.com/dgraph-io/badger/blob/v4.9.6/memtable.go#L117)：`2 × MemTableSize`。
- [vlog 新文件初始大小](https://github.com/dgraph-io/badger/blob/v4.9.6/value.go#L536)：`2 × ValueLogFileSize`。
- [单事务容量及阈值校验](https://github.com/dgraph-io/badger/blob/v4.9.6/db.go#L154)：MemTable 的约 15%，并检查 ValueThreshold 是否超过该容量。

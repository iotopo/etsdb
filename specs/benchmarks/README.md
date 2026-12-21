# 存储空间与维护成本测量

[2026-12-21 批次大小对照](batch-size-20261221.md)比较 1–5,000 点/批和 1 / 64 序列，记录十轮吞吐、每批耗时、每点分配和全部逐次输出。

README 性能摘要见 [2026-12-21 公开 Go API 基准](readme-20261221.md)：当前生产代码的追加写入、批量写入、多序列查询和关闭后目录占用，包含环境、十次重复结果及复现命令。

最新：[前缀扫描与原生备份修复复测](native-backup/README.md)，含历史版本对照、P2 查询消融、原生备份补丁开销和恢复校验。

这里保存版本 2 的基准结果。新旧布局均通过当前 Store 初始化相同的 metadata 和一个时间分区，共两个 Badger；字段 schema、序列目录、标签索引、时间精度、SyncWrites=true、Badger memtable/cache 参数相同。legacy 仅将采样路径替换为逐点 MessagePack 加两个时间索引，是合成布局基线，不代表旧版本完整 API 的性能。

## 复现

```powershell
$env:ETSDB_BENCH_REPORT='1'
$env:ETSDB_BENCH_ROWS='8192'
$env:ETSDB_BENCH_OUTPUT_DIR='./specs/benchmarks/8192'
go test . -run '^TestStorageFootprintReport$' -v -count=1

$env:ETSDB_BENCH_ROWS='65536'
$env:ETSDB_BENCH_ROUNDS='8'
$env:ETSDB_BENCH_CHECKPOINT='16384'
$env:ETSDB_BENCH_OUTPUT_DIR='./specs/benchmarks/65536x8'
go test . -run '^TestStorage(Footprint|SteadyState)Report$' -v -count=1
```

普通测试默认跳过测量。单次测试默认 8192 点，持续测试默认 65536 个存活时间点、8 轮覆盖写入；行数和 checkpoint 必须是 64 的整数倍。两种布局都用 24h 物理分区和 8s 压缩窗口，每批 64 点，固定同一组 Table/Tags。测试末尾重开数据库，逐行验证全部字段及最终存活点数。

单次测试：初始创建后关闭并重开，写入一批完整数据，记录压缩前状态，再手动 Compact。持续测试：固定存活时间范围，逐轮改变字段值并覆盖全部点，每 16384 次写入手动 Compact，以产生可重复的增量和旧 generation 回收压力。smooth 为周期变化温度，random_temperature 仅温度随机，另外三列仍为计数器、布尔与重复状态字符串；并非全字段随机数据。这个工作负载不等于只追加新时间点，也不代表所有工业数据。

每轮均记录运行中状态，然后在最终轮次后关闭、重开，统一执行 Flatten 和最多 32 次成功的 value-log GC（discard ratio 0.5），再次关闭记录回收后状态。没有修改 Badger 分层大小、填充无关数据、重建数据库或删除业务前缀来强制得到更小文件。

## 指标口径

- `Files`：通过 `os.Stat.Size` 分别累加 SST、vlog、mem/WAL、DISCARD、控制文件及其他文件的长度。Total 是文件长度之和，**不是文件系统已分配磁盘块**；未测量 NTFS allocated bytes。运行中可能包含 GiB 级预分配文件，不能将运行中 Total 与关闭后的 Total 混比。
- `Database.LiveBytes`：当前可见键长加值长，不含 MVCC 时间戳、压缩文件头、索引与预留。RowPayload/RowIndexes 为旧布局逐点数据和时间索引；Blocks 为新布局全部列块键值（BlockHeaders 是其子集），Delta、Manifest、Markers、Jobs、Catalog、Other 另外分类。类别之和（不重复加 BlockHeaders）等于 LiveBytes。
- `RetainedVersions/RetainedVersionBytes`：AllVersions 迭代发现的旧版本和删除标记；长度为键 + 值 + 8 字节修订时间戳。它们是**逻辑历史长度**，不能用 Total-LiveBytes 推算压缩后的历史文件空间。
- `TableBytes/StaleEstimate/Levels`：来自 Badger Tables 的元数据和估算。StaleEstimate=0 不代表没有历史版本。跨 DB、文件与表元数据统计是顺序采样，运行中不是全局原子快照。
- `Closed=true`：Files 在干净关闭后采样，不含 mem/WAL；Database 是关闭前的逻辑/表快照，所以表数量可能与关闭刷盘后的文件数量不同。CloseNanos 单独记录关闭耗时。
- `WriteNanos`：整轮写入墙钟时间，包含计时及循环开销。`CompactNanos`：显式 TSDB Compact 的墙钟时间。`ActiveNanos` 为两者之和，**不包含**生成数据、诊断扫描、关闭刷盘和最终 Flatten/GC；后者由 CloseNanos 和 RecoveryNanos 单独记录。
- 日志中的 `end_to_end_samples/s` 仅指写入加同步 TSDB 维护的吞吐，不能当作生产后台并发压缩吞吐。批次 P99 只覆盖 Write 调用，不包含穿插的 Compact 停顿；短测试的 Windows 定时器分辨率还会影响延迟。

持续测试覆盖多轮后台 LSM 合并周期，但并不自动证明进入平稳状态。应结合每轮 SST 波动、回收前后差异和足够长的实际工作负载评估；汇总报告按全部阶段和轮次分析，不能只挑选回收后最低值作为运行中峰值。

## 报告结果

各专项的工作负载、汇总数据和限制保存在对应的 Markdown 报告中。测试运行生成的逐次 JSON/TXT 数据仅用于本地分析，不纳入版本管理。

结果汇总及尚未通过的性能目标见 [列式存储验证](../column-storage.md)。

最新 [Compact P0 对照与 profiling](compact-p0/README.md) 单独保留普通性能测量与开启 pprof 的剖析结果。


最新 [Compact P1 优化报告](compact-p1/README.md)：旧列实际解码减少约 47%，独立剖析累计分配减少约 11%；多轮吞吐波动明显，小结果查询延迟仍有回退，整体性能目标尚未达成。报告保留主要测量结论和限制。


后续 [查询 P2 优化报告](query-p2/README.md) 已修复已合并窗口仍扫描 delta 的开销：缓存单序列基准中，单点查询耗时降低约 93%，8192 点查询降低约 20%–23%；范围、删除、并发可见性和取消语义保持不变。该结果不代表所有查询或写入吞吐达标。


最新 [查询 P4 优化报告](query-p4/README.md)：普通 Query 直接从选中列生成输出行，减少逐行 map 和结果复制。缓存单序列 8192 点基准中，耗时降低约 69%，每查询累计分配降低约 84%；公开结果仍可独立保留，整体写入吞吐目标未据此判定达成。


后续 [分区通知优化报告](query-notify/README.md)：等待通知改为按需创建，缓存单序列 8192 点查询累计分配再减少约 36%，耗时减少约 14%–16%；单点查询延迟未测得改善。并发等待、取消和关闭测试通过。


最新 [Compact P5 调度与工业负载对照](compact-p5/README.md) 包含稀疏覆盖、持续追加、与维护并发的前台查询，以及计入最终强制合并后的完整重写工作量。


后续 [P6 评估与分页回收报告](compact-p6/README.md) 包含 P5 后 512 轮受控负载、积压和空间采样：未发现逻辑回收任务持续增长，本轮分页优化未证明明显吞吐提升。暂缓 delta 键布局重构和 P7，主要热点仍是旧块归并与编码。


最新 [压缩归并列缓冲报告](compact-column-buffer/README.md)：Compact 直接积累并复用输出列，减少旧块逐行 map 构造；512 轮持续追加维护耗时减少约 21%，稀疏覆盖减少约 7%。独立 128 轮全测试累计分配减少约 23%，不代表峰值内存或生产整体吞吐达标。


最新 [编码工作缓冲复用报告](encoder-workspace/README.md)：复用位图、原始字节、整数/差值及字符串字典暂存，并设置保留容量上限；22 组修改前编码字节校验通过。独立 128 轮全测试累计分配减少约 13%，512 轮追加编码阶段减少约 19%，整体维护耗时变化不到 1%。


后续 [编码收益归因报告](encoding-attribution/README.md) 统一初始、后台、收尾计时，并增加未归类项和交替对照。并发追加中编码约占三成，节省约 0.398 秒，但扫描/归并增加约 0.344 秒，整体只快约 1%；稀疏覆盖并发场景有约 4% 回退。无查询控制仍复现抵消，CPU 热点指向行投影/复制循环。

后续 [行投影优化报告](row-projection/README.md)：按列块复用字段映射，减少重复 Null 初始化和查找。相对已启用编码缓冲的实现，256 轮并发追加扫描与缓冲减少约 13%，后台维护整体减少约 7.5%；累计分配略增，未证明峰值内存下降。

## 统一基准测试与报告

运行仓库内所有 Go 基准测试，并在 `benchmark-reports/` 生成 Markdown 汇总报告：

```sh
python scripts/benchmark_report.py
```

默认每个基准运行 1 秒、重复 3 次。可用 `--benchtime 100x` 指定迭代次数，用 `--count 5` 增加重复次数，用 `--bench 'BenchmarkWrite'` 选择基准，或用 `--output <目录>` 指定报告位置。该入口执行 `go test ./... -run '^$' -bench ... -benchmem`，不包含专项存储空间和压缩策略测量；后者仍按本目录各报告说明中的 opt-in 命令运行。原始逐次输出留在本地，不纳入版本管理。

汇总表提供样本写入速率、查询速率和基准明确报告的 unique series 数。写入速率按每次操作写入的样本数除以 `ns/op` 换算；查询速率为 `1e9/ns/op`。IOPS 不从 Go 操作速率推断，因为物理磁盘 I/O 需用操作系统/设备计数器单独采集，且受缓存和后台刷盘影响。

本轮写入吞吐结果见[基准报告](write-throughput-20261212.md)。

`WriteBatch` 批量列块与合成逐行 KV 基线的五轮对照见[packed-delta 写入报告](packed-write-ab.md)。本机单序列负载下，写入阶段吞吐中位数约为 1.64–1.65 倍，显式 Compact 后关闭的目录长度约减少 23%；结果不替代目标服务器上的测量。

## 并发写入与多序列查询

`TestConcurrentWriteCompactReport` 是显式开启的集成负载，令 `WriteBatch` 与显式 `Compact` 同时运行，并记录端到端 samples/s、写批 P95/P99、Compact 调用耗时及最终数据校验。它直接使用 Store API，不代表 HTTP/TSBS 吞吐；运行示例：

```powershell
$env:ETSDB_CONCURRENT_REPORT='1'
$env:ETSDB_CONCURRENT_REPORT_FILE='specs/benchmarks/concurrent-write-compact.md'
go test . -run '^TestConcurrentWriteCompactReport$' -count=1 -v
```

多序列读取基准使用固定 1024 点/序列，覆盖 1、8、64 个序列。运行 `python scripts/benchmark_report.py --bench '^BenchmarkMultiSeriesQuery$' --packages . --summary specs/benchmarks/multi-series-query.md` 可生成汇总报告；原始 Go 输出留在被忽略的 `benchmark-reports/` 目录。当前测量结果见[并发写入与 Compact](concurrent-write-compact.md)和[多序列查询](multi-series-query.md)。


## 单 Badger、多 Database

[资源与读写验收报告](single-engine/README.md) 包含 0/1/10/100 库资源测量、QPC 读写/压缩/备份短跑及平台验证范围。

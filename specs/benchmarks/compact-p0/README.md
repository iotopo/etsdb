# Compact P0 优化

## 定位与改动

先添加累计阶段墙钟计时，再针对热点修改。四轮、每轮 65536 个存活点的独立 CPU/内存剖析中，优化前 Compact 扫描/合并/缓冲占约 79%，回收约 15%，编码约 5%，暂存约 1%。CPU 和 alloc_space 剖析指向逐行创建 Badger 事务、迭代器和重复 seek。完整剖析运行还包含写入、诊断扫描、重开与最终结果校验，不能把全进程分配量直接归属于 Compact。

本次改动：

- delta 按最多 256 行、估算 256 KiB 分页读取；内存预算更小时上限进一步收紧至 MemoryBytes/16。单个大值仍可超过软预算。每页独立拥有解码值，释放 Badger 事务和迭代器后再 yield，正反向读取均按捕获的修订号筛选完整行。
- 每个窗口先判断可见修订范围内是否有适用删除标记；无标记时跳过逐行创建删除检查事务。存在标记时保留有界内存的原过滤路径。
- 每个块的列及块头合批暂存，达到 Badger 事务限制时提交已暂存部分并开启新事务。manifest 仍是唯一发布点。单个列值超过事务容量仍报错。
- 旧块和增量回收每页最多扫描 1024 键或约 128 KiB 键长，跳过空删除事务。旧输入开始回收前检查 reader pin；新读者只能捕获已发布版本，因此后续回收 I/O 不再全程占用提交 mutex。
- `MaintenanceStats().Compaction` 新增 Phases、TotalDuration、StagedTransactions、ReclaimTransactions 和 ReclaimedKeys。时间与计数均累计，包含失败/取消前已经完成的工作。ScanAndBuffer 包含合并、过滤、解码与缓冲构建，排除 Encode/Stage；ReclaimTransactions 只统计分页删除数据事务，不含 job 控制事务。

## 复现

普通性能比较不启用 pprof：

```powershell
$env:ETSDB_BENCH_REPORT='1'
$env:ETSDB_BENCH_ROWS='65536'
$env:ETSDB_BENCH_ROUNDS='8'
$env:ETSDB_BENCH_OUTPUT_DIR='./specs/benchmarks/compact-p0/after'
go test . -run '^TestStorageSteadyStateReport$' -count=1 -v
```

单独收集剖析，不将其吞吐作为验收数据：

```powershell
$cpuProfilePath=Join-Path $env:TEMP 'etsdb-compact.cpu'
$memoryProfilePath=Join-Path $env:TEMP 'etsdb-compact.mem'
$profileBinaryPath=Join-Path $env:TEMP 'etsdb-compact.test.exe'
$env:ETSDB_BENCH_ROUNDS='4'
$env:ETSDB_BENCH_OUTPUT_DIR='./specs/benchmarks/compact-p0/profile-after'
go test . -run '^TestStorageSteadyStateReport/smooth/column$' -count=1 -v "-cpuprofile=$cpuProfilePath" "-memprofile=$memoryProfilePath" "-o=$profileBinaryPath"
go tool pprof -top -cum -tagfocus=etsdb_phase=compact $profileBinaryPath $cpuProfilePath
go tool pprof -top -alloc_space $profileBinaryPath $memoryProfilePath
```

需要切换到优化前代码复现 before。before/after 均使用相同 workload 与阶段计时，未修改 Badger、持久化或编解码参数。结果会受 CPU 状态、Go GC 和后台 Badger compaction 调度影响，当前为单机单次对照。

## 测量结果

65536 个存活点、8 轮覆盖、每 16384 次写入同步 Compact；以下普通对照未启用 pprof。

| 温度 | Compact 优化前/后 | 耗时减少 | 写入+维护点/秒，前→后 | 提升倍数 | Write 批次 P99，前→后 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 周期 | 8.381s → 2.958s | 64.7% | 50,698 → 107,581 | 2.12× | 1.035ms → 1.052ms |
| 随机 | 10.190s → 3.544s | 65.2% | 41,600 → 88,428 | 2.13× | 1.048ms → 1.023ms |

维护耗时下降约 65%，写入+维护吞吐提高约 2.1 倍；Write 批次 P99 没有出现明显退化。但优化后仍只有同轮 legacy 合成基线的约 50%～51%，**尚未通过“吞吐下降不超过 15%”目标**。这里的 P99 不包含穿插的 Compact 停顿，也不能代表并发生产负载。

独立四轮剖析中的阶段墙钟时间：

| 阶段 | 优化前 | 优化后 |
| --- | ---: | ---: |
| Freeze | 0.0028s | 0.0015s |
| ScanAndBuffer | 2.6525s | 0.7829s |
| Encode | 0.1547s | 0.1786s |
| Stage | 0.0389s | 0.0283s |
| Publish | 0.0036s | 0.0036s |
| Reclaim | 0.4949s | 0.7756s |

同一四轮剖析中，暂存事务由 2555 降至 365，分页回收事务由 2103 降至 315。扫描/缓冲耗时显著下降；回收阶段仍是主要热点，并且本次剖析反而上升，不能只用事务减少推断其必然更快。

pprof 的全进程 alloc_space 采样合计约从 4409 MiB 降至 2740 MiB，减少约 38%；它包含写入、Badger、诊断与验证，不是峰值堆或 RSS。

优化后最终关闭并回收后的 column 文件长度：

| 温度 | column 字节 | 同轮 legacy 字节 | 比例 |
| --- | ---: | ---: | ---: |
| 周期 | 2,204,373 | 8,676,881 | 25.41% |
| 随机 | 2,635,430 | 8,769,736 | 30.05% |

最终在线 delta/job 均为 0；重开后逐行检查全部字段与点数。空间收益保留，但不承诺运行中所有阶段、小数据集或有暂停读者时也达到同样比例。

普通对照和四轮剖析的测量结论已汇总在本报告中；逐次测试输出仅供本地分析。

## 正确性与边界

回归覆盖跨页正反向投影与修订可见性、跨页暂停读者同时删除/重写/Compact、回收期间新版本读者与写者、事务容量拆分及取消后的未发布块回收。子进程崩溃恢复增加 staged 提交后退出场景，保留 frozen/block/published/reclaim 各阶段。

本轮使用 alloc_space 比较累计分配，并测试读取页的行数/估算字节预算；没有量化操作系统 RSS 峰值。它不代表内存硬上限，缓存、Badger 和 mmap 另外计算。

全量 `go test ./...`、`go test -race ./...` 和 `go vet ./...` 均通过。下一阶段应继续分析回收扫描和合并旧列块的开销，再评估后台维护与写入并行时的延迟。

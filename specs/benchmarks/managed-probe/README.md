# managed 事务适配最小验证

> 本报告记录原型阶段；后续 Store 接入与集成结果见 [managed-store](../managed-store/README.md)。

日期：2026-12-13。Badger v4.9.6，Go 1.26.0，Windows/amd64，Intel Core Ultra 9 285H，Go 基准 GOMAXPROCS=16。

## 结论与边界

独立原型验证了“每实例串行同步提交 + 已完成水位 + 活跃快照保护”的可行性：后续覆盖、删除、LSM 压缩与实际 value-log GC 重写后，固定快照及 NewStreamAt 仍能读取原状态。该原型位于 internal/managedprobe，没有接入 Store，没有更改依赖版本，也未开发备份、恢复或任何管理命令。现有未提交工作保持原状。

最小验证通过不等于全量迁移已完成。当前不需要旧库兼容；正式采用仍需统一现有全部事务入口和锁顺序，并补齐跨 metadata/分区检查点协调。

## 原型约束

- 每个实例独立分配版本。写许可覆盖回调中的读取、修改及同步 CommitAt；只有提交成功才发布读取水位。无全局版本或跨实例事务。
- 回调失败、批次超限或提交前取消不发布结果；CommitAt 开始后返回真实提交结果，不承诺取消能回滚正在落盘的操作。
- 提交返回错误后拒绝新写入和新快照，要求关闭重开。测试既覆盖预提交注入错误，也通过已 Discard 事务验证真实 CommitAt 的失败分支；没有模拟设备掉电或底层磁盘损坏。
- Open 使用 MaxVersion 初始化当前实例水位。保证新写入高于当前持久化版本，不保证无写入事务的临时编号或已被彻底回收的历史编号在跨生命周期后仍被保留；原型不提供可跨重启使用的外部版本游标。
- 快照注册和回收水位推进在同一锁下进行；保守保留最早活跃快照之前一个版本，SetDiscardTs 只前进。Update 的单实例串行化保证在途写事务不会被越过。
- Snapshot 及其事务是单消费者对象，读取/Stream 与 Close 不得并发；回调不得保存事务、主动提交、调用 Discard 或重入适配器。直接操作 raw Badger 仅用于测试维护和故障注入。
- Close 遇到活跃快照返回 ErrSnapshots，调用者释放后重试；等待写许可可以取消。不是完整 Store 的自动取消/等待关闭协议。
- Batch 使用单个事务，超限整体失败；不是会自动拆分提交的 Badger WriteBatch。空库版本 0 的 Stream 单独返回空结果，避免 Badger 的 readTs=0 特殊路径。

## 正确性验证

覆盖并发读改写、提交前后读取可见性、整批提交/超限回滚、回调失败、提交失败、等待期间及回调内取消、提交开始后的取消、反复关闭重开、独立实例版本、版本溢出、多快照引用及回收水位。

保护测试使用超过 value threshold 的旧值；生成可回收日志，重新打开后固定快照，持续覆盖/删除并填充数据触发 memtable 轮转，执行 Flatten 和 GC。测试要求至少一次成功 GC 重写，实测成功 4 次；随后验证旧值和被删除值仍可读、固定 Stream 不含后续新键、最新读取可见新值及删除。释放保护后确认水位可推进。快照长时间固定导致空间增长的压力曲线尚未测量。

验证命令：

```powershell
go test ./...
go test -race ./...
go vet ./internal/managedprobe
go test ./internal/managedprobe -count=10 -timeout=2m
```

全量普通测试、全量 race、原型 vet 和十轮重复测试均通过。以上验证不等于真实断电后的持久性验证；生产 Store 的 managed 路径尚未建立。

## 性能对比

复现命令（先独立运行，避免与全量测试争用 CPU/磁盘）：

```powershell
go test ./internal/managedprobe -run '^$' -bench BenchmarkTransactions -benchtime=20000x -count=3 -timeout=10m
```

两种模式使用相同 Badger 参数、SyncWrites=true、磁盘目录、128 B value，采用不同 worker 的独立键避免普通模式冲突重试。single 是单写者，writers8 是 8 写者，batch16 是每事务 16 条写入，mixed8 是 8 worker、80% 读取/20% 写入。负载反复覆盖固定键，不是追加新数据或 ETSDB 编码/压缩负载。每格为三轮对应指标的中位数；吞吐单位是事务/秒，batch16 的采样条数不能直接与其他行比较。

| 负载 | 普通 txn/s | managed txn/s | 吞吐变化 | 普通写 P99 μs | managed 写 P99 μs |
|---|---:|---:|---:|---:|---:|
| single | 146,853 | 305,058 | +107.7% | 22.4 | 11.2 |
| writers8 | 236,258 | 249,954 | +5.8% | 137.6 | 100.1 |
| batch16 | 41,336 | 52,824 | +27.8% | 95.7 | 82.4 |
| mixed8 | 555,568 | 677,192 | +21.9% | 84.6 | 161.8 |

串行 managed 原型在本机短基准中未显示吞吐下降，但混合负载的写 P99 从 84.6 μs 增至 161.8 μs，写 P50 从 16.7 μs 增至 51.1 μs。整体吞吐提高不能掩盖写者排队代价，也不能据此宣称 managed 模式普遍更快。若业务不接受尾延迟，再设计并验证并发提交及连续完成水位；本阶段不实现。

| 负载/模式 | B/op | allocs/op | HeapAlloc 净变化范围 MiB | 关闭后文件长度 MiB |
|---|---:|---:|---:|---:|
| single/normal | 1,904 | 49 | 0.55–1.81 | 4.24 |
| single/managed | 1,777 | 44 | 0.41–0.87 | 4.24 |
| writers8/normal | 1,728 | 46 | 0.73–2.38 | 4.25 |
| writers8/managed | 1,778 | 45 | 0.05–3.22 | 4.25 |
| batch16/normal | 14,177 | 331 | 6.72–19.30 | 50.83 |
| batch16/managed | 13,972 | 326 | 7.79–12.18 | 50.83 |
| mixed8/normal | 826 | 20 | 0.33–2.27 | 1.65 |
| mixed8/managed | 734 | 18 | 2.34–3.07 | 1.65 |

B/op、allocs/op 为运行期分配量；HeapAlloc 是强制 GC 后的起点至负载结束的净变化，结束不强制 GC，不是峰值或稳定存活堆；不应根据它比较长期内存优劣。文件长度来自目录 Stat.Size 求和，包含运行期预分配，不是 NTFS 实际已分配块；关闭后值也未统一 Flatten/GC，不能代表稳态空间放大。此短负载两模式文件长度接近，无长期磁盘结论。

Windows 使用 QueryPerformanceCounter 采样事务延迟，计时调用和分配开销包含在两模式结果中；吞吐使用基准整段墙钟时间。没有采集 RSS、峰值内存、硬件 flush 保障、长时间压缩吞吐或全量 Store 性能。原始三轮结果见 [results.md](results.md)。

## 正式迁移清点与风险

| 子系统/入口 | 所需工作与风险 |
|---|---|
| partition.go：metadata 打开、分区 openData、驱逐、Close、Sync、GC | 所有实例改由适配器拥有；重开初始化版本；分区租约与快照引用阻止驱逐/删除；Close 与快照释放统一生命周期 |
| badger_kv.go、badger_index.go | 所有 View/Update 走适配器；避免两个包装器为同一个 DB 创建两个版本分配器；保持原查询迭代器作用域 |
| schema.go、tables.go、retention.go | metadata 注册、表 ID/删表状态、配置变更全部通过同一 metadata 提交器；保留现有跨实例操作顺序；审核锁顺序和回调重入 |
| column_store.go、delete_range.go | 原子写入数据和索引、业务 revision 与删除标记语义不变；业务 revision 不等同于 Badger 时间戳 |
| compaction.go、stage_columns.go、reclaim.go | stageColumns 直接 NewTransaction/Commit 并按上限拆分，不能仅机械替换 View/Update；构建、发布和回收每一阶段分别适配；保留构建阶段不占提交锁的现有设计 |
| delta_iter.go、packed_delta.go 及分块查询 | 每次短读先保持现有实时查询语义，不能静默变成全查询长快照；需要长期快照时显式登记和释放，防止阻塞回收 |
| 全部 *badger.DB 直接入口、初始化/错误清理和测试 | 禁止生产调用绕过适配器管理时间戳；统一 commit 失败处理；扩展 Store 集成和故障测试 |

后续只建议两个独立决策：是否根据业务尾延迟要求继续验证并发提交；是否正式将 Store 迁移到 managed 模式。备份实现等待用户后续通知，不在本次交付中启动。

# Stream 异步主备

[English](replication.md) | 简体中文

主备面向异步灾备、人工切换、备库不提供业务查询。业务写入不等待网络确认，也不额外追加逐采样复制日志；主库付出 MVCC 历史保留、检查点协调、后台扫描和网络 IO 成本。

可运行的[双进程示例](../examples/replication/README.md)提供独立 node1/node2 主程序，演示持续写入、主备同步，以及首次同步完成 30 秒后计划切换并恢复反向复制。

## 唯一接入方式

```go
db, err := etsdb.OpenOrCreate("./node-data", etsdb.Options{})
if err != nil { return err }
defer db.Close(context.Background())
m, err := replication.Start(ctx, db, replication.Options{
    InitialRole: replication.RoleReplica,
    InitialPrimaryURL: "https://node-a:9443",
    AdvertiseURL: "https://node-b:9443",
    MaxPackageBytes: 8 << 20,
    StagingBudgetBytes: 256 << 20,
    RebuildBudgetBytes: 64 << 30,
    HistoryBudgetBytes: 8 << 30,
    HistoryIdleTimeout: 2 * time.Hour,
})
if err != nil { return err }
defer m.Close()
mux.Handle(replication.HTTPPathPrefix, m.Handler())
```

`replication.HTTPPathPrefix` 固定为 `/etsdb/replication/v1/`，包含末尾 `/`。`InitialPrimaryURL` 和 `AdvertiseURL` 填写节点的 HTTP(S) 基础地址，省略此前缀。启动时，非空的 `AdvertiseURL` 会更新已保存的地址，留空则沿用原值。重试计划切换的交接请求时，继续使用联系旧主前记录的地址。

主库初始化用 RolePrimary。调用者始终使用同一个 Store、同一根目录。一个 Store 只能附着一个 Manager；Manager 统一调度同步、重试、人工操作、回补及回收。Start 不等待网络同步，Close 取消并等待任务，不关闭调用者 Store。

角色变更统一用 ChangeRole，HTTP 对应 POST /etsdb/replication/v1/role-changes。Planned 在候选新主调用，Failover 在接管节点调用，Rejoin 在希望变为备库的旧主调用。每个场景的 Go/HTTP 示例放在一起，见[人工操作手册](replication-operations.zh-CN.md)。原来的多个构造函数、升降级方法和手工同步循环不再是公开入口。

## 复制和完整位置

源端固定快照 T，增量区间为 (S,T]，并注册持久化保护。全量与增量都通过 exports/snapshot 会话分段传输。全量读取 T 的有效 KV，增量携带相关版本、物理删除标记及 DiscardEarlierVersions 屏障；不能用仅最新值的全量扫描替代增量。

每段校验 SHA-256，接收端先持久化输入，再独占 Load、Sync、记录游标。游标是构建进度，不能作为完整时间线 ACK。全量在私有 generation 构建并校验后原子发布；增量保留应用日志和已校验输入，支持中断重放，部分导入期间禁止故障接管。完整区间结束后才发布 T 和 ACK，空增量也确认 T。

源会话、T、对端、历史、格式和保护水位持久化；默认空闲租约一小时，持续进展续租，不限制总传输时间。主库重启只恢复仍能证明历史完整的快照；历史失效、首次加入或无法恢复的历史才触发自动全量。已绑定节点拒绝其他集群。当前复制协商组合保持协议 1、存储格式 9、badger-v4.9.6-etsdb1；内置身份数据随 Store 一同复制，不改变存储格式，不支持任意版本滚动互通，旧磁盘和备份格式拒绝导入。

## 状态和人工操作

操作提交后返回持久化 ID，后台使用 Manager 的 Context，不依赖 HTTP 请求存活。完整参数指纹保证幂等，重启恢复未完成操作。计划切换先追赶，再排空旧主、固定 F、持久化定向授权，新主应用 F 并创建历史后达到 serving；旧主修复在后台继续。隔离授权发出后旧主不能超时回滚为可写。

故障接管仍需调用者明确确认外部隔离及接受潜在损失。旧主恢复后仅尽力补回存活采样，新主优先，冲突和不确定项跳过并报告。持久化历史链支持多代祖先证明。

备库 B 升主后是否还要调用旧主 A 的 ChangeRole，取决于升主模式：

| 模式 | 旧主是否自动转为备库 | 使用者需要做什么 |
| --- | --- | --- |
| `Planned` | 是。先自动协调隔离，再由 A 在后台回补、重建并持续同步；不要求与 B 升主同时完成。 | 在 B 提交计划升主即可，无需再次调用 A。两端管理接口须互通，B 的 `AdvertiseURL` 须可被 A 访问。 |
| `Failover` | 否。B 不会自动联系 A 或修改其持久化角色。 | 先从外部隔离 A；A 恢复后，在 A 调用 ChangeRole，指定 `Target: RoleReplica`、`Mode: Rejoin` 和 B 的 `PrimaryURL`。 |

计划切换中，B 就绪后即可切业务，A 的后台修复失败会重试，不撤销接管。故障接管中，B 升主不代表 A 已停止写入，必须继续保持外部隔离。完整的 Go 与 HTTP 请求示例见[人工操作手册](replication-operations.zh-CN.md)。

PositionTime、AppliedAt、LastAckAt、PromotedAt 分别表示源检查点、完整应用、源端 ACK 和升主时间。Generation 只表示物理副本发布，HistoryID 表示逻辑历史。CanPromote、PromotionBlocked、Partial、Applying 和 Serving 显示当前可用性，未知尾部损失不得推断为零。

## 传输与历史预算配置

两端均应配置这些参数，以适应后续主备角色互换。`MaxPackageBytes` 为零时默认使用 8 MiB；`StagingBudgetBytes`、`HistoryBudgetBytes` 和 `RebuildBudgetBytes` 必须显式配置为正数。

| 参数 | 作用及触发上限后的行为 | 初始配置方法 |
| --- | --- | --- |
| `MaxPackageBytes` | 接收端请求的单段原生数据上限，全量、增量共用。一个内部 KV 及其元数据、必要的版本丢弃屏障必须放进同一段；超限会暂停复制并报告。 | 先用默认 8 MiB。按最大内部 KV 考虑上限，内部 KV 可能是 packed block，不能仅按单条采样的 Fields 大小判断。出现明确的单 KV 超限时再提高。 |
| `StagingBudgetBytes` | 接收端传输目录的准入预算，包含暂存输入和等待回收的进度记录；超限暂停暂存及导入，后台继续重试。 | 对单关系串行、8 MiB 分段，可从 128～512 MiB 起步。至少为数个分段留出余量，并考虑累积的进度记录。 |
| `HistoryBudgetBytes` | 当前主库的引擎空间相对已记录基线的增长阈值；超限使可续传快照会话失效并释放其版本保护，备库随后可能自动全量重建。 | 按希望覆盖的断线时长及保护期间的空间增长估算，并为业务增长、引擎预分配和写放大留余量。 |

单段上限计算的是原生序列化数据，HTTP 的 JSON/base64 编码和运行时内存另有开销。小分段增加 HTTP、导入和落盘次数，大分段增加单次内存、暂存和失败重传成本。当前普通分段目标最多为 8 MiB，即使提高上限也不会把普通分段自动扩大到该上限；提高参数主要用于容纳更大的单个 KV。上限在会话创建时固定，修改配置不会改变已有会话的上限。

暂存准入当前按“已有传输目录字节数 + 本段原生字节数 × 2”检查。输入被消费并持久化进度后会清理数据文件，完成的进度记录至少保留一小时；还应为这些记录和原子文件发布留出空间。完整数据库大小应纳入重建预算，暂存空间按有界输入和记录占用规划，无需先容纳整个数据库下载包。

历史预算按 `LSMBytes + ValueLogBytes` 相对已记录基线的增长估算，业务新增数据和压缩同样影响该数值。可用以下公式选择初值：

```text
历史预算 ≈ 希望覆盖的断线时长 × 保护期间的引擎空间增长速率 × 余量系数
```

例如保护期间空间增长约 1 MiB/s，希望覆盖 1 小时断线，按两倍余量估算约需 7 GiB，可先配置 8 GiB。后续根据部署环境的空间增长观测调整，不能直接用网络传输速率代替空间增长。接入示例采用这一假设，暂存设为 256 MiB；重建预算 64 GiB 也只是示例，应按库规模另行规划。

`HistoryIdleTimeout` 默认一小时。时间和空间预算都应覆盖目标断线窗口，并为重新连接和追赶留余量；示例为一小时断线目标配置两小时空闲保护。任一保护条件失效都可能触发全量重建。历史预算由后台定期检查，释放版本保护后，物理空间仍由引擎后续回收。整盘容量还应包含重建、保留的旧副本、压缩余量和 `MinFreeBytes`。修改参数后应先关闭 Manager，再在同一个调用者 Store 上重新 `Start`，恢复持久化角色和任务。

## 回补、空间和维护

回补固定源版本、各库逻辑过期边界和库/表/精确序列/时间游标，默认 256 条、512 KiB 一批、1 MiB/s。新主条件检查和补入由目标库协调，回执与采样同事务提交；全局回执索引在库删除重建后仍可定位。默认审计仅保存身份、结果、内容摘要，不复制完整 Fields。分页按编号批次二分定位。

预算是准入、暂停与历史释放阈值，不是 Badger 实时配额；目录长度包含引擎预分配，须按真实库规模和写放大配置。`MinFreeBytes` 提供剩余空间保底；三个传输及历史参数的用途、取值方法见上文“传输与历史预算配置”。

重建预算累计计算全部未完成 generation，包括尚未登记的残留目录；当前已发布引擎和已登记的完整恢复副本不计入该预算。传输过期时，先持久化废弃记录，再清除应用指针；关闭后的未完成构建及其暂存文件可立即回收，重启后继续处理，不适用完整恢复副本的 7 天保留期。增量传输过期时保留当前部分导入的引擎，并保持业务隔离，直到全量重建完成发布。

后台独立检查租约、历史增长、退休副本和审计资源，不依赖新同步请求。完整副本和未回补源保留；旧 generation 从发布退休起至少保留 7 天。审计详情默认保留 30 天，AuditBudgetBytes 默认 512 MiB，达到预算暂停新记录；操作幂等摘要和回补汇总保留。完成的传输进度记录保留至少一小时。受管身份标记防止清单丢失后退回单机，控制状态使用相对路径与持久化意图恢复。

验证包括机制级回归和竞态检测。进程重启测试不等于硬件掉电认证，部署文件系统及跨平台发布保证仍应纳入环境验收；不以小型测试数据推导生产吞吐或容量。

默认 HTTP 通信限制连接、TLS、响应头和一分钟数据空闲，不对持续有进展的传输设置固定总时长。单个原生 KV 超过 MaxPackageBytes 时暂停并报告，需提高单段上限和暂存预算，不能通过转全量绕过；该上限不是整个区间大小限制。

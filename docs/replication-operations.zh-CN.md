# 主备人工操作手册

[English](replication-operations.md) | 简体中文

## 启动

主备共用唯一启动入口 Start，调用者持有和关闭一个 Store，只配置一个根目录。Start 等待本地恢复后返回，随后可立即挂载 Handler，不等待网络同步。

```go
db, err := etsdb.OpenOrCreate("./node-data", etsdb.Options{})
if err != nil { return err }
defer db.Close(context.Background())
manager, err := replication.Start(ctx, db, replication.Options{
    NodeID: "b", InitialRole: replication.RoleReplica,
    InitialPrimaryURL: "https://node-a:9443",
    AdvertiseURL: "https://node-b:9443",
    MaxPackageBytes: 8 << 20,       // 单段原生数据上限；默认也是 8 MiB。
    StagingBudgetBytes: 256 << 20,  // 接收端暂存及进度记录预算。
    RebuildBudgetBytes: 64 << 30,   // 未完成重建副本预算，按全库和引擎开销规划。
    HistoryBudgetBytes: 8 << 30,    // 主库历史保护期间的空间增长阈值。
    HistoryIdleTimeout: 2 * time.Hour, // 示例留出断线后重连和追赶的时间。
    MinFreeBytes: 512 << 20,
})
if err != nil { return err }
defer manager.Close() // 先停任务，再关闭调用者的 Store。
mux.Handle(replication.HTTPPathPrefix, manager.Handler())
```

`replication.HTTPPathPrefix` 固定为 `/etsdb/replication/v1/`，包含末尾 `/`。`InitialPrimaryURL` 和 `AdvertiseURL` 填写节点基础地址，不包含此前缀。

主库首次初始化用 RolePrimary，不填 InitialPrimaryURL。初始角色和地址仅用于首次初始化，重启恢复持久化角色、上游和未完成操作，改配置不能绕过隔离或升主。AdvertiseURL 须可被对端访问，供计划切换后旧主自动重新加入。首次备库加入要求用户命名空间为空，已绑定副本拒绝其他集群。

预算为示例值，单段、暂存、历史保护和重建分别规划；其中重建空间须覆盖完整库、引擎预分配和写放大。宿主提供 TLS、身份认证、按场景授权、网络监听及业务路由。独立 node1/node2 主程序、持续写入和定时计划切换见[双进程示例](../examples/replication/README.md)，其运行说明也包含 TLS 与复制预算的配置示例。

## 配置单段、暂存和历史预算

两端都应配置预算，以便角色切换后继续使用。下表中的起步值适用于单关系串行传输；详细机制见[传输与历史预算配置](replication.zh-CN.md#传输与历史预算配置)。

| 参数 | 建议及判断依据 | 达到限制时如何处理 |
| --- | --- | --- |
| `MaxPackageBytes` | 默认 8 MiB，约束单段而非整个全量或增量；按最大内部 KV（包括 packed block）规划。当前普通分段目标最多为 8 MiB。 | 单 KV 超限会报错并重试；提高接收端上限及相应暂存预算，并确认后续使用新会话的上限。已有会话保留原上限。 |
| `StagingBudgetBytes` | 必须显式配置，可从 128～512 MiB 起步。准入检查包含已有传输目录占用和本段原生大小的两倍，需为进度记录、编码和原子发布留余量。 | 暂存和导入暂停，后台继续重试；检查传输目录占用，释放空间或提高预算。完整库的重建空间由 `RebuildBudgetBytes` 单独规划。 |
| `HistoryBudgetBytes` | 必须显式配置。按“断线时长 × 保护期间引擎空间增长速率 × 余量系数”估算；该增长包含业务数据、预分配和压缩影响。 | 主库使旧快照会话失效并释放版本保护，备库可能自动全量重建。历史保护释放不保证磁盘空间立即下降。 |

例如空间增长约 1 MiB/s，要覆盖一小时断线，两倍余量约为 7 GiB，示例取 8 GiB；应结合实际部署的空间增长调整。`HistoryIdleTimeout` 默认一小时，示例设为两小时以留出重连和追赶余量；时间或空间保护任一失效都可能转全量。延长断线续传窗口需同时规划这两个参数。

这些值通过 `Start` 的 Options 读取。调整后关闭 Manager，再在同一个调用者 Store 上重新 `Start`，持久化角色和任务会恢复；Manager 关闭不会关闭该 Store。整盘空间还应包含保留的旧副本、压缩开销和 `MinFreeBytes`，不能把任一预算当作引擎的严格磁盘上限。

## 操作提交和查询

所有角色变更在希望改变角色的本节点调用 ChangeRole，HTTP 对应唯一外部入口 POST /etsdb/replication/v1/role-changes。成功返回持久化操作，HTTP 为 202，不代表已切换。HTTP 断开不取消已提交任务。相同 RequestID、相同完整参数定位同一操作，不同参数拒绝。

```go
op, err := manager.Operation(operationID)
if err != nil { return err }
// queued / running / retrying / completed；Phase 为持久化阶段。
// completed、Phase=serving 且 manager.Status().Serving 才表示业务可切换。
fmt.Printf("%s %s %s\n", op.State, op.Phase, op.Error)
```

```sh
curl https://node-b:9443/etsdb/replication/v1/operations/OPERATION_ID
curl https://node-b:9443/etsdb/replication/v1/status
```

请求超时应查询操作或重发原请求，不能推断回滚。宿主无需为角色变化重新启动同步 goroutine。

## 备库升主后，是否还需要调用旧主的 ChangeRole？

计划切换不需要；故障接管需要在旧主恢复后调用。两种模式都在候选新主 B 提交升主请求，但对旧主 A 的处理不同，Go API 与 HTTP 接口遵循相同规则。

| 升主模式 | 旧主 A 的处理 | 使用者是否需要再次调用 A 的 ChangeRole |
| --- | --- | --- |
| `Mode: Planned` | Manager 自动协调 A 隔离；B 接管后，A 在后台自动回补、重建，并作为备库持续同步。 | 不需要。只需在 B 提交一次计划升主请求，宿主在 B 就绪后切换业务路由。 |
| `Mode: Failover` | B 不会自动联系 A 或修改 A 的持久化角色。A 仍须由基础设施保持隔离。 | 需要。A 恢复后，在 A 提交 `Target: RoleReplica`、`Mode: Rejoin`，并用 `PrimaryURL` 绑定 B，示例见下文“旧主 A 恢复并加入 B”。 |

计划切换要求两端管理接口互通，且 B 的 `AdvertiseURL` 是 A 可访问的 B 管理地址。B 开放业务时，A 可能仍处于隔离、回补或重建阶段；自动转为备库并不意味着与 B 升主同时完成。A 的修复失败会由后台任务重试，不会撤销 B 的接管。确认 A 完成重建并持续同步后，才算灾备保护恢复。

故障接管前必须从外部隔离 A，不能因为 B 已经升主，就认为 A 已自动停止写入。A 恢复后应保持隔离并提交 Rejoin 操作，完成回补和重建后再作为备库运行。

## 计划切换 A → B

在 B 提交。内部先追赶，再请求 A 排空修改、持久化隔离和定向授权，B 完整应用最终 F、建立新历史后开放业务。对端不可达时不会自动变为故障接管。

```go
op, err := managerB.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RolePrimary, Mode: replication.Planned,
    RequestID: "planned-001", ExpectedHistory: managerB.Status().HistoryID,
})
if err != nil { return err }
```

```sh
curl -X POST https://node-b:9443/etsdb/replication/v1/role-changes -H 'Content-Type: application/json' -d '{"target":"primary","mode":"planned","request_id":"planned-001","expected_history":"HISTORY"}'
```

操作 completed / serving 后即可把业务路由切到 B。A 的回补、重建在后台继续，不必等待全库修复；修复失败不会撤销接管。A 发出授权后超时或重启不会恢复旧主写入。A 最终变为完整备库并追上后，才表示灾备保护恢复。

## 故障接管

先通过基础设施隔离 A，再在 B 提交。两个明确确认必需；只有完整且未处于部分导入状态的备库可以升主。

```go
op, err := managerB.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RolePrimary, Mode: replication.Failover,
    RequestID: "failover-001", ExpectedHistory: managerB.Status().HistoryID,
    OldPrimaryIsolated: true, AcceptDataLoss: true,
})
if err != nil { return err }
```

```sh
curl -X POST https://node-b:9443/etsdb/replication/v1/role-changes -H 'Content-Type: application/json' -d '{"target":"primary","mode":"failover","request_id":"failover-001","expected_history":"HISTORY","old_primary_isolated":true,"accept_data_loss":true}'
```

完成后切业务。PositionTime 表示源检查点时间，AppliedAt 表示本地完整应用时间，PromotedAt 才是升主时间。内部版本差不能等同采样数或损失秒数，未知尾部损失仍未知。结合 CanPromote、PromotionBlocked、Applying、Partial 判断候选状态。

## 旧主 A 恢复并加入 B

在 A 提交。A 持久化隔离、固定源版本和逻辑过期边界，证明共同祖先，再向 B 条件补入。最终报告持久化后才自动重建为备库，运行错误保留旧副本重试。

```go
op, err := managerA.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RoleReplica, Mode: replication.Rejoin,
    RequestID: "rejoin-001", ExpectedHistory: managerA.Status().HistoryID,
    PrimaryURL: "https://node-b:9443",
})
if err != nil { return err }
```

```sh
curl -X POST https://node-a:9443/etsdb/replication/v1/role-changes -H 'Content-Type: application/json' -d '{"target":"replica","mode":"rejoin","request_id":"rejoin-001","expected_history":"OLD_HISTORY","primary_url":"https://node-b:9443"}'
```

新主完整采样、点墓碑、已删除或同名重建的库表、过期水位均优先；删除时原本不存在且没有点墓碑的采样允许回补。旧主墓碑不会覆盖新主。历史链支持多次切换前的共同祖先证明。

```go
op, err := managerA.Operation(operationID)
if err != nil { return err }
report, err := managerA.RecoveryReport(op.Recovery)
if err != nil { return err }
items, total, err := managerA.RecoveryItems(op.Recovery, 0, 256)
_ = report; _ = items; _ = total
return err
```

```sh
curl https://node-a:9443/etsdb/replication/v1/recoveries/RECOVERY_ID
curl 'https://node-a:9443/etsdb/replication/v1/recoveries/RECOVERY_ID/items?offset=0&limit=256'
```

回补默认最多 256 条、512 KiB 一批，单库事务持久化写入与回执，默认限速 1 MiB/s。超大单条独立发送，逻辑编码超过 16 MiB 则暂停保留源，不悄悄跳过。审计保存身份、结果和摘要，不重复保存完整 Fields。旧恢复副本在新备库发布后至少保留 7 天，再由后台回收。

## 断线、重启和空间

全量和增量均按有界段下载、校验、落盘、记录游标。全量不先下载整库包，增量不因总量超过单段上限而退化为全量。部分增量期间禁止接管，保留已校验输入用于重放；整个区间完成后才推进完整位置并 ACK。

源会话和保护持久化，默认空闲保护一小时，持续进展可续租，不限制总复制时长。重启只恢复能证明历史完整的会话，历史失效才自动全量。预算是准入和暂停阈值，不是 Badger 实时磁盘配额；空间不足不删除唯一完整或未回补副本。释放空间或调整预算后内部任务继续重试。

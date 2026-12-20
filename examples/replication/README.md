# 双进程主备同步与计划切换

`node1/main.go` 和 `node2/main.go` 是两个独立主程序，各自持有一个 Store 和一个复制 Manager，使用独立数据目录。公共宿主代码在 `internal/demo`。

在仓库根目录打开两个终端，分别启动：

```sh
# 终端 1：初始主库，每秒写入一条演示采样。
go run ./examples/replication/node1
```

```sh
# 终端 2：初始备库，同步完成后再运行 30 秒，发起 node1 → node2 计划切换。
go run ./examples/replication/node2
```

| 节点 | 初始角色 | 管理地址 | 默认数据目录 |
| --- | --- | --- | --- |
| node1 | primary | http://127.0.0.1:8080 | ./data/replication/node1 |
| node2 | replica | http://127.0.0.1:8081 | ./data/replication/node2 |

node2 等到首次完整同步（`CanPromote`、`Bound` 且已有 `LastSyncAt`）才开始计时；到时仍须处于完整可升主状态，才调用 `ChangeRole(Planned)`。两端的管理地址均通过 `AdvertiseURL` 配置，确保旧主能够自动跟随新主。复制由 Manager 在后台调度，通常约每 10 秒同步一次，业务写入不等待复制。

切换会先追赶、隔离并排空 node1，再同步最终检查点、开放 node2。两个主程序均只在 `Status().Serving` 时写入；Store 继续在内部强制检查角色，处理状态检查与写入之间的切换竞争。node1 停止写入，随后由 Manager 自动回补、重建并持续同步 node2，无需再手动降级 node1。node2 开始写入后，程序持续运行；按 Ctrl+C 停止，依次关闭服务、Manager 和 Store。

采样写入数据库 `replication_demo` 的 `samples` 表，标签 `writer` 标识实际写入节点。日志示意：

```text
[node1] ... write: writer=node1 ... rows(node1=30 node2=0)
[node2] ... initial sync complete; planned switch in 30s
[node2] ... planned switch submitted: operation=...
[node2] ... planned switch: state=completed phase=serving error=""
[node2] ... planned switch complete; node2 is serving, node1 repairs and follows automatically
[node2] ... write: writer=node2 ... rows(node1=31 node2=1)
[node1] ... role=replica serving=false primary=http://127.0.0.1:8081
```

上面计数和日志先后顺序仅作示意。node2 的 `rows(node1=...)` 显示切换前从 node1 同步来的采样；`rows(node2=...)` 随新主写入增加。备库不开放业务查询，通过复制状态观察其进度：

```sh
curl http://127.0.0.1:8080/etsdb/replication/v1/status
curl http://127.0.0.1:8081/etsdb/replication/v1/status
```

node2 升主与 node1 完成修复不是同时发生。等 node1 为 `replica`、`can_promote=true`、`applying=false`、`full_required=false`，且 `primary_url` 指向 node2，再观察 `position` 和 `last_sync_at` 继续推进，表示反向复制已经恢复。版本位置不等于采样条数。

## 调整演示时间与地址

```sh
# 首次同步完成后等待 10 秒切换；设为 0 则禁用定时切换。
go run ./examples/replication/node2 -switch-after 10s

# 自定义端口时，两端的发布地址和 node2 的上游地址要对应修改。
go run ./examples/replication/node1 -listen 127.0.0.1:9080 -advertise http://127.0.0.1:9080 -data ./data/demo2/node1
go run ./examples/replication/node2 -listen 127.0.0.1:9081 -advertise http://127.0.0.1:9081 -primary http://127.0.0.1:9080 -data ./data/demo2/node2 -switch-after 10s -write-every 500ms
```

默认节点身份固定为 `node1`、`node2`。重启沿用持久化角色和未完成操作，不会把已经降级的 node1 再次初始化为主库，也不会把已升主的 node2 重新初始化为备库或再次发起定时切换。计时尚未提交就退出时，重启后从首次完整同步状态重新计时。要从初始主备关系重新演示，先停止两端，再为两端指定一组新的空数据目录。

此定时切换用于本机演示，不是自动选主或故障检测；对端失联时计划切换会重试，不自动改为故障接管。角色变更流程见[人工操作手册](../../docs/replication-operations.zh-CN.md)。

## TLS 与复制预算配置

两个节点共用 [internal/demo/demo.go](internal/demo/demo.go) 中的宿主实现，默认使用本机 HTTP。需要 TLS 时，将 `runNode` 中启动 HTTP 服务的 goroutine 替换为：

```go
go func() {
    serverErrors <- server.ServeTLS(listener, "./certs/node.crt", "./certs/node.key")
}()
```

每个进程使用自己节点的证书和私钥，证书应覆盖对端访问时使用的主机名或 IP。两端的 `-advertise` 和 node2 的 `-primary` 均改为对应的 `https://` 地址。出站 HTTPS 默认使用系统信任根；私有 CA、客户端证书或复制凭据通过 `replication.Options.HTTPClient` 配置，管理接口的身份认证和授权由宿主接入。

单段、暂存、重建和历史预算也在 `runNode` 的 `replication.Start` 调用中配置，两端使用同一套配置以支持角色互换：

```go
manager, err := replication.Start(ctx, db, replication.Options{
    NodeID: cfg.NodeID, InitialRole: cfg.InitialRole,
    InitialPrimaryURL: cfg.PrimaryURL, AdvertiseURL: cfg.AdvertiseURL,
    MaxPackageBytes: 8 << 20,           // 单个原生复制段上限：8 MiB。
    StagingBudgetBytes: 256 << 20,     // 暂存输入与进度记录：256 MiB。
    RebuildBudgetBytes: 64 << 30,      // 未完成重建副本：64 GiB。
    HistoryBudgetBytes: 8 << 30,       // 历史保护期间的引擎空间增长：8 GiB。
    HistoryIdleTimeout: 2 * time.Hour, // 无进展时的历史保护期限。
    MinFreeBytes: 512 << 20,           // 磁盘剩余空间保底：512 MiB。
})
if err != nil {
    return err
}
```

这些值是示例准入阈值，不是目录的实时磁盘配额。暂存、重建、历史预算必须显式配置为正数；重建预算应覆盖全库和引擎开销，历史预算应按希望覆盖的断线时长与实际空间增长规划。具体取值及调整方式见[传输与历史预算配置](../../docs/replication.zh-CN.md#传输与历史预算配置)。

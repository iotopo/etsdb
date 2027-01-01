# ETSDB 原生 HTTP API

[English](http-api.md) | 简体中文

ETSDB 提供 Store 级 `net/http` handler，同一个 handler 可以管理和访问多个 Database。接口参考 InfluxDB 的批量写入和流式查询能力，使用 ETSDB 原生 JSON 协议，不兼容 InfluxDB 客户端、line protocol、InfluxQL 或 Flux。

## 接入与生命周期

```go
// import "github.com/iotopo/etsdb"
// import "github.com/iotopo/etsdb/httpapi"

engine, err := etsdb.OpenOrCreate("./data/http", etsdb.Options{})
if err != nil { return err }
defer engine.Close(context.Background())

handler, err := httpapi.NewHandler(engine, httpapi.Options{})
if err != nil { return err }
mux := http.NewServeMux()
mux.Handle(httpapi.PathPrefix, handler)
server := &http.Server{
    Addr: ":8080", Handler: mux, ReadHeaderTimeout: 10 * time.Second,
}
```

`httpapi.PathPrefix` 固定为 `/etsdb/api/v1/`，包含末尾 `/`。handler 使用完整路径，挂载时不需要 `StripPrefix`。宿主创建监听器、设置连接和请求超时、管理并发、TLS 与授权权限，并先停止 HTTP 服务、等待请求退出，再关闭 Store。handler 不创建或关闭 Store，不创建默认 Database。通过 `httpapi.Options.Principal` 配置认证与主体解析，通过 `Authorize` 执行逐请求授权。未配置 `Principal` 时允许匿名访问。

可选配置：

通过 `httpapi.Options.StagingDir` 显式指定备份/恢复暂存根目录，例如 `httpapi.Options{StagingDir: "/var/lib/etsdb-staging"}`。指定路径直接使用，不再追加 `etsdb/http-staging`；相对路径在创建 handler 时相对于工作目录解析，不存在的目录自动创建，权限为 `0700`（受 umask 影响，仅适用于支持该权限的平台）。显式路径无效时返回错误，不回退。空值依次使用用户缓存目录、系统临时目录。独立服务对应参数为 `etsdb serve --staging-dir /var/lib/etsdb-staging`。配置后，下文的暂存文件及异步备份子目录均位于该根目录下；重启恢复保留的异步备份需要保持此路径不变。

```go
handler, err := httpapi.NewHandler(engine, httpapi.Options{
    MaxRequestBytes:      8 << 20,
    MaxRestoreBytes:      1 << 30,
    MaxJSONResponseBytes: 32 << 20,
    StreamChunkRows:      256,
})
if err != nil { return err }
mux.Handle(httpapi.PathPrefix, handler)
```

零值选择示例中的默认值，负值返回包装 `etsdb.ErrInvalidArgument` 的配置错误。普通请求体限制包含尾随空白，恢复上传使用独立的 `MaxRestoreBytes`。JSON 响应大小限制适用于查询、历史和其他 JSON 成功响应；创建库的响应会在提交前编码检查，超限返回 422 且不创建库。NDJSON 不受总响应字节限制，每帧最多配置的行数。单行仍可能很大，宿主应按业务需要设置写入和并发预算。请求取消或写响应失败会停止查询遍历。

每次请求解析当前 Database，支持同名库删除重建及 Store 的复制代际切换。被复制角色阻断业务访问时，读写与健康检查都返回 503；健康检查不是独立的进程存活探针。业务 API 不自动把请求转发到主库。

## 内置用户管理

通过 `UseBuiltinAuth: true` 可选接入 Store 内置用户和角色，默认仍由宿主管理认证。内置模式与 `Principal`、`Authorize` 互斥，混用返回配置错误。该选项不自动初始化账号。独立 `etsdb serve` 始终接入内置管理；新 Store 允许匿名业务访问，并可通过 `POST /auth/initialize` 匿名创建首个管理员；其他用户管理需要管理员认证。

`GET /capabilities` 返回 `user_management.builtin` 和 `authentication.provider`；内置模式还包含 `authentication.required`。`GET /permissions` 返回当前调用方动作。Studio 同时检查内置能力和 `auth.users.read` 才显示菜单；宿主模式不注册内置管理路由。能力接口返回404时按服务不支持该接口处理，其他错误应提示。能力接口遵循所选认证策略。

管理接口包括 `POST /auth/initialize`（请求 `{name}`，201 返回 `{user,token,secret}`，仅允许首次初始化）、`GET /auth/me`、`/auth/users` 用户列表和创建、`/auth/users/{user}` 详情与更新删除、`/auth/users/{user}/grants` 替换授权，以及 `/auth/users/{user}/tokens` 下的 Token 创建、列表和撤销。用户更新删除须携带当前 version，冲突返回409；Token 明文只在创建时返回一次。完整请求、权限和持久化行为见[内置用户和权限管理](auth.zh-CN.md)。

## 路由

以下路径均以 `/etsdb/api/v1/` 开头，`D` 表示 `databases/{database}`。

| 方法与路径 | 请求与响应 |
| --- | --- |
| `GET /health` | 200，`{"status":"ok"}` |
| `GET /databases` | 200，`{"databases":[...]}`，按名称排序，包含系统库 |
| `POST /databases` | 创建逻辑库；201 返回库信息及 Location，同名返回 409 |
| `GET /D` | 200 返回库信息 |
| `PATCH /D` | `{"retention":"14d"}`；成功 204 |
| `DELETE /D` | 删除逻辑库；成功 204，不存在也成功 |
| `POST /D/write` | 单条采样对象；成功 204 |
| `POST /D/write/batch` | `{"points":[采样对象,...]}`；原子提交，成功 204 |
| `POST /D/query` | 查询对象；200 返回分组 JSON，或通过 Accept 选择 NDJSON |
| `POST /D/count` | 查询对象；200 返回 `{"count":123}` |
| `POST /D/delete` | 条件删除对象；成功 204 |
| `GET /D/tables/{table}` | 200 返回表内最新采样，无采样返回 404 |
| `GET /D/tables/{table}/history` | 历史分页；200 返回 `{"items":[...],"next":"..."}` |
| `GET /D/tables` | 表名游标分页；200 返回 `{"tables":[...],"next":"..."}` |
| `GET /D/tables/{table}/schema` | 200 返回 `{"fields":[{"id":1,"name":"n","type":"int"}]}` |
| `DELETE /D/tables/{table}` | 删除表及其数据；成功 204，不存在也成功 |

Database、Table 名称区分大小写，按单个 URL 路径段编码。例如名称 `plant/A` 编码为 `plant%2FA`。名称为 `.` 或 `..` 时分别使用 `%2E`、`%2E%2E`，避免路径规范化。Location 使用该编码方式。普通读写指定不存在的库返回 404，不会隐式建库；未知路由返回 404，方法错误返回 405 和 Allow。

`_internal` 可查询、读取 schema。修改由核心的系统库规则限制。复制协议继续使用独立的 `/etsdb/replication/v1/` 前缀，可挂在同一个 mux 上。

## GUI 管理接口

| 方法与路径 | 请求与响应 | 授权动作 |
| --- | --- | --- |
| `GET /stats` | 200，实例统计、LSM 和 Value Log 字节数、操作计数及维护状态 | `store.stats` |
| `GET /D/stats` | 200，库标识、状态、操作计数、维护状态及空间估算 | `database.stats` |
| `GET /monitoring` | 200，采集配置 | `monitoring.read` |
| `PUT /monitoring` | 整体替换采集配置，成功 204 | `monitoring.configure` |
| `GET /permissions` | 200，当前主体在指定资源上被授予的动作 | 由同一授权回调计算 |
| `POST /D/truncate` | 清除指定范围的样本并保留表结构，成功 204 | `maintenance.truncate` |
| `POST /D/compact` | 202，返回任务 ID，`Location` 指向状态接口 | `maintenance.compact` |
| `GET /D/compact/{task}` | 200，返回任务状态 | `maintenance.compact` |
| `GET /D/backup` | 200，下载单库原生备份文件 | `database.backup` |
| `POST /D/backups` | 202，启动全量或增量备份并返回 `backup_id`，`Location` 指向任务状态 | `database.backup` |
| `GET /D/backups` | 200，返回 `{"backups":[...]}`，按创建时间倒序列出当前库实例未过期的任务 | `database.backup` |
| `GET /D/backups/{backup_id}` | 200，读取任务状态 | `database.backup` |
| `GET /D/backups/{backup_id}/file` | 200 下载完整文件，206 下载指定字节范围 | `database.backup` |
| `HEAD /D/backups/{backup_id}/file` | 200，读取文件长度和 `ETag` | `database.backup` |
| `POST /D/restore` | 上传原生备份并创建目标库，201 和新库的 `Location` | `database.restore` |
| `POST /D/restore/uploads` | 提交 `{"size_bytes":123}`，可附加 `part_sizes`，返回 201 和上传地址 `Location` | `database.restore` |
| `HEAD /D/restore/uploads/{upload_id}` | 204，读取上传状态和已接收偏移量 | `database.restore` |
| `PATCH /D/restore/uploads/{upload_id}` | 追加二进制分块，返回 204 和新偏移量 | `database.restore` |
| `DELETE /D/restore/uploads/{upload_id}` | 释放会话和暂存文件，返回 204 | `database.restore` |
| `POST /D/restore/uploads/{upload_id}/complete` | 校验并恢复为新库，返回 201 和新库的 `Location` | `database.restore` |

统计响应包含 `run_id` 和 `snapshot_at`。进程内操作计数可按 `run_id` 区分不同运行周期。单库 `storage.estimated_storage_bytes` 是估算值，`observed_at` 是采集时间，`valid` 表示是否已有可用估算。监控历史可以通过已有查询接口读取授权范围内的 `_internal` 表，见[监控文档](monitoring.zh-CN.md)。

更新监控配置时提交 `{"enabled":true,"interval":"10s","retention":"7d"}`。采集间隔至少为 1 秒，保留期至少等于采集间隔。

清空数据时必须明确指定 `{"all_tables":true}` 或 `{"tables":["telemetry"]}`。可附加 `since` 和 `until`，区间为左闭右开，省略的一侧无界。全量清空会替换所选表的实例并保留字段结构。磁盘空间由后续维护回收。

压缩状态为 `running`、`succeeded` 或 `failed`，失败时附 `error_code`。每个 handler 同时接受一个手动压缩任务，最多保留最近 64 个任务的状态。

同步备份和恢复在请求内完成。下载为 `application/octet-stream`，恢复使用同一媒体类型上传原始文件内容。服务端使用临时文件暂存，客户端路径由客户端解释。恢复目标是新逻辑库，重名或同类操作正在运行时返回 409，备份内容无效返回 400，上传过大返回 413。整实例恢复使用独立的存储生命周期。

异步备份的创建请求留空或提交 `{"kind":"full"}` 即可创建兼容旧版的全量备份。提交 `{"kind":"full","chainable":true}` 创建可作为增量基线的全量备份，响应会回显 `chainable: true`。提交 `{"kind":"incremental","base_backup_id":"<前一段备份 ID>"}` 创建增量备份。轮询 `Location`，状态为 `running`、`succeeded` 或 `failed`。成功时响应包含 `size_bytes`、`download` 和 `expires_at`，失败时包含 `error_code`。增量任务回显 `base_backup_id`。该 ID 可以指向已启用 `chainable` 的全量备份或已有增量备份，且同一源库实例的整条链都必须已成功并仍在服务端保留。请下载并保存整条链中的文件。下载使用同一份文件，续传请求可携带 `Range: bytes=<已保存字节数>-` 和之前取得的 `If-Range: <ETag>`。收到 206 时追加文件，收到 200 时从头写入。

每个 handler 同时运行一个异步备份任务，最长运行一小时。普通全量备份最多保留八份，从完成起保留一小时。可作为增量基线的全量备份和增量备份共最多保留 128 份，默认每份从成功完成起保留 48 小时，通过 `Options.BackupChainRetention` 配置。新增增量时需要链中最早的文件仍在有效期内。到期后禁止新的下载和增量引用，已开始的操作可以继续使用文件。暂存文件清理成功后释放容量，清理失败会自动重试。容量用尽或文件尚未就绪时返回 409。备份 ID 绑定源库实例，删除并重建同名库后，旧 ID 返回 404，列表也会过滤这些记录。

异步备份的文件和元数据保存在服务运行账户的用户缓存目录中，路径为 `etsdb/http-staging/backups/<实例路径摘要>/backup-<ID>/`，其中实例路径摘要由 Store 的绝对路径生成。该目录与同步传输使用的 `transfer-*` 临时目录分开。服务使用同一账户、同一实例路径重新启动后，会加载未过期记录、检查文件类型与大小，并恢复下载和到期清理。成功备份的到期时间保持不变，增量链可继续追加。运行中断的任务恢复为 `failed`，错误码为 `backup_interrupted`，从恢复时起最多保留一小时。文件缺失、类型异常或大小不符的成功任务恢复为 `failed`，错误码为 `backup_file_unavailable`。元数据损坏或版本无法识别的目录保留在磁盘上供排查，并从列表中排除。缓存目录被外部清理后无法恢复相应备份。

列表包含运行中、成功和失败任务，空列表返回 `{"backups":[]}`。每条任务增加 `created_at`，终态任务增加 `completed_at`，时间采用 UTC RFC 3339 格式。查询列表与查询单条状态使用相同的 `database.backup` 权限，客户端重连后可加载列表并继续轮询运行中的任务。升级前创建的临时备份缺少持久化元数据，无法通过新列表恢复。

恢复上传会话绑定目标库名。对创建响应中的 `Location` 发起 `PATCH`，请求体是原生备份的连续字节，使用 `Content-Type: application/octet-stream` 和 `Upload-Offset` 指明起点。连接中断或偏移量冲突后，用 `HEAD` 查询服务端确认的 `Upload-Offset`，从该位置继续发送。偏移量达到 `Upload-Length` 后调用 `/complete`。恢复成功后，在会话有效期内重试完成请求仍返回 201。

恢复增量链时，按全量、第一段增量、第二段增量的顺序拼接文件字节。创建上传会话时提交 `{"size_bytes":1230,"part_sizes":[1000,150,80]}`，其中 `part_sizes` 填各文件的实际字节长度，最多 128 段，长度之和必须等于 `size_bytes`。`Upload-Offset` 表示整个拼接流的偏移量，单次 `PATCH` 可以跨过文件边界。`/complete` 校验每段内容、来源和前序文件摘要，整条链通过后才发布新库。旧版全量文件和按采样时间截取的备份可单独恢复。创建增量链需要显式启用增量格式的无时间范围全量备份。

Go 调用先用 `db.Backup(ctx, "full.etsdb", etsdb.BackupOptions{Chainable: true})` 创建基线，再用 `db.Backup(ctx, "delta.etsdb", etsdb.BackupOptions{BaseBackups: []string{"full.etsdb"}})` 生成第一段增量。后续备份在 `BaseBackups` 中按顺序列出全量和此前各段。恢复时用 `store.Restore(ctx, "full.etsdb", "restored", etsdb.RestoreOptions{AdditionalBackups: []string{"delta.etsdb"}})`。生成增量会以流式方式比对当前快照和已有备份链的临时磁盘索引。索引默认最多占用 8 GiB，可通过 Go 的 `BackupOptions.MaxScratchBytes` 或 HTTP 的 `Options.MaxBackupScratchBytes` 配置。超过上限时任务失败，HTTP 任务返回错误码 `backup_scratch_limit`。增量文件只保存有变化的记录、删除记录和必要元数据。

会话从创建起保留一小时，响应通过 `Upload-Expires` 返回到期时间。每个 handler 最多同时保留四个占用暂存空间的上传，最多保留 128 条会话记录。完成恢复后立即释放上传名额，保留会话记录供客户端重试。放弃上传时可用 `DELETE` 释放名额和记录。每个会话的文件大小受 `MaxRestoreBytes` 限制。服务重启后需要重新创建会话。

同步备份和恢复暂存文件位于服务账户的用户缓存目录下的 `etsdb/http-staging/transfer-*`。如果无法获取用户缓存目录（例如 Linux 环境同时缺少 `XDG_CACHE_HOME` 和 `HOME`），HTTP 暂存目录回退到系统临时目录（`os.TempDir()`）下的 `etsdb/http-staging`，异步备份及元数据也使用该位置。重启后恢复保留的备份要求暂存路径保持一致；系统清理临时目录可能删除这些备份。Linux 服务可将 `XDG_CACHE_HOME` 设置为可写的绝对路径以固定缓存位置。异步备份使用独立的 `backups/<实例路径摘要>/backup-<ID>` 子目录。启动恢复发现过期备份时会安排后台清理，清理失败按一分钟间隔重试。缺少元数据的目录会在创建满一小时后重新获取文件锁并检查内容，仍缺少元数据时执行清理。若期间已生成有效元数据，则恢复为正常任务。

```sh
curl --fail -o factory.etsdb http://localhost:8080/etsdb/api/v1/databases/factory/backup
curl --fail -H 'Content-Type: application/octet-stream' --data-binary @factory.etsdb \
  http://localhost:8080/etsdb/api/v1/databases/factory_copy/restore
```

## 建库和写入

以下命令使用 shell 的单引号 JSON 形式：

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases \
  -H 'Content-Type: application/json' \
  -d '{"name":"factory","precision":"ms","retention":"30d","compression_window":"1h"}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","timestamp":"2026-12-11T08:00:00Z","tags":{"device_id":"pump-001","line":"A"},"fields":{"temperature":24.5,"pressure":5.2}}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write/batch \
  -H 'Content-Type: application/json' \
  -d '{"points":[{"table":"telemetry","tags":{"device_id":"pump-001"},"fields":{"temperature":25.0}},{"table":"telemetry","tags":{"device_id":"pump-002"},"fields":{"temperature":26.0}}]}'
```

创建参数默认：precision 为 `ms`，timezone 为 `"UTC"`，retention 为 `"0"`（无限保留），compression_window 为 `"1h"`。precision 支持 ns/us/ms/s；timezone 使用 IANA 名称，例如 `"Asia/Shanghai"` 或 `"America/New_York"`，也支持 `"Local"` 使用当前服务机器的本地时区，非法名称返回 400。`"Local"` 重新打开、恢复或复制到其它机器时使用目标机器的本地时区，库信息中仍返回 `"Local"`。precision 和 timezone 创建后不可修改；PATCH 只接受必填的 retention。库配置时长支持 Go Duration（包括 `"1.5s"`）以及整数 d/w 扩展，例如 `"1h30m"`、`"14d"`；`"0"` 表示零值，创建时零压缩窗口采用核心默认值。库信息中时长使用 Go Duration 字符串，零值为 `"0"`。库信息包含 id、name、precision、timezone、retention、compression_window、state、system、expired_before。

采样的 table 必填，tags 是字符串 map，fields 使用 JSON 标量和 null。整数保留 int64 精度，浮点数使用 float64；数组、对象、超范围整数或无效字段名返回 400。同一表内同名字段类型固定，类型冲突返回 409。省略或 null timestamp 使用本次请求统一取得的当前时间；显式时间按下述规则解析，再按 Database 精度截断。相同时间点的处理见[重复点写入](#重复点写入)。

`timestamp` 以及查询、计数、删除和历史接口的 `since/until` 使用一致的时间字符串规则：

| 格式 | 解释 |
| --- | --- |
| RFC3339Nano，例如 `2026-12-15T00:00:00Z`、`2026-12-15T08:00:00+08:00` | 尊重显式时区偏移量 |
| `YYYY-MM-DD HH:MM:SS` 或 `YYYY-MM-DDTHH:MM:SS`，可带小数秒 | 按 Database 的 timezone 解析 |
| `YYYY-MM-DD` | Database 时区当天的零点 |

采样查询结果、最新值和历史结果中的时间按库时区输出，JSON 保留 RFC3339Nano 格式并携带偏移量；UTC 使用 `Z`。例如创建参数 `{"name":"factory","timezone":"Asia/Shanghai"}` 下，输入 `"2026-12-15 08:00:00"` 和 `"2026-12-15T00:00:00Z"` 表示相同时间，输出均为 `"2026-12-15T08:00:00+08:00"`。URL 参数中的空格和 `+` 等字符需按查询参数编码。配置随备份和复制保留，旧库缺省为 UTC；`interval` 仍为固定时长，`1d` 为 24 小时。

无时区输入若落在夏令时跳时等造成的不存在时间区间，返回 400，不自动平移时间。带显式数值偏移量的输入始终按该偏移量解释，也可用于区分夏令时回拨时重复出现的时间。对于偏移量含秒的历史时间，JSON 改用 UTC，以避免 RFC3339 的整分钟偏移限制改变时间点。

`write/batch` 属于单个 Database，可跨表和压缩窗口，调用一次 WriteBatch，所有数据、schema 和索引整体提交或失败。批次大小由调用方决定，写入必须能容纳在一个底层存储事务中；记录数没有固定上限，但事务容量受记录内容、索引数量和存储配置影响。超过事务或 HTTP 请求体限制返回 413，不自动拆批、不部分提交。空批次成功；请求只支持已知字段且必须恰好包含一个 JSON 对象。写成功均为 204，不回查采样，也不返回 series_id。

### 重复点写入

在同一个 Database 中，`table`、完整 `tags` 集合和按数据库精度截断后的 `timestamp` 相同，表示同一个点。标签顺序不影响身份，增加或省略任一标签会形成不同序列。毫秒精度下，`.123100Z` 与 `.123900Z` 会截断到同一毫秒；同一序列的两次写入会合并为一个点。

重复点采用字段合并：保留未提供或为 `null` 的旧字段，同名字段使用新非空值，新增字段并入已有采样。`0`、`false` 和空字符串均为有效更新；`fields` 为 `{}`、`null` 或省略时，已有点的字段保持不变，原本不存在的点则写入空字段采样。完整规则与 [Go API 的重复点写入](write-semantics.zh-CN.md#重复点写入) 一致。

以下示例假定该点原本不存在，且 `factory` 数据库已经创建：

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":20.0,"humidity":60.0,"enabled":true,"state":"running"}}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":21.0,"humidity":null,"pressure":1.2,"enabled":false,"state":""}}'
```

两次写入均返回 204。最终该点的 `fields` 为：

```json
{"temperature":21.0,"humidity":60.0,"pressure":1.2,"enabled":false,"state":""}
```

`write/batch` 中的重复点按 `points` 数组顺序处理，每个字段以最后一个非空值为准。例如向同一点继续提交：

```json
{
  "points": [
    {"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":22.0}},
    {"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"humidity":65.0}},
    {"table":"duplicate_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00Z","fields":{"temperature":null,"pressure":2.0}}
  ]
}
```

最终 `temperature=22.0`、`humidity=65.0`、`pressure=2.0`，其余已存字段保留。同批次任一记录类型冲突会返回 409，全部记录均不提交。并发请求补写不同字段会保留双方字段，同名字段以实际提交顺序为准。已删除或清空的旧采样不参与合并，补写不会恢复其旧字段；表 schema 的类型约束仍然生效。

重试同一个采样时，应复用原始 `timestamp` 和完整 `tags`。省略 `timestamp` 会使用服务端本次请求的当前时间；同一个批次中省略时间的记录共享该时间，因此同表同 Tags 的记录也可能被合并。需要保存多个采样时，应为各条记录提供按存储精度区分的时间戳。

#### 保留两条采样

可参考 [InfluxDB 的重复点处理说明](https://docs.influxdata.com/influxdb/v2/write-data/best-practices/duplicate-points/)，使用不同标签或不同时间戳保留两次采样。例如向毫秒精度的 `factory` 数据库的 `write/batch` 接口提交以下请求体，两个点会保存在同一序列中，各自保留自己的字段和值：

```json
{
  "points": [
    {"table":"preserve_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00.000Z","fields":{"temperature":20.0}},
    {"table":"preserve_demo","tags":{"device_id":"pump-001"},"timestamp":"2026-12-11T08:00:00.001Z","fields":{"temperature":21.0}}
  ]
}
```

若必须保留相同时间戳，可分别设置 `tags` 为 `{"device_id":"pump-001","uniq":"1"}` 和 `{"device_id":"pump-001","uniq":"2"}`；这样会保存为两条不同序列。只给新点添加区分标签也可以。每种新标签组合都会增加序列和索引开销；在 `fields` 中添加 `uniq` 则仍会合并。

时间戳调整须使截断后的值不同：`ns`、`us`、`ms`、`s` 精度下可分别增加 1 纳秒、1 微秒、1 毫秒和 1 秒。在毫秒精度下仅增加 1 纳秒仍可能合并。应避开已占用的时间戳，并在重试时复用调整后的时间戳和完整标签。更多说明见 [保留两条采样](write-semantics.zh-CN.md#保留两条采样)；ETSDB 对 `null` 的处理仍遵循上面的字段合并规则。

## 查询、聚合与计数

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"since":"2026-12-11T08:00:00Z","until":"2026-12-11T09:00:00Z","interval":"5m","fields":[{"name":"temperature","aggregate":"avg"},{"name":"temperature","aggregate":"max","alias":"peak"}],"fill":"null","limit":100}'
```

默认响应为 `application/json`：

```json
{"series":[{"table":"telemetry","series_id":"...","tags":{"device_id":"pump-001"},"columns":["time","temperature_avg","peak"],"values":[["2026-12-11T08:00:00Z",24.5,26.0]]}]}
```

- table 必填。tags 是部分标签 AND 精确匹配，series_id 可进一步限制序列。
- since/until 使用上述时间字符串规则，范围为 `[since, until)`；省略或 null 表示该侧不设边界。
- 省略 interval 且不传聚合字段时为原始查询；传聚合字段时会把选定范围整体聚合，每条序列返回一个结果。未提供 since 或 until 时，引擎根据所选字段的有效采样推断边界。指定 interval 时执行固定窗口降采样，必须提供 since < until，且 reverse 为 false。字段聚合支持 avg/mean/min/max/first/last/sum/count/spread/stddev/median，alias 决定输出列名；mean 与 avg 等价，stddev 为样本标准差，median 少于两个样本时返回 null。
- 字段可通过 `transform` 配置 diff（difference）、derivative、non_negative_diff（non_negative_difference）或 non_negative_derivative，在原始值或聚合并填充后的值上执行。`unit` 是可选时长（如 `1m`），只允许用于 derivative；默认每秒或聚合 interval。变换查询必须升序；首个有效点不输出差值，所有输出字段均为空的变换行会被过滤。`max_median_samples` 可调整 median 缓存上限，默认 1,000,000，超限返回 422、`query_limit_exceeded`。
- fill 支持 none（默认）、null、number、previous、linear；number 必须提供数值 fill_value。语义与 Go Query 完全相同。
- limit/offset 为非负 int64，先跨序列跳过 offset，再最多返回 limit 行；limit=0 表示不限制，不因 HTTP 层默认截断。序列按 SeriesID 升序，reverse 仅反转序列内的时间顺序。
- 无匹配数据返回 `{"series":[]}`。JSON 先逐行编码到受限缓冲区，完整成功后发送；超过上限返回 422、result_too_large，使用分页或 NDJSON。
- `POST /count` 接受相同查询对象，忽略 limit、offset、reverse，返回填充、变换和空行过滤后未分页的输出行数。含 `transform` 时会执行相同查询管线，包括聚合与 median；不含 `transform` 时使用行数或窗口计数优化，不执行 median/stddev 等聚合计算，也不检查 median 样本上限。Count 与 Query 不共享跨请求快照。

## NDJSON 流式查询

```sh
curl -N -X POST http://localhost:8080/etsdb/api/v1/databases/factory/query \
  -H 'Content-Type: application/json' -H 'Accept: application/x-ndjson' \
  -d '{"table":"telemetry","since":"2026-12-11T08:00:00Z"}'
```

每行是一个 JSON 对象，顺序为一个序列元信息帧、若干行批次帧，然后下一个序列；整个查询只有一个终止帧：

```json
{"type":"series","table":"telemetry","series_id":"...","tags":{"device_id":"pump-001"},"columns":["time","temperature"]}
{"type":"rows","values":[["2026-12-11T08:00:00Z",24.5],["2026-12-11T08:00:01Z",25.0]]}
{"type":"end"}
```

rows 归属最近的 series 帧，values 按该序列的 columns 排列。分批发送并 Flush，不收集整个查询或整个序列。空查询仅有 end。Accept 支持 JSON、NDJSON 及通配符和 q 权重；同等偏好选择 JSON，不支持的格式返回 406。

准备阶段或发送第一帧之前失败时，返回正常的 HTTP 错误状态及 JSON 错误对象。开始输出后无法更改 HTTP 200，执行错误通过终止 error 帧报告，此后不发送 end：

```json
{"type":"error","error":{"code":"unavailable","message":"store is closed"}}
```

客户端必须读到 end 才能认为查询完整成功。只有 HTTP 200、连接 EOF、或者已有若干 rows 都不足以确认成功。客户端断开、请求取消或传输故障时可能没有 error 帧；缺少 end 表示不完整。宿主超时设置需要允许预期的流式传输时长。

## 历史分页与条件删除

`GET /etsdb/api/v1/databases/{database}/tables` 支持 `prefix`、`contains`、`order`、`limit`、`cursor`。例如：

```sh
curl --get 'http://localhost:8080/etsdb/api/v1/databases/factory/tables' \
  --data-urlencode 'prefix=device-001.' \
  --data-urlencode 'contains=temperature' \
  --data-urlencode 'order=asc' \
  --data-urlencode 'limit=200'
```

响应为 `{"tables":["..."],"next":"..."}`；有后续页时将 `next` 作为 `cursor` 回传，并保留筛选与排序参数。每页默认 100、最多 1000 个名称；单次最多扫描 10,000 条元数据，因此匹配较稀疏时页面可以不足 limit，甚至为空但仍带 next。`prefix` 可定位有序键范围，`contains` 会扫描前缀范围。游标绑定数据库实例、过滤条件和顺序；分页是实时遍历，不共享跨页快照。

```sh
curl 'http://localhost:8080/etsdb/api/v1/databases/factory/tables/telemetry/history?limit=100&reverse=true'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/factory/delete \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"since":"2026-12-11T08:00:00Z","until":"2026-12-11T09:00:00Z"}'
```

历史支持 since、until、reverse、limit、cursor、tags、series_id。tags 参数为 URL 编码的 JSON 字符串 map。默认 limit=100，必须为正整数，并留出一条探测记录的整数空间。响应 items 包含 table、series_id、tags、timestamp、fields；有后续页才包含 next。将 next 按 URL 参数编码后作为 cursor 传回，保留其余筛选条件，limit 可以变化。

游标绑定逻辑库实例、表实例及查询条件。跨库、删库重建、删表重建或更换筛选条件会返回 400。游标不是鉴权凭证；分页是实时遍历，不提供跨请求快照，不保证并发写入期间的快照稳定性。历史也受 JSON 响应上限约束。

条件删除 table 必填，tags 和 series_id 同时出现时取交集；时间范围为 `[since,until)`，边界可省略。成功返回 204，不返回删除数量。删除、删表和删库的可见性、后续写入以及磁盘回收语义与核心 Go API 一致。

## 错误与宿主鉴权

handler 的错误格式为 `{"error":{"code":"invalid_argument","message":"..."}}`：

| HTTP | code | 含义 |
| --- | --- | --- |
| 400 | invalid_argument | JSON、参数或核心输入校验失败 |
| 401 | unauthorized | 认证回调拒绝请求，响应包含 Bearer 和 Basic 的 `WWW-Authenticate` 挑战 |
| 403 | forbidden | `Authorize` 回调拒绝当前主体对动作或资源的访问 |
| 403 | system_database_read_only | 禁止修改系统库 |
| 404 | not_found | 未知路由、库或最新采样不存在 |
| 405 | method_not_allowed | 方法不支持，附带 Allow |
| 406 | not_acceptable | 查询响应格式不支持 |
| 409 | already_exists / field_type_conflict | 重复建库或字段类型冲突 |
| 413 | request_too_large | 请求体或写事务过大 |
| 422 | sample_expired / result_too_large | 采样越过保留期水位或 JSON 结果过大 |
| 503 | unavailable | Store 关闭、代际失效、业务被复制阻断或库暂不可访问 |
| 504 | timeout | 请求 context 超时 |
| 500 | internal_error | 其他故障；响应不暴露底层存储错误文本 |

相关 Go 参数校验错误可通过 `errors.Is(err, etsdb.ErrInvalidArgument)` 判断；HTTP 分类不匹配错误字符串。请求已取消时停止处理，不尝试回复断开的客户端。

`Principal` 接收原始 `*http.Request`，由宿主决定凭据来源和验证方式，并返回主体及认证状态。它在路由匹配前运行，认证失败返回 401。`Authorize` 接收请求、主体和 `Permission`，按动作及实际目标资源判断，拒绝返回 403。角色、主体存储和权限策略由宿主维护。

库列表先检查 `database.list`，再按 `database.read` 逐库过滤。表列表先检查数据库范围的 `data.read`，再按同一动作逐表过滤。客户端应一直跟随 `next`，包括过滤后为空的页。查询、计数、条件删除和写入会检查请求体指定的表，批量写入在任一目标被拒绝时整批失败。清空整个数据库需要数据库范围的 `maintenance.truncate` 权限。建库按请求体中的目标库名授权。

`GET /permissions` 返回 `{"actions":[...]}`。省略查询参数表示实例范围，`?database=factory` 表示数据库范围，`?database=factory&table=telemetry` 表示表范围。授权回调应以 `Permission` 为策略输入，因为列表和权限查询也会调用它。动作列表适合控制 GUI 按钮，实际操作仍会重新授权并执行核心校验。

以下示例展示主体解析和授权：

```go
handler, err := httpapi.NewHandler(engine, httpapi.Options{
    Principal: func(r *http.Request) (any, bool) {
        token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
        user, ok := identityProvider.Lookup(token)
        return user, ok
    },
    Authorize: func(_ *http.Request, principal any, permission httpapi.Permission) bool {
        user := principal.(User)
        return accessControl.Allowed(user, permission.Action, permission.Database, permission.Table)
    },
})
```

`Permission.Action` 目前包括 `health.read`、`database.list`、`database.create`、`database.read`、`database.configure`、`database.drop`、`data.read`、`data.write` 和 `data.delete`。未知路由在授权回调前返回 404。Basic 按标准格式传递用户名和密码。以下示例同时接受 Bearer token 和 Basic 用户名/密码：

```go
bearerToken := os.Getenv("ETSDB_BEARER_TOKEN")
basicUsername := os.Getenv("ETSDB_BASIC_USERNAME")
basicPassword := os.Getenv("ETSDB_BASIC_PASSWORD")
if bearerToken == "" || basicUsername == "" || basicPassword == "" {
    return errors.New("HTTP API credentials are required")
}

handler, err := httpapi.NewHandler(engine, httpapi.Options{
    Principal: func(r *http.Request) (any, bool) {
        authorization := strings.Fields(r.Header.Get("Authorization"))
        if len(authorization) != 2 {
            return nil, false
        }

        switch strings.ToLower(authorization[0]) {
        case "bearer":
            ok := subtle.ConstantTimeCompare(
                []byte(authorization[1]), []byte(bearerToken),
            ) == 1
            return "token-user", ok
        case "basic":
            username, password, ok := r.BasicAuth()
            if !ok {
                return nil, false
            }
            userMatches := subtle.ConstantTimeCompare(
                []byte(username), []byte(basicUsername),
            ) == 1
            passwordMatches := subtle.ConstantTimeCompare(
                []byte(password), []byte(basicPassword),
            ) == 1
            return username, userMatches && passwordMatches
        default:
            return nil, false
        }
    },
})
if err != nil { return err }
mux.Handle(httpapi.PathPrefix, handler)
```

示例需导入 `crypto/subtle`、`errors`、`net/http`、`os` 和 `strings`。客户端可使用 `Authorization: Bearer <token>`，或标准 Basic 认证。例如 `curl -H "Authorization: Bearer $ETSDB_BEARER_TOKEN" http://localhost:8080/etsdb/api/v1/health`，或 `curl -u "$ETSDB_BASIC_USERNAME:$ETSDB_BASIC_PASSWORD" http://localhost:8080/etsdb/api/v1/health`。数据库级授权仍由宿主的回调或外围中间件决定。数据库目录与备份格式没有变化。HTTP 示例的旧 `/points`、`/query`、`/tables/...` 等根路径不再提供别名；调用方使用上述版本化路由，其中写入路径为 `/write` 和 `/write/batch`。

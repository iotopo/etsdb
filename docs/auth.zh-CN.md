# 内置用户和权限管理

嵌入模式默认由宿主控制认证。`httpapi.Options.UseBuiltinAuth` 默认为 false，现有 `Principal`、`Authorize` 回调保持原有行为。启用内置模式时不能再设置这两个回调；冲突返回配置错误。

```go
handler, err := httpapi.NewHandler(store, httpapi.Options{
    UseBuiltinAuth: true,
})
```

该选项只选择认证提供方，不会初始化账号。嵌入应用可通过公开包 `github.com/iotopo/etsdb/auth` 的 `Open(store)` 获取管理器，并传入配置中的明文 Token 初始化管理员：

```go
manager, err := auth.Open(store)
if err != nil {
    return err
}
user, token, err := manager.Initialize(ctx, "admin", configuredToken)
if err != nil {
    return err
}
// user 和 token 是元数据，configuredToken 用作 Bearer 凭据。
```

Initialize 返回用户和 Token 元数据，按传入的明文原样计算 SHA-256，仅保存摘要。Token 须为 1 至 4096 个不含空白的可见 ASCII 字符，无固定前缀要求。宿主负责提供足够随机的 Token 并管理明文；也可使用 `auth.GenerateToken()` 生成。重复初始化返回 ErrAlreadyExists，不会替换已有凭据。HTTP 和 CLI 初始化由服务端自动生成 Token。管理器不拥有 Store 生命周期。直接访问 Store 的 Go API 不经过 HTTP 权限检查，由宿主负责控制访问。

## 首次初始化

嵌入式 HTTP 服务启用 UseBuiltinAuth 后，以及独立 serve 服务，均支持在 Studio 中完成首次初始化，无需宿主应用预先调用 Initialize 或输出 Token。

1. 在 Studio 中以匿名方式连接实例。
2. 当 capabilities 返回 user_management.builtin=true 且 authentication.required=false 时，界面显示“创建管理员”。
3. 输入管理员用户名，Studio 调用 POST /auth/initialize。
4. 服务端创建具有 admin 角色的用户及初始 Token，返回201和 {user,token,secret}。
5. Studio 显示一次性明文 Token，并自动使用它重新连接。Token 只保留在当前会话中，用户应复制保存。

HTTP 请求示例（路径前缀为 /etsdb/api/v1/）：

```http
POST /etsdb/api/v1/auth/initialize
Content-Type: application/json

{"name":"admin"}
```

接口仅接收 name，不接受客户端指定角色或 Token。是否允许初始化由持久化身份状态在同一事务内判断，并发请求只有一个能创建成功。初始化后，匿名请求返回401；持有效 Token 的重复初始化返回409，不会创建其他用户或返回新 Token。即使已有管理员凭据全部过期或丢失，也不会重新开放匿名初始化，应通过本地 recover-admin 恢复。

其他身份管理接口在初始化前仍返回403。自定义认证模式不提供此接口。嵌入应用也可按需调用 auth.Manager.Initialize()，本地 CLI 初始化同样可用。

## 独立服务

`etsdb serve` 始终选择内置认证提供方。未初始化的 Store 默认匿名访问业务 API，也允许匿名创建首个管理员；其他用户和 Token 管理需要管理员认证。初始化后必须提供 Bearer Token，认证状态保存在 Store 中，启动时自动生效。

```sh
etsdb auth init --data-dir ./data/etsdb --name admin
etsdb serve --data-dir ./data/etsdb
```

初始化命令显示明文 Token；服务端仅保存固定 SHA-256 十六进制摘要，不带算法前缀。使用 `Authorization: Bearer <TOKEN>` 访问。用户名只是标识，不提供用户名密码登录。Token 创建成功后仅返回一次明文，列表不返回摘要或明文。

```sh
etsdb auth status --data-dir ./data/etsdb
etsdb auth recover-admin --data-dir ./data/etsdb
```

以上离线命令需要独占数据目录，执行前先停止服务。恢复命令新增管理员并保留原有账号和凭据，之后可在 Studio 撤销不再需要的凭据。

`etsdb token generate` 仅输出一行明文 Token，不带标签，方便复制或通过脚本读取；该命令不会向 Store 注册 Token。

## 能力与权限

所有接口使用 `/etsdb/api/v1/` 前缀，能力查询同样遵循所选认证方式。

`GET /capabilities` 在内置模式返回：

```json
{"user_management":{"builtin":true},"authentication":{"provider":"builtin","required":true}}
```

required 表示 Store 是否已初始化认证。初始状态为 false，此时允许匿名初始化首个管理员，但不能列出或管理其他身份。宿主模式返回 builtin=false、provider=custom，并省略 required，因为框架无法判断自定义认证策略。

`GET /permissions` 返回当前调用方的 actions。仅内置模式包含身份管理动作，且仅返回调用方获授权的动作。Studio 必须同时检查 builtin=true 和 `auth.users.read`，再显示用户管理菜单；编辑用户和 Token 按各自权限控制。capabilities 返回 404 时按服务不支持该接口处理，401、403 或服务异常应提示错误。

## 管理接口

| 方法与路径 | 请求或响应 | 权限 |
| --- | --- | --- |
| POST /auth/initialize | {name}，201 返回 {user,token,secret} | 仅未初始化认证时允许匿名调用 |
| GET /auth/me | 当前 user 和 token 元数据 | 已认证 |
| GET /auth/users | {users,next?}，limit 默认100、最大200，after 为上页 next | auth.users.read |
| POST /auth/users | {name,description,grants}，201 返回用户 | auth.users.manage |
| GET /auth/users/{user} | 用户详情 | auth.users.read |
| PATCH /auth/users/{user} | {version,name?,description?,disabled?} | auth.users.manage |
| PUT /auth/users/{user}/grants | {version,grants}，替换完整授权 | auth.users.manage |
| DELETE /auth/users/{user} | JSON 请求体 {version}，成功204 | auth.users.manage |
| GET /auth/users/{user}/tokens | {tokens} | auth.tokens.manage |
| POST /auth/users/{user}/tokens | {name,expires_at?}，201 返回 {token,secret} | auth.tokens.manage |
| DELETE /auth/users/{user}/tokens/{token} | 撤销，成功204 | auth.tokens.manage |

user 和 token 路径参数使用返回的 ID。expires_at 是可选 RFC3339 时间，创建时必须在未来。更新、授权和删除用户必须携带当前 version，冲突返回409，刷新后重试；PATCH 不接受 grants。新用户不自动生成 Token，应另行创建。

缺失、无效、过期、已撤销的 Token 或禁用账号返回401；权限不足返回403；用户不存在返回404；名称重复、版本冲突或移除最后一个有效管理员凭据返回409；身份存储不可用或损坏时拒绝访问，不降级为匿名。身份管理和能力响应使用 Cache-Control: no-store。

用户禁用、角色变更和 Token 撤销对后续请求生效，无需重启；已在执行的业务请求可能完成。身份写操作在同一存储事务内重新检查操作者和最后管理员约束。Token 到期仍可能导致所有管理员无法登录，此时需离线恢复。

## 角色

| 角色 | 范围 | 权限 |
| --- | --- | --- |
| admin | 实例，不指定 database | 全部业务和身份管理 |
| db_admin | 精确数据库名 | 建库、配置、删库、数据读写删除、统计、备份恢复、清空和压缩 |
| reader | 精确数据库名 | 库信息、表与字段信息、查询与计数 |
| writer | 精确数据库名 | 库信息、单条和批量写入 |
| operator | 精确数据库名 | 库信息、统计、备份和压缩 |

grants 为 [{role,database?}]，每个用户1至256项，权限取并集，不支持通配符或表级授权。数据库角色可以健康检查、列出获授权数据库。实例统计和监控配置仅 admin 可访问。每个用户可持有多个独立 Token。

## 身份数据持久化

身份数据保存在 Store 保护的元数据空间，与用户数据库隔离，不新增外部依赖。身份 JSON 文档具有独立的 format 版本，当前为1。初始化和后续身份变更均保持 Store 存储格式 v9；StorageFormatVersion 仍返回9，备份格式仍为 v4。

完整 Store 备份、恢复和复制包含身份数据。单数据库备份恢复不包含或修改实例身份。恢复完整备份会恢复当时的认证状态、角色和凭据，包括旧 Token；恢复后应复核。副本业务访问被阻断时，身份管理同样不可用。

当前身份文档总量最多1 MiB，保留最近1024条身份变更记录；尚无审计查询 API，不包含业务请求审计、OIDC 或密码登录。达到文档上限时变更失败并回滚。该实现适合中小规模实例，当前每次认证读取并解码完整身份文档。

CLI 默认监听127.0.0.1:8381，远程接入由 HTTPS 反向代理提供 TLS。完整 CLI 用法见 [命令行说明](../cmd/etsdb/README.md)。

# ETSDB 命令行程序

`etsdb` 提供独立 HTTP 服务、离线备份、备份检查和恢复命令，与嵌入式 ETSDB 使用相同的存储引擎和数据格式。

## 下载发行版

GitHub Releases 提供 Windows、Linux、macOS（darwin）的 amd64 和 arm64 压缩包。Windows 使用 `.zip`，Linux 和 macOS 使用 `.tar.gz`；选择与运行机器匹配的系统和架构。每个包包含可执行程序、使用说明和 LICENSE，同一 Release 的 `checksums.txt` 包含所有压缩包的 SHA-256 摘要。

解压后可查看版本并启动服务：

```sh
./etsdb version
./etsdb serve
```

Windows 下使用 `.\etsdb.exe version` 和 `.\etsdb.exe serve`。`etsdb --version` 同样可查询版本。发行版显示 tag、提交号和构建时间；直接通过 `go build` 编译时版本默认为 `dev`。

## 自动发布

将代码提交并推送 tag 后，`.github/workflows/release.yml` 自动运行。例如：

```sh
git tag v1.0.0
git push origin v1.0.0
```

推送任何 tag 均触发发布，建议采用 `v主版本.次版本.补丁版本`；例如 `v1.0.0-rc.1` 的预发布 tag 会自动标记为 Prerelease。仅在本地创建 tag 不触发流程。

流程先在 Windows、Linux 和 macOS 上执行测试和 `go vet`，全部通过后构建六种二进制包、生成校验文件，并通过仓库自带的 `GITHUB_TOKEN` 创建 Release 和自动发行说明，无需额外配置发布 Token。全部文件上传完成后才公开 Release。失败后可重新运行，已有草稿可继续上传；已发布的 Release 不自动覆盖，应使用新 tag 发布新版本。

本地预览全部打包产物需要 Go 和 Python 3.11 或更高版本：

```sh
python scripts/release.py --version v1.0.0 --output ./dist
```

在仓库根目录运行，输出目录必须为空；脚本不会清空已有文件，也不会创建或推送 tag、发布 Release。本地构建的提交号取自 HEAD，正式发布的源码取自触发流程的 tag。

## 编译与运行

需要 Go 1.26 或更高版本。以下命令均在仓库根目录执行，相对路径以运行命令时的工作目录为准。

Linux / macOS：

```sh
go build -o etsdb ./cmd/etsdb
./etsdb serve
```

Windows PowerShell：

```powershell
go build -o etsdb.exe ./cmd/etsdb
.\etsdb.exe serve
```

开发时可以直接运行：

```sh
go run ./cmd/etsdb serve
```

下文使用 `etsdb` 表示可执行程序；根据运行环境替换为 `./etsdb`、`.\etsdb.exe` 或 `go run ./cmd/etsdb`。

## 启动 HTTP 服务

```sh
etsdb serve --data-dir ./data/etsdb --addr 127.0.0.1:8381 --shutdown-timeout 30s
```

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--data-dir` | `./data/etsdb` | Store 数据目录，不存在时自动创建 |
| `--addr` | `127.0.0.1:8381` | HTTP 监听地址 |
| `--staging-dir` | 空，自动选择 | HTTP 备份/恢复暂存根目录，直接使用指定路径，不存在时自动创建 |
| `--shutdown-timeout` | `30s` | 等待 HTTP 请求完成的最长时间，必须大于零 |
| `--help` | — | 显示服务参数说明 |

启动时打开或创建 Store，不自动创建用户数据库。HTTP API 前缀为 `/etsdb/api/v1/`，逻辑数据库通过 API 创建。

健康检查：

```sh
curl -H "Authorization: Bearer <TOKEN>" http://127.0.0.1:8381/etsdb/api/v1/health
```

成功时返回：

```json
{"status":"ok"}
```

收到 Ctrl+C 或 SIGTERM 后，服务停止接受新连接，等待正在处理的 HTTP 请求完成，然后关闭 Store。超过 `--shutdown-timeout` 后强制关闭 HTTP 连接并返回错误；该超时不限制后续存储清理时间。

默认仅监听本机。当前服务不包含 TLS，远程访问应通过 HTTPS 反向代理接入。建库、写入和查询等完整接口见 [HTTP API 文档](../../docs/http-api.zh-CN.md)。

### HTTP 暂存目录

通过 `--staging-dir` 显式指定暂存根目录，优先于环境变量和默认路径。指定路径直接使用，不追加 `etsdb/http-staging`；相对路径在启动时相对于工作目录解析，不存在时自动创建，创建或访问失败时返回错误。嵌入模式对应 `httpapi.Options.StagingDir`。

```sh
etsdb serve --data-dir ./data/etsdb --staging-dir /var/lib/etsdb-staging
```

此时备份/恢复传输文件位于 `/var/lib/etsdb-staging/transfer-*`，异步备份和元数据位于 `/var/lib/etsdb-staging/backups/`。以下缓存目录规则仅在未指定 `--staging-dir` 时生效。

`serve` 使用用户缓存目录下的 `etsdb/http-staging` 保存备份/恢复传输文件，以及保留的异步备份和任务元数据。Linux 默认使用 `$XDG_CACHE_HOME`，未设置时使用 `$HOME/.cache`；无法获取用户缓存目录时回退到系统临时目录。创建 HTTP handler 时即会检查暂存位置，服务账户需要读写权限，并应预留备份/恢复所需磁盘空间。

Linux 服务或容器建议配置固定的可写缓存路径，例如：

```sh
mkdir -p /var/cache/etsdb
export XDG_CACHE_HOME=/var/cache/etsdb
etsdb serve --data-dir ./data/etsdb
```

目录需由服务账户拥有或具备相应读写权限。使用 systemd 或 Docker 时，在服务或容器配置中设置同一环境变量。上述示例的最终暂存路径为 `/var/cache/etsdb/etsdb/http-staging`。重启后恢复保留的异步备份要求暂存路径保持一致；外部清理缓存或系统临时目录会删除其中的备份文件。具体保留期限、上传会话和清理机制见 [HTTP API 文档](../../docs/http-api.zh-CN.md#gui-管理接口)。

## 身份认证与角色权限

新 Store 默认允许匿名访问业务 API，并允许匿名创建首个管理员；其他用户和 Token 管理需要管理员认证。独立服务始终接入内置身份管理，认证状态保存在 Store 中。

可以直接启动服务，在 Studio 中匿名连接并创建首个管理员。创建成功后，Studio 显示一次性 Token 并自动使用它连接，无需从控制台查找凭据。

也可在本地初始化管理员后启动：

```sh
etsdb auth init --data-dir ./data/etsdb --name admin
etsdb serve --data-dir ./data/etsdb
```

初始化命令显示用户信息、Token ID 和明文 Token。客户端使用 `Authorization: Bearer <TOKEN>`。Store 只保存固定 SHA-256 十六进制摘要，不带算法前缀；明文只在创建时返回。用户名用于标识，不提供用户名密码登录。

初始化后，服务自动要求 Token。认证数据损坏时拒绝访问，不降级为匿名。

查看状态和恢复管理员：

```sh
etsdb auth status --data-dir ./data/etsdb
etsdb auth recover-admin --data-dir ./data/etsdb
```

离线命令需要独占数据目录，执行前先停止服务。恢复命令新增管理员和 Token，保留原有身份与凭据；之后可在 Studio 检查并撤销不再需要的凭据。

支持 admin、db_admin、reader、writer、operator。每个用户可以有多项数据库授权和多个独立 Token，支持到期与撤销。权限调整、禁用用户和撤销 Token 对后续请求生效，无需重启。会阻止移除最后一个仍持有效 Token 的管理员。

Studio 地址填写 `http://127.0.0.1:8381`。未初始化时选择匿名连接，使用界面中的“创建管理员”；已初始化时选择 Token 认证并填写管理员 Token。Studio 同时检查 /capabilities 的内置管理能力和 /permissions 的身份管理权限，再显示用户管理菜单。

完整角色、管理 API、嵌入式接入和限制见 [内置用户和权限管理](../../docs/auth.zh-CN.md)。

### 独立生成 Token

`etsdb token generate` 可独立生成凭据，仅输出一行明文 Token，不带标签，方便复制或通过脚本读取。该命令不会向 Store 注册 Token。

### 身份数据存储

身份文档使用独立的 format 版本，初始化和后续身份变更均保持 Store 格式 v9，备份格式仍为 v4。完整 Store 备份、恢复和复制包含身份数据，单数据库备份恢复不包含或修改身份。恢复完整旧备份会恢复当时的认证状态和凭据。

当前身份文档上限1 MiB，保留最近1024条身份变更记录；暂不提供审计查询 API、OIDC 或密码登录。

## 离线备份

备份指定逻辑数据库：

```sh
etsdb backup --data-dir ./data/etsdb --database factory --out ./backups/factory.bin
```

| 参数 | 是否必填 | 说明 |
| --- | --- | --- |
| `--data-dir` | 是 | 已存在的源 Store 目录 |
| `--database` | 是 | 要备份的逻辑数据库名称 |
| `--out` | 是 | 新备份文件路径 |
| `--since` | 否 | 采样时间下界，包含该时刻，RFC3339 格式 |
| `--until` | 否 | 采样时间上界，不包含该时刻，RFC3339 格式 |

按采样时间范围备份：

```sh
etsdb backup --data-dir ./data/etsdb --database factory --out ./backups/factory-nov.bin --since 2026-11-01T00:00:00Z --until 2026-12-01T00:00:00Z
```

省略时间范围时备份该数据库的全部数据。命令成功后输出 JSON 格式的备份信息。备份输出的父目录需提前创建，输出文件使用新路径。

## 检查备份

查看备份信息：

```sh
etsdb backup inspect ./backups/factory.bin
```

验证备份：

```sh
etsdb backup verify ./backups/factory.bin
```

验证成功时输出 `{"valid":true}`。这两个命令直接读取备份文件，不需要打开 Store。

## 恢复数据库

将备份恢复为目标 Store 中的新逻辑数据库：

```sh
etsdb restore --from ./backups/factory.bin --data-dir ./data/etsdb --database factory_restored
```

| 参数 | 是否必填 | 说明 |
| --- | --- | --- |
| `--from` | 是 | 备份文件路径 |
| `--data-dir` | 是 | 已存在的目标 Store 目录 |
| `--database` | 是 | 新逻辑数据库名称，不能与已有数据库重名 |
| `--bytes-per-second` | 否 | 导入速率，单位为字节/秒；默认 `0` 使用 Store 配置，默认速率为 64 MiB/s |
| `--unlimited` | 否 | 跳过导入限速等待，不能与正数 `--bytes-per-second` 同时使用 |

指定 16 MiB/s 的导入速率：

```sh
etsdb restore --from ./backups/factory.bin --data-dir ./data/etsdb --database factory_restored --bytes-per-second 16777216
```

不限速恢复：

```sh
etsdb restore --from ./backups/factory.bin --data-dir ./data/etsdb --database factory_restored --unlimited
```

命令成功后输出 JSON 格式的恢复信息。目标 Store 必须已初始化；如果需要新建，可先用 `serve --data-dir <目录>` 在本机启动一次并正常退出。

## 数据目录与退出状态

`serve`、`backup` 和 `restore` 均需独占打开指定的 Store。执行离线备份或恢复前，应停止使用同一数据目录的服务或嵌入式应用。在线备份和恢复可使用 HTTP API。

认证角色控制 HTTP API。离线命令通过本机文件权限控制访问；单数据库备份不包含身份数据，完整 Store 备份包含身份数据。

命令成功时退出码为 `0`，失败时将错误写入标准错误并以 `1` 退出。更多备份和恢复语义见 [存储与备份指南](../../docs/storage-guide.zh-CN.md)。

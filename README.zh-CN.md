# ETSDB

[English](README.md) | 简体中文

ETSDB 是基于 Badger v4 的 Go 嵌入式时序数据库，适合工业传感器采样、设备遥测和应用指标。既可嵌入 Go 应用中直接写入、查询和管理数据，也可运行独立 HTTP 服务供客户端访问。

**环境要求：嵌入使用或从源码编译需要 Go 1.26 或更高版本；运行预编译程序无需安装 Go。** 嵌入模式由应用负责数据目录、配置、日志和服务生命周期。

## 主要功能

| 功能 | 能做什么 |
| --- | --- |
| 多数据库 | 一个 Store 管理多个逻辑数据库，每个数据库独立设置时间精度、时区和保留期 |
| 时序写入 | 单条写入、原子批量写入、重复时间点按字段合并；自动创建表、字段 schema 和标签索引 |
| 查询与聚合 | 按时间和标签查询，支持字段选择、分页、流式读取、时间窗口聚合、填充和差分等变换 |
| 数据管理 | 条件删除、范围清空、删表、删库，以及按保留期自动清理 |
| 数据压缩 | 按时间窗口对历史采样进行列式压缩，减少存储空间占用 |
| 备份与维护 | 整 Store 和单数据库备份恢复，以及后台存储维护 |
| HTTP 接口 | 多数据库 JSON API，以及 NDJSON 流式查询 |
| 主备复制 | 主备同步、计划切换和故障接管，详见[复制指南](docs/replication.zh-CN.md) |
| 运行监测 | Store / Database 实时统计，以及写入系统库的历史运行指标 |

## 性能基准

在 Intel Core Ultra 9 285H（16 逻辑 CPU）、63.5 GiB 内存、NVMe SSD、Windows 11 / amd64、Go 1.26.0 上，通过公开 Go API 测量。生产代码基于 `6a28a0e`；同步写开启，后台 ETSDB 压缩与监控关闭。每项重复 10 次，计时参数为 `3s`，下表列出中位数和实测最小–最大范围。

| 场景 | 负载 | 中位数 | 实测范围 |
| --- | --- | ---: | ---: |
| 单点写入 | 1 序列，1 点/次 | 32,068 点/秒 | 24,715–35,545 点/秒 |
| 批量写入 | 1 序列，100 点/批 | 394,421 点/秒 | 311,613–432,633 点/秒 |
| 多序列批量写入 | 64 序列轮转，100 点/批 | 62,946 点/秒 | 55,809–77,065 点/秒 |
| 查询 | 1 序列，返回 1,024 行 | 0.101 ms/次 | 0.085–0.132 ms/次 |
| 查询 | 8 序列，返回 8,192 行 | 0.703 ms/次 | 0.691–0.714 ms/次 |
| 查询 | 64 序列，返回 65,536 行 | 16.414 ms/次 | 16.159–17.637 ms/次 |

每点包含一个时间戳和两个字段；查询投影一个字段，预热后完整读取结果。写入不计显式压缩，查询前已压缩；以上为嵌入 API 的前台调用性能，不代表 HTTP 或后台维护并行时的持续吞吐。

另一次[批次大小对照](specs/benchmarks/batch-size-20261221.md)覆盖 1–5,000 点/批及 1 / 64 个序列。增大批次降低了每点分配量，但吞吐并非单调增长；选择批次时还需考虑单批耗时。

存储专项中，单序列 65,536 点经压缩并正常关闭后，整个 Store 目录文件长度中位数为 **2.06 MiB，约 32.94 字节/点**（10 次测量）。包括索引和管理文件，不是运行中峰值或文件系统分配块；结果取决于数据分布和序列数。

复现读写测试（仓库根目录，需要 Go 和 Python 3）：

```sh
python scripts/benchmark_report.py --packages . --bench '^BenchmarkReadme' --benchtime 3s --count 10
```

完整测试条件、逐次结果和存储测试命令见[基准报告](specs/benchmarks/readme-20261221.md)。更多专项见[基准目录](specs/benchmarks/README.md)。

## 快速开始

按使用方式选择：[嵌入模式](#嵌入模式)将 ETSDB 集成到 Go 应用中；[独立模式](#独立模式)运行 HTTP 服务，供 Studio 或其他客户端连接。

### 嵌入模式

#### 1. 安装

在已有 Go 项目中添加依赖：

```sh
go get github.com/iotopo/etsdb
```

如果是新项目，先运行 `go mod init example.com/etsdb-demo`。

#### 2. 写入并查询一条数据

将下面的代码保存为 `main.go`，运行 `go run .`。示例会在 `./data/edge` 创建数据目录，在 `factory` 数据库中写入一条温度采样，再按设备和时间查询。

```go
package main

import (
    "context"
    "fmt"
    "time"

    "github.com/iotopo/etsdb"
)

func main() {
    ctx := context.Background()

    // 打开或创建数据目录；退出时关闭 Store。
    store, err := etsdb.OpenOrCreate("./data/edge", etsdb.Options{})
    if err != nil {
        panic(err)
    }
    defer store.Close(context.Background())

    // 数据库需要显式创建，表和字段会在首次写入时自动创建。
    db, err := store.CreateDatabaseIfNotExist(ctx, "factory", etsdb.DatabaseOptions{
        Precision: etsdb.PrecisionMillisecond,
        Retention: 30 * 24 * time.Hour,
    })
    if err != nil {
        panic(err)
    }

    now := time.Now().UTC().Truncate(time.Millisecond)
    err = db.Write(ctx, "telemetry",
        map[string]string{"device_id": "pump-001"},
        now,
        map[string]any{"temperature": 25.6},
    )
    if err != nil {
        panic(err)
    }

    end := now.Add(time.Second)
    result, err := db.Query(ctx, &etsdb.Query{
        Table:  "telemetry",
        Tags:   map[string]string{"device_id": "pump-001"},
        Since:  &now,
        Until:  &end,
        Fields: []etsdb.QueryField{{Name: "temperature"}},
    })
    if err != nil {
        panic(err)
    }

    // 结果按序列分组，每行的第一列为时间，后面是所选字段。
    for series, err := range result.Series {
        if err != nil {
            panic(err)
        }
        fmt.Println(series.Columns)
        for row, err := range series.Rows {
            if err != nil {
                panic(err)
            }
            fmt.Println(row[0].ToValue(), row[1].ToValue())
        }
    }
}
```

输出类似下面这样，时间为实际写入时间：

```text
[time temperature]
2026-12-20 08:00:00 +0000 UTC 25.6
```

`CreateDatabaseIfNotExist` 在数据库已存在时沿用已保存的配置。应用只需关闭 Store，Database 句柄不需要单独关闭。

### 独立模式

#### 1. 启动服务

GitHub Releases 提供 Windows、Linux 和 macOS（darwin）的 amd64、arm64 预编译包及 SHA-256 校验文件。推送 tag 后会自动测试、构建并发布对应版本。通过 `etsdb version` 或 `etsdb --version` 查看 tag、提交号和构建时间。下载与发布方法见[命令行说明](cmd/etsdb/README.md)。

解压后运行 `./etsdb serve`（Windows PowerShell 使用 `.\etsdb.exe serve`）即可启动。

也可在仓库根目录从源码编译并启动（Linux / macOS）：

```sh
go build -o etsdb ./cmd/etsdb
./etsdb serve --data-dir ./data/etsdb --addr 127.0.0.1:8381
```

Windows PowerShell：

```powershell
go build -o etsdb.exe ./cmd/etsdb
.\etsdb.exe serve --data-dir ./data/etsdb --addr 127.0.0.1:8381
```

开发时也可以在仓库根目录直接运行 `go run ./cmd/etsdb serve`。服务保持在前台运行，按 Ctrl+C 停止。

`serve` 打开或创建 Store 数据目录，默认参数为 `--data-dir ./data/etsdb`、`--addr 127.0.0.1:8381` 和 `--shutdown-timeout 30s`。通过 `etsdb serve --help` 查看参数。逻辑数据库通过 HTTP API 创建，启动时不自动创建用户数据库。

#### 2. 检查服务

在另一个终端执行健康检查（Windows PowerShell 使用 `curl.exe`）：

```sh
curl --fail http://127.0.0.1:8381/etsdb/api/v1/health
```

成功时返回 `{"status":"ok"}`。

#### 3. 建库、写入和查询

以下请求使用 Bash 的单引号和续行语法，在新 Store 上依次执行：

```sh
curl --fail -X POST http://127.0.0.1:8381/etsdb/api/v1/databases \
  -H 'Content-Type: application/json' \
  -d '{"name":"factory","precision":"ms","retention":"30d"}'

curl --fail -X POST http://127.0.0.1:8381/etsdb/api/v1/databases/factory/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"fields":{"temperature":25.6}}'

curl --fail -X POST http://127.0.0.1:8381/etsdb/api/v1/databases/factory/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"fields":[{"name":"temperature"}]}'
```

建库成功返回 HTTP 201，写入成功返回 HTTP 204，查询结果包含 `temperature` 值 `25.6`。省略 `timestamp` 时使用服务端当前时间。完整接口见 [HTTP API 文档](docs/http-api.zh-CN.md)。

上述请求适用于尚未初始化管理员的新 Store；初始化后，每个请求都需要添加 `Authorization: Bearer <TOKEN>` 请求头。Studio 的连接地址填写 `http://127.0.0.1:8381`。

`serve` 始终接入 Store 内置用户管理。新 Store 默认允许匿名业务访问；在 Studio 中匿名连接后，可创建首个管理员，界面显示一次性 Token 并自动连接。也可用 `etsdb auth init --data-dir ./data/etsdb --name admin` 本地初始化。初始化后要求 Bearer Token，认证状态保存在 Store 中，启动时自动生效。Studio 可在线管理用户、角色和多个 Token，无需重启。嵌入模式通过 `httpapi.Options.UseBuiltinAuth` 可选接入，默认保留宿主自定义回调。详见[身份管理](docs/auth.zh-CN.md)和[命令行说明](cmd/etsdb/README.md)。身份元数据独立版本化，启用后存储格式仍为 v9。

收到中断信号或 SIGTERM 后，服务停止接受新连接，最多等待 `--shutdown-timeout` 让 HTTP 请求完成，再关闭 Store。该超时只限制 HTTP 退出等待时间，不限制存储清理时间。独立服务不包含 TLS，远程访问应通过 HTTPS 反向代理接入。原有 `backup`、`restore` 命令继续可用，离线操作前需停止使用同一数据目录的服务。

HTTP 服务（包括嵌入式 `httpapi.NewHandler`）使用用户缓存目录下的 `etsdb/http-staging` 暂存备份、恢复上传文件，并保留异步备份文件和任务元数据。Linux 默认使用 `$XDG_CACHE_HOME`，未设置时使用 `$HOME/.cache`；无法获取用户缓存目录时回退到系统临时目录。服务账户需对暂存位置有读写权限，并预留备份/恢复所需磁盘空间。Linux 部署建议在服务或容器环境中设置 `XDG_CACHE_HOME` 为可写的绝对路径，例如 `/var/cache/etsdb`（最终暂存路径为 `/var/cache/etsdb/etsdb/http-staging`）。重启后恢复保留的异步备份需要保持暂存路径不变，外部清理该目录会移除备份文件。普通读写和查询不使用此目录，但 handler 初始化时会检查它。清理及保留规则见 [HTTP API 文档](docs/http-api.zh-CN.md#gui-管理接口)。

可通过 `etsdb serve --staging-dir /var/lib/etsdb-staging` 或嵌入模式的 `httpapi.Options{StagingDir: "/var/lib/etsdb-staging"}` 显式指定暂存根目录，优先于上述默认规则。指定路径直接使用，不追加 `etsdb/http-staging`；相对路径在创建 handler 时解析，不存在时自动创建，路径无效时返回错误。部署示例和参数见[命令行说明](cmd/etsdb/README.md#http-暂存目录)。

## 理解数据模型

```text
Store：一个数据目录，共享存储资源
└── Database：逻辑数据库，独立配置精度、时区和保留期
    └── Table：一类数据，例如 telemetry
        └── Series：Table + 完整 Tags，例如 device_id=pump-001
            └── Point：时间戳 + Fields，例如 temperature=25.6
```

- **Tags 用于筛选和区分序列**：类型为 `map[string]string`，适合设备编号、产线等属性。查询按精确匹配和 AND 关系处理，标签顺序不影响序列身份。
- **Fields 用于保存采样值**：写入使用 `map[string]any`，支持整数、浮点数、字符串、布尔值、时间和 `nil`。查询结果使用 `point.Value`，通过 `ToValue()` 获取 Go 原生值。
- **表和字段自动创建**：同一张表的同名字段类型固定，首次非空值确定类型；类型冲突返回 `ErrFieldTypeConflict`。允许新增字段或省略部分字段。
- **重复时间点按字段合并**：同一表、完整 Tags 和按精度截断后的时间戳相同，就视为同一个点。未提供或为 `nil` 的字段保留旧值，非空字段更新旧值。

标签组合越多，序列和索引开销越大。请求 ID 等不断变化的值通常应放在 Fields；字段不自动建立二级索引。详细规则见[写入语义](docs/write-semantics.zh-CN.md)。

## 常用操作

下面的片段沿用嵌入模式快速开始中的 `ctx` 和 `db`。

### 批量写入

```go
err := db.WriteBatch(ctx, []etsdb.Record{
    {
        Table:     "telemetry",
        Tags:      map[string]string{"device_id": "pump-001"},
        Timestamp: time.Now(),
        Fields:    map[string]any{"temperature": 25.6, "pressure": 5.2},
    },
    {
        Table:     "telemetry",
        Tags:      map[string]string{"device_id": "pump-002"},
        Timestamp: time.Now(),
        Fields:    map[string]any{"temperature": 26.1, "pressure": 5.4},
    },
})
if err != nil {
    panic(err)
}
```

一个批次属于同一数据库，可以跨表和时间窗口。整批原子提交；校验失败或超出事务容量时整批失败，不会自动拆批。超出容量返回 `ErrWriteBatchTooLarge`。

### 按时间窗口聚合

查询过去一小时内，每台设备每 5 分钟的平均温度和最高温度：

```go
until := time.Now()
since := until.Add(-time.Hour)
result, err := db.Query(ctx, &etsdb.Query{
    Table:    "telemetry",
    Since:    &since,
    Until:    &until,
    Interval: 5 * time.Minute,
    Fields: []etsdb.QueryField{
        {Name: "temperature", Aggregate: etsdb.AggregateAvg, Alias: "avg_temperature"},
        {Name: "temperature", Aggregate: etsdb.AggregateMax, Alias: "max_temperature"},
    },
})
if err != nil {
    panic(err)
}
// 按快速开始中的方式遍历 result.Series 和 series.Rows。
```

省略 Tags 时查询该表的所有序列，结果仍按序列分组。读取时应先消费当前序列的 Rows，再进入下一个序列；两个迭代器均只能消费一次。更多查询、分页、填充和变换示例见[查询指南](docs/query-guide.zh-CN.md)。

### 提供 HTTP 服务

也可以在自己的 Go 服务中使用 `httpapi.NewHandler(store, httpapi.Options{})`，将 handler 挂载到 `httpapi.PathPrefix`（`/etsdb/api/v1/`）。支持建库、写入、批量写入、查询、计数、删除和 schema 等操作；宿主负责监听、TLS 和认证权限。

请求示例与完整接口见 [HTTP 示例](examples/httpserver/README.md)和 [HTTP API 文档](docs/http-api.zh-CN.md)。

## 文档导航

| 想了解什么 | 文档 |
| --- | --- |
| 创建与打开数据库、配置精度和时区 | [初始化与时区](docs/time-and-configuration.zh-CN.md) |
| 字段类型、批量写入、重复点合并 | [写入语义](docs/write-semantics.zh-CN.md) |
| 查询、聚合、填充、变换和分页 | [查询指南](docs/query-guide.zh-CN.md) |
| 删除、清空、删表和保留期 | [数据管理](docs/data-management.zh-CN.md) |
| 备份恢复、压缩和后台维护 | [存储与备份](docs/storage-guide.zh-CN.md) |
| 内存和存储参数调优 | [调优指南](docs/tuning.zh-CN.md) |
| 主备同步、切换和故障接管 | [复制指南](docs/replication.zh-CN.md) · [操作手册](docs/replication-operations.zh-CN.md) |
| 实时统计和历史运行指标 | [指标监测](docs/monitoring.zh-CN.md) |
| 监测性能与资源开销 | [监测性能验证](docs/monitoring-performance.zh-CN.md) |
| 主备方案历史审查与整改记录 | [生产设计复盘](docs/replication-production-review.zh-CN.md) |
| 存储实现原理 | [存储设计](specs/storage-design.md) |

## 更多示例与开发验证

以下命令在仓库根目录运行：

```sh
# 工业传感器：设备标签、多字段、时间查询和流式降采样。
go run ./examples/industrial -precision ms -data-dir ./data/industrial

# 应用指标采集。
go run ./examples/apm
```

主备复制示例需要两个终端，启动步骤见[双进程复制示例](examples/replication/README.md)。

核心 API 位于根包 `github.com/iotopo/etsdb`，HTTP 使用 `httpapi`，复制使用 `replication`，采样值类型使用 `point`，日志适配器使用 `logger`。核心实现位于 `internal/engine`。

开发验证：

```sh
go test ./...
go test -race ./...
go vet ./...
```

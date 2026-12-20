# HTTP Server 示例

示例打开一个 Store，显式创建演示用的 `http` Database，并将库内置的 handler 挂载到标准 `http.ServeMux`。应用负责监听、超时、日志和优雅退出。

```sh
go run ./examples/httpserver -data-dir ./data/http -precision ms -addr :8080
```

`-precision` 只在首次创建演示库时生效，已有库配置从元数据读取。一个 handler 服务整个 Store，可通过 HTTP 显式创建其他 Database。

```go
handler, err := httpapi.NewHandler(engine, httpapi.Options{})
if err != nil { return err }
mux := http.NewServeMux()
mux.Handle(httpapi.PathPrefix, handler)
srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
```

## 写入和查询

```sh
curl -X POST http://localhost:8080/etsdb/api/v1/databases/http/write \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","timestamp":"2026-12-11T08:00:00Z","tags":{"device_id":"pump-001"},"fields":{"temperature":24.5}}'

curl -X POST http://localhost:8080/etsdb/api/v1/databases/http/query \
  -H 'Content-Type: application/json' \
  -d '{"table":"telemetry","tags":{"device_id":"pump-001"},"limit":100}'

curl -N -X POST http://localhost:8080/etsdb/api/v1/databases/http/query \
  -H 'Content-Type: application/json' -H 'Accept: application/x-ndjson' \
  -d '{"table":"telemetry"}'
```

单写 `/write` 和原子批写 `/write/batch` 成功均为 204；批写使用 `{"points":[...]}`。省略 timestamp 使用请求统一取得的当前时间。查询保留核心字段投影、聚合、fill、limit/offset 和多序列语义。

默认 JSON 响应完整编码后发送，默认最多 32 MiB；超限返回 422，可分页或选择 NDJSON。流式响应必须读到 `{"type":"end"}` 才算完整成功，只有 HTTP 200 不足以判断。

建库、删库、保留期、批量写入、条件删除、历史游标、schema、错误码及认证中间件示例见 [HTTP API 文档](../../docs/http-api.md)。示例未配置认证；访问控制与 TLS 由宿主配置。原有 `/points`、`/query` 等根路径已迁移到版本化前缀，不提供旧路径别名。

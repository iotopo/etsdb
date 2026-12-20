# 初始化、精度与时区

[English](time-and-configuration.md) | 简体中文

此页保留完整的初始化、配置、精度、时区与日志说明。

## 初始化、精度和日志

`Create(path, Options)` 创建空 Store，已存在返回 `ErrAlreadyExists`。`Open(path, Options)` 只打开已有 Store；`OpenOrCreate(path, Options)` 不存在时创建。Store 根目录直接存放唯一 Badger 的文件。当前磁盘格式为 v9，备份格式为 v4。内置身份元数据使用独立版本，不改变磁盘或备份格式。其他磁盘格式需要迁移；格式版本以 `etsdb.StorageFormatVersion()` 和备份清单为准。

```go
db, err := engine.CreateDatabase(ctx, "factory", databaseOptions)
db, err = engine.CreateDatabaseIfNotExist(ctx, "factory", databaseOptions)
db, err = engine.Database(ctx, "factory")
infos, err := engine.ListDatabases(ctx)
err = engine.DropDatabase(ctx, "factory")
```

`Database(ctx, name)` 获取已有逻辑库，不存在返回 `ErrNotExist`，不会隐式创建。创建逻辑库使用 `CreateDatabase` 或 `CreateDatabaseIfNotExist`。

库级读写与维护使用 Database 句柄。每个句柄绑定一个库实例。复制切换后，如果操作返回 `ErrStaleGeneration`，通过 `engine.Database(ctx, name)` 重新获取。

```go
err = db.Write(ctx, "telemetry", tags, timestamp, fields)
err = db.WriteBatch(ctx, records)
result, err := db.Query(ctx, query)
count, err := db.Count(ctx, query)
latest, err := db.Get(ctx, "telemetry", tags)
err = db.SetRetention(ctx, 30*24*time.Hour)
stats := db.Stats()
```

`CreateDatabase` 同名已存在时报错。`CreateDatabaseIfNotExist` 已存在则返回原句柄并忽略创建参数，以持久化配置为准；不存在时才校验创建配置并原子创建。并发创建只产生一个 ID。删除立即释放名称；同名重建分配新的实例身份，旧句柄失效。Database 名称区分大小写，允许 1–255 字节有效 UTF-8，不含控制字符，不做裁剪或规范化。

`DropDatabase` 成功表示假删除；已有句柄和流后续读取失败，目录墓碑与所属数据保留作为恢复依据。同名库可立即重建，分配全新 ID。不存在的库删除成功。Database 内表和 schema、序列、索引及缓存完全隔离；Database 不提供独立的引擎资源池或故障隔离。

底层 Badger 使用 managed 模式，一个全局事务适配器管理提交版本、短读快照和历史版本回收。普通查询保持实时流式遍历，不提供长时间整库快照；在线备份固定同一全局读版本。`Store.Close(ctx)` 取消后台维护和备份，拒绝新读写，关闭唯一引擎，超时后可重试。

配置通过 API 传入，没有配置文件加载功能。`DatabaseOptions.Precision` 用于首次创建 Database，默认 `ms`：

| 常量 | 时间单位 |
| --- | --- |
| `etsdb.PrecisionNanosecond` | ns |
| `etsdb.PrecisionMicrosecond` | us |
| `etsdb.PrecisionMillisecond` | ms |
| `etsdb.PrecisionSecond` | s |

写入、查询和返回时间均使用 `time.Time`。内部按精度转换为整数时间戳；低于精度的部分被截断。精度在 Database 目录元数据中持久化，重新打开自动加载，不需再次传入。精度不支持运行时修改。`TimestampPrecision()` 返回精度，`TimestampResolution()` 返回时间分辨率。

### Database 时区

`DatabaseOptions.Timezone` 的类型为 `*time.Location`，指定库的默认时间解析与查询输出时区，`nil` 默认使用 `time.UTC`。可以传入 `time.Local` 使用当前机器的本地时区、`time.LoadLocation` 得到的 IANA 时区，或 `time.FixedZone` 创建的固定偏移时区。程序内置 IANA 时区数据，可在 Windows 和没有系统时区文件的容器中使用。

```go
loc, err := time.LoadLocation("Asia/Shanghai")
if err != nil { return err }
db, err := engine.CreateDatabase(ctx, "factory", etsdb.DatabaseOptions{
    Timezone: loc,
})
if err != nil { return err }

// 无时区字符串按北京时间解析。
at, err := db.ParseTime("2006-01-02 15:04:05", "2026-12-15 08:00:00")
if err != nil { return err }
err = db.Write(ctx, "telemetry", nil, at, map[string]any{"temperature": 24.5})
```

时区是创建后不可修改的持久化配置，重新打开、备份恢复和复制时沿用。IANA 时区保存名称并恢复其夏令时规则，固定偏移时区保存名称与偏移秒数。`time.Local` 持久化为 `Local` 策略，重新打开或在其它机器恢复、复制时，使用当时所在机器的本地时区；需要跨机器保持相同规则时可指定 IANA 时区。`Location()` 返回 `*time.Location`，需要名称时调用 `.String()`。`ParseTime(layout, value)` 使用 Go 时间布局；不带时区的输入使用库时区，带显式偏移量的输入尊重该偏移量。传入 `Write`、`Query.Since/Until` 等 Go API 的 `time.Time` 始终按其代表的实际时间处理。HTTP JSON 的 `timezone` 使用 IANA 名称或 `"Local"`，由接口入口解析为 `*time.Location`。

不带时区的输入若落在夏令时跳时等造成的不存在时间区间，`ParseTime` 返回 `ErrInvalidArgument`，HTTP 返回 400，不会自动平移到其它时间。夏令时回拨出现重叠时间时，可以使用显式数值偏移量区分两个时刻。

内部继续存储 Unix 时间戳，不保留输入时区。Go 的 `Unix()`、`UnixMilli()` 等方法本身与时区无关，无需先调用 `.UTC()`。公开的 `Query`、`Get`、`GetAt` 将采样时间和时间类型字段转换为库时区；JSON 中携带对应偏移量。例如上述采样输出为 `2026-12-15T08:00:00+08:00`，与 `2026-12-15T00:00:00Z` 表示同一时刻。保留期、备份及运维状态等元数据时间继续沿用原有规则。

部分历史时区的偏移量含秒，而 RFC3339 只能表示整分钟偏移。这些情况下，ETSDB 的 JSON 编码改用 UTC，确保编码再解析后仍是原始时间点；Go 查询值仍保留完整的库时区。

`Interval` 仍是从 `Since` 开始的固定时长，`1d` 等于 24 小时；配置时区不会将它改为自然日、月或其它日历窗口。跨夏令时的自然日可能有 23 或 25 小时，当前需由调用方计算查询边界。

`Options.Logger` 接受外部日志实现，需支持并发调用：

```go
type Logger interface {
    Errorf(string, ...interface{})
    Warningf(string, ...interface{})
    Infof(string, ...interface{})
    Debugf(string, ...interface{})
}
```

不传日志时使用空实现。标准库 slog 可通过 `logger.SlogLogger{Logger: slog.Default()}` 接入。库没有直接使用 logr 或 OpenTelemetry；Badger 的间接依赖可能包含它们。

# 多序列查询基准报告

- 时间：2026-12-12T21:33:06+08:00
- 结束：2026-12-12T21:33:31+08:00
- 状态：成功
- Go：`go version go1.26.0 windows/amd64`
- 平台：`Windows 11 / AMD64`
- CPU：`16` logical CPUs
- 命令：`go test . -run ^$ -bench ^BenchmarkMultiSeriesQuery$ -benchmem -benchtime=1s -count=3`
- IOPS：未采集；需要操作系统或磁盘设备计数器，Go benchmark 的 ns/op 不能代表物理磁盘 I/O。

## 结果

| Benchmark | ns/op | writes/s（样本） | queries/s | rows/s | unique series | B/op | allocs/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| `BenchmarkMultiSeriesQuery/series=1-16` | 167601 | — | 5.97e+03 | 6.11e+06 | 1.000 | 214828 | 3309 |
| `BenchmarkMultiSeriesQuery/series=1-16` | 163202 | — | 6.13e+03 | 6.27e+06 | 1.000 | 214826 | 3309 |
| `BenchmarkMultiSeriesQuery/series=1-16` | 165774 | — | 6.03e+03 | 6.18e+06 | 1.000 | 214826 | 3309 |
| `BenchmarkMultiSeriesQuery/series=8-16` | 1333692 | — | 750 | 6.14e+06 | 8.000 | 1682030 | 25943 |
| `BenchmarkMultiSeriesQuery/series=8-16` | 1344122 | — | 744 | 6.09e+06 | 8.000 | 1682045 | 25943 |
| `BenchmarkMultiSeriesQuery/series=8-16` | 1333606 | — | 750 | 6.14e+06 | 8.000 | 1682070 | 25943 |
| `BenchmarkMultiSeriesQuery/series=64-16` | 19320247 | — | 51.8 | 3.39e+06 | 64.00 | 17996632 | 228831 |
| `BenchmarkMultiSeriesQuery/series=64-16` | 19406848 | — | 51.5 | 3.38e+06 | 64.00 | 18003996 | 228799 |
| `BenchmarkMultiSeriesQuery/series=64-16` | 19240075 | — | 52 | 3.41e+06 | 64.00 | 18033270 | 228896 |

## 口径与观察

每个序列固定 1024 点，查询返回所有序列的全部点；rows/s 是每次查询行数乘以 queries/s。64 序列组的重复运行若有明显离散，应延长 benchtime 并在相同机器上复测。该基准不包含 tag 过滤、冷启动和并发写入。

## 复现

```sh
go test . -run ^$ -bench ^BenchmarkMultiSeriesQuery$ -benchmem -benchtime=1s -count=3
```

writes/s 和 queries/s 由 ns/op 及每次操作的数据点数换算；unique series 由基准工作负载显式报告，未提供时显示为 —。IOPS 需要外部系统计数器，本程序不把逻辑写操作冒充物理磁盘 I/O。每项基准重复 3 次，报告保留每次原始测量值，不汇总为均值或中位数。系统负载、CPU 调频和存储设备会影响结果；比较版本时应在相同机器、相同参数下重复运行。

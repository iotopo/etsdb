# ETSDB 写入吞吐基准报告（2026-12-12）

- 时间：2026-12-12T09:36:58+08:00
- 结束：2026-12-12T09:37:05+08:00
- 状态：成功
- Go：`go version go1.26.0 windows/amd64`
- 平台：`Windows 11 / AMD64`
- CPU：`16` logical CPUs
- 命令：`go test ./... -run ^$ -bench Benchmark(Write|PartitionWrite|PartitionHistory) -benchmem -benchtime=100x -count=3`
- IOPS：未采集；需要操作系统或磁盘设备计数器，Go benchmark 的 ns/op 不能代表物理磁盘 I/O。

## 结果

| Benchmark | ns/op | writes/s（样本） | queries/s | unique series | B/op | allocs/op |
|---|---:|---:|---:|---:|---:|---:|
| `BenchmarkPartitionWrite-16` | 366904 | 2.73e+03 | — | 1.000 | 386719 | 314 |
| `BenchmarkPartitionWrite-16` | 295281 | 3.39e+03 | — | 1.000 | 386731 | 314 |
| `BenchmarkPartitionWrite-16` | 254242 | 3.93e+03 | — | 1.000 | 386590 | 313 |
| `BenchmarkPartitionHistory-16` | 823231 | — | — | 1.000 | 590260 | 6366 |
| `BenchmarkPartitionHistory-16` | 810781 | — | — | 1.000 | 590507 | 6366 |
| `BenchmarkPartitionHistory-16` | 821956 | — | — | 1.000 | 590273 | 6366 |
| `BenchmarkWrite/batch=1/new_series=false-16` | 161925 | 6.18e+03 | — | 1.000 | 242194 | 346 |
| `BenchmarkWrite/batch=1/new_series=false-16` | 172561 | 5.8e+03 | — | 1.000 | 242197 | 346 |
| `BenchmarkWrite/batch=1/new_series=false-16` | 179800 | 5.56e+03 | — | 1.000 | 242203 | 346 |
| `BenchmarkWrite/batch=1/new_series=true-16` | 184198 | 5.43e+03 | — | 100.0 | 244786 | 405 |
| `BenchmarkWrite/batch=1/new_series=true-16` | 211514 | 4.73e+03 | — | 100.0 | 244130 | 405 |
| `BenchmarkWrite/batch=1/new_series=true-16` | 193862 | 5.16e+03 | — | 100.0 | 244125 | 405 |
| `BenchmarkWrite/batch=100/new_series=false-16` | 355879 | 2.81e+05 | — | 1.000 | 536083 | 4625 |
| `BenchmarkWrite/batch=100/new_series=false-16` | 361948 | 2.76e+05 | — | 1.000 | 536096 | 4625 |
| `BenchmarkWrite/batch=100/new_series=false-16` | 342533 | 2.92e+05 | — | 1.000 | 536082 | 4625 |
| `BenchmarkWrite/batch=100/new_series=true-16` | 1747677 | 5.72e+04 | — | 10000 | 1713925 | 23899 |
| `BenchmarkWrite/batch=100/new_series=true-16` | 1830426 | 5.46e+04 | — | 10000 | 1715654 | 23901 |
| `BenchmarkWrite/batch=100/new_series=true-16` | 1781146 | 5.61e+04 | — | 10000 | 1715134 | 23900 |

## 复现

```sh
go test ./... -run ^$ -bench Benchmark(Write|PartitionWrite|PartitionHistory) -benchmem -benchtime=100x -count=3
```

writes/s 和 queries/s 由 ns/op 及每次操作的数据点数换算；unique series 由基准工作负载显式报告，未提供时显示为 —。IOPS 需要外部系统计数器，本程序不把逻辑写操作冒充物理磁盘 I/O。每项基准重复 3 次，报告逐次列出测量结果，不汇总为均值或中位数。系统负载、CPU 调频和存储设备会影响结果；比较版本时应在相同机器、相同参数下重复运行。

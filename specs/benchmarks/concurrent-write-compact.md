# 写入与后台 Compact 并发基准

- Go：`go1.26.0`
- 平台：`windows/amd64`
- CPU：`16` logical CPUs
- 工作负载：8 设备，24 轮，每设备每轮追加 128 点，批次 64；总写入 24576 点、384 批
- 方法：前台批写与显式 Compact 并行运行；最终强制合并不计入并发阶段耗时。此结果不是 HTTP/TSBS 测量。
- 说明：单次短运行；Compact P95/P99 样本数较少，指标仅用于初步定位。

| 指标 | 结果 |
|---|---:|
| 并发阶段墙钟 | 117.0132ms |
| 端到端吞吐 | 210028 samples/s |
| 写入调用吞吐* | 218476 samples/s |
| WriteBatch P95 / P99 | 1.0033ms / 1.0102ms |
| Compact 调用数 | 5 |
| Compact 累计调用耗时 | 86.6239ms |
| Compact P95 / P99 | 34.5916ms / 34.5916ms |

\* 写入调用吞吐按写入总点数除以 WriteBatch 调用累计墙钟，仅描述 API 调用时间，不等同并发端到端吞吐。批次 P95/P99 只含 WriteBatch 调用。IOPS 未采集。

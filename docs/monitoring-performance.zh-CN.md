# 监测性能验证

[English](monitoring-performance.md) | 简体中文

环境：Windows/amd64，Go 1.26.0，Intel Core Ultra 9 285H。以下为本机结果，不代表其他硬件的资源保证。

## 持续业务对比

使用同一 BenchmarkMonitoringWorkload，基线为实现前 Git HEAD 导出到临时目录的源码。固定 100 条读取数据，独立写入表避免反复覆盖导致查询 MVCC 版本数持续增长。混合负载轮流执行单点写、100 条批写、原始查询、10 秒窗口聚合；每组运行至少 11 秒，重复 5 次，顺序执行避免基准互相干扰。默认历史组每次测量都确认实际完成了一个 10 秒历史采样。

| 组 | 5 次 ns/op | 中位数 ns/op | 相对基线吞吐变化 |
| --- | --- | --- | --- |
| 实现前 | 83896 / 82983 / 83975 / 82824 / 83441 | 83441 | 基线 |
| 仅实时统计 | 82337 / 83478 / 84083 / 84516 / 84975 | 84083 | -0.76% |
| 默认历史采样 | 82156 / 83495 / 83464 / 84277 / 83197 | 83464 | -0.03% |

观测满足混合负载实时统计回退 <=3%、默认采样 <=5% 的目标。历史组与实时组差异在本机噪声范围内，不能解释成历史采样提升性能。这是单业务库、单工作线程的结果；多库、长查询及高并发仍需结合实际生产负载评估。单独 300ms/5 次的诊断组中，原始查询中位数约增加 1%，聚合约增加 5%，提示微小查询的固定计时成本比例较高，不能保证所有独立查询都低于 3%。

## 每库空间估算

- 1000 个 Database ID、10000 个合成 SST 元数据，归属分类 5 次为 220/220/231/223/230 微秒，每轮约 131KB 临时分配、6 次分配。这只测分类，不含获取/排序 Tables()。
- 1000 个实际 Database（仅目录元数据、少量 SST）完整 observeResources 为 81–87 微秒，每轮约 208KB 临时分配。它不能代表 10000 个真实 SST 的完整耗时。
- 刷新周期 60 秒；每轮只调用一次 Tables()，无逐 key 或 value 扫描，无每库 EstimateSize 重复排序。

重跑：

```powershell
# 短时独立读写诊断，5 次
$env:ETSDB_BENCH_HISTORY='off'
go test . -run '^$' -bench '^BenchmarkMonitoringWorkload$' -benchmem -benchtime=300ms -count=5
# 持续混合负载；历史默认开启，改为 off 可比较实时统计
$env:ETSDB_BENCH_MIXED='1'
$env:ETSDB_BENCH_HISTORY='on'
go test . -run '^$' -bench '^BenchmarkMonitoringWorkload$' -benchmem -benchtime=11s -count=5
# 容量分类及 1000 库观测
Remove-Item Env:ETSDB_BENCH_MIXED -ErrorAction SilentlyContinue
go test . -run '^$' -bench 'BenchmarkMonitoring(Storage|Resources)' -benchmem -benchtime=200ms -count=5
```

容量估算的真实磁盘占用限制见[监测文档](monitoring.zh-CN.md)。采样 1 秒预算是协作式取消，不能强制中断已开始的提交或同步锁等待；大量库时可出现无完成标记的部分采样，应监测 Monitor.LastSuccess/ErrorsTotal。

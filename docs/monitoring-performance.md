# Monitoring performance validation

English | [简体中文](monitoring-performance.zh-CN.md)

Environment: Windows/amd64, Go 1.26.0, Intel Core Ultra 9 285H. These local results are not resource guarantees for other hardware.

## Sustained workload comparison

The same BenchmarkMonitoringWorkload was used throughout. The baseline was the pre-implementation Git HEAD exported to a temporary directory. Reads used a fixed 100 records, while writes used a separate table to avoid continuously increasing query MVCC versions through repeated overwrites. The mixed workload alternated single writes, 100-record batch writes, raw queries, and ten-second-window aggregation. Each group ran for at least 11 seconds, repeated five times sequentially to avoid interference. Every default-history measurement confirmed completion of an actual ten-second historical sample.

| Group | Five runs, ns/op | Median ns/op | Throughput change from baseline |
| --- | --- | --- | --- |
| Before implementation | 83896 / 82983 / 83975 / 82824 / 83441 | 83441 | Baseline |
| Live statistics only | 82337 / 83478 / 84083 / 84516 / 84975 | 84083 | -0.76% |
| Default historical sampling | 82156 / 83495 / 83464 / 84277 / 83197 | 83464 | -0.03% |

Observed results met the mixed-workload targets of <=3% regression for live statistics and <=5% for default sampling. Differences between history and live-only groups were within local noise; they do not indicate a performance improvement from sampling. These results cover one business database and one worker. Multiple databases, long queries, and high concurrency require production-workload evaluation. A separate diagnostic group with five 300 ms runs showed median raw-query time increasing by about 1% and aggregate-query time by about 5%, suggesting relatively higher fixed timing overhead for tiny queries. Not every individual query is guaranteed to stay below 3%.

## Per-database storage estimates

- With 1,000 Database IDs and 10,000 synthetic SST metadata entries, five classification runs took 220/220/231/223/230 microseconds, about 131 KB of temporary allocations and six allocations per round. This measures classification only, excluding Tables() retrieval and sorting.
- With 1,000 actual Databases containing only directory metadata and a few SSTs, complete observeResources took 81–87 microseconds and about 208 KB of temporary allocations per round. This does not represent complete processing of 10,000 actual SSTs.
- Refreshes run every 60 seconds. Each round calls Tables() once, with no per-key or value scan and no repeated per-database EstimateSize sorting.

Rerun with:

```powershell
# Short isolated read/write diagnostics, five runs
$env:ETSDB_BENCH_HISTORY='off'
go test . -run '^$' -bench '^BenchmarkMonitoringWorkload$' -benchmem -benchtime=300ms -count=5
# Sustained mixed workload; history defaults to enabled. Set off to compare live statistics.
$env:ETSDB_BENCH_MIXED='1'
$env:ETSDB_BENCH_HISTORY='on'
go test . -run '^$' -bench '^BenchmarkMonitoringWorkload$' -benchmem -benchtime=11s -count=5
# Capacity classification and observations across 1,000 databases
Remove-Item Env:ETSDB_BENCH_MIXED -ErrorAction SilentlyContinue
go test . -run '^$' -bench 'BenchmarkMonitoring(Storage|Resources)' -benchmem -benchtime=200ms -count=5
```

See [monitoring](monitoring.md) for limitations of the disk estimates. The one-second sampling budget uses cooperative cancellation and cannot forcibly interrupt a commit or synchronous lock wait already in progress. Large database counts can yield partial samples without completion markers; monitor Monitor.LastSuccess/ErrorsTotal.

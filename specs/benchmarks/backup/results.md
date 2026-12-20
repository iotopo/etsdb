# 在线备份测量原始日志

条件与限制见 [验证报告](README.md)。

```text
=== RUN   TestOnlineBackupReport
    backup_benchmark_test.go:142: BACKUP_REPORT partitions=4 backup_bytes=11834218 checkpoint_admission_ms=16.557 total_ms=157.986 export_MiB_per_sec=79.80 restore_ms=244.857 concurrent_writes=2209 baseline_p95_us=38.400 baseline_p99_us=63.600 during_p95_us=73.100 during_p99_us=140.200 peak_open=5 source_before_bytes=6534139112 source_peak_bytes=13077253346 source_after_bytes=6534642460
--- PASS: TestOnlineBackupReport (1.05s)
=== RUN   TestOnlineBackupReport
    backup_benchmark_test.go:142: BACKUP_REPORT partitions=4 backup_bytes=11834218 checkpoint_admission_ms=11.526 total_ms=132.992 export_MiB_per_sec=92.91 restore_ms=245.095 concurrent_writes=2405 baseline_p95_us=57.100 baseline_p99_us=100.000 during_p95_us=61.600 during_p99_us=131.200 peak_open=5 source_before_bytes=6534137285 source_peak_bytes=13077251519 source_after_bytes=6534695146
--- PASS: TestOnlineBackupReport (1.15s)
=== RUN   TestOnlineBackupReport
    backup_benchmark_test.go:142: BACKUP_REPORT partitions=4 backup_bytes=11834218 checkpoint_admission_ms=14.278 total_ms=156.227 export_MiB_per_sec=79.51 restore_ms=255.021 concurrent_writes=2913 baseline_p95_us=34.700 baseline_p99_us=61.300 during_p95_us=45.400 during_p99_us=97.800 peak_open=5 source_before_bytes=6534136115 source_peak_bytes=13077250349 source_after_bytes=6535278850
--- PASS: TestOnlineBackupReport (1.07s)
PASS
ok  	github.com/iotopo/etsdb/pkg/store	3.451s
```

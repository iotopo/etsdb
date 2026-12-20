# Store managed 接入测量原始日志

条件和限制见 [报告](README.md)。

## normal

```text
=== RUN   TestManagedStoreReport
=== RUN   TestManagedStoreReport/single/0
    managed_store_benchmark_test.go:164: STORE_METRIC case=single repeat=0 samples=4096 samples_per_sec=23198 write_p95_us=90.900 write_p99_us=183.600 heap_delta_bytes=8620840 alloc_bytes=72805184 disk_bytes=2780088
=== RUN   TestManagedStoreReport/single/1
    managed_store_benchmark_test.go:164: STORE_METRIC case=single repeat=1 samples=4096 samples_per_sec=30189 write_p95_us=69.100 write_p99_us=135.400 heap_delta_bytes=8574480 alloc_bytes=72712864 disk_bytes=2780051
=== RUN   TestManagedStoreReport/single/2
    managed_store_benchmark_test.go:164: STORE_METRIC case=single repeat=2 samples=4096 samples_per_sec=26828 write_p95_us=78.200 write_p99_us=151.100 heap_delta_bytes=8405432 alloc_bytes=72781944 disk_bytes=2779866
=== RUN   TestManagedStoreReport/writers8/0
    managed_store_benchmark_test.go:164: STORE_METRIC case=writers8 repeat=0 samples=4096 samples_per_sec=29667 write_p95_us=511.700 write_p99_us=671.700 heap_delta_bytes=8388176 alloc_bytes=72735408 disk_bytes=2802560
=== RUN   TestManagedStoreReport/writers8/1
    managed_store_benchmark_test.go:164: STORE_METRIC case=writers8 repeat=1 samples=4096 samples_per_sec=25514 write_p95_us=607.200 write_p99_us=1005.500 heap_delta_bytes=8388648 alloc_bytes=72782624 disk_bytes=2802955
=== RUN   TestManagedStoreReport/writers8/2
    managed_store_benchmark_test.go:164: STORE_METRIC case=writers8 repeat=2 samples=4096 samples_per_sec=32533 write_p95_us=446.300 write_p99_us=611.700 heap_delta_bytes=8687752 alloc_bytes=72740080 disk_bytes=2801348
=== RUN   TestManagedStoreReport/batch64/0
    managed_store_benchmark_test.go:164: STORE_METRIC case=batch64 repeat=0 samples=4096 samples_per_sec=408342 write_p95_us=157.900 write_p99_us=201.100 heap_delta_bytes=18456704 alloc_bytes=18456704 disk_bytes=2118622
=== RUN   TestManagedStoreReport/batch64/1
    managed_store_benchmark_test.go:164: STORE_METRIC case=batch64 repeat=1 samples=4096 samples_per_sec=390062 write_p95_us=169.400 write_p99_us=200.000 heap_delta_bytes=18475904 alloc_bytes=18475904 disk_bytes=2118635
=== RUN   TestManagedStoreReport/batch64/2
    managed_store_benchmark_test.go:164: STORE_METRIC case=batch64 repeat=2 samples=4096 samples_per_sec=426636 write_p95_us=156.700 write_p99_us=175.600 heap_delta_bytes=18420752 alloc_bytes=18420752 disk_bytes=2118620
=== RUN   TestManagedStoreReport/mixed8/0
    managed_store_benchmark_test.go:164: STORE_METRIC case=mixed8 repeat=0 samples=4096 samples_per_sec=19565 write_p95_us=297.900 write_p99_us=538.400 heap_delta_bytes=4684624 alloc_bytes=230568808 disk_bytes=2805054
=== RUN   TestManagedStoreReport/mixed8/1
    managed_store_benchmark_test.go:164: STORE_METRIC case=mixed8 repeat=1 samples=4096 samples_per_sec=20214 write_p95_us=282.100 write_p99_us=446.300 heap_delta_bytes=5204112 alloc_bytes=230553208 disk_bytes=2804881
=== RUN   TestManagedStoreReport/mixed8/2
    managed_store_benchmark_test.go:164: STORE_METRIC case=mixed8 repeat=2 samples=4096 samples_per_sec=21920 write_p95_us=251.900 write_p99_us=434.100 heap_delta_bytes=4669328 alloc_bytes=230589152 disk_bytes=2804186
=== RUN   TestManagedStoreReport/overwrite-compact/0
    managed_store_benchmark_test.go:164: STORE_METRIC case=overwrite-compact repeat=0 samples=32768 samples_per_sec=293852 write_p95_us=187.100 write_p99_us=313.500 heap_delta_bytes=28825592 alloc_bytes=189403096 disk_bytes=2287924
=== RUN   TestManagedStoreReport/overwrite-compact/1
    managed_store_benchmark_test.go:164: STORE_METRIC case=overwrite-compact repeat=1 samples=32768 samples_per_sec=299273 write_p95_us=186.500 write_p99_us=466.000 heap_delta_bytes=26430880 alloc_bytes=189241376 disk_bytes=2287955
=== RUN   TestManagedStoreReport/overwrite-compact/2
    managed_store_benchmark_test.go:164: STORE_METRIC case=overwrite-compact repeat=2 samples=32768 samples_per_sec=293646 write_p95_us=185.900 write_p99_us=380.600 heap_delta_bytes=25858816 alloc_bytes=189128320 disk_bytes=2288004
--- PASS: TestManagedStoreReport (3.07s)
    --- PASS: TestManagedStoreReport/single/0 (0.29s)
    --- PASS: TestManagedStoreReport/single/1 (0.23s)
    --- PASS: TestManagedStoreReport/single/2 (0.24s)
    --- PASS: TestManagedStoreReport/writers8/0 (0.21s)
    --- PASS: TestManagedStoreReport/writers8/1 (0.23s)
    --- PASS: TestManagedStoreReport/writers8/2 (0.21s)
    --- PASS: TestManagedStoreReport/batch64/0 (0.08s)
    --- PASS: TestManagedStoreReport/batch64/1 (0.08s)
    --- PASS: TestManagedStoreReport/batch64/2 (0.08s)
    --- PASS: TestManagedStoreReport/mixed8/0 (0.29s)
    --- PASS: TestManagedStoreReport/mixed8/1 (0.29s)
    --- PASS: TestManagedStoreReport/mixed8/2 (0.27s)
    --- PASS: TestManagedStoreReport/overwrite-compact/0 (0.19s)
    --- PASS: TestManagedStoreReport/overwrite-compact/1 (0.18s)
    --- PASS: TestManagedStoreReport/overwrite-compact/2 (0.18s)
PASS
ok  	github.com/iotopo/etsdb/pkg/store	3.257s
```

## managed

```text
=== RUN   TestManagedStoreReport
=== RUN   TestManagedStoreReport/single/0
    managed_store_benchmark_test.go:166: STORE_METRIC case=single repeat=0 samples=4096 samples_per_sec=42436 write_p95_us=33.800 write_p99_us=56.900 heap_delta_bytes=8390992 alloc_bytes=72864800 disk_bytes=2780101
=== RUN   TestManagedStoreReport/single/1
    managed_store_benchmark_test.go:166: STORE_METRIC case=single repeat=1 samples=4096 samples_per_sec=44112 write_p95_us=33.600 write_p99_us=73.500 heap_delta_bytes=8338240 alloc_bytes=72863144 disk_bytes=2778875
=== RUN   TestManagedStoreReport/single/2
    managed_store_benchmark_test.go:166: STORE_METRIC case=single repeat=2 samples=4096 samples_per_sec=48195 write_p95_us=26.200 write_p99_us=49.900 heap_delta_bytes=8215768 alloc_bytes=72851448 disk_bytes=2779406
=== RUN   TestManagedStoreReport/writers8/0
    managed_store_benchmark_test.go:166: STORE_METRIC case=writers8 repeat=0 samples=4096 samples_per_sec=36228 write_p95_us=549.700 write_p99_us=720.400 heap_delta_bytes=8598656 alloc_bytes=72932312 disk_bytes=2800430
=== RUN   TestManagedStoreReport/writers8/1
    managed_store_benchmark_test.go:166: STORE_METRIC case=writers8 repeat=1 samples=4096 samples_per_sec=37571 write_p95_us=497.500 write_p99_us=661.500 heap_delta_bytes=8399976 alloc_bytes=72920336 disk_bytes=2800811
=== RUN   TestManagedStoreReport/writers8/2
    managed_store_benchmark_test.go:166: STORE_METRIC case=writers8 repeat=2 samples=4096 samples_per_sec=35174 write_p95_us=533.300 write_p99_us=670.500 heap_delta_bytes=8508128 alloc_bytes=72930880 disk_bytes=2800625
=== RUN   TestManagedStoreReport/batch64/0
    managed_store_benchmark_test.go:166: STORE_METRIC case=batch64 repeat=0 samples=4096 samples_per_sec=481996 write_p95_us=132.100 write_p99_us=147.300 heap_delta_bytes=18435592 alloc_bytes=18435592 disk_bytes=2118629
=== RUN   TestManagedStoreReport/batch64/1
    managed_store_benchmark_test.go:166: STORE_METRIC case=batch64 repeat=1 samples=4096 samples_per_sec=478114 write_p95_us=139.100 write_p99_us=222.800 heap_delta_bytes=18454544 alloc_bytes=18454544 disk_bytes=2118616
=== RUN   TestManagedStoreReport/batch64/2
    managed_store_benchmark_test.go:166: STORE_METRIC case=batch64 repeat=2 samples=4096 samples_per_sec=480655 write_p95_us=132.500 write_p99_us=200.100 heap_delta_bytes=18454528 alloc_bytes=18454528 disk_bytes=2118630
=== RUN   TestManagedStoreReport/mixed8/0
    managed_store_benchmark_test.go:166: STORE_METRIC case=mixed8 repeat=0 samples=4096 samples_per_sec=24730 write_p95_us=297.400 write_p99_us=506.800 heap_delta_bytes=3574072 alloc_bytes=231066432 disk_bytes=2803133
=== RUN   TestManagedStoreReport/mixed8/1
    managed_store_benchmark_test.go:166: STORE_METRIC case=mixed8 repeat=1 samples=4096 samples_per_sec=24902 write_p95_us=288.600 write_p99_us=493.000 heap_delta_bytes=3786024 alloc_bytes=231056576 disk_bytes=2803192
=== RUN   TestManagedStoreReport/mixed8/2
    managed_store_benchmark_test.go:166: STORE_METRIC case=mixed8 repeat=2 samples=4096 samples_per_sec=23548 write_p95_us=326.200 write_p99_us=538.000 heap_delta_bytes=3040440 alloc_bytes=231034296 disk_bytes=2803395
=== RUN   TestManagedStoreReport/overwrite-compact/0
    managed_store_benchmark_test.go:166: STORE_METRIC case=overwrite-compact repeat=0 samples=32768 samples_per_sec=321688 write_p95_us=176.400 write_p99_us=418.300 heap_delta_bytes=23839768 alloc_bytes=189011576 disk_bytes=2287898
=== RUN   TestManagedStoreReport/overwrite-compact/1
    managed_store_benchmark_test.go:166: STORE_METRIC case=overwrite-compact repeat=1 samples=32768 samples_per_sec=323704 write_p95_us=161.900 write_p99_us=373.500 heap_delta_bytes=23568336 alloc_bytes=189077320 disk_bytes=2287939
=== RUN   TestManagedStoreReport/overwrite-compact/2
    managed_store_benchmark_test.go:166: STORE_METRIC case=overwrite-compact repeat=2 samples=32768 samples_per_sec=331456 write_p95_us=146.500 write_p99_us=310.400 heap_delta_bytes=23972800 alloc_bytes=189028056 disk_bytes=2287913
--- PASS: TestManagedStoreReport (2.67s)
    --- PASS: TestManagedStoreReport/single/0 (0.18s)
    --- PASS: TestManagedStoreReport/single/1 (0.18s)
    --- PASS: TestManagedStoreReport/single/2 (0.18s)
    --- PASS: TestManagedStoreReport/writers8/0 (0.20s)
    --- PASS: TestManagedStoreReport/writers8/1 (0.19s)
    --- PASS: TestManagedStoreReport/writers8/2 (0.21s)
    --- PASS: TestManagedStoreReport/batch64/0 (0.08s)
    --- PASS: TestManagedStoreReport/batch64/1 (0.09s)
    --- PASS: TestManagedStoreReport/batch64/2 (0.08s)
    --- PASS: TestManagedStoreReport/mixed8/0 (0.25s)
    --- PASS: TestManagedStoreReport/mixed8/1 (0.24s)
    --- PASS: TestManagedStoreReport/mixed8/2 (0.27s)
    --- PASS: TestManagedStoreReport/overwrite-compact/0 (0.18s)
    --- PASS: TestManagedStoreReport/overwrite-compact/1 (0.17s)
    --- PASS: TestManagedStoreReport/overwrite-compact/2 (0.17s)
PASS
ok  	github.com/iotopo/etsdb/pkg/store	2.909s
```

## growth

```text
=== RUN   TestManagedStoreDiskGrowth
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=8 samples=65536 disk_bytes=2454780 heap_bytes=13560032 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=16 samples=131072 disk_bytes=2812454 heap_bytes=15283032 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=24 samples=196608 disk_bytes=3169843 heap_bytes=15348352 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=32 samples=262144 disk_bytes=3526973 heap_bytes=15355360 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=40 samples=327680 disk_bytes=3883481 heap_bytes=15320968 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=48 samples=393216 disk_bytes=4239738 heap_bytes=15463032 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=56 samples=458752 disk_bytes=2460565 heap_bytes=15558864 gc_rewrites=0
    managed_store_benchmark_test.go:259: STORE_GROWTH rounds=64 samples=524288 disk_bytes=2460616 heap_bytes=15326104 gc_rewrites=0
--- PASS: TestManagedStoreDiskGrowth (1.93s)
PASS
ok  	github.com/iotopo/etsdb/pkg/store	2.156s
```

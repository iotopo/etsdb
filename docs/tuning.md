# Storage and memory tuning

English | [简体中文](tuning.zh-CN.md)

This guide applies to ETSDB's native `Options`. Capacity values are bytes: `1 << 20` is 1 MiB and `1 << 10` is 1 KiB. Zero selects ETSDB defaults. Options affect only the current open instance and are not persisted.

Start with defaults, then adjust for device limits and observed bottlenecks. These suggestions are starting points, not production workload performance conclusions. All logical Databases within a Store share these budgets; separate Stores consume separate resources.

## File preallocation versus memory usage

| File | Initial-size setting | Default initial file length |
| --- | --- | --- |
| Newly active `.vlog` | `2 × ValueLogFileBytes` bytes | 128 MiB |
| Each new `.mem` (MemTable WAL) | `2 × MemTableBytes` bytes | 32 MiB |

Together, these two new files initially total about 160 MiB, in addition to SSTs, metadata, existing logs, and other files. File length, filesystem-allocated blocks, live data, and process RSS are distinct metrics. Memory mapping does not load all file contents into physical memory immediately.

`NumMemtables` controls MemTable count and write-stall conditions, not individual `.mem` file size. Multiple `.mem` files may coexist during flush and recovery, so 32 MiB is not a directory-wide maximum.

To reduce startup file sizes, try reducing `ValueLogFileBytes` from `64 << 20` to `16 << 20`, lowering new active vlog preallocation from about 128 MiB to 32 MiB. Smaller rotation sizes create more files and rotation work and must still accommodate the largest value your application writes.

## Planning memory budgets

Reserve space for application work, the Go runtime, query results, concurrent write batches, and the operating system before configuring the Store. This formula compares configuration scale; it is not preallocation, actual RSS, or a hard memory limit:

```text
Major configured capacity (bytes) ≈
  MemTableBytes × NumMemtables
  + BlockCacheBytes + IndexCacheBytes
  + Compaction.CacheBytes + Compaction.MemoryBytes
```

Defaults total about 140 MiB by this formula. Badger also needs arenas, LSM compaction, and transaction buffers. Resident mapped pages and data retained by queries affect actual memory. `Compaction.MemoryBytes` is a soft budget that can be exceeded by a single large scalar or similar cases. Validate with actual process RSS and device/container limits; the formula cannot guarantee that a given memory capacity is sufficient.

## Two starting configurations

Values below use MiB/KiB for readability; convert them to bytes for Options.

| Parameter | General default | Starting point for lower memory and smaller startup files |
| --- | --- | --- |
| `ValueLogFileBytes` (MiB) | 64 | 16 |
| `ValueThresholdBytes` (KiB) | 1024 | 1024 |
| `MemTableBytes` (MiB) | 16 | 8 |
| `NumMemtables` (count) | 2 | 2 |
| `BlockCacheBytes` (MiB) | 8 | 4 |
| `IndexCacheBytes` (MiB) | 4 | 2 |
| `Compaction.CacheBytes` (MiB) | 32 | 8 |
| `Compaction.MemoryBytes` (MiB) | 64 | 16 |

The right column totals about 46 MiB in the formula; a new active vlog and an individual new `.mem` initially measure about 32 MiB and 16 MiB. Smaller caches can increase flushing or compaction batches. Validate real batch writes, query latency, and maintenance-time peaks; this does not mean the process uses only 46 MiB.

Do not minimize every option merely to reduce startup file sizes. `MemTableBytes` affects transaction capacity. The right column retains 8 MiB to avoid an undersized MemTable at the default value threshold.

## Native Options example

This lower-memory example belongs in a function returning error. Import context and ETSDB in the calling code.

```go
opts := etsdb.Options{
    ValueLogFileBytes:   16 << 20,
    ValueThresholdBytes: 1 << 20,
    MemTableBytes:       8 << 20,
    NumMemtables:        2,
    BlockCacheBytes:     4 << 20,
    IndexCacheBytes:     2 << 20,
    Compaction: etsdb.CompactionOptions{
        CacheBytes:  8 << 20,
        MemoryBytes: 16 << 20,
    },
}
engine, err := etsdb.OpenOrCreate("./data/edge", opts)
if err != nil {
    return err
}
defer engine.Close(context.Background())
```

## Adjusting individual bottlenecks

- **Slow sustained writes or busy storage:** inspect disk throughput and background compaction first. Larger or more MemTables absorb bursts but do not fix sustained I/O shortages. For brief bursts, try `MemTableBytes: 32 << 20`, then `NumMemtables: 3` if needed, while observing peak memory.
- **Frequent random reads and low SST data-cache hits:** increase `BlockCacheBytes` first. If loading indexes and Bloom filters becomes a bottleneck, evaluate `IndexCacheBytes`. Larger caches may not benefit sequential scans.
- **Repeated queries of the same column blocks and low decoded-cache hits:** evaluate increasing `Compaction.CacheBytes`. This differs from Badger's data-block cache; they need not use the same value.
- **Excessive column-building memory:** reduce `Compaction.MemoryBytes`, observing maintenance progress and delta backlog. Very small budgets can increase building and staging batches.
- **Changing value placement:** retain `ValueThresholdBytes: 1 << 20` as a baseline. With supporting tests, try 256 or 64 KiB. Lowering it moves more values into vlog, changes read/write and GC costs, and does not guarantee lower total disk usage. `ValueLogFileBytes` controls startup vlog preallocation.

`ValueThresholdBytes` should not exceed `MemTableBytes × 15%`; Badger validates this on open. Keys and internal overhead also consume transaction capacity, so satisfying this relation does not guarantee every batch will fit. If reducing `MemTableBytes` causes `badger.ErrTxnTooBig`, reduce actual batch sizes or restore a larger MemTable. Do not estimate capacity from average sample size alone.

## Validation and disk reclamation

1. Record a default-configuration baseline with realistic series counts, field types, individual value sizes, batch sizes, and query patterns.
2. Change one parameter at a time. Record write/query P95 and P99 latency, write errors, RSS, Go heap, disk I/O, and directory growth.
3. Cover startup, sustained writes, bursts, background compaction, expiry cleanup, and restart recovery; observe both steady state and peaks.
4. Keep a configuration only if throughput, latency, and maintenance progress are acceptable. If larger caches yield little benefit, reserve that memory for the application and OS.

File rotation, logical deletion, and space reclamation are different processes. Physical expiry cleanup also depends on LSM compaction and, where needed, value-log GC. `Options.ValueLogGC` is disabled by default. If many overwritten, deleted, or expired values reside in vlog, configure and evaluate GC separately. Reducing `ValueLogFileBytes` alone does not reclaim historical vlog data.

## Implementation references

Behavior is based on the bundled Badger v4.9.6. These source references document parameter relationships:

- [Initial MemTable WAL size](https://github.com/dgraph-io/badger/blob/v4.9.6/memtable.go#L117): `2 × MemTableSize`.
- [Initial vlog file size](https://github.com/dgraph-io/badger/blob/v4.9.6/value.go#L536): `2 × ValueLogFileSize`.
- [Transaction capacity and threshold checks](https://github.com/dgraph-io/badger/blob/v4.9.6/db.go#L154): about 15% of MemTable size, also checking whether ValueThreshold exceeds that capacity.

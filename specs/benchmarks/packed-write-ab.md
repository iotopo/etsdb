# WriteBatch packed-delta A/B

## Setup

- Host: Windows/amd64, Go 1.26.0, Intel Core Ultra 9 285H, 16 logical CPUs
- Database: current Badger and metadata layout, `SyncWrites=true`, 24-hour partition, 8-second compression window
- Workload: 8,192 points in 128 batches of 64, one series, four fields (float, integer, bool, repeated string), run against smooth and random-temperature values
- Repetitions: five complete A/B runs; each run creates fresh databases and validates the final values
- Row baseline: MessagePack point payload plus two time indexes, written in one Badger transaction per 64-point batch. This is a synthetic row-layout baseline, not a prior release's complete API.
- Packed path: current public `WriteBatch`; after the write phase the test runs synchronous `Compact` and includes it in the end-to-end comparison.

## Results

Medians across the five runs:

| Data | Row write samples/s | Packed write samples/s | Write ratio | End-to-end ratio incl. Compact | Closed directory size ratio |
|---|---:|---:|---:|---:|---:|
| Smooth | 241,477 | 397,774 | 1.65x | 1.20x | 0.768 |
| Random temperature | 242,434 | 398,205 | 1.64x | 1.19x | 0.773 |

The closed directory size was about 23% lower for the packed path after Compact, clean close, Badger flatten, and value-log GC. This is total directory size, including Badger control files, not allocated filesystem blocks. The logical live-key bytes after compaction were about 71 KiB (smooth) and 82 KiB (random) for packed data versus about 3.8 MiB for the synthetic row layout.

Batch P99 medians were approximately 1.01 ms for the row baseline and 1.00 ms for packed batches in both datasets. There were only 128 latency samples per run, and Windows timer resolution clustered results around 1 ms; this run cannot resolve sub-millisecond P99 differences.

## Limits

The result is specific to this host and synthetic single-series workload. The baseline does not reproduce all validation, metadata, and schema work of a historical public API. CPU time and allocation counts were not isolated, and the harness does not measure device IOPS. The throughput result suggests the fewer-key packed path outweighed codec CPU cost for this workload; it does not establish that for different hardware, batch sizes, schemas, or data distributions.

To evaluate a deployment host, rerun the same test there with:

```powershell
$env:ETSDB_BENCH_REPORT='1'
$env:ETSDB_BENCH_ROWS='8192'
$env:ETSDB_BENCH_OUTPUT_DIR='benchmark-reports/packed-write-ab'
go test . -run '^TestStorageFootprintReport$' -v -count=5
```

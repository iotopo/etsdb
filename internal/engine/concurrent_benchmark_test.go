package engine

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type concurrentWriteCompactResult struct {
	Rounds, Devices, RowsPerDevice, BatchSize int
	Samples, Batches, CompactCalls            int
	WallNanos, WriteNanos, CompactNanos       int64
	WriteP95Nanos, WriteP99Nanos              int64
	CompactP95Nanos, CompactP99Nanos          int64
	Err                                       string `json:",omitempty"`
}

// TestConcurrentWriteCompactReport is an opt-in integration benchmark. It
// overlaps foreground WriteBatch calls with explicit Compact calls and reports
// both operation latency and end-to-end samples/s. It is not an HTTP/TSBS test.
func TestConcurrentWriteCompactReport(t *testing.T) {
	if os.Getenv("ETSDB_CONCURRENT_REPORT") != "1" {
		t.Skip("set ETSDB_CONCURRENT_REPORT=1")
	}
	rounds := benchmarkEnvInt(t, "ETSDB_CONCURRENT_ROUNDS", 24)
	devices := benchmarkEnvInt(t, "ETSDB_CONCURRENT_DEVICES", 8)
	rowsPerDevice := benchmarkEnvInt(t, "ETSDB_CONCURRENT_ROWS_PER_DEVICE", 128)
	batchSize := benchmarkEnvInt(t, "ETSDB_CONCURRENT_BATCH", 64)
	if rounds <= 0 || devices <= 0 || rowsPerDevice <= 0 || batchSize <= 0 {
		t.Fatal("rounds, devices, rows per device and batch size must be positive")
	}
	result := runConcurrentWriteCompact(t, rounds, devices, rowsPerDevice, batchSize)
	if result.Err != "" {
		t.Fatal(result.Err)
	}
	t.Logf("concurrent write+Compact: samples=%d batches=%d wall=%s end_to_end=%.0f samples/s writes=%.0f samples/s writeP95=%s writeP99=%s compactCalls=%d compactTotal=%s compactP95=%s compactP99=%s",
		result.Samples, result.Batches, time.Duration(result.WallNanos), float64(result.Samples)*1e9/float64(result.WallNanos),
		float64(result.Samples)*1e9/float64(result.WriteNanos), time.Duration(result.WriteP95Nanos), time.Duration(result.WriteP99Nanos),
		result.CompactCalls, time.Duration(result.CompactNanos), time.Duration(result.CompactP95Nanos), time.Duration(result.CompactP99Nanos))
	if out := os.Getenv("ETSDB_CONCURRENT_REPORT_FILE"); out != "" {
		if err := writeConcurrentReport(out, result); err != nil {
			t.Fatal(err)
		}
	}
}

func runConcurrentWriteCompact(t *testing.T, rounds, devices, rowsPerDevice, batchSize int) concurrentWriteCompactResult {
	t.Helper()
	root := filepath.Join(t.TempDir(), "db")
	compact := CompactionOptions{Disabled: true, DeltaRows: batchSize * 2}
	s, err := createTestDatabase(root, DatabaseOptions{CompressionWindow: 8 * time.Hour}, Options{Compaction: compact})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())

	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	const initialRows = 1024
	var seed []Record
	for d := 0; d < devices; d++ {
		for i := 0; i < initialRows; i++ {
			seed = append(seed, concurrentRecord(base, d, i, int64(i)))
		}
	}
	for i := 0; i < len(seed); i += batchSize {
		if err := s.WriteBatch(t.Context(), seed[i:min(i+batchSize, len(seed))]); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	seed = nil
	runtime.GC()

	writeLatencies := make([]int64, 0, rounds*devices*rowsPerDevice/batchSize+1)
	compactLatencies := make([]int64, 0, rounds)
	var writeNanos, compactNanos int64
	var batches, compactCalls int
	var mu sync.Mutex
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	compactDone := make(chan error, 1)
	started := time.Now()
	go func() {
		for {
			select {
			case <-ctx.Done():
				compactDone <- nil
				return
			default:
			}
			begin := time.Now()
			err := s.Compact(ctx)
			elapsed := time.Since(begin).Nanoseconds()
			if err != nil {
				if ctx.Err() != nil {
					compactDone <- nil
					return
				}
				compactDone <- err
				return
			}
			mu.Lock()
			compactNanos += elapsed
			compactLatencies = append(compactLatencies, elapsed)
			compactCalls++
			mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()

	for round := 0; round < rounds; round++ {
		batch := make([]Record, 0, batchSize)
		for row := 0; row < rowsPerDevice; row++ {
			for d := 0; d < devices; d++ {
				offset := initialRows + round*rowsPerDevice + row
				batch = append(batch, concurrentRecord(base, d, offset, int64((round+1)*1_000_000+row)))
				if len(batch) == batchSize {
					begin := time.Now()
					if err := s.WriteBatch(t.Context(), batch); err != nil {
						cancel()
						<-compactDone
						t.Fatal(err)
					}
					elapsed := time.Since(begin).Nanoseconds()
					writeNanos += elapsed
					writeLatencies = append(writeLatencies, elapsed)
					batches++
					batch = batch[:0]
				}
			}
		}
		if len(batch) > 0 {
			begin := time.Now()
			if err := s.WriteBatch(t.Context(), batch); err != nil {
				cancel()
				<-compactDone
				t.Fatal(err)
			}
			elapsed := time.Since(begin).Nanoseconds()
			writeNanos += elapsed
			writeLatencies = append(writeLatencies, elapsed)
			batches++
		}
	}
	cancel()
	if err := <-compactDone; err != nil {
		t.Fatal(err)
	}
	wall := time.Since(started).Nanoseconds()

	// Final forced merge is outside the overlapping interval, but included in
	// the persisted-data correctness check.
	if err := s.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	query, err := s.Query(t.Context(), &Query{Table: "telemetry", Fields: []QueryField{{Name: "counter"}}})
	if err != nil {
		t.Fatal(err)
	}
	groups, rows := 0, 0
	for group, err := range query.Series {
		if err != nil {
			t.Fatal(err)
		}
		groups++
		for _, err := range group.Rows {
			if err != nil {
				t.Fatal(err)
			}
			rows++
		}
	}
	wantRows := devices * (initialRows + rounds*rowsPerDevice)
	if groups != devices || rows != wantRows {
		t.Fatalf("data verification failed: groups=%d rows=%d want groups=%d rows=%d", groups, rows, devices, wantRows)
	}

	mu.Lock()
	defer mu.Unlock()
	return concurrentWriteCompactResult{
		Rounds: rounds, Devices: devices, RowsPerDevice: rowsPerDevice, BatchSize: batchSize,
		Samples: rounds * devices * rowsPerDevice, Batches: batches, CompactCalls: compactCalls,
		WallNanos: wall, WriteNanos: writeNanos, CompactNanos: compactNanos,
		WriteP95Nanos: schedulePercentile(writeLatencies, 0.95), WriteP99Nanos: schedulePercentile(writeLatencies, 0.99),
		CompactP95Nanos: schedulePercentile(compactLatencies, 0.95), CompactP99Nanos: schedulePercentile(compactLatencies, 0.99),
	}
}

func concurrentRecord(base time.Time, device, offset int, counter int64) Record {
	return Record{Table: "telemetry", Tags: map[string]string{"device": fmt.Sprintf("pump-%03d", device), "line": "A"},
		Timestamp: base.Add(time.Duration(offset) * time.Second), Fields: map[string]any{"counter": counter, "temperature": 20 + float64(counter%1000)/100}}
}

func benchmarkEnvInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	if raw := os.Getenv(name); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("invalid %s: %v", name, err)
		}
		return value
	}
	return fallback
}

func writeConcurrentReport(path string, result concurrentWriteCompactResult) error {
	if !filepath.IsAbs(path) {
		cwd, err := os.Getwd()
		if err != nil {
			return err
		}
		for {
			if _, err := os.Stat(filepath.Join(cwd, "go.mod")); err == nil {
				path = filepath.Join(cwd, path)
				break
			}
			parent := filepath.Dir(cwd)
			if parent == cwd {
				return fmt.Errorf("could not locate repository root for report path %q", path)
			}
			cwd = parent
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	endToEnd := float64(result.Samples) * 1e9 / float64(result.WallNanos)
	writeRate := float64(result.Samples) * 1e9 / float64(result.WriteNanos)
	var b strings.Builder
	fmt.Fprintf(&b, "# 写入与后台 Compact 并发基准\n\n")
	fmt.Fprintf(&b, "- Go：`%s`\n- 平台：`%s/%s`\n- CPU：`%d` logical CPUs\n", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Fprintf(&b, "- 工作负载：%d 设备，%d 轮，每设备每轮追加 %d 点，批次 %d；总写入 %d 点、%d 批\n", result.Devices, result.Rounds, result.RowsPerDevice, result.BatchSize, result.Samples, result.Batches)
	fmt.Fprintf(&b, "- 方法：前台批写与显式 Compact 并行运行；最终强制合并不计入并发阶段耗时。此结果不是 HTTP/TSBS 测量。\n- 说明：单次短运行；Compact P95/P99 样本数较少，指标仅用于初步定位。\n\n")
	fmt.Fprintf(&b, "| 指标 | 结果 |\n|---|---:|\n")
	fmt.Fprintf(&b, "| 并发阶段墙钟 | %s |\n| 端到端吞吐 | %.0f samples/s |\n| 写入调用吞吐* | %.0f samples/s |\n", time.Duration(result.WallNanos), endToEnd, writeRate)
	fmt.Fprintf(&b, "| WriteBatch P95 / P99 | %s / %s |\n| Compact 调用数 | %d |\n| Compact 累计调用耗时 | %s |\n| Compact P95 / P99 | %s / %s |\n\n", time.Duration(result.WriteP95Nanos), time.Duration(result.WriteP99Nanos), result.CompactCalls, time.Duration(result.CompactNanos), time.Duration(result.CompactP95Nanos), time.Duration(result.CompactP99Nanos))
	fmt.Fprintf(&b, "\\* 写入调用吞吐按写入总点数除以 WriteBatch 调用累计墙钟，仅描述 API 调用时间，不等同并发端到端吞吐。批次 P95/P99 只含 WriteBatch 调用。IOPS 未采集。\n")
	return os.WriteFile(path, []byte(b.String()), 0644)
}

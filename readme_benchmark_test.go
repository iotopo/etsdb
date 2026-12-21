package etsdb_test

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

// README measurements use the public API, durable commits, and explicit
// maintenance. They measure foreground calls, not sustained service capacity.
func newReadmeBenchmarkStore(tb testing.TB) (etsdb.Store, etsdb.Database) {
	tb.Helper()
	monitoring := etsdb.DefaultMonitoringConfig()
	monitoring.Enabled = false
	syncWrites := true
	s, err := etsdb.Create(tb.TempDir(), etsdb.Options{
		SyncWrites: &syncWrites, Monitoring: &monitoring,
		Compaction: etsdb.CompactionOptions{Disabled: true},
	})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := s.Close(context.Background()); err != nil {
			tb.Error(err)
		}
	})
	db, err := s.CreateDatabase(context.Background(), "benchmark", etsdb.DatabaseOptions{
		Precision: etsdb.PrecisionMillisecond, CompressionWindow: time.Hour,
	})
	if err != nil {
		tb.Fatal(err)
	}
	return s, db
}

func readmeRecord(index, seriesCount int) etsdb.Record {
	return etsdb.Record{
		Table: "telemetry", Tags: map[string]string{"device": fmt.Sprintf("pump-%03d", index%seriesCount)},
		Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(index/seriesCount) * time.Millisecond),
		Fields:    map[string]any{"temperature": 20 + math.Sin(float64(index)/60), "counter": int64(index)},
	}
}

func BenchmarkReadmeWrite(b *testing.B) {
	benchmarkBatchSizes(b, []writeBenchmarkWorkload{{1, 1}, {100, 1}, {100, 64}})
}

// BenchmarkBatchSizeWrite holds the schema and durability settings constant
// while varying the point count per foreground call.
func BenchmarkBatchSizeWrite(b *testing.B) {
	var workloads []writeBenchmarkWorkload
	for _, batchSize := range []int{1, 10, 100, 500, 1000, 5000} {
		for _, seriesCount := range []int{1, 64} {
			workloads = append(workloads, writeBenchmarkWorkload{batchSize, seriesCount})
		}
	}
	benchmarkBatchSizes(b, workloads)
}

type writeBenchmarkWorkload struct{ batch, series int }

func benchmarkBatchSizes(b *testing.B, workloads []writeBenchmarkWorkload) {
	for _, workload := range workloads {
		b.Run(fmt.Sprintf("batch=%d/series=%d", workload.batch, workload.series), func(b *testing.B) {
			_, db := newReadmeBenchmarkStore(b)
			batch := make([]etsdb.Record, workload.batch)
			for i := range batch {
				batch[i] = readmeRecord(i, workload.series)
			}
			base := batch[0].Timestamp
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				for i := range batch {
					index := n*len(batch) + i
					batch[i].Timestamp = base.Add(time.Duration(index/workload.series) * time.Millisecond)
					batch[i].Tags["device"] = fmt.Sprintf("pump-%03d", index%workload.series)
					batch[i].Fields["counter"] = int64(index)
				}
				var err error
				if len(batch) == 1 {
					r := batch[0]
					err = db.Write(b.Context(), r.Table, r.Tags, r.Timestamp, r.Fields)
				} else {
					err = db.WriteBatch(b.Context(), batch)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N*len(batch))/b.Elapsed().Seconds(), "samples/s")
			// Verify these were appended points, rather than duplicate-point merges.
			result, err := db.Query(b.Context(), &etsdb.Query{Table: "telemetry", Fields: []etsdb.QueryField{{Name: "counter"}}})
			if err != nil {
				b.Fatal(err)
			}
			rows := 0
			for series, err := range result.Series {
				if err != nil {
					b.Fatal(err)
				}
				for _, err := range series.Rows {
					if err != nil {
						b.Fatal(err)
					}
					rows++
				}
			}
			if rows != b.N*len(batch) {
				b.Fatalf("rows=%d want=%d", rows, b.N*len(batch))
			}
		})
	}
}

func BenchmarkReadmeQuery(b *testing.B) {
	for _, seriesCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("series=%d", seriesCount), func(b *testing.B) {
			_, db := newReadmeBenchmarkStore(b)
			const rowsPerSeries = 1024
			batch := make([]etsdb.Record, 128)
			for start := 0; start < seriesCount*rowsPerSeries; start += len(batch) {
				for i := range batch {
					batch[i] = readmeRecord(start+i, seriesCount)
				}
				if err := db.WriteBatch(b.Context(), batch); err != nil {
					b.Fatal(err)
				}
			}
			if err := db.Compact(b.Context()); err != nil {
				b.Fatal(err)
			}
			query := &etsdb.Query{Table: "telemetry", Fields: []etsdb.QueryField{{Name: "temperature"}}}
			// Warm caches once before timing. Every measured query consumes all rows.
			consume := func() {
				result, err := db.Query(b.Context(), query)
				if err != nil {
					b.Fatal(err)
				}
				groups, rows := 0, 0
				for series, err := range result.Series {
					if err != nil {
						b.Fatal(err)
					}
					groups++
					for _, err := range series.Rows {
						if err != nil {
							b.Fatal(err)
						}
						rows++
					}
				}
				if groups != seriesCount || rows != seriesCount*rowsPerSeries {
					b.Fatalf("groups=%d rows=%d", groups, rows)
				}
			}
			consume()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				consume()
			}
			b.StopTimer()
			b.ReportMetric(float64(seriesCount*rowsPerSeries), "rows/query")
		})
	}
}

func TestReadmeStorageFootprint(t *testing.T) {
	if os.Getenv("ETSDB_README_STORAGE") != "1" {
		t.Skip("set ETSDB_README_STORAGE=1")
	}
	s, db := newReadmeBenchmarkStore(t)
	const rows = 65536
	batch := make([]etsdb.Record, 128)
	for start := 0; start < rows; start += len(batch) {
		for i := range batch {
			batch[i] = readmeRecord(start+i, 1)
		}
		if err := db.WriteBatch(t.Context(), batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	path := s.RootPath()
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	var size int64
	if err := filepath.WalkDir(path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			size += info.Size()
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Check persisted values after a clean close and reopen.
	reopened, err := etsdb.Open(path, etsdb.Options{Compaction: etsdb.CompactionOptions{Disabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	restored, err := reopened.Database(t.Context(), "benchmark")
	if err != nil {
		t.Fatal(err)
	}
	result, err := restored.Query(t.Context(), &etsdb.Query{Table: "telemetry", Fields: []etsdb.QueryField{{Name: "counter"}}})
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for series, err := range result.Series {
		if err != nil {
			t.Fatal(err)
		}
		for row, err := range series.Rows {
			if err != nil {
				t.Fatal(err)
			}
			if row[1].ToValue() != int64(count) {
				t.Fatalf("counter at %d: %v", count, row[1].ToValue())
			}
			count++
		}
	}
	if count != rows {
		t.Fatalf("rows=%d want=%d", count, rows)
	}
	t.Logf("rows=%d closed_directory_bytes=%d bytes_per_point=%.3f", rows, size, float64(size)/rows)
}

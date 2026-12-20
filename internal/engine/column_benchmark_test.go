package engine

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func benchmarkRecords(n int, random bool) []Record {
	r := rand.New(rand.NewPCG(7, 11))
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	out := make([]Record, n)
	for i := range out {
		temp := 20 + math.Sin(float64(i)/60)
		if random {
			temp = r.Float64() * 10000
		}
		f := map[string]any{"temperature": temp, "counter": int64(i), "running": i%100 != 0, "state": "normal"}
		if i%7 == 0 {
			delete(f, "temperature")
		}
		out[i] = Record{Table: "telemetry", Tags: map[string]string{"device": "pump-001", "line": "A"}, Timestamp: base.Add(time.Duration(i) * time.Millisecond), Fields: f}
	}
	return out
}
func BenchmarkColumnQuery(b *testing.B) {
	s, e := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		b.Fatal(e)
	}
	defer s.Close(context.Background())
	records := benchmarkRecords(8192, false)
	for off := 0; off < len(records); off += 128 {
		if e = s.WriteBatch(b.Context(), records[off:min(off+128, len(records))]); e != nil {
			b.Fatal(e)
		}
	}
	if e = s.Compact(context.Background()); e != nil {
		b.Fatal(e)
	}
	for _, limit := range []int64{1, 8192} {
		b.Run(fmt.Sprint(limit), func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(1, "unique_series")
			for range b.N {
				r, e := s.Query(context.Background(), &Query{Table: "telemetry", Fields: []QueryField{{Name: "temperature"}}, Limit: limit})
				if e != nil {
					b.Fatal(e)
				}
				for group, e := range r.Series {
					if e != nil {
						b.Fatal(e)
					}
					for _, e := range group.Rows {
						if e != nil {
							b.Fatal(e)
						}
					}
				}
			}
		})
	}
}

func BenchmarkMultiSeriesQuery(b *testing.B) {
	for _, seriesCount := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("series=%d", seriesCount), func(b *testing.B) {
			s, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{Compaction: CompactionOptions{Disabled: true}})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close(context.Background())

			const rowsPerSeries = 1024
			base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			batch := make([]Record, 0, 128)
			for row := 0; row < rowsPerSeries; row++ {
				for series := 0; series < seriesCount; series++ {
					batch = append(batch, Record{
						Table: "telemetry", Tags: map[string]string{"device": fmt.Sprintf("pump-%03d", series), "line": "A"},
						Timestamp: base.Add(time.Duration(row) * time.Second),
						Fields:    map[string]any{"temperature": 20 + math.Sin(float64(row+series)/60), "counter": int64(row)},
					})
					if len(batch) == cap(batch) {
						if err := s.WriteBatch(b.Context(), batch); err != nil {
							b.Fatal(err)
						}
						batch = batch[:0]
					}
				}
			}
			if len(batch) > 0 {
				if err := s.WriteBatch(b.Context(), batch); err != nil {
					b.Fatal(err)
				}
			}
			if err := s.Compact(context.Background()); err != nil {
				b.Fatal(err)
			}
			query := &Query{Table: "telemetry", Fields: []QueryField{{Name: "temperature"}}}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				result, err := s.Query(context.Background(), query)
				if err != nil {
					b.Fatal(err)
				}
				groups, rows := 0, 0
				for group, err := range result.Series {
					if err != nil {
						b.Fatal(err)
					}
					groups++
					for _, err := range group.Rows {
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
			b.StopTimer()
			b.ReportMetric(float64(seriesCount), "unique_series")
			b.ReportMetric(float64(seriesCount*rowsPerSeries), "rows/query")
		})
	}
}

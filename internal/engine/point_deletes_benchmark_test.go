package engine

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Match the review's single-series, single-window point-delete workload.
// Setup and Delete are excluded; Count returns zero and must stream marks.
func BenchmarkPointDeleteCount(b *testing.B) {
	for _, size := range []int{10000, 100000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			d, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{})
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close(context.Background())
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			for start := 0; start < size; start += 1000 {
				records := make([]Record, min(1000, size-start))
				for j := range records {
					records[j] = Record{Table: "t", Timestamp: at.Add(time.Duration(start+j) * time.Millisecond)}
				}
				if err := d.WriteBatch(b.Context(), records); err != nil {
					b.Fatal(err)
				}
			}
			if err := d.Delete(b.Context(), DeleteOptions{Table: "t"}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if n, err := d.Count(b.Context(), &Query{Table: "t"}); err != nil || n != 0 {
					b.Fatal("point deletion count", n, err)
				}
			}
			b.StopTimer()
		})
	}
}

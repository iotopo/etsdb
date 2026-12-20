package engine

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// All timed timestamps are new. Historical pending batches must not add a
// linear scan to every sparse append merely because another field is in schema.
func BenchmarkWriteFieldMergeSparseAppend(b *testing.B) {
	for _, history := range []int{16, 256, 1024} {
		b.Run(fmt.Sprintf("history=%d", history), func(b *testing.B) {
			db, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{Compaction: CompactionOptions{Disabled: true}})
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close(context.Background())
			ctx, at := b.Context(), time.Date(2026, 1, 1, 0, 15, 0, 0, time.UTC)
			if err := db.Write(ctx, "t", nil, at.Add(-time.Millisecond), map[string]any{"a": 1, "b": 2}); err != nil {
				b.Fatal(err)
			}
			write := func(n int) {
				b.Helper()
				if err := db.WriteBatch(ctx, []Record{
					{Table: "t", Timestamp: at.Add(time.Duration(n) * time.Millisecond), Fields: map[string]any{"a": n}},
					{Table: "t", Timestamp: at.Add(time.Duration(n+1) * time.Millisecond), Fields: map[string]any{"a": n + 1}},
				}); err != nil {
					b.Fatal(err)
				}
			}
			for i := 0; i < history; i += 2 {
				write(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				write(history + 2*i)
			}
		})
	}
}

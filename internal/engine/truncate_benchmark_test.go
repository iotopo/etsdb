package engine

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkClearData excludes Store creation, population and close. Every
// iteration uses a fresh Store and one window per table, so old deltas and
// tombstones cannot make later iterations do more work. SyncWrites is enabled.
// Delete clears each table separately; Truncate clears them in one transaction.
func BenchmarkClearData(b *testing.B) {
	for _, method := range []string{"Truncate", "TruncateRange", "Delete"} {
		for _, size := range []struct{ tables, samples int }{{1, 1}, {1, 10000}, {32, 1}} {
			b.Run(fmt.Sprintf("%s/tables=%d/samples_per_table=%d", method, size.tables, size.samples), func(b *testing.B) {
				names := make([]string, size.tables)
				records := make([]Record, 0, size.tables*size.samples)
				at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				for i := range names {
					names[i] = fmt.Sprintf("t%d", i)
					for j := 0; j < size.samples; j++ {
						records = append(records, Record{Table: names[i], Timestamp: at.Add(time.Duration(j) * time.Millisecond), Fields: map[string]any{"v": j}})
					}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					d, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{})
					if err != nil {
						b.Fatal(err)
					}
					for start := 0; start < len(records); start += 2048 {
						if err := d.WriteBatch(b.Context(), records[start:min(start+2048, len(records))]); err != nil {
							_ = d.Close(context.Background())
							b.Fatal(err)
						}
					}
					b.StartTimer()
					if method == "Truncate" {
						err = d.Truncate(b.Context())
					} else if method == "TruncateRange" {
						err = d.Truncate(b.Context(), TruncateOptions{Since: &at, Until: new(at.Add(time.Hour))})
					} else {
						for _, name := range names {
							if err = d.Delete(b.Context(), DeleteOptions{Table: name}); err != nil {
								break
							}
						}
					}
					b.StopTimer()
					closeErr := d.Close(context.Background())
					if err != nil {
						b.Fatal(err)
					}
					if closeErr != nil {
						b.Fatal(closeErr)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(len(records)), "samples/op")
			})
		}
	}
}

// Count exposes the cost of filtering an uncompacted range and verifies that
// compaction restores summary reads while retaining the recovery tombstones.
func BenchmarkTruncateRangeQuery(b *testing.B) {
	for _, tc := range []struct {
		name    string
		marks   int
		compact bool
	}{
		{"clean", 0, false},
		{"one_range", 1, false},
		{"128_ranges", 128, false},
		{"one_range_compacted", 1, true},
		{"128_ranges_compacted", 128, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			d, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{})
			if err != nil {
				b.Fatal(err)
			}
			defer d.Close(context.Background())
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			records := make([]Record, 10000)
			for i := range records {
				records[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Millisecond), Fields: map[string]any{"v": i}}
			}
			for start := 0; start < len(records); start += 2048 {
				if err := d.WriteBatch(b.Context(), records[start:min(start+2048, len(records))]); err != nil {
					b.Fatal(err)
				}
			}
			if err := d.Compact(b.Context()); err != nil {
				b.Fatal(err)
			}
			want := int64(10000)
			for i := 0; i < tc.marks; i++ {
				from, to := at.Add(time.Duration(i)*50*time.Millisecond), at.Add(time.Duration(i)*50*time.Millisecond+time.Millisecond)
				if tc.marks == 1 {
					from, to = at.Add(2*time.Second), at.Add(4*time.Second)
					want -= 2000
				} else {
					want--
				}
				if err := d.Truncate(b.Context(), TruncateOptions{Since: &from, Until: &to}); err != nil {
					b.Fatal(err)
				}
			}
			if tc.compact {
				if err := d.Compact(b.Context()); err != nil {
					b.Fatal(err)
				}
			}
			query := &Query{Table: "t", Since: &at, Until: new(at.Add(10 * time.Second))}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if n, err := d.Count(b.Context(), query); err != nil || n != want {
					b.Fatal("range count", n, want, err)
				}
			}
		})
	}
}

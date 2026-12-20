package engine

import (
	"context"
	"testing"
	"time"
)

func BenchmarkExtendedAggregates(b *testing.B) {
	s, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{Compaction: CompactionOptions{Disabled: true}})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close(context.Background())
	const sampleCount = 4096
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	records := make([]Record, sampleCount)
	for i := range records {
		records[i] = Record{Table: "telemetry", Timestamp: base.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": int64((i * 17) % 1000)}}
	}
	for start := 0; start < len(records); start += 128 {
		if err := s.WriteBatch(b.Context(), records[start:min(start+128, len(records))]); err != nil {
			b.Fatal(err)
		}
	}
	if err := s.Compact(b.Context()); err != nil {
		b.Fatal(err)
	}

	queries := map[string]*Query{
		"spread_summary": {Table: "telemetry", Since: &base, Until: new(base.Add(sampleCount * time.Second)), Interval: sampleCount * time.Second, Fields: []QueryField{{Name: "n", Aggregate: AggregateSpread}}},
		"stddev":         {Table: "telemetry", Since: &base, Until: new(base.Add(sampleCount * time.Second)), Interval: sampleCount * time.Second, Fields: []QueryField{{Name: "n", Aggregate: AggregateStddev}}},
		"median":         {Table: "telemetry", Since: &base, Until: new(base.Add(sampleCount * time.Second)), Interval: sampleCount * time.Second, Fields: []QueryField{{Name: "n", Aggregate: AggregateMedian}}},
		"raw_diff":       {Table: "telemetry", Since: &base, Until: new(base.Add(sampleCount * time.Second)), Fields: []QueryField{{Name: "n", Transform: &TransformOptions{Function: TransformDiff}}}},
		"mean_diff":      {Table: "telemetry", Since: &base, Until: new(base.Add(sampleCount * time.Second)), Interval: time.Second, Fields: []QueryField{{Name: "n", Aggregate: aggregateMean, Transform: &TransformOptions{Function: TransformDiff}}}},
	}
	for name, query := range queries {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				result, err := s.Query(b.Context(), query)
				if err != nil {
					b.Fatal(err)
				}
				for group, err := range result.Series {
					if err != nil {
						b.Fatal(err)
					}
					for _, err := range group.Rows {
						if err != nil {
							b.Fatal(err)
						}
					}
				}
			}
		})
	}
}

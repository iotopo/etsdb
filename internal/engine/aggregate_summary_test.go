package engine

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestAggregateSummaryMatchesSamples(t *testing.T) {
	for _, sparse := range []bool{false, true} {
		s := columnTestStore(t)
		at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		var batch []Record
		for i := 0; i < 150; i++ {
			f := map[string]any{"n": int64(i) - 70, "v": float64(i) / 3, "flag": i%2 == 0, "label": "label"}
			if sparse && i%17 < 4 {
				f = map[string]any{"n": nil}
			}
			batch = append(batch, Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: f})
		}
		if e := s.WriteBatch(t.Context(), batch); e != nil {
			t.Fatal(e)
		}
		specs := []QueryField{{Name: "n", Aggregate: AggregateCount}, {Name: "n", Aggregate: AggregateMin}, {Name: "n", Aggregate: AggregateMax}, {Name: "n", Aggregate: AggregateFirst}, {Name: "n", Aggregate: AggregateLast}, {Name: "v", Aggregate: AggregateMin}, {Name: "v", Aggregate: AggregateMax}, {Name: "flag", Aggregate: AggregateFirst}, {Name: "flag", Aggregate: AggregateLast}, {Name: "label", Aggregate: AggregateCount}, {Name: "label", Aggregate: AggregateFirst}, {Name: "label", Aggregate: AggregateLast}, {Name: "unknown", Aggregate: AggregateCount}}
		queries := []Query{}
		for _, offset := range []time.Duration{0, 3 * time.Second} {
			for _, interval := range []time.Duration{17 * time.Second, 34 * time.Second, 31 * time.Second} {
				queries = append(queries, Query{Table: "t", Since: new(at.Add(offset)), Until: new(at.Add(147 * time.Second)), Interval: interval, Fields: specs, Fill: FillNull})
			}
		}
		collect := func(q *Query) *CollectedResult {
			r, e := s.Query(t.Context(), q)
			if e != nil {
				t.Fatal(e)
			}
			v, e := r.Collect()
			if e != nil {
				t.Fatal(e)
			}
			return v
		}
		var want []*CollectedResult
		for i := range queries {
			want = append(want, collect(&queries[i]))
		}
		if e := s.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
		for i := range queries {
			got := collect(&queries[i])
			if !reflect.DeepEqual(want[i], got) {
				t.Fatalf("sparse=%v query=%d summary mismatch\nwant=%+v\ngot=%+v", sparse, i, want[i], got)
			}
		}
		// Tombstones and late writes must bypass stale summaries, before and after rebuilding.
		if e := s.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(at.Add(12 * time.Second)), Until: new(at.Add(51 * time.Second))}); e != nil {
			t.Fatal(e)
		}
		if e := s.Write(t.Context(), "t", nil, at.Add(20*time.Second), map[string]any{"n": int64(-999)}); e != nil {
			t.Fatal(e)
		}
		want = nil
		for i := range queries {
			want = append(want, collect(&queries[i]))
		}
		if e := s.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
		for i := range queries {
			if got := collect(&queries[i]); !reflect.DeepEqual(want[i], got) {
				t.Fatalf("deleted summary mismatch query=%d", i)
			}
		}
		for _, op := range []Aggregate{AggregateMin, AggregateMax} {
			r, e := s.Query(t.Context(), &Query{Table: "t", Since: new(at), Until: new(at.Add(150 * time.Second)), Interval: time.Minute, Fields: []QueryField{{Name: "label", Aggregate: op}}})
			if e == nil {
				_, e = r.Collect()
			}
			if e == nil {
				t.Fatalf("%s string must fail", op)
			}
		}
	}
}

func TestHotWindowCompactionThreshold(t *testing.T) {
	s := columnTestStore(t)
	s.state.compact.Idle = time.Hour
	s.state.compact.DeltaRows = 2
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		if e := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); e != nil {
			t.Fatal(e)
		}
	}
	if e := s.compactColumns(t.Context(), false); e != nil {
		t.Fatal(e)
	}
	if s.MaintenanceStats().Compaction.Windows != 1 {
		t.Fatal("hot window did not compact")
	}
}

func TestCompactMultipleWindowsLeavesNoDirtyWork(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, offset := range []time.Duration{0, time.Hour} {
		if e := s.Write(t.Context(), "t", nil, at.Add(offset), map[string]any{"n": 1}); e != nil {
			t.Fatal(e)
		}
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	stats := s.MaintenanceStats().Compaction
	if stats.PendingWindows != 0 || stats.Windows != 2 {
		t.Fatalf("unexpected work after one pass: %+v", stats)
	}
}

func TestCompactWaitIsCancellable(t *testing.T) {
	s := columnTestStore(t)
	s.owner.compactionMu.Lock()
	defer s.owner.compactionMu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if e := s.Compact(ctx); !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal(e)
	}
	if s.CompressionWindow() != time.Hour {
		t.Fatal(s.CompressionWindow())
	}
}

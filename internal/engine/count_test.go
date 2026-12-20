package engine

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestCountMatchesUnpagedQuery(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		for i, offset := range []time.Duration{0, time.Second, 2 * time.Hour, 2*time.Hour + 2*time.Second} {
			fields := map[string]any{"x": i + 1}
			if i == 1 {
				fields = map[string]any{"other": 1}
			}
			if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(offset), fields); err != nil {
				t.Fatal(err)
			}
		}
	}
	check := func(q Query) {
		t.Helper()
		want := int64(len(collectPagedRows(t, s, q)))
		q.Limit, q.Offset, q.Reverse = -1, math.MaxInt64, true
		if n, err := s.Count(t.Context(), &q); err != nil || n != want {
			t.Fatalf("q=%+v got=%d want=%d err=%v", q, n, want, err)
		}
	}
	for phase := 0; phase < 3; phase++ {
		if phase == 1 {
			if err := s.Compact(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if phase == 2 {
			if err := s.Delete(t.Context(), DeleteOptions{Table: "t", Tags: map[string]string{"device": "a"}, Since: &at, Until: new(at.Add(2 * time.Second))}); err != nil {
				t.Fatal(err)
			}
			if err := s.Write(t.Context(), "t", map[string]string{"device": "b"}, at, map[string]any{"x": 99}); err != nil {
				t.Fatal(err)
			}
		}
		for _, tags := range []map[string]string{nil, {"device": "a"}, {"device": "absent"}} {
			check(Query{Table: "t", Tags: tags})
			check(Query{Table: "t", Tags: tags, Since: new(at.Add(time.Second)), Until: new(at.Add(2*time.Hour + time.Second))})
			for _, mode := range []FillMode{FillNone, FillNull, FillNumber, FillPrevious, FillLinear} {
				q := Query{Table: "t", Tags: tags, Since: &at, Until: new(at.Add(3 * time.Hour)), Interval: time.Hour, Fill: mode, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg}, {Name: "x", Aggregate: AggregateCount}, {Name: "missing", Aggregate: AggregateCount}}}
				if mode == FillNumber {
					q.FillValue = int64(0)
				}
				check(q)
				q.Fields = []QueryField{{Name: "missing", Aggregate: AggregateCount}}
				check(q)
			}
		}
	}
	check(Query{Table: "missing"})
	if _, err := s.Count(t.Context(), nil); err == nil {
		t.Fatal("nil query accepted")
	}
}

func TestCountPackedBlocksAvoidsColumnDecoding(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 40; i++ {
		if err := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"x": i}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := s.MaintenanceStats().Compaction
	if n, err := s.Count(t.Context(), &Query{Table: "t"}); err != nil || n != 40 {
		t.Fatal(n, err)
	}
	after := s.MaintenanceStats().Compaction
	if before.DecodedColumns != after.DecodedColumns || before.CacheHits != after.CacheHits || before.CacheMisses != after.CacheMisses {
		t.Fatal("Count read sample columns", before, after)
	}
	if n, err := s.Count(t.Context(), &Query{Table: "t", Since: new(at.Add(5 * time.Second)), Until: new(at.Add(21 * time.Second))}); err != nil || n != 16 {
		t.Fatal(n, err)
	}
}

func TestCountOverflowAndNoAggregateEvaluation(t *testing.T) {
	s := columnTestStore(t)
	at := time.Unix(0, 0).UTC()
	for _, device := range []string{"a", "b"} {
		if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at, map[string]any{"x": int64(math.MaxInt64)}); err != nil {
			t.Fatal(err)
		}
		if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Nanosecond), map[string]any{"x": int64(1)}); err != nil {
			t.Fatal(err)
		}
	}
	q := &Query{Table: "t", Since: &at, Until: new(at.Add(time.Second)), Interval: time.Second, Fields: []QueryField{{Name: "x", Aggregate: AggregateSum}}}
	if n, err := s.Count(t.Context(), q); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	q.Fill, q.Interval, q.Until = FillLinear, time.Nanosecond, new(at.Add(time.Duration(math.MaxInt64)))
	if _, err := s.Count(t.Context(), q); err == nil {
		t.Fatal("int64 count overflow accepted")
	}
	q.Tags = map[string]string{"device": "a"}
	if n, err := s.Count(t.Context(), q); err != nil || n != math.MaxInt64 {
		t.Fatal(n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Count(ctx, q); err != context.Canceled {
		t.Fatal(err)
	}
}

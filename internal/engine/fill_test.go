package engine

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestFillModesPerColumnAndSeries(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, sample := range []struct {
		second int
		fields map[string]any
	}{
		{1, map[string]any{"x": 2, "label": "a"}},
		{3, map[string]any{"y": 30}},
		{4, map[string]any{"x": 8, "y": 40, "label": "z"}},
		{6, map[string]any{"x": 20}},
	} {
		if err := s.Write(t.Context(), "t", map[string]string{"device": "a"}, at.Add(time.Duration(sample.second)*time.Second), sample.fields); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Write(t.Context(), "t", map[string]string{"device": "b"}, at, map[string]any{"x": 100}); err != nil {
		t.Fatal(err)
	}
	q := Query{Table: "t", Tags: map[string]string{"device": "a"}, Since: &at, Until: new(at.Add(7 * time.Second)), Interval: time.Second, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg, Alias: "x"}, {Name: "y", Aggregate: AggregateMax, Alias: "y"}, {Name: "x", Aggregate: AggregateCount, Alias: "count"}}}
	for _, packed := range []bool{false, true} {
		if packed {
			if err := s.Compact(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		for _, mode := range []FillMode{"", FillNone, FillNull, FillNumber, FillPrevious, FillLinear} {
			q.Fill, q.FillValue = mode, nil
			if mode == FillNumber {
				q.FillValue = float64(-5)
			}
			rows := collectPagedRows(t, s, q)
			wantLen := 7
			if normalizedFill(mode) == FillNone {
				wantLen = 4
			}
			if len(rows) != wantLen {
				t.Fatal(mode, len(rows), wantLen)
			}
			x := map[int]float64{1: 2, 4: 8, 6: 20}
			y := map[int]float64{3: 30, 4: 40}
			switch mode {
			case FillNumber:
				for i := 0; i < 7; i++ {
					if _, ok := x[i]; !ok {
						x[i] = -5
					}
					if _, ok := y[i]; !ok {
						y[i] = -5
					}
				}
			case FillPrevious:
				x[2], x[3], x[5] = 2, 2, 8
				y[5], y[6] = 40, 40
			case FillLinear:
				x[2], x[3], x[5] = 4, 6, 14
			}
			for _, r := range rows {
				i := int(r.values[0].T.Sub(at) / time.Second)
				for col, wants := range []map[int]float64{x, y} {
					v := r.values[col+1]
					want, ok := wants[i]
					if !ok {
						if v.Kind != point.KindNull {
							t.Fatalf("%s t=%d col=%d: want null got %+v", mode, i, col, v)
						}
						continue
					}
					if (v.Kind != point.KindInt && v.Kind != point.KindFloat) || math.Abs(numericFillValue(v)-want) > 1e-10 {
						t.Fatalf("%s t=%d col=%d: got %+v want %v", mode, i, col, v, want)
					}
				}
				count := r.values[3]
				actual := i == 1 || i == 4 || i == 6
				if actual {
					if count.Kind != point.KindInt || count.I != 1 {
						t.Fatal(mode, i, count)
					}
				} else {
					switch mode {
					case FillNumber:
						if count.Kind != point.KindFloat || count.F != -5 {
							t.Fatal(mode, i, count)
						}
					case FillPrevious, FillLinear:
						if i == 0 {
							if count.Kind != point.KindNull {
								t.Fatal(mode, i, count)
							}
						} else if numericFillValue(count) != 1 {
							t.Fatal(mode, i, count)
						}
					default:
						if count.Kind != point.KindInt || count.I != 0 {
							t.Fatal(mode, i, count)
						}
					}
				}
			}
		}
	}
	// Skip a real anchor: filling still uses it before Offset is applied.
	q.Fill, q.FillValue, q.Offset, q.Limit = FillPrevious, nil, 2, 1
	if rows := collectPagedRows(t, s, q); len(rows) != 1 || rows[0].values[1].F != 2 {
		t.Fatal(rows)
	}
	q.Tags = map[string]string{"device": "b"}
	q.Offset = 0
	if rows := collectPagedRows(t, s, q); len(rows) != 1 || rows[0].values[1].F != 100 {
		t.Fatal(rows)
	}
	q.Tags = map[string]string{"device": "absent"}
	if rows := collectPagedRows(t, s, q); len(rows) != 0 {
		t.Fatal(rows)
	}
	q.Tags = map[string]string{"device": "a"}
	q.Fields = []QueryField{{Name: "label", Aggregate: AggregateFirst}}
	q.Offset, q.Limit = 2, 1
	if rows := collectPagedRows(t, s, q); len(rows) != 1 || rows[0].values[1].S != "a" {
		t.Fatal(rows)
	}
}

func TestFillValidationAndSnapshot(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := s.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"x": 2, "label": "a"}); err != nil {
		t.Fatal(err)
	}
	base := Query{Table: "t", Since: &at, Until: new(at.Add(3 * time.Second)), Interval: time.Second, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg}}}
	for _, mutate := range []func(*Query){
		func(q *Query) { q.Fill = "bad" },
		func(q *Query) { q.Interval = 0; q.Fields = nil; q.Fill = FillNull },
		func(q *Query) { q.Fill = FillNumber },
		func(q *Query) { q.Fill = FillNumber; q.FillValue = "bad" },
		func(q *Query) { q.Fill = FillNumber; q.FillValue = math.Inf(1) },
		func(q *Query) { q.Fill = FillNull; q.FillValue = int64(1) },
		func(q *Query) {
			q.Fill = FillLinear
			q.Fields = []QueryField{{Name: "label", Aggregate: AggregateFirst}}
		},
		func(q *Query) {
			q.Fill = FillNumber
			q.FillValue = int64(1)
			q.Fields = []QueryField{{Name: "label", Aggregate: AggregateLast}}
		},
	} {
		q := base
		mutate(&q)
		if _, err := s.Query(t.Context(), &q); err == nil {
			t.Fatal("Query accepted invalid fill", q)
		}
		if _, err := s.Count(t.Context(), &q); err == nil {
			t.Fatal("Count accepted invalid fill", q)
		}
	}
	value := int64(5)
	q := base
	q.Fill, q.FillValue = FillNumber, value
	r, err := s.Query(t.Context(), &q)
	if err != nil {
		t.Fatal(err)
	}
	value = int64(9)
	q.Fill = FillNone
	c, err := r.Collect()
	if err != nil || c.Series[0].Values[0][1].I != 5 {
		t.Fatal(c, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	q = base
	q.Fill = FillLinear
	r, err = s.Query(ctx, &q)
	if err != nil {
		t.Fatal(err)
	}
	for g, err := range r.Series {
		if err != nil {
			t.Fatal(err)
		}
		for _, err := range g.Rows {
			if err != nil {
				t.Fatal(err)
			}
			break
		}
		break
	}
	s.columns.mu.Lock()
	pins := s.columns.pins
	s.columns.mu.Unlock()
	if pins != 0 {
		t.Fatal("cursor leaked", pins)
	}
	cancel()
	if _, err := s.Count(ctx, &q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestLinearLongGapAndMultiFieldLookahead(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := s.Write(t.Context(), "t", nil, at, map[string]any{"x": 0, "y": 100}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(t.Context(), "t", nil, at.Add(time.Hour), map[string]any{"x": 3600, "y": 7300}); err != nil {
		t.Fatal(err)
	}
	// Billions of output windows, but Limit stops after two; neither gap nor
	// intervening output rows are materialized by linear lookahead.
	q := Query{Table: "t", Since: &at, Until: new(at.Add(time.Hour + time.Nanosecond)), Interval: time.Nanosecond, Fill: FillLinear, Limit: 2, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg}, {Name: "y", Aggregate: AggregateAvg}}}
	rows := collectPagedRows(t, s, q)
	if len(rows) != 2 || math.Abs(rows[1].values[1].F-1e-9) > 1e-18 || math.Abs(rows[1].values[2].F-(100+2e-9)) > 1e-10 {
		t.Fatal(rows)
	}
	if n, err := s.Count(t.Context(), &q); err != nil || n != 3600e9+1 {
		t.Fatal(n, err)
	}
}

package engine

import (
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestSeriesIDUserColumn(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"series_id": 123, "n": 9}); e != nil {
		t.Fatal(e)
	}
	for _, packed := range []bool{false, true} {
		if packed {
			if e := s.Compact(t.Context()); e != nil {
				t.Fatal(e)
			}
		}
		cases := []struct {
			fields   []QueryField
			interval time.Duration
			columns  []string
			values   []int64
		}{
			{nil, 0, []string{"time", "n", "series_id"}, []int64{9, 123}},
			{[]QueryField{{Name: "series_id"}}, 0, []string{"time", "series_id"}, []int64{123}},
			{[]QueryField{{Name: "n", Alias: "series_id"}}, 0, []string{"time", "series_id"}, []int64{9}},
			{[]QueryField{{Name: "n", Aggregate: AggregateCount, Alias: "series_id"}}, time.Minute, []string{"time", "series_id"}, []int64{1}},
			{[]QueryField{{Name: "series_id", Aggregate: AggregateFirst}}, time.Minute, []string{"time", "series_id_first"}, []int64{123}},
		}
		for _, tc := range cases {
			r, e := s.Query(t.Context(), &Query{Table: "t", Fields: tc.fields, Interval: tc.interval, Since: &at, Until: new(at.Add(time.Minute))})
			if e != nil {
				t.Fatal(e)
			}
			v, e := r.Collect()
			if e != nil || len(v.Series) != 1 || len(v.Series[0].Values) != 1 {
				t.Fatalf("result=%+v err=%v", v, e)
			}
			if !reflect.DeepEqual(v.Series[0].Columns, tc.columns) {
				t.Fatal(v.Series[0].Columns, tc.columns)
			}
			for i, n := range tc.values {
				if value := v.Series[0].Values[0][i+1]; value.Kind != point.KindInt || value.I != n {
					t.Fatal(value, n)
				}
			}
		}
	}
	for _, fields := range [][]QueryField{
		{{Name: "n", Alias: "series_id"}, {Name: "series_id"}},
		{{Name: "n", Alias: "time"}},
		{{Name: "n", Aggregate: AggregateCount, Alias: "series_id"}, {Name: "series_id", Aggregate: AggregateCount, Alias: "series_id"}},
	} {
		interval := time.Duration(0)
		if fields[0].Aggregate != "" {
			interval = time.Minute
		}
		if _, e := s.Query(t.Context(), &Query{Table: "t", Fields: fields, Interval: interval, Since: &at, Until: new(at.Add(time.Minute))}); e == nil {
			t.Fatal("duplicate public columns accepted", fields)
		}
	}
}

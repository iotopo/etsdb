package engine

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestNativeFillValue(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Second), map[string]any{"x": 10}); err != nil {
			t.Fatal(err)
		}
	}
	type customInt int64
	type customFloat float32
	cases := []struct {
		name  string
		value any
		want  point.Value
	}{
		{"zero", 0, point.NewInt(0)},
		{"negative", int(-5), point.NewInt(-5)},
		{"int8", int8(-8), point.NewInt(-8)},
		{"int16", int16(-16), point.NewInt(-16)},
		{"int32", int32(-32), point.NewInt(-32)},
		{"int64", int64(math.MaxInt64), point.NewInt(math.MaxInt64)},
		{"minInt64", int64(math.MinInt64), point.NewInt(math.MinInt64)},
		{"uint", uint(7), point.NewInt(7)},
		{"uint8", uint8(8), point.NewInt(8)},
		{"uint16", uint16(16), point.NewInt(16)},
		{"uint32", uint32(32), point.NewInt(32)},
		{"uint64", uint64(math.MaxInt64), point.NewInt(math.MaxInt64)},
		{"float32", float32(0.5), point.NewFloat(0.5)},
		{"float64", 0.25, point.NewFloat(0.25)},
		{"json integer", json.Number("9223372036854775807"), point.NewInt(math.MaxInt64)},
		{"json decimal", json.Number("1.25"), point.NewFloat(1.25)},
		{"json exponent", json.Number("1e2"), point.NewFloat(100)},
		{"integer alias", customInt(42), point.NewInt(42)},
		{"float alias", customFloat(0.5), point.NewFloat(0.5)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := &Query{Table: "t", Since: &at, Until: new(at.Add(3 * time.Second)), Interval: time.Second, Fill: FillNumber, FillValue: tc.value, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg}}}
			r, err := s.Query(t.Context(), q)
			if err != nil {
				t.Fatal(err)
			}
			// Each accepted native value is owned by the prepared stream. Changing
			// even its public dynamic type must not affect later per-series queries.
			q.FillValue = map[string]any{"invalid": true}
			result, err := r.Collect()
			if err != nil || len(result.Series) != 2 {
				t.Fatal(result, err)
			}
			for _, series := range result.Series {
				if len(series.Values) != 3 {
					t.Fatal(series.Values)
				}
				for _, i := range []int{0, 2} {
					if got := series.Values[i][1]; got != tc.want {
						t.Fatalf("got=%+v want=%+v", got, tc.want)
					}
				}
				if got := series.Values[1][1]; got.Kind != point.KindFloat || got.F != 10 {
					t.Fatal(got)
				}
			}
			q.FillValue = tc.value
			if n, err := s.Count(t.Context(), q); err != nil || n != 6 {
				t.Fatal(n, err)
			}
		})
	}
}

func TestNativeFillValueRejectsInvalidTypes(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	var pointer *int
	for _, value := range []any{
		nil, pointer, new(int), point.NewInt(1), new(point.NewInt(1)),
		"1", true, []int{1}, map[string]any{"x": 1}, time.Now(), complex(1, 2),
		uint64(math.MaxInt64) + 1, math.NaN(), math.Inf(1), math.Inf(-1), float32(math.Inf(1)),
		json.Number("9223372036854775808"), json.Number("NaN"), json.Number("1e999"), json.Number("bad"),
	} {
		q := &Query{Table: "t", Since: &at, Until: new(at.Add(time.Minute)), Interval: time.Second, Fill: FillNumber, FillValue: value, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg}}}
		if _, err := s.Query(t.Context(), q); err == nil {
			t.Fatalf("Query accepted %T: %v", value, value)
		}
		if _, err := s.Count(t.Context(), q); err == nil {
			t.Fatalf("Count accepted %T: %v", value, value)
		}
	}
	for _, mode := range []FillMode{"", FillNone, FillNull, FillPrevious, FillLinear} {
		q := &Query{Table: "t", Since: &at, Until: new(at.Add(time.Minute)), Interval: time.Second, Fill: mode, FillValue: 0, Fields: []QueryField{{Name: "x", Aggregate: AggregateAvg}}}
		if _, err := s.Query(t.Context(), q); err == nil {
			t.Fatal("FillValue accepted without FillNumber", mode)
		}
		if _, err := s.Count(t.Context(), q); err == nil {
			t.Fatal("Count accepted FillValue without FillNumber", mode)
		}
	}
}

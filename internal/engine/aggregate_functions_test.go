package engine

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestExtendedAggregates(t *testing.T) {
	db := columnTestStore(t)
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	for i, value := range []int64{1, 2, 3, 4} {
		if err := db.Write(t.Context(), "measure", nil, base.Add(time.Duration(i)*time.Second), map[string]any{"n": value, "label": "ok"}); err != nil {
			t.Fatal(err)
		}
	}
	query := &Query{Table: "measure", Since: &base, Until: new(base.Add(4 * time.Second)), Interval: 5 * time.Second, Fields: []QueryField{
		{Name: "n", Aggregate: AggregateAvg},
		{Name: "n", Aggregate: Aggregate("MEAN")},
		{Name: "n", Aggregate: AggregateSpread},
		{Name: "n", Aggregate: AggregateStddev},
		{Name: "n", Aggregate: AggregateMedian},
	}}
	collect := func() *point.Point {
		t.Helper()
		rows, err := db.queryPoints(query)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 {
			t.Fatalf("rows=%v", rows)
		}
		return rows[0]
	}
	got := collect()
	for _, name := range []string{"n_avg", "n_mean"} {
		if value := got.Fields[name]; value.Kind != point.KindFloat || value.F != 2.5 {
			t.Fatalf("%s=%+v", name, value)
		}
	}
	if value := got.Fields["n_spread"]; value.Kind != point.KindInt || value.I != 3 {
		t.Fatalf("spread=%+v", value)
	}
	if value := got.Fields["n_stddev"]; value.Kind != point.KindFloat || math.Abs(value.F-math.Sqrt(5.0/3)) > 1e-12 {
		t.Fatalf("stddev=%+v", value)
	}
	if value := got.Fields["n_median"]; value.Kind != point.KindFloat || value.F != 2.5 {
		t.Fatalf("median=%+v", value)
	}
	if err := db.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	if after := collect(); after.Fields["n_spread"].I != 3 {
		t.Fatalf("packed spread=%+v", after.Fields)
	}

	query.Fields = []QueryField{{Name: "n", Aggregate: AggregateMedian, Alias: "median_a"}, {Name: "n", Aggregate: AggregateMedian, Alias: "median_b"}}
	query.MaxMedianSamples = 4
	if got := collect(); got.Fields["median_a"].F != 2.5 || got.Fields["median_b"].F != 2.5 {
		t.Fatalf("duplicate median outputs=%+v", got.Fields)
	}

	if err := db.Write(t.Context(), "single", nil, base, map[string]any{"n": 9}); err != nil {
		t.Fatal(err)
	}
	one := &Query{Table: "single", Since: &base, Until: new(base.Add(time.Second)), Interval: time.Second, Fill: FillNumber, FillValue: 0.5, Fields: []QueryField{{Name: "n", Aggregate: AggregateStddev}}}
	rows, err := db.Query(t.Context(), one)
	if err != nil {
		t.Fatal(err)
	}
	value, err := rows.Collect()
	if err != nil || value.Series[0].Values[0][1].F != 0.5 {
		t.Fatalf("single-sample stddev fill=%v err=%v", value, err)
	}
	if err := db.Write(t.Context(), "overflow", nil, base, map[string]any{"n": int64(math.MinInt64)}); err != nil {
		t.Fatal(err)
	}
	if err := db.Write(t.Context(), "overflow", nil, base.Add(time.Second), map[string]any{"n": int64(math.MaxInt64)}); err != nil {
		t.Fatal(err)
	}
	spread := &Query{Table: "overflow", Since: &base, Until: new(base.Add(2 * time.Second)), Interval: 2 * time.Second, Fields: []QueryField{{Name: "n", Aggregate: AggregateSpread}}}
	if _, err := db.queryPoints(spread); err == nil {
		t.Fatal("integer spread overflow was not reported")
	}

	query.MaxMedianSamples = 3
	query.Fields = []QueryField{{Name: "n", Aggregate: AggregateMedian}}
	rows, err = db.Query(t.Context(), query)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rows.Collect(); !errors.Is(err, ErrQueryLimitExceeded) {
		t.Fatalf("median limit error=%v", err)
	}
}

func TestRawAndAggregatedTransforms(t *testing.T) {
	db := columnTestStore(t)
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	for i, value := range []int64{10, 14, 11, 16} {
		if err := db.Write(t.Context(), "measure", nil, base.Add(time.Duration(i)*time.Second), map[string]any{"n": value, "label": "ok"}); err != nil {
			t.Fatal(err)
		}
	}
	raw := &Query{Table: "measure", Since: &base, Until: new(base.Add(4 * time.Second)), Fields: []QueryField{
		{Name: "n", Transform: &TransformOptions{Function: TransformDiff}, Alias: "diff"},
		{Name: "n", Transform: &TransformOptions{Function: TransformDerivative}, Alias: "rate"},
		{Name: "n", Transform: &TransformOptions{Function: transformNonNegativeDifference}, Alias: "positive"},
	}}
	result, err := db.Query(t.Context(), raw)
	if err != nil {
		t.Fatal(err)
	}
	collected, err := result.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if got := collected.Series[0].Values; len(got) != 3 {
		t.Fatalf("raw rows=%v", got)
	} else if got[0][1].I != 4 || got[0][2].F != 4 || got[1][1].I != -3 || got[1][2].F != -3 || got[1][3].Kind != point.KindNull || got[2][1].I != 5 || got[2][2].F != 5 || got[2][3].I != 5 {
		t.Fatalf("raw transforms=%v", got)
	}
	if n, err := db.Count(t.Context(), raw); err != nil || n != int64(len(collected.Series[0].Values)) {
		t.Fatalf("raw transform count=%d err=%v", n, err)
	}

	aggregated := &Query{Table: "measure", Since: &base, Until: new(base.Add(4 * time.Second)), Interval: 2 * time.Second, Fill: FillNull, Fields: []QueryField{
		{Name: "n", Aggregate: aggregateMean, Alias: "mean"},
		{Name: "n", Aggregate: aggregateMean, Transform: &TransformOptions{Function: transformDifference}, Alias: "change"},
		{Name: "n", Aggregate: aggregateMean, Transform: &TransformOptions{Function: TransformDerivative}, Alias: "rate"},
	}}
	result, err = db.Query(t.Context(), aggregated)
	if err != nil {
		t.Fatal(err)
	}
	collected, err = result.Collect()
	if err != nil {
		t.Fatal(err)
	}
	values := collected.Series[0].Values
	if len(values) != 2 || values[0][1].F != 12 || values[0][2].Kind != point.KindNull || values[0][3].Kind != point.KindNull || values[1][1].F != 13.5 || values[1][2].F != 1.5 || values[1][3].F != 1.5 {
		t.Fatalf("aggregate transforms=%v", values)
	}
	if n, err := db.Count(t.Context(), aggregated); err != nil || n != int64(len(values)) {
		t.Fatalf("aggregate transform count=%d err=%v", n, err)
	}
	countTransform := &Query{Table: "measure", Since: &base, Until: new(base.Add(4 * time.Second)), Interval: 2 * time.Second, Fields: []QueryField{{Name: "label", Aggregate: AggregateCount, Transform: &TransformOptions{Function: TransformDiff}}}}
	baseline := *countTransform
	baseline.Fields = []QueryField{{Name: "label", Aggregate: AggregateCount}}
	baselineRows, baselineErr := db.queryPoints(&baseline)
	if baselineErr != nil || len(baselineRows) != 2 || baselineRows[0].Fields["label_count"].I != 2 {
		t.Fatalf("count baseline=%+v err=%v", baselineRows, baselineErr)
	}
	result, err = db.Query(t.Context(), countTransform)
	if err != nil {
		t.Fatal(err)
	}
	countValues, err := result.Collect()
	if err != nil || len(countValues.Series[0].Values) != 1 || countValues.Series[0].Values[0][1].I != 0 {
		t.Fatalf("count transform=%v err=%v", countValues, err)
	}
	aggregated.Offset, aggregated.Limit = 1, 1
	result, err = db.Query(t.Context(), aggregated)
	if err != nil {
		t.Fatal(err)
	}
	page, err := result.Collect()
	if err != nil || len(page.Series[0].Values) != 1 || page.Series[0].Values[0][0].T != values[1][0].T {
		t.Fatalf("transform page=%v err=%v", page, err)
	}
}

func TestFlatTransformStateIsIsolatedBySeries(t *testing.T) {
	db := columnTestStore(t)
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	for _, sample := range []struct {
		device string
		second int
		value  int
	}{{"a", 0, 10}, {"a", 1, 12}, {"b", 0, 100}, {"b", 1, 105}} {
		if err := db.Write(t.Context(), "measure", map[string]string{"device": sample.device}, base.Add(time.Duration(sample.second)*time.Second), map[string]any{"n": sample.value}); err != nil {
			t.Fatal(err)
		}
	}
	result, err := db.queryFlat(&Query{Table: "measure", Since: &base, Until: new(base.Add(2 * time.Second)), Fields: []QueryField{{Name: "n", Transform: &TransformOptions{Function: TransformDiff}}}})
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]int64)
	for _, row := range result.Values {
		got[row[1].S] = row[2].I
	}
	want := map[string]int64{
		testIdentify(db, "measure", map[string]string{"device": "a"}).Key: 2,
		testIdentify(db, "measure", map[string]string{"device": "b"}).Key: 5,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("per-series differences=%v want=%v", got, want)
	}
}

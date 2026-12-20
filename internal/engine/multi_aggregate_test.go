package engine

import (
	"context"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestMultipleFieldAggregatesOneScan(t *testing.T) {
	db := streamTestStore(t, true)
	base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	samples := []map[string]point.Value{
		{"temperature": point.NewFloat(20), "pressure": point.NewInt(100), "meta": point.NewFloat(1)},
		{"temperature": point.NewFloat(30), "pressure": point.NewInt(200)},
		{"temperature": point.NewNull(), "meta": point.NewFloat(3)},
	}
	for i, fields := range samples {
		if err := writeTestPoint(db, &point.Point{Table: "machine", Timestamp: base.Add(time.Duration(i) * time.Second), Fields: fields}); err != nil {
			t.Fatal(err)
		}
	}
	q := Query{Table: "machine", Interval: 5 * time.Second, Fill: FillNull, Since: new(base), Until: new(base.Add(10 * time.Second)), Fields: []QueryField{
		{Name: "temperature", Aggregate: AggregateAvg},
		{Name: "temperature", Aggregate: AggregateMax, Alias: "temperature_peak"},
		{Name: "pressure", Aggregate: AggregateSum, Alias: "pressure_sum"},
		{Name: "pressure", Aggregate: AggregateCount, Alias: "pressure_count"},
		{Name: "meta", Aggregate: AggregateLast, Alias: "vibration"},
		{Name: "missing", Aggregate: AggregateAvg},
		{Name: "missing", Aggregate: AggregateCount, Alias: "missing_count"},
	}}
	var buckets []*aggregateBucket
	for bucket, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, &q)) {
		if err != nil {
			t.Fatal(err)
		}
		buckets = append(buckets, bucket)
	}
	if len(buckets) != 2 {
		t.Fatalf("buckets=%d", len(buckets))
	}
	want := map[string]point.Value{
		"temperature_avg": point.NewFloat(25), "temperature_peak": point.NewFloat(30),
		"pressure_sum": point.NewInt(300), "pressure_count": point.NewInt(2),
		"vibration": point.NewFloat(3), "missing_count": point.NewInt(0),
	}
	if !reflect.DeepEqual(buckets[0].Fields, want) {
		t.Fatalf("fields=%+v want=%+v", buckets[0].Fields, want)
	}
	if buckets[0].Counts["temperature_avg"] != 2 || buckets[0].Counts["vibration"] != 2 || buckets[0].Counts["missing_avg"] != 0 {
		t.Fatalf("per-field counts=%v", buckets[0].Counts)
	}
	if len(buckets[1].Fields) != 2 || buckets[1].Fields["pressure_count"].I != 0 {
		t.Fatalf("empty fields=%+v", buckets[1].Fields)
	}
	rows, err := db.queryPoints(&q)
	if err != nil || len(rows) != 2 || !reflect.DeepEqual(rows[0].Fields, buckets[0].Fields) {
		t.Fatalf("query adaptation rows=%v error=%v", rows, err)
	}
	q.Limit = 1
	n := 0
	for _, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, &q)) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	if n != 1 {
		t.Fatalf("limit yielded %d buckets", n)
	}
	q.Interval = time.Hour // Both entry points use the same query interval.
	q.Limit = 0
	rows, err = db.queryPoints(&q)
	if err != nil || len(rows) != 1 {
		t.Fatalf("updated interval: rows=%d err=%v", len(rows), err)
	}
}

func TestAggregateSelectionValidation(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC()
	for _, fields := range [][]QueryField{
		nil,
		{{Name: "n"}},
		{{Name: "n", Aggregate: "unsupported"}},
		{{Name: "", Aggregate: AggregateAvg}},
		{{Name: "n", Aggregate: AggregateAvg}, {Name: "n", Aggregate: AggregateAvg}},
		{{Name: "n", Aggregate: AggregateAvg, Alias: "same"}, {Name: "other", Aggregate: AggregateCount, Alias: "same"}},
	} {
		q := Query{Table: "a", Interval: time.Second, Fields: fields, Since: new(base), Until: new(base.Add(time.Hour))}
		if _, err := db.queryPoints(&q); err == nil {
			t.Fatalf("invalid fields succeeded: %+v", fields)
		}
	}
}

func TestSumOverflow(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC()
	for i := 0; i < 2; i++ {
		if err := writeTestPoint(db, &point.Point{Table: "a", Timestamp: base.Add(time.Duration(i) * time.Second), Fields: map[string]point.Value{"n": point.NewFloat(math.MaxFloat64)}}); err != nil {
			t.Fatal(err)
		}
	}
	q := Query{Table: "a", Interval: time.Minute, Fields: []QueryField{{Name: "n", Aggregate: AggregateSum}}, Since: new(base), Until: new(base.Add(time.Minute))}
	if _, err := db.queryPoints(&q); err == nil {
		t.Fatal("sum overflow was not reported")
	}
}

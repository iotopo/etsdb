package engine

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestDownsampleIterStreamingAndBoundaries(t *testing.T) {
	db := streamTestStore(t, true)
	base := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	for _, sample := range []struct {
		minute int
		value  int64
	}{{-1, 99}, {0, 2}, {1, 4}, {5, 10}, {9, 20}, {12, 99}} {
		putStreamSample(t, db, "a", base.Add(time.Duration(sample.minute)*time.Minute), sample.value)
	}
	q := &Query{Table: "a", Interval: 5 * time.Minute, Fields: testAggregates("n"), Fill: FillNull, Since: new(base), Until: new(base.Add(12 * time.Minute))}
	var buckets []*aggregateBucket
	for b, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, q)) {
		if err != nil {
			t.Fatal(err)
		}
		buckets = append(buckets, b)
	}
	if len(buckets) != 3 {
		t.Fatalf("buckets=%d", len(buckets))
	}
	want := []aggregateBucket{
		testBucket(base, base.Add(5*time.Minute), 2, 3, 2, 4, 2, 4),
		testBucket(base.Add(5*time.Minute), base.Add(10*time.Minute), 2, 15, 10, 20, 10, 20),
		testBucket(base.Add(10*time.Minute), base.Add(12*time.Minute), 0, 0, 0, 0, 0, 0),
	}
	for i, b := range buckets {
		if !reflect.DeepEqual(*b, want[i]) {
			t.Fatalf("bucket %d: got %+v want %+v", i, *b, want[i])
		}
	}
	q.Fill = FillNone
	count := 0
	for _, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, q)) {
		if err != nil {
			t.Fatal(err)
		}
		count++
	}
	if count != 2 {
		t.Fatalf("nonempty buckets=%d", count)
	}
	q.Table = "absent"
	q.Fill = FillNull
	count = 0
	for b, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, q)) {
		if err != nil || b.Fields["count"].I != 0 {
			t.Fatalf("empty bucket=%+v err=%v", b, err)
		}
		count++
	}
	if count != 3 {
		t.Fatalf("empty buckets=%d", count)
	}
}

func TestDownsampleIterEarlyExitAndCancellation(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < 1000; i++ {
		putStreamSample(t, db, "a", base.Add(time.Duration(i)*time.Second), int64(i))
	}
	q := &Query{Table: "a", Interval: time.Second, Fields: testAggregates("n"), Since: new(base), Until: new(base.Add(1000 * time.Second))}
	for b, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, q)) {
		if err != nil || b.Fields["count"].I != 1 || b.Fields["avg"].F != 0 {
			t.Fatalf("first bucket=%+v err=%v", b, err)
		}
		break
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	count, errs := 0, 0
	for _, err := range db.downsampleIter(ctx, testSeriesQuery(db, q)) {
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			errs++
		} else {
			count++
			cancel()
		}
	}
	if count != 1 || errs != 1 {
		t.Fatalf("count=%d errors=%d", count, errs)
	}
}

func TestDownsampleIterRejectsInvalidInput(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC()
	valid := Query{Table: "a", Interval: time.Minute, Fields: testAggregates("n"), Since: new(base), Until: new(base.Add(time.Hour))}
	for _, mutate := range []func(*Query){
		func(q *Query) { q.Interval = -1 },
		func(q *Query) { q.Since = nil; q.Until = nil },
		func(q *Query) { q.Since = new(base); q.Until = nil },
		func(q *Query) { q.Limit = -1 },
		func(q *Query) { q.Reverse = true },
		func(q *Query) { q.Fields = nil },
		func(q *Query) { q.Interval = 0 },
	} {
		q := valid
		mutate(&q)
		errs := 0
		for b, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, &q)) {
			if b != nil || err == nil {
				t.Fatalf("bucket=%+v error=%v", b, err)
			}
			errs++
		}
		if errs != 1 {
			t.Fatalf("error count=%d", errs)
		}
	}
	if err := db.Write(t.Context(), "a", nil, base, map[string]any{"n": math.Inf(1)}); err == nil {
		t.Fatal("non-finite input accepted")
	}

}

func testAggregates(name string) []QueryField {
	return []QueryField{
		{Name: name, Aggregate: AggregateAvg, Alias: "avg"},
		{Name: name, Aggregate: AggregateMin, Alias: "min"},
		{Name: name, Aggregate: AggregateMax, Alias: "max"},
		{Name: name, Aggregate: AggregateFirst, Alias: "first"},
		{Name: name, Aggregate: AggregateLast, Alias: "last"},
		{Name: name, Aggregate: AggregateCount, Alias: "count"},
	}
}
func testBucket(from, to time.Time, count int64, avg, min, max, first, last float64) aggregateBucket {
	fields := map[string]point.Value{"count": point.NewInt(count)}
	if count > 0 {
		for name, value := range map[string]float64{"avg": avg, "min": min, "max": max, "first": first, "last": last} {
			if name == "avg" {
				fields[name] = point.NewFloat(value)
			} else {
				fields[name] = point.NewInt(int64(value))
			}
		}
	}
	counts := map[string]int64{}
	for _, name := range []string{"avg", "min", "max", "first", "last", "count"} {
		counts[name] = count
	}
	return aggregateBucket{From: from, To: to, Fields: fields, Counts: counts}
}

func testSeriesQuery(db *Database, q *Query) *Query {
	copy := *q
	copy.SeriesID = testIdentify(db, q.Table, nil).Key
	return &copy
}

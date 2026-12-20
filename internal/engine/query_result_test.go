package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestQueryTableAggregates(t *testing.T) {
	db := streamTestStore(t, true)
	base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	putStreamSample(t, db, "a", base, 2)
	putStreamSample(t, db, "a", base.Add(time.Second), 4)
	q := &Query{Table: "a", Interval: 5 * time.Second, Fill: FillNull,
		Since: new(base), Until: new(base.Add(10 * time.Second)),
		Fields: []QueryField{
			{Name: "n", Aggregate: AggregateAvg},
			{Name: "n", Aggregate: AggregateMax},
			{Name: "n", Aggregate: AggregateCount, Alias: "samples"},
			{Name: "missing", Aggregate: AggregateMin},
		}}
	result, err := db.queryFlat(q)
	if err != nil {
		t.Fatal(err)
	}
	want := &flatResult{Table: "a", Columns: []string{"time", "series_id", "n_avg", "n_max", "samples", "missing_min"},
		Values: [][]point.Value{{point.NewTime(base), point.NewString(testIdentify(db, "a", nil).Key), point.NewFloat(3), point.NewInt(4), point.NewInt(2), point.NewNull()}, {point.NewTime(base.Add(5 * time.Second)), point.NewString(testIdentify(db, "a", nil).Key), point.NewNull(), point.NewNull(), point.NewInt(0), point.NewNull()}}}
	if !reflect.DeepEqual(result, want) {
		t.Fatalf("table=%+v want=%+v", result, want)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &envelope); err != nil || len(envelope) != 3 {
		t.Fatalf("JSON=%s error=%v", encoded, err)
	}

	// The low-level bucket API uses the same names and retains its metadata.
	for bucket, err := range db.downsampleIter(context.Background(), testSeriesQuery(db, q)) {
		if err != nil || bucket.Counts["n_avg"] != 2 || bucket.Fields["n_max"].I != 4 {
			t.Fatalf("bucket=%+v err=%v", bucket, err)
		}
		break
	}
	q.Table = "absent"
	q.Fill = FillNone
	result, err = db.queryFlat(q)
	if err != nil || result.Values == nil || len(result.Values) != 0 || !reflect.DeepEqual(result.Columns, want.Columns) {
		t.Fatalf("empty result=%+v err=%v", result, err)
	}
}

func TestQueryStreamBoundedAndCancellation(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < 1000; i++ {
		putStreamSample(t, db, "a", base.Add(time.Duration(i)*time.Second), int64(i))
	}
	q := &Query{Table: "a", Interval: time.Second, Fields: []QueryField{{Name: "n", Aggregate: AggregateAvg}, {Name: "n", Aggregate: AggregateMax}},
		Since: new(base), Until: new(base.Add(1000 * time.Second))}
	stream, err := db.queryFlatStream(context.Background(), q)
	if err != nil {
		t.Fatalf("schema must not scan: err=%v reads=%d visits=%d", err, 0, 0)
	}
	// Preparing a stream snapshots field names and bounds.
	q.Fields[0].Name = "changed"
	*q.Since = base.Add(time.Hour)
	var first []point.Value
	for row, err := range stream.Rows {
		if err != nil {
			t.Fatal(err)
		}
		first = row
		break
	}
	if !reflect.DeepEqual(first, []point.Value{point.NewTime(base), point.NewString(testIdentify(db, "a", nil).Key), point.NewFloat(0), point.NewInt(0)}) {
		t.Fatalf("first=%v reads=%d visits=%d", first, 0, 0)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err = db.queryFlatStream(ctx, &Query{Table: "a", Fields: []QueryField{{Name: "n"}}})
	if err != nil {
		t.Fatal(err)
	}
	count, failures := 0, 0
	for row, err := range stream.Rows {
		if err != nil {
			if !errors.Is(err, context.Canceled) || row != nil {
				t.Fatal(err)
			}
			failures++
		} else {
			count++
			cancel()
		}
	}
	if count != 1 || failures != 1 {
		t.Fatalf("rows=%d errors=%d", count, failures)
	}
}

func TestQueryTableRawProjection(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC()
	putStreamSample(t, db, "a", base, 9007199254740993)
	q := &Query{Table: "a", Fields: []QueryField{{Name: "n"}, {Name: "metadata", Alias: "line"}, {Name: "tags"}, {Name: "missing"}}}
	result, err := db.queryFlat(q)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(result.Columns, []string{"time", "series_id", "n", "line", "tags", "missing"}) ||
		!reflect.DeepEqual(result.Values, [][]point.Value{{point.NewTime(base), point.NewString(testIdentify(db, "a", nil).Key), point.NewInt(9007199254740993), point.NewString("A"), point.NewString("production,1"), point.NewNull()}}) {
		t.Fatalf("projection=%+v", result)
	}
	q.Fields = nil
	result, err = db.queryFlat(q)
	if err != nil || !reflect.DeepEqual(result.Columns, []string{"time", "series_id", "metadata", "n", "tags"}) {
		t.Fatal(result, err)
	}
	if result.Values[0][3].I != 9007199254740993 {
		t.Fatal(result.Values)
	}

}

func TestQueryTableRejectsInvalidColumns(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC()
	for _, fields := range [][]QueryField{
		{{Name: "n", Aggregate: AggregateAvg, Alias: "time"}},
		{{Name: "n", Aggregate: AggregateAvg}, {Name: "n", Aggregate: AggregateAvg}},
		{{Name: "n", Aggregate: AggregateAvg}, {Name: "m", Aggregate: AggregateMax, Alias: "n_avg"}},
	} {
		q := &Query{Table: "a", Interval: time.Minute, Since: new(base), Until: new(base.Add(time.Minute)), Fields: fields}
		if _, err := db.queryFlatStream(context.Background(), q); err == nil {
			t.Fatalf("invalid fields accepted: %+v", fields)
		}
	}
	for _, fields := range [][]QueryField{
		{{Name: "n", Alias: "time"}}, {{Name: "n"}, {Name: "n"}}, {{Name: ""}},
	} {
		if _, err := db.queryFlat(&Query{Table: "a", Fields: fields}); err == nil {
			t.Fatalf("invalid raw fields accepted: %+v", fields)
		}
	}
	if _, err := db.queryFlat(nil); err == nil {
		t.Fatal("nil query accepted")
	}
}

func TestNegativeQueryInterval(t *testing.T) {
	db := streamTestStore(t, false)
	q := &Query{Table: "a", Interval: -time.Nanosecond}
	if _, err := db.queryFlat(q); err == nil {
		t.Fatal("Query accepted a negative interval")
	}
	if _, err := db.queryPoints(q); err == nil {
		t.Fatal("QueryPoints accepted a negative interval")
	}
}

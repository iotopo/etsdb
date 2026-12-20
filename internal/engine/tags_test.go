package engine

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestTagSeriesIsolationPersistenceAndDeletion(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(map[bool]string{false: "memory", true: "badger"}[persistent], func(t *testing.T) {
			cfg := &testConfig{Storage: testStorageConfig{DataDir: t.TempDir()}, Precision: PrecisionMillisecond}
			open := func() *Database {
				t.Helper()
				var db *Database
				var err error
				if persistent {
					db, err = openConfiguredTestStore(cfg)
				} else {
					db, err = newDiskTestStore(t, cfg)
				}
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			defer func() { _ = db.Close(context.Background()) }()
			base := time.Now().UTC().Truncate(time.Millisecond)
			tagsA := map[string]string{"line": "A", "device": "pump"}
			tagsB := map[string]string{"device": "pump", "line": "B"}
			for _, tags := range []map[string]string{tagsA, tagsB} {
				for i := 0; i < 3; i++ {
					value := int64(i + 1)
					if tags["line"] == "B" {
						value += 100
					}
					if err := writeTestPoint(db, &point.Point{Table: "same", Tags: tags, Timestamp: base.Add(time.Duration(i) * time.Second), Fields: map[string]point.Value{"n": point.NewInt(value)}}); err != nil {
						t.Fatal(err)
					}
				}
			}
			// Canonical tag order yields the same identity; timestamp replacement stays in A.
			if err := writeTestPoint(db, &point.Point{Table: "same", Tags: map[string]string{"device": "pump", "line": "A"}, Timestamp: base, Fields: map[string]point.Value{"n": point.NewInt(42)}}); err != nil {
				t.Fatal(err)
			}
			if persistent {
				if err := db.Close(context.Background()); err != nil {
					t.Fatal(err)
				}
				db = open()
			}
			rows, err := db.queryPoints(&Query{Table: "same", Tags: map[string]string{"device": "pump"}})
			if err != nil || len(rows) != 6 {
				t.Fatalf("rows=%d err=%v", len(rows), err)
			}
			if rows[0].SeriesID == rows[1].SeriesID {
				t.Fatal("tags did not separate simultaneous samples")
			}
			simultaneous, err := db.queryPoints(&Query{Table: "same", Since: new(base), Until: new(base.Add(db.TimestampResolution()))})
			if err != nil || len(simultaneous) != 2 {
				t.Fatalf("simultaneous=%v err=%v", simultaneous, err)
			}
			for _, tc := range []struct {
				tags  map[string]string
				value int64
			}{{tagsA, 42}, {tagsB, 101}} {
				rows, err := db.queryPoints(&Query{Table: "same", Tags: tc.tags, Since: new(base), Until: new(base.Add(db.TimestampResolution()))})
				if err != nil || len(rows) != 1 || rows[0].Fields["n"].I != tc.value {
					t.Fatalf("exact query=%v err=%v", rows, err)
				}
			}
			if err = deleteTestSeries(db, "same", tagsA); err != nil {
				t.Fatal(err)
			}
			rows, err = db.queryPoints(&Query{Table: "same", Tags: map[string]string{"line": "A"}})
			if err != nil || len(rows) != 0 {
				t.Fatalf("deleted rows=%v err=%v", rows, err)
			}
			postings, err := dataForTest(t, db, base).indexStore.ScanPrefixPage(t.Context(), []byte(tagPrefix(db.state.resolveTable("same")+"/line", "A")), nil, queryPageSize)
			if err != nil {
				t.Fatal(err)
			}
			if len(postings) == 0 {
				t.Fatal("logical delete unexpectedly removed metadata before compaction")
			}
			b, err := db.Get(t.Context(), "same", tagsB)
			if err != nil || b.Fields["n"].I != 103 {
				t.Fatalf("B lost: %+v %v", b, err)
			}
		})
	}
}

func TestTagsUseSeriesIndexAndIndependentAggregation(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC().Truncate(time.Second)
	for _, item := range []struct {
		id, line, kind string
		value          int64
	}{{"one", "A", "pump", 10}, {"two", "A", "pump", 100}, {"three", "B", "pump", 1000}, {"four", "A", "motor", 10000}} {
		for i := 0; i < 3; i++ {
			if err := writeTestPoint(db, &point.Point{Table: "same", Tags: map[string]string{"line": item.line, "kind": item.kind, "device": item.id}, Timestamp: base.Add(time.Duration(i) * time.Second), Fields: map[string]point.Value{"n": point.NewInt(item.value + int64(i))}}); err != nil {
				t.Fatal(err)
			}
		}
	}

	postings, err := dataForTest(t, db, base).indexStore.ScanPrefixPage(t.Context(), []byte(tagPrefix(db.state.resolveTable("same")+"/line", "A")), nil, queryPageSize)
	if err != nil || len(postings) != 3 {
		t.Fatalf("tag index should contain one entry per series: count=%d err=%v", len(postings), err)
	}
	q := &Query{Table: "same", Tags: map[string]string{"line": "A", "kind": "pump"}}
	rows, err := db.queryPoints(q)
	if err != nil || len(rows) != 6 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
	for i := 1; i < len(rows); i++ {
		if rows[i].Timestamp.Before(rows[i-1].Timestamp) {
			t.Fatal("merge not ordered")
		}
	}

	q.Interval = 5 * time.Second
	q.Since = new(base)
	q.Until = new(base.Add(5 * time.Second))
	q.Fields = []QueryField{{Name: "n", Aggregate: AggregateAvg}, {Name: "n", Aggregate: AggregateCount}}
	result, err := db.queryFlat(q)
	if err != nil || len(result.Values) != 2 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	values := map[string]float64{}
	for _, row := range result.Values {
		values[row[1].S] = row[2].F
		if row[3].I != 3 {
			t.Fatal("incorrect count")
		}
	}
	if !reflect.DeepEqual(values, map[string]float64{testIdentify(db, "same", map[string]string{"line": "A", "kind": "pump", "device": "one"}).Key: 11, testIdentify(db, "same", map[string]string{"line": "A", "kind": "pump", "device": "two"}).Key: 101}) {
		t.Fatalf("cross-series aggregation: %v", values)
	}
	q.Tags = map[string]string{"missing": ""}
	result, err = db.queryFlat(q)
	if err != nil || len(result.Values) != 0 {
		t.Fatal("missing tag matched empty string")
	}
}

func TestTagEncodingMutationAndConcurrentWrites(t *testing.T) {
	db := streamTestStore(t, true)
	base := time.Now().UTC().Truncate(time.Second)
	tags := map[string]string{"a/b": "值\x00/", "empty": ""}
	e := &point.Point{Table: "id/\x00", Tags: tags, Timestamp: base}
	if err := writeTestPoint(db, e); err != nil {
		t.Fatal(err)
	}
	tags["a/b"] = "changed"
	rows, err := db.queryPoints(&Query{Table: e.Table, Tags: map[string]string{"a/b": "值\x00/", "empty": ""}})
	if err != nil || len(rows) != 1 {
		t.Fatalf("tag encoding: %v %v", rows, err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- writeTestPoint(db, &point.Point{Table: "same", Tags: map[string]string{"line": "A"}, Timestamp: base.Add(time.Duration(i) * time.Second)})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	rows, err = db.queryPoints(&Query{Table: "same", Tags: map[string]string{"line": "A"}})
	if err != nil || len(rows) != 20 {
		t.Fatalf("concurrent rows=%d err=%v", len(rows), err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, err := range db.pointIter(ctx, &Query{Table: "same"}) {
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

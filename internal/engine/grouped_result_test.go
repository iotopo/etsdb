package engine

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestGroupedStreamMetadataCollectAndJSON(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		for i := 0; i < 3; i++ {
			if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Duration(i)*time.Hour), map[string]any{"n": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	q := &Query{Table: "t", Fields: []QueryField{{Name: "n"}}}
	stream, err := s.Query(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	q.Fields[0].Name = "changed"
	result, err := stream.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Series) != 2 {
		t.Fatal(result)
	}
	for _, g := range result.Series {
		if g.Table != "t" || g.Tags["device"] == "" || len(g.Values) != 3 || !reflect.DeepEqual(g.Columns, []string{"time", "n"}) {
			t.Fatal(g)
		}
		for i, row := range g.Values {
			if row[1].I != int64(i) {
				t.Fatal(row)
			}
		}
	}
	b, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err = json.Unmarshal(b, &doc); err != nil || doc["series"] == nil {
		t.Fatal(string(b), err)
	}
	if _, err = stream.Collect(); err == nil {
		t.Fatal("reused stream")
	}
}
func TestGroupedStreamLimitBreakCancel(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	at := time.Now()
	for _, device := range []string{"a", "b"} {
		for i := 0; i < 4; i++ {
			if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	stream, err := s.Query(t.Context(), &Query{Table: "t", Limit: 5, Reverse: true, Fields: []QueryField{{Name: "n"}}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := stream.Collect()
	if err != nil || len(result.Series) != 2 || len(result.Series[0].Values) != 4 || len(result.Series[1].Values) != 1 {
		t.Fatal(result, err)
	}
	if result.Series[0].Values[0][1].I != 3 {
		t.Fatal("reverse order")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err = s.Query(ctx, &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	var retained *Series
	groups, rows := 0, 0
	for g, err := range stream.Series {
		if err != nil {
			t.Fatal(err)
		}
		groups++
		retained = g
		for _, err := range g.Rows {
			if err != nil {
				t.Fatal(err)
			}
			rows++
			break
		}
		break
	}
	if groups != 1 || rows != 1 {
		t.Fatal(groups, rows)
	}
	for _, err := range retained.Rows {
		if err == nil {
			t.Fatal("expired group readable")
		}
	}
	stream, err = s.Query(ctx, &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err = stream.Collect(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func TestGroupedAggregates(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		if err := s.Write(t.Context(), "t", map[string]string{"device": "a"}, at.Add(time.Duration(i)*time.Hour), map[string]any{"n": i + 1}); err != nil {
			t.Fatal(err)
		}
	}
	stream, err := s.Query(t.Context(), &Query{Table: "t", Interval: 3 * time.Hour, Since: new(at), Until: new(at.Add(3 * time.Hour)), Fields: []QueryField{{Name: "n", Aggregate: AggregateAvg}}})
	if err != nil {
		t.Fatal(err)
	}
	result, err := stream.Collect()
	if err != nil || len(result.Series) != 1 || result.Series[0].Tags["device"] != "a" || result.Series[0].Values[0][1].F != 2 {
		t.Fatal(result, err)
	}
}

func TestGroupedWholeRangeAggregateWithoutInterval(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, sample := range []struct {
		device string
		offset time.Duration
		value  int
	}{
		{"a", 0, 1}, {"a", time.Second, 3},
		{"b", 2 * time.Second, 10}, {"b", 3 * time.Second, 14},
	} {
		if err := s.Write(t.Context(), "t", map[string]string{"device": sample.device}, at.Add(sample.offset), map[string]any{"n": sample.value}); err != nil {
			t.Fatal(err)
		}
	}
	query := &Query{Table: "t", Fields: []QueryField{
		{Name: "n", Aggregate: AggregateAvg},
		{Name: "n", Aggregate: AggregateSum},
		{Name: "n", Aggregate: AggregateCount},
	}}
	stream, err := s.Query(t.Context(), query)
	if err != nil {
		t.Fatal(err)
	}
	result, err := stream.Collect()
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Series) != 2 {
		t.Fatalf("series count=%d, want 2", len(result.Series))
	}
	wantByDevice := map[string]struct {
		at  time.Time
		avg float64
		sum int64
	}{"a": {at, 2, 4}, "b": {at, 12, 24}}
	for _, series := range result.Series {
		device := series.Tags["device"]
		want, ok := wantByDevice[device]
		if !ok || len(series.Values) != 1 {
			t.Fatalf("series metadata or row count mismatch: %+v", series)
		}
		row := series.Values[0]
		if !row[0].T.Equal(want.at) || row[1].F != want.avg || row[2].I != want.sum || row[3].I != 2 {
			t.Fatalf("series %q aggregate row=%v", device, row)
		}
	}
	points, err := s.queryPoints(query)
	if err != nil || len(points) != 2 {
		t.Fatalf("whole-range point query returned %d points: %v", len(points), err)
	}
	for _, row := range points {
		if !row.Timestamp.Equal(at) {
			t.Fatalf("whole-range point timestamp=%s, want %s", row.Timestamp, at)
		}
	}
	if count, err := s.Count(t.Context(), query); err != nil || count != 2 {
		t.Fatalf("aggregate count=%d err=%v, want 2", count, err)
	}
}

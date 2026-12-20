package main

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestQueryDownsample(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{}, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	from := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	for _, sample := range []struct {
		minute  int
		value   float64
		quality string
		device  string
		metric  string
	}{
		{0, 2, "good", "pump-001", "temperature"},
		{1, 4, "good", "pump-001", "temperature"},
		{5, 10, "good", "pump-001", "temperature"}, // Exact boundary belongs to the next bucket.
		{6, 999, "bad", "pump-001", "temperature"},
		{9, 20, "good", "pump-001", "temperature"},
		{12, 999, "good", "pump-001", "temperature"}, // Exclusive query end.
		{-1, 999, "good", "pump-001", "temperature"},
		{3, 999, "good", "pump-002", "temperature"},
		{3, 999, "good", "pump-001", "vibration"},
	} {
		if err := db.WriteBatch(t.Context(), []etsdb.Record{{
			Table:     "readings",
			Tags:      map[string]string{"quality": sample.quality, "device_id": sample.device, "metric": sample.metric},
			Timestamp: from.Add(time.Duration(sample.minute) * time.Minute),
			Fields: map[string]any{
				"device_id": sample.device,
				"metric":    sample.metric,
				"quality":   sample.quality,
				"value":     sample.value,
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	to := from.Add(12 * time.Minute)
	stream, err := queryDownsample(context.Background(), db.Database, "pump-001", "temperature", from, to, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var rows [][]any
	for group, err := range stream.Series {
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(group.Columns, []string{"time", "avg", "min", "max", "first", "last", "count"}) {
			t.Fatal(group.Columns)
		}
		for row, err := range group.Rows {
			if err != nil {
				t.Fatal(err)
			}
			native := make([]any, len(row))
			for i, v := range row {
				native[i] = v.ToValue()
			}
			rows = append(rows, native)
		}
	}
	want := [][]any{
		{from, float64(3), float64(2), float64(4), float64(2), float64(4), int64(2)},
		{from.Add(5 * time.Minute), float64(15), float64(10), float64(20), float64(10), float64(20), int64(2)},
		{from.Add(10 * time.Minute), nil, nil, nil, nil, nil, int64(0)},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows=%v want=%v", rows, want)
	}

	wholeRange, err := queryDownsample(context.Background(), db.Database, "pump-001", "temperature", from, to, 0)
	if err != nil {
		t.Fatal(err)
	}
	wholeRangeResult, err := wholeRange.Collect()
	if err != nil || len(wholeRangeResult.Series) != 1 || len(wholeRangeResult.Series[0].Values) != 1 {
		t.Fatalf("whole-range aggregate=%+v err=%v", wholeRangeResult, err)
	}
	wholeRangeRow := wholeRangeResult.Series[0].Values[0]
	if wholeRangeRow[1].F != 9 || wholeRangeRow[6].I != 4 {
		t.Fatalf("whole-range aggregate row=%v", wholeRangeRow)
	}

	for _, tc := range []struct {
		from, to time.Time
		step     time.Duration
	}{
		{from, to, -time.Minute},
		{to, from, time.Minute},
		{from, from, time.Minute},
	} {
		_, gotErr := queryDownsample(context.Background(), db.Database, "pump-001", "temperature", tc.from, tc.to, tc.step)
		if gotErr == nil {
			t.Errorf("expected invalid range/interval error for %+v", tc)
		}

	}
}

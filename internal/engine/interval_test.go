package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestParseInterval(t *testing.T) {
	for input, want := range map[string]time.Duration{
		"1s": time.Second, "2h": 2 * time.Hour, "1w": 7 * 24 * time.Hour,
		"2d": 48 * time.Hour, "1h30m": 90 * time.Minute,
		"1w2d3h4m5s6ms7us8ns": 9*24*time.Hour + 3*time.Hour + 4*time.Minute + 5*time.Second + 6*time.Millisecond + 7*time.Microsecond + 8*time.Nanosecond,
		"10ms":                10 * time.Millisecond, "1u": time.Microsecond, "2µs": 2 * time.Microsecond,
		"0h1s": time.Second, "9223372036854775807ns": time.Duration(1<<63 - 1),
	} {
		got, err := ParseInterval(input)
		if err != nil || got != want {
			t.Errorf("ParseInterval(%q)=%v, %v; want %v", input, got, err, want)
		}
	}
	for _, input := range []string{"", "0s", "-1s", "+1s", "1", "s", "1mo", "1y", "1.5s", " 1s", "1s ", "1H", "9223372036854775808ns", "9223372036854775807ns1ns", "99999999999999999999999w"} {
		if _, err := ParseInterval(input); err == nil {
			t.Errorf("expected invalid interval %q", input)
		}
	}
}

func TestQueryIntervalResults(t *testing.T) {
	db := streamTestStore(t, true)
	base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	for _, sample := range []struct {
		second int
		value  float64
	}{{0, 2}, {1, 4}, {5, 10}, {9, 20}, {12, 999}} {
		if err := writeTestPoint(db, &point.Point{Table: "a", Timestamp: base.Add(time.Duration(sample.second) * time.Second), Fields: map[string]point.Value{"value": point.NewFloat(sample.value)}}); err != nil {
			t.Fatal(err)
		}
	}
	q := &Query{Table: "a", Interval: 5 * time.Second, Fields: testAggregates("value"), Fill: FillNull, Since: new(base), Until: new(base.Add(12 * time.Second))}
	rows, err := db.queryPoints(q)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("count=%d", len(rows))
	}
	for i, row := range rows {
		if row.Table != "a" || !row.Timestamp.Equal(base.Add(time.Duration(i)*5*time.Second)) {
			t.Fatalf("identity=%+v", row)
		}
	}
	if rows[0].Fields["avg"].F != 3 || rows[0].Fields["min"].F != 2 || rows[0].Fields["max"].F != 4 || rows[0].Fields["first"].F != 2 || rows[0].Fields["last"].F != 4 || rows[0].Fields["count"].I != 2 {
		t.Fatalf("first fields=%+v", rows[0].Fields)
	}
	if rows[1].Fields["avg"].F != 15 || rows[1].Fields["count"].I != 2 {
		t.Fatalf("second fields=%+v", rows[1].Fields)
	}
	if rows[2].Fields["count"].I != 0 {
		t.Fatal("empty count")
	}
	if _, ok := rows[2].Fields["avg"]; ok {
		t.Fatal("empty bucket must not fabricate a zero average")
	}

	q.Fill = FillNone
	q.Interval = 7 * 24 * time.Hour
	rows, err = db.queryPoints(q)
	if err != nil || len(rows) != 1 || rows[0].Fields["count"].I != 4 {
		t.Fatalf("week interval rows=%v error=%v", rows, err)
	}
	q.Interval = 0
	q.Fields = nil
	rows, err = db.queryPoints(q)
	if err != nil || len(rows) != 4 {
		t.Fatalf("raw half-open query: rows=%v error=%v", rows, err)
	}
}

func TestQueryIntervalLimitAndCancellation(t *testing.T) {
	db := streamTestStore(t, false)
	base := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < 1000; i++ {
		putStreamSample(t, db, "a", base.Add(time.Duration(i)*time.Second), int64(i))
	}
	q := &Query{Table: "a", Interval: time.Second, Fields: testAggregates("n"), Limit: 1, Since: new(base), Until: new(base.Add(1000 * time.Second))}
	rows, err := db.queryPoints(q)
	if err != nil || len(rows) != 1 || rows[0].Fields["avg"].F != 0 {
		t.Fatalf("rows=%v error=%v", rows, err)
	}
	q.Limit = 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	count, errs := 0, 0
	for row, err := range db.pointIter(ctx, q) {
		if err != nil {
			if !errors.Is(err, context.Canceled) || row != nil {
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
	for _, mutate := range []func(*Query){
		func(q *Query) { q.Interval = -time.Second },
		func(q *Query) { q.Limit = -1 },
		func(q *Query) { q.Since = nil; q.Until = nil },
		func(q *Query) { q.Reverse = true },
	} {
		invalid := *q
		mutate(&invalid)
		if _, err := db.queryPoints(&invalid); err == nil {
			t.Fatalf("invalid query succeeded: %+v", invalid)
		}
	}
}

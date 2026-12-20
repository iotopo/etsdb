package engine

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

type pagedRow struct {
	series string
	values []point.Value
}

func collectPagedRows(t *testing.T, s *Database, q Query) []pagedRow {
	t.Helper()
	r, err := s.Query(t.Context(), &q)
	if err != nil {
		t.Fatal(err)
	}
	var rows []pagedRow
	for group, err := range r.Series {
		if err != nil {
			t.Fatal(err)
		}
		for row, err := range group.Rows {
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, pagedRow{group.SeriesID, row})
		}
	}
	return rows
}

func pageSlice[T any](all []T, offset, limit int64) []T {
	if offset >= int64(len(all)) {
		return nil
	}
	all = all[int(offset):]
	if limit > 0 && limit < int64(len(all)) {
		all = all[:int(limit)]
	}
	return all
}

func TestQueryOffsetAcrossSeriesAndPartitions(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		for i, offset := range []time.Duration{0, time.Minute, 2 * time.Hour, 2*time.Hour + time.Minute} {
			if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(offset), map[string]any{"n": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, packed := range []bool{false, true} {
		if packed {
			if err := s.Compact(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		for _, reverse := range []bool{false, true} {
			base := Query{Table: "t", Reverse: reverse, Fields: []QueryField{{Name: "n"}}}
			all := collectPagedRows(t, s, base)
			for _, offset := range []int64{0, 3, 4, 5, 8, 9, math.MaxInt32 + 7, math.MaxInt64} {
				for _, limit := range []int64{0, 2, math.MaxInt64} {
					t.Run(fmt.Sprintf("packed=%v/reverse=%v/offset=%d/limit=%d", packed, reverse, offset, limit), func(t *testing.T) {
						q := base
						q.Offset, q.Limit = offset, limit
						got, want := collectPagedRows(t, s, q), pageSlice(all, offset, limit)
						if !reflect.DeepEqual(got, want) {
							t.Fatalf("got=%v\nwant=%v", got, want)
						}
						if offset >= int64(len(all)) {
							r, err := s.Query(t.Context(), &q)
							if err != nil {
								t.Fatal(err)
							}
							v, err := r.Collect()
							if err != nil || len(v.Series) != 0 {
								t.Fatalf("fully skipped groups: %+v err=%v", v, err)
							}
						}
					})
				}
			}
		}
	}
	// Deletions and replacements are resolved before pagination counts rows.
	if err := s.Delete(t.Context(), DeleteOptions{Table: "t", Tags: map[string]string{"device": "a"}, Since: &at, Until: new(at.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(t.Context(), "t", map[string]string{"device": "b"}, at, map[string]any{"n": 99}); err != nil {
		t.Fatal(err)
	}
	q := Query{Table: "t"}
	all := collectPagedRows(t, s, q)
	q.Offset, q.Limit = 3, 2
	if got, want := collectPagedRows(t, s, q), pageSlice(all, 3, 2); !reflect.DeepEqual(got, want) {
		t.Fatal(got, want)
	}
}

func TestAggregateOffsetCountsOutputWindows(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		for i, offset := range []time.Duration{0, time.Minute, 2 * time.Hour} {
			if err := s.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(offset), map[string]any{"n": i + 1}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, packed := range []bool{false, true} {
		if packed {
			if err := s.Compact(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		for _, emitEmpty := range []bool{false, true} {
			base := Query{Table: "t", Since: &at, Until: new(at.Add(4 * time.Hour)), Interval: time.Hour, Fill: map[bool]FillMode{false: FillNone, true: FillNull}[emitEmpty], Fields: []QueryField{{Name: "n", Aggregate: AggregateAvg}, {Name: "n", Aggregate: AggregateCount}}}
			all := collectPagedRows(t, s, base)
			for _, offset := range []int64{1, 2, 3, 4, 8, math.MaxInt64} {
				for _, limit := range []int64{0, 2, math.MaxInt64} {
					q := base
					q.Offset, q.Limit = offset, limit
					if got, want := collectPagedRows(t, s, q), pageSlice(all, offset, limit); !reflect.DeepEqual(got, want) {
						t.Fatalf("packed=%v empty=%v offset=%d limit=%d\ngot=%v\nwant=%v", packed, emitEmpty, offset, limit, got, want)
					}
				}
			}
		}
	}
}

func TestQueryOffsetValidationSnapshotAndCleanup(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 5; i++ {
		if err := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	for _, interval := range []time.Duration{0, time.Second} {
		for _, invalid := range []Query{{Limit: -1}, {Offset: -1}} {
			invalid.Table, invalid.Interval, invalid.Since, invalid.Until = "t", interval, &at, new(at.Add(time.Minute))
			if interval > 0 {
				invalid.Fields = []QueryField{{Name: "n", Aggregate: AggregateCount}}
			}
			if _, err := s.Query(t.Context(), &invalid); err == nil {
				t.Fatal("negative pagination accepted", invalid)
			}
		}
	}
	checkReleased := func() {
		t.Helper()
		s.columns.mu.Lock()
		pins := s.columns.pins
		s.columns.mu.Unlock()
		if pins != 0 {
			t.Fatal("cursor leaked", pins)
		}
	}
	for _, consume := range []bool{false, true} {
		r, err := s.Query(t.Context(), &Query{Table: "t", Offset: 2, Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		for g, err := range r.Series {
			if err != nil {
				t.Fatal(err)
			}
			if consume {
				for _, err := range g.Rows {
					if err != nil {
						t.Fatal(err)
					}
					break
				}
			}
			break
		}
		checkReleased()
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q := &Query{Table: "t", Offset: 2, Limit: 1}
	r, err := s.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	q.Offset, q.Limit = 0, 0
	for g, err := range r.Series {
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		for _, err := range g.Rows {
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
	}
	checkReleased()
	q = &Query{Table: "t", Offset: 2, Limit: 1}
	r, err = s.Query(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	q.Offset, q.Limit = 0, 0
	v, err := r.Collect()
	if err != nil || len(v.Series) != 1 || len(v.Series[0].Values) != 1 || v.Series[0].Values[0][1].I != 2 {
		t.Fatalf("snapshot=%+v err=%v", v, err)
	}
	checkReleased()
}

func TestOffsetSkipPropagatesErrorsAndCancellation(t *testing.T) {
	for _, cancellation := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		stopped := false
		want := errors.New("read failure")
		rows := iter.Seq2[[]point.Value, error](func(yield func([]point.Value, error) bool) {
			defer func() { stopped = true }()
			if !yield([]point.Value{point.NewInt(1)}, nil) {
				return
			}
			if cancellation {
				cancel()
				yield([]point.Value{point.NewInt(2)}, nil)
			} else {
				yield(nil, want)
			}
		})
		remaining := int64(math.MaxInt64)
		_, stop, available, err := skipQueryRows(ctx, rows, &remaining)
		stop()
		cancel()
		if cancellation {
			want = context.Canceled
		}
		if !errors.Is(err, want) || available || !stopped {
			t.Fatal(err, available, stopped)
		}
	}
}

func TestInternalPointOffset(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 4; i++ {
		if err := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Hour), map[string]any{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	for _, interval := range []time.Duration{0, time.Hour} {
		q := &Query{Table: "t", Offset: 2, Limit: math.MaxInt64, Interval: interval, Since: &at, Until: new(at.Add(4 * time.Hour))}
		if interval > 0 {
			q.Fields = []QueryField{{Name: "n", Aggregate: AggregateFirst}}
		}
		rows, err := s.queryPoints(q)
		if err != nil || len(rows) != 2 || !rows[0].Timestamp.Equal(at.Add(2*time.Hour)) {
			t.Fatal(rows, err)
		}
	}
}

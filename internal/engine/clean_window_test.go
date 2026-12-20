package engine

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCleanWindowBoundariesAndCancellation(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := make([]Record, 60)
	for i := range batch {
		batch[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": i}}
	}
	if e := s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	since, until := at.Add(13*time.Second), at.Add(46*time.Second)
	for _, reverse := range []bool{false, true} {
		result, e := s.Query(t.Context(), &Query{Table: "t", Since: &since, Until: &until, Reverse: reverse, Limit: 3, Fields: []QueryField{{Name: "n"}}})
		if e != nil {
			t.Fatal(e)
		}
		got, e := result.Collect()
		if e != nil {
			t.Fatal(e)
		}
		if len(got.Series) != 1 || len(got.Series[0].Values) != 3 {
			t.Fatal(got)
		}
		for i, row := range got.Series[0].Values {
			want := 13 + i
			if reverse {
				want = 45 - i
			}
			if row[1].I != int64(want) {
				t.Fatalf("reverse=%v row=%d got=%v", reverse, i, row)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result, e := s.Query(ctx, &Query{Table: "t", Fields: []QueryField{{Name: "n"}}})
	if e != nil {
		t.Fatal(e)
	}
	count := 0
	cancelled := false
	for group, e := range result.Series {
		if e != nil {
			t.Fatal(e)
		}
		for _, e := range group.Rows {
			if e != nil {
				if !errors.Is(e, context.Canceled) {
					t.Fatal(e)
				}
				cancelled = true
				break
			}
			count++
			cancel()
		}
	}
	if count != 1 || !cancelled {
		t.Fatalf("rows=%d cancelled=%v", count, cancelled)
	}
	// Breaking a fast-path reader must release its generation pin.
	result, e = s.Query(t.Context(), &Query{Table: "t"})
	if e != nil {
		t.Fatal(e)
	}
	for group, e := range result.Series {
		if e != nil {
			t.Fatal(e)
		}
		for _, e := range group.Rows {
			if e != nil {
				t.Fatal(e)
			}
			break
		}
		break
	}
	id, e := s.testWindowID(s.clock.encode(at))
	if e != nil {
		t.Fatal(e)
	}
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	data.columns.mu.Lock()
	pins := data.columns.pins
	data.columns.mu.Unlock()
	if pins != 0 {
		t.Fatalf("leaked %d generation pins", pins)
	}
}

package engine

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDeleteMarksAndRewrite(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 4; i++ {
		for _, d := range []string{"a", "b"} {
			if e := s.Write(t.Context(), "t", map[string]string{"device": d}, base.Add(time.Duration(i)*time.Hour), map[string]any{"n": i}); e != nil {
				t.Fatal(e)
			}
		}
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	opts := DeleteOptions{Table: "t", Tags: map[string]string{"device": "a"}, Since: new(base.Add(time.Hour)), Until: new(base.Add(3 * time.Hour))}
	for i := 0; i < 2; i++ {
		if e := s.Delete(t.Context(), opts); e != nil {
			t.Fatal(e)
		}
	}
	rows, e := s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 6 {
		t.Fatal(len(rows), e)
	}
	if e = s.Write(t.Context(), "t", map[string]string{"device": "a"}, base.Add(time.Hour), map[string]any{"n": 99}); e != nil {
		t.Fatal(e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	rows, e = s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 7 {
		t.Fatal(len(rows), e)
	}
	if e = s.Delete(t.Context(), DeleteOptions{Table: "t", Until: new(base.Add(time.Hour))}); e != nil {
		t.Fatal(e)
	}
	rows, e = s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 5 {
		t.Fatal(len(rows), e)
	}
	if e = s.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(base.Add(3 * time.Hour))}); e != nil {
		t.Fatal(e)
	}
	rows, e = s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 3 {
		t.Fatal(len(rows), e)
	}
	if e = s.Delete(t.Context(), DeleteOptions{Table: "t"}); e != nil {
		t.Fatal(e)
	}
	rows, e = s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 0 {
		t.Fatal(rows, e)
	}
	if e = s.Write(t.Context(), "t", nil, base, nil); e != nil {
		t.Fatal(e)
	}
	rows, e = s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 1 {
		t.Fatal(rows, e)
	}
}
func TestDeleteValidation(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	at := time.Now()
	for _, o := range []DeleteOptions{{}, {Table: "t", Since: &at, Until: &at}} {
		if e := s.Delete(t.Context(), o); e == nil {
			t.Fatal("invalid accepted")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := s.Delete(ctx, DeleteOptions{Table: "t"}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}

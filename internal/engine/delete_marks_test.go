package engine

import (
	"math"
	"math/rand"
	"testing"
)

func TestDeleteIndexMatchesVersionedPredicates(t *testing.T) {
	rng := rand.New(rand.NewSource(41))
	for trial := 0; trial < 100; trial++ {
		marks := make([]deleteMark, rng.Intn(50))
		for i := range marks {
			from := int64(rng.Intn(61) - 30)
			marks[i] = deleteMark{From: from, To: from + int64(rng.Intn(21)), Revision: uint64(1 + rng.Intn(10))}
		}
		index := indexDeleteMarks(marks)
		wantHidden := func(ts int64, rev uint64) bool {
			for _, m := range marks {
				if ts >= m.From && ts <= m.To && rev < m.Revision {
					return true
				}
			}
			return false
		}
		for rev := uint64(0); rev <= 11; rev++ {
			for ts := int64(-40); ts <= 60; ts++ {
				if got, want := index.hidden(ts, rev), wantHidden(ts, rev); got != want {
					t.Fatalf("trial=%d ts=%d rev=%d hidden=%v want=%v marks=%v", trial, ts, rev, got, want, marks)
				}
				want := true
				for at := ts; at <= ts+7; at++ {
					want = want && wantHidden(at, rev)
				}
				if got := index.covers(ts, ts+7, rev); got != want {
					t.Fatalf("trial=%d [%d,%d] rev=%d covered=%v want=%v", trial, ts, ts+7, rev, got, want)
				}
			}
		}
	}
}

func TestDeleteIndexTickExtremes(t *testing.T) {
	index := indexDeleteMarks([]deleteMark{
		{From: math.MinInt64, To: math.MaxInt64, Revision: 2},
		{From: math.MaxInt64, To: math.MaxInt64, Revision: 4},
		{From: math.MinInt64, To: math.MinInt64, Revision: 3},
	})
	if !index.covers(math.MinInt64, math.MaxInt64, 1) || index.covers(math.MinInt64, math.MaxInt64, 2) {
		t.Fatal("incorrect unbounded coverage", index)
	}
	if !index.hidden(math.MinInt64, 2) || index.hidden(math.MinInt64+1, 2) || !index.hidden(math.MaxInt64, 3) || index.hidden(math.MaxInt64, 4) {
		t.Fatal("incorrect endpoint watermarks", index)
	}
}

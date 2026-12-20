package engine

import (
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

// Compare direct column projection against the independent point/map path for
// both physical layouts and mutations, retaining rows across subsequent reads.
func TestProjectedSeriesMatchesPointPath(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := make([]Record, 0, 24)
	for _, device := range []string{"a", "b"} {
		for i := 0; i < 12; i++ {
			fields := map[string]any{"n": i, "state": i%2 == 0, "label": "normal", "observed": at.Add(time.Duration(i) * time.Second)}
			if i%3 == 0 {
				delete(fields, "n")
			}
			batch = append(batch, Record{Table: "t", Tags: map[string]string{"device": device}, Timestamp: at.Add(time.Duration(i) * 30 * time.Minute), Fields: fields})
		}
	}
	for _, record := range batch {
		if e := s.Write(t.Context(), record.Table, record.Tags, record.Timestamp, record.Fields); e != nil {
			t.Fatal(e)
		}
	}
	since, until := at.Add(30*time.Minute), at.Add(5*time.Hour)
	check := func(stage string) {
		t.Helper()
		for _, reverse := range []bool{false, true} {
			for _, fields := range [][]QueryField{nil, {{Name: "label"}, {Name: "n", Alias: "first"}, {Name: "unknown"}, {Name: "n", Alias: "again"}, {Name: "observed"}}} {
				q := &Query{Table: "t", Since: &since, Until: &until, Reverse: reverse, Fields: fields}
				r, e := s.Query(t.Context(), q)
				if e != nil {
					t.Fatal(e)
				}
				got, e := r.Collect()
				if e != nil {
					t.Fatal(e)
				}
				if len(got.Series) != 2 {
					t.Fatal(stage, got)
				}
				for _, group := range got.Series {
					per := *q
					per.SeriesID = group.SeriesID
					flat, e := s.queryFlatStream(t.Context(), &per)
					if e != nil {
						t.Fatal(e)
					}
					var want [][]point.Value
					for row, e := range flat.Rows {
						if e != nil {
							t.Fatal(e)
						}
						out := append([]point.Value{row[0]}, row[2:]...)
						want = append(want, out)
					}
					if !reflect.DeepEqual(group.Values, want) {
						t.Fatalf("%s reverse=%v fields=%v got=%v want=%v", stage, reverse, fields, group.Values, want)
					}
				}
			}
		}
	}
	check("delta")
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	check("packed")
	if e := s.Write(t.Context(), "t", map[string]string{"device": "a"}, at.Add(time.Hour), map[string]any{"n": 999}); e != nil {
		t.Fatal(e)
	}
	check("mixed")
	lo, hi := at.Add(2*time.Hour), at.Add(4*time.Hour)
	if e := s.Delete(t.Context(), DeleteOptions{Table: "t", Tags: map[string]string{"device": "b"}, Since: &lo, Until: &hi}); e != nil {
		t.Fatal(e)
	}
	check("deleted")
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	check("repacked")
}

func TestProjectedSeriesReentrantPartitionQuery(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		if e := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); e != nil {
			t.Fatal(e)
		}
	}
	other := at.Add(3 * time.Hour)
	if e := s.Write(t.Context(), "t", nil, other, map[string]any{"n": 99}); e != nil {
		t.Fatal(e)
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	until := at.Add(time.Hour)
	r, e := s.Query(t.Context(), &Query{Table: "t", Until: &until})
	if e != nil {
		t.Fatal(e)
	}
	count := 0
	for group, e := range r.Series {
		if e != nil {
			t.Fatal(e)
		}
		for row, e := range group.Rows {
			if e != nil {
				t.Fatal(e)
			}
			if row[1].I != int64(count) {
				t.Fatal(row)
			}
			nested, e := s.Query(t.Context(), &Query{Table: "t", Since: &other, Limit: 1})
			if e != nil {
				t.Fatal(e)
			}
			collected, e := nested.Collect()
			if e != nil || len(collected.Series) != 1 || len(collected.Series[0].Values) != 1 || collected.Series[0].Values[0][1].I != 99 {
				t.Fatal(collected, e)
			}
			count++
		}
	}
	if count != 3 {
		t.Fatal(count)
	}
}

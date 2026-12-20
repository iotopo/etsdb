package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func rangeMarkCount(t *testing.T, d *Database) int {
	t.Helper()
	n := 0
	if err := d.db().View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek([]byte("x/range/")); it.ValidForPrefix([]byte("x/range/")); it.Next() {
			n++
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTruncateRangeSelectionAndLaterWrites(t *testing.T) {
	for _, compact := range []bool{false, true} {
		for _, all := range []bool{false, true} {
			t.Run(fmt.Sprintf("compacted=%v/all=%v", compact, all), func(t *testing.T) {
				s := lifecycleStore(t)
				d, other := mustDatabase(t, s, "app"), mustDatabase(t, s, "other")
				ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				var records []Record
				for _, table := range []string{"a", "b", "c"} {
					for device := 0; device < 2; device++ {
						for n := 0; n < 9; n++ {
							records = append(records, Record{Table: table, Tags: map[string]string{"device": fmt.Sprint(device)}, Timestamp: at.Add(time.Duration(n) * 30 * time.Minute), Fields: map[string]any{"v": device*100 + n}})
						}
					}
				}
				for _, db := range []*Database{d, other} {
					if err := db.WriteBatch(ctx, records); err != nil {
						t.Fatal(err)
					}
					if compact {
						if err := db.Compact(ctx); err != nil {
							t.Fatal(err)
						}
					}
				}
				old, err := d.Get(t.Context(), "a", map[string]string{"device": "0"})
				if err != nil {
					t.Fatal(err)
				}
				schema, err := d.Schema(ctx, "a")
				if err != nil {
					t.Fatal(err)
				}
				ids := map[string]string{"a": d.state.resolveTable("a"), "b": d.state.resolveTable("b"), "c": d.state.resolveTable("c")}
				since, until := at.Add(time.Hour), at.Add(3*time.Hour)
				opts := TruncateOptions{Since: &since, Until: &until}
				if !all {
					opts.Tables = []string{"a", "b", "a", "missing"}
				}
				if err := d.Truncate(ctx, opts); err != nil {
					t.Fatal(err)
				}
				wantMarks := 2
				if all {
					wantMarks = 1
				}
				if n := rangeMarkCount(t, d); n != wantMarks {
					t.Fatal("wrong marker count", n, wantMarks)
				}
				for table, id := range ids {
					if d.state.resolveTable(table) != id {
						t.Fatal("range clear changed table identity", table)
					}
					want := int64(10)
					if !all && table == "c" {
						want = 18
					}
					if n, err := d.Count(ctx, &Query{Table: table}); err != nil || n != want {
						t.Fatal("range count", table, n, want, err)
					}
					if n, err := other.Count(ctx, &Query{Table: table}); err != nil || n != 18 {
						t.Fatal("range clear escaped database", table, n, err)
					}
				}
				if got, err := d.Schema(ctx, "a"); err != nil || !reflect.DeepEqual(schema, got) {
					t.Fatal("range clear changed schema", got, err)
				}
				for _, query := range []*Query{
					{Table: "a", Since: &since, Until: &until},
					{Table: "a", Since: &since, Until: &until, SeriesID: old.SeriesID},
					{Table: "a", Since: &since, Until: &until, Tags: old.Tags, Fields: []QueryField{{Name: "v"}}},
				} {
					r, err := d.Query(ctx, query)
					if err != nil {
						t.Fatal(err)
					}
					got, err := r.Collect()
					if err != nil {
						t.Fatal(err)
					}
					for _, series := range got.Series {
						if len(series.Values) != 0 {
							t.Fatal("cleared range still queryable", got)
						}
					}
				}
				// Raw, projected, paged and aggregated readers must agree before
				// and after rebuilding blocks with deletion already applied.
				for pass := 0; pass < 2; pass++ {
					q := &Query{Table: "a", Tags: old.Tags, Fields: []QueryField{{Name: "v"}}, Reverse: true, Offset: 1, Limit: 3}
					r, err := d.Query(ctx, q)
					if err != nil {
						t.Fatal(err)
					}
					got, err := r.Collect()
					if err != nil || len(got.Series) != 1 || len(got.Series[0].Values) != 3 {
						t.Fatal("projected pagination", got, err)
					}
					for i, want := range []int64{7, 6, 1} {
						if got.Series[0].Values[i][1].I != want {
							t.Fatal("projected pagination leaked deleted data", got)
						}
					}
					agg := &Query{Table: "a", Tags: old.Tags, Since: &at, Until: new(at.Add(5 * time.Hour)), Interval: time.Hour, Fields: []QueryField{{Name: "v", Aggregate: AggregateSum}}}
					r, err = d.Query(ctx, agg)
					if err != nil {
						t.Fatal(err)
					}
					got, err = r.Collect()
					if err != nil || len(got.Series) != 1 || len(got.Series[0].Values) != 3 {
						t.Fatal("aggregate range", got, err)
					}
					for i, want := range []int64{1, 13, 8} {
						if got.Series[0].Values[i][1].I != want {
							t.Fatal("aggregate used stale summary", got)
						}
					}
					if n, err := d.Count(ctx, agg); err != nil || n != 3 {
						t.Fatal("aggregate count", n, err)
					}
					if err := d.Compact(ctx); err != nil {
						t.Fatal(err)
					}
				}
				// Normal writes to both deleted and previously absent timestamps,
				// new series, and new tables all have revisions above the watermark.
				for _, r := range []Record{
					{Table: "a", Tags: old.Tags, Timestamp: at.Add(90 * time.Minute), Fields: map[string]any{"v": 99}},
					{Table: "a", Tags: old.Tags, Timestamp: at.Add(105 * time.Minute), Fields: map[string]any{"v": 42}},
					{Table: "a", Tags: map[string]string{"device": "new"}, Timestamp: since, Fields: map[string]any{"v": 55}},
					{Table: "new", Timestamp: since, Fields: map[string]any{"v": 66}},
				} {
					if err := d.WriteBatch(ctx, []Record{r}); err != nil {
						t.Fatal(err)
					}
				}
				if n, err := d.Count(ctx, &Query{Table: "a"}); err != nil || n != 13 {
					t.Fatal("later writes hidden by old watermark", n, err)
				}
				if p, err := d.GetAt(t.Context(), "a", at.Add(2*time.Hour), old.Tags); err != nil || p.Fields["v"].I != 42 || p.SeriesID != old.SeriesID {
					t.Fatal("historical rewrite lost identity/value", p, err)
				}
				if err := d.Truncate(ctx, opts); err != nil {
					t.Fatal(err)
				}
				if n := rangeMarkCount(t, d); n != wantMarks {
					t.Fatal("identical range accumulated markers", n)
				}
				if n, err := d.Count(ctx, &Query{Table: "a"}); err != nil || n != 10 {
					t.Fatal("new deletion did not advance watermark", n, err)
				}
				wantNew := int64(1)
				if all {
					wantNew = 0
				}
				if n, err := d.Count(ctx, &Query{Table: "new"}); err != nil || n != wantNew {
					t.Fatal("new table range scope", n, wantNew, err)
				}
			})
		}
	}
}

func TestTruncateRangeOpenBoundsAndPrecision(t *testing.T) {
	d, err := createTestDatabase(t.TempDir(), DatabaseOptions{Precision: PrecisionSecond}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for n := 0; n < 5; n++ {
		if err := d.Write(ctx, "t", nil, at.Add(time.Duration(n)*time.Second), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Truncate(ctx, TruncateOptions{Since: new(at.Add(1500 * time.Millisecond)), Until: new(at.Add(3 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	if n, err := d.Count(ctx, &Query{Table: "t"}); err != nil || n != 4 {
		t.Fatal("fractional bounds", n, err)
	}
	version := ReplicationPosition(d.owner)
	for _, opts := range []TruncateOptions{
		{Since: &at, Until: &at},
		{Since: new(at.Add(time.Second)), Until: &at},
	} {
		if err := d.Truncate(ctx, opts); err == nil {
			t.Fatal("invalid range accepted", opts)
		}
	}
	if err := d.Truncate(ctx, TruncateOptions{}, TruncateOptions{}); err == nil {
		t.Fatal("multiple options accepted")
	}
	for _, opts := range []TruncateOptions{
		{Since: new(at.Add(1100 * time.Millisecond)), Until: new(at.Add(1900 * time.Millisecond))},
		{Tables: []string{"missing"}, Until: new(at.Add(time.Hour))},
	} {
		if err := d.Truncate(ctx, opts); err != nil {
			t.Fatal(err)
		}
	}
	if ReplicationPosition(d.owner) != version {
		t.Fatal("invalid/empty requests changed storage")
	}
	if err := d.Truncate(ctx, TruncateOptions{Until: new(at.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(ctx, TruncateOptions{Since: new(at.Add(4 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	rows, err := d.queryPoints(&Query{Table: "t"})
	if err != nil || len(rows) != 2 || !rows[0].Timestamp.Equal(at.Add(time.Second)) || !rows[1].Timestamp.Equal(at.Add(3*time.Second)) {
		t.Fatal("open bounds", rows, err)
	}
	if err := d.SetRetention(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if n := rangeMarkCount(t, d); n != 1 {
		t.Fatal("open upper bound was incorrectly treated as expired", n)
	}
}

func TestTruncateRangeRevisionExhaustionIsAtomic(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Now()
	if err := d.WriteBatch(ctx, []Record{{Table: "a", Timestamp: at}, {Table: "b", Timestamp: at}}); err != nil {
		t.Fatal(err)
	}
	if err := d.db().Update(func(tx *namespaceTxn) error {
		return tx.Set([]byte("_revision"), binary.BigEndian.AppendUint64(nil, math.MaxInt64))
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(ctx, TruncateOptions{Tables: []string{"a", "b"}, Since: &at}); err == nil {
		t.Fatal("expected revision exhaustion")
	}
	if n := rangeMarkCount(t, d); n != 0 {
		t.Fatal("failed transaction committed a marker", n)
	}
	for _, table := range []string{"a", "b"} {
		if n, err := d.Count(ctx, &Query{Table: table}); err != nil || n != 1 {
			t.Fatal("failed transaction cleared samples", table, n, err)
		}
	}
	if err := d.db().View(func(tx *namespaceTxn) error {
		_, err := tx.Get([]byte("_delete_dirty"))
		if !errors.Is(err, badger.ErrKeyNotFound) {
			t.Fatal("failed transaction set dirty marker", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

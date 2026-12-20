package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"
)

func TestIndexPrefixPagesStayWithinPostingList(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "a")
	other := mustDatabase(t, s, "b")
	tableID := "0000000000000002"
	table := tablePrefix(tableID)
	tag := tagPrefix(tableID+"/zone", "z")
	keys := []string{
		seriesPrefix() + "a", seriesPrefix() + "b", seriesPrefix() + "c",
		tablePrefix("0000000000000001") + "before",
		table + "a", table + "b", table + "c",
		tagPrefix(tableID+"/zone", "a") + "before",
		tag + "a", tag + "b", tag + "c",
		"meta/a", "meta/b", "meta/c", "w/a/8000000000000000",
	}
	for _, db := range []*Database{d, other} {
		if err := db.backend.Update(func(tx *namespaceTxn) error {
			for _, key := range keys {
				if err := tx.Set([]byte(key), nil); err != nil {
					return err
				}
			}
			if db == other {
				return tx.Set([]byte(table+"other-namespace"), nil)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, prefix := range []string{seriesPrefix(), table, tag, tablePrefix("0000000000000003"), tagPrefix(tableID+"/zone", "zz")} {
		t.Run(prefix, func(t *testing.T) {
			var want []string
			for _, key := range keys {
				if bytes.HasPrefix([]byte(key), []byte(prefix)) {
					want = append(want, key)
				}
			}
			sort.Strings(want)
			for _, limit := range []int{1, 2, 3, 4} {
				var got []string
				var after []byte
				for calls := 0; ; calls++ {
					if calls > len(keys) {
						t.Fatal("pagination did not terminate")
					}
					cursor := bytes.Clone(after)
					page, err := d.indexStore.ScanPrefixPage(t.Context(), []byte(prefix), after, limit)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(cursor, after) || len(page) > limit {
						t.Fatal("cursor mutated or page limit exceeded")
					}
					for _, key := range page {
						got = append(got, string(key))
					}
					if len(page) < limit {
						break
					}
					after = page[len(page)-1]
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("limit=%d: got %q, want %q", limit, got, want)
				}
			}
		})
	}
	if _, err := d.indexStore.ScanPrefixPage(t.Context(), []byte(table), []byte(tag+"a"), 2); err == nil {
		t.Fatal("accepted a cursor from another posting list")
	}
	for _, tc := range []struct {
		prefix string
		limit  int
	}{{"", 1}, {table, 0}, {table, -1}} {
		if _, err := d.indexStore.ScanPrefixPage(t.Context(), []byte(tc.prefix), nil, tc.limit); err == nil {
			t.Fatal("accepted an empty prefix or nonpositive limit")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.indexStore.ScanPrefixPage(ctx, []byte(table), nil, 2); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan: %v", err)
	}
}

func TestSeriesSelectionPagesTableAndTagPostings(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "d")
	at := time.Now().UTC()
	if err := d.Write(t.Context(), "first", nil, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	const total = 2*queryPageSize + 1
	records := make([]Record, total)
	for i := range records {
		records[i] = Record{Table: "last", Tags: map[string]string{"group": "z", "device": fmt.Sprintf("%04d", i)}, Timestamp: at, Fields: map[string]any{"v": i}}
	}
	if err := d.WriteBatch(t.Context(), records); err != nil {
		t.Fatal(err)
	}
	for _, tags := range []map[string]string{nil, {"group": "z"}, {"group": "zz"}} {
		q := &Query{Table: "last", Tags: tags}
		want := total
		if tags["group"] == "zz" {
			want = 0
		}
		series, err := d.selectSeries(t.Context(), q)
		if err != nil || len(series) != want {
			t.Fatalf("tags=%v: series=%d, want=%d, err=%v", tags, len(series), want, err)
		}
		seen := map[string]bool{}
		for _, m := range series {
			if m.Table != "last" || seen[m.Key] {
				t.Fatalf("unexpected or repeated series: %+v", m)
			}
			seen[m.Key] = true
		}
		if count, err := d.Count(t.Context(), q); err != nil || count != int64(want) {
			t.Fatalf("tags=%v: count=%d, want=%d, err=%v", tags, count, want, err)
		}
	}
}

package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

func packedRecord(ts time.Time, n int, extra bool) Record {
	fields := map[string]any{"n": n}
	if extra {
		fields["extra"] = "first"
	}
	return Record{Table: "t", Tags: map[string]string{"device": "a"}, Timestamp: ts, Fields: fields}
}

func TestWriteBatchPackedDeltaAndMerge(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := []Record{packedRecord(at.Add(2*time.Second), 2, false), packedRecord(at, 0, true), packedRecord(at.Add(time.Second), 1, false), packedRecord(at.Add(time.Second), 11, true)}
	if e := s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	data, release, e := s.testLease(t.Context(), s.clock.encode(at), false)
	if e != nil {
		t.Fatal(e)
	}
	packed, scalar := 0, 0
	e = data.db().View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) >= 2 && string(k[:2]) == "p/" {
				packed++
			}
			if len(k) >= 2 && string(k[:2]) == "d/" {
				scalar++
			}
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	if packed != 1 || scalar != 0 {
		t.Fatalf("packed=%d scalar=%d", packed, scalar)
	}
	release()
	want := []struct {
		n     int64
		extra bool
	}{{0, true}, {11, true}, {2, false}}
	check := func(reverse bool) {
		t.Helper()
		q, e := s.Query(t.Context(), &Query{Table: "t", Reverse: reverse})
		if e != nil {
			t.Fatal("query open:", e)
		}
		got, e := q.Collect()
		if e != nil {
			t.Fatalf("collect %v: %v", reverse, e)
		}
		rows := got.Series[0].Values
		if reverse {
			for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
				rows[i], rows[j] = rows[j], rows[i]
			}
		}
		if len(rows) != len(want) {
			t.Fatal(rows)
		}
		for i, row := range rows {
			if row[2].I != want[i].n {
				t.Fatalf("row %d: %v", i, row)
			}
			if (row[1].Kind != point.KindNull) != want[i].extra {
				t.Fatalf("null semantics row %d: %v", i, row)
			}
		}
	}
	check(false)
	check(true)
	if e = s.Write(t.Context(), "t", map[string]string{"device": "a"}, at.Add(2*time.Second), map[string]any{"n": 99}); e != nil {
		t.Fatal(e)
	}
	p, e := s.GetAt(t.Context(), "t", at.Add(2*time.Second))
	if e != nil || p.Fields["n"].I != 99 {
		t.Fatal(p, e)
	}
	if e = s.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(at), Until: new(at.Add(time.Second)), Tags: map[string]string{"device": "a"}}); e != nil {
		t.Fatal(e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatalf("compact: %v", e)
	}
	rows, e := s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 2 || !hasPointValue(rows, 99) {
		t.Fatalf("after compact/delete: %v %v", rows, e)
	}
	root := s.owner.root
	if e = s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	reopened, e := openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close(context.Background())
	rows, e = reopened.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 2 || !hasPointValue(rows, 99) {
		t.Fatalf("after reopen: %v %v", rows, e)
	}
}

func TestPackedDeltaScalarMergeAndCompaction(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if e := s.WriteBatch(t.Context(), []Record{packedRecord(at, 1, false), packedRecord(at.Add(time.Second), 2, false)}); e != nil {
		t.Fatal(e)
	}
	if e := s.Write(t.Context(), "t", map[string]string{"device": "a"}, at.Add(2*time.Second), map[string]any{"n": 3}); e != nil {
		t.Fatal(e)
	}
	if e := s.WriteBatch(t.Context(), []Record{packedRecord(at.Add(time.Second), 22, false), packedRecord(at.Add(3*time.Second), 4, false)}); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 2; i++ {
		rows, e := s.queryPoints(&Query{Table: "t"})
		if e != nil || len(rows) != 4 {
			t.Fatal(rows, e)
		}
		for j, row := range rows {
			want := int64(j + 1)
			if j == 1 {
				want = 22
			}
			if row.Fields["n"].I != want {
				t.Fatal(j, row, want)
			}
		}
		if e = s.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
}

func TestPackedDeltaProjectionAndCorruption(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if e := s.WriteBatch(t.Context(), []Record{packedRecord(at, 1, false), packedRecord(at.Add(time.Second), 2, false)}); e != nil {
		t.Fatal(e)
	}
	q, e := s.Query(t.Context(), &Query{Table: "t", Fields: []QueryField{{Name: "n"}}})
	if e != nil {
		t.Fatal(e)
	}
	got, e := q.Collect()
	if e != nil || len(got.Series[0].Values) != 2 {
		t.Fatal(got, e)
	}
	data, release, e := s.testLease(t.Context(), s.clock.encode(at), false)
	if e != nil {
		t.Fatal(e)
	}
	e = data.db().Update(func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte("p/")
		it := tx.NewIterator(opts)
		defer it.Close()
		it.Seek([]byte("p/"))
		if !it.ValidForPrefix([]byte("p/")) {
			return fmt.Errorf("packed key missing")
		}
		key := it.Item().KeyCopy(nil)
		blob, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		blob[len(blob)-1] ^= 0xff
		return tx.Set(key, blob)
	})
	if e != nil {
		t.Fatal(e)
	}
	release()
	_, e = s.queryPoints(&Query{Table: "t"})
	if e == nil {
		t.Fatal("corrupt block accepted")
	}
}

func TestPackedDeltaAllKindsAcrossBlocksInReverse(t *testing.T) {
	s, e := createTestDatabase(t.TempDir(), DatabaseOptions{CompressionWindow: time.Hour}, Options{
		Compaction: CompactionOptions{Disabled: true, MemoryBytes: 16 << 10, CacheBytes: 1 << 20},
	})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close(context.Background())

	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	const count = 16
	batch := make([]Record, count)
	for i := range batch {
		fields := map[string]any{
			"n":        i,
			"ratio":    float64(i) + 0.25,
			"active":   i%2 == 0,
			"label":    []string{"steady", "moving"}[i%2],
			"observed": at.Add(time.Duration(i) * time.Second),
		}
		if i%3 == 1 {
			fields["optional"] = i * 10
		}
		batch[i] = Record{Table: "typed", Tags: map[string]string{"device": "mixed"}, Timestamp: at.Add(time.Duration(i) * time.Second), Fields: fields}
	}
	if e = s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}

	data, release, e := s.testLease(t.Context(), s.clock.encode(at), false)
	if e != nil {
		t.Fatal(e)
	}
	packed := 0
	e = data.db().View(func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte("p/")
		it := tx.NewIterator(opts)
		defer it.Close()
		for it.Seek([]byte("p/")); it.ValidForPrefix([]byte("p/")); it.Next() {
			packed++
		}
		return nil
	})
	release()
	if e != nil {
		t.Fatal(e)
	}
	if packed < 2 {
		t.Fatalf("expected multiple packed blocks, got %d", packed)
	}

	q, e := s.Query(t.Context(), &Query{
		Table: "typed", Reverse: true,
		Fields: []QueryField{{Name: "n"}, {Name: "ratio"}, {Name: "active"}, {Name: "label"}, {Name: "observed"}, {Name: "optional"}},
	})
	if e != nil {
		t.Fatal(e)
	}
	result, e := q.Collect()
	if e != nil {
		t.Fatal(e)
	}
	rows := result.Series[0].Values
	if len(rows) != count {
		t.Fatalf("rows=%d want=%d", len(rows), count)
	}
	for i, row := range rows {
		n := count - 1 - i
		if row[1].Kind != point.KindInt || row[1].I != int64(n) {
			t.Fatalf("row %d int: %+v", i, row[1])
		}
		if row[2].Kind != point.KindFloat || row[2].F != float64(n)+0.25 {
			t.Fatalf("row %d float: %+v", i, row[2])
		}
		if row[3].Kind != point.KindBool || row[3].B != (n%2 == 0) {
			t.Fatalf("row %d bool: %+v", i, row[3])
		}
		if row[4].Kind != point.KindString || row[4].S != []string{"steady", "moving"}[n%2] {
			t.Fatalf("row %d string: %+v", i, row[4])
		}
		if row[5].Kind != point.KindTime || !row[5].T.Equal(at.Add(time.Duration(n)*time.Second)) {
			t.Fatalf("row %d time: %+v", i, row[5])
		}
		if n%3 == 1 {
			if row[6].Kind != point.KindInt || row[6].I != int64(n*10) {
				t.Fatalf("row %d optional: %+v", i, row[6])
			}
		} else if row[6].Kind != point.KindNull {
			t.Fatalf("row %d expected Null: %+v", i, row[6])
		}
	}
}

func hasPointValue(rows []*point.Point, n int64) bool {
	for _, row := range rows {
		if row.Fields["n"].I == n {
			return true
		}
	}
	return false
}

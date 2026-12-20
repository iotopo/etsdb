package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

func TestCompactionDenseSparseBudgetAndNulls(t *testing.T) {
	const fields = 32
	const budget = 64 << 10
	s, e := createTestDatabase(t.TempDir(), DatabaseOptions{CompressionWindow: time.Hour}, Options{Compaction: CompactionOptions{Disabled: true, MemoryBytes: budget, BlockRows: 4096, ColumnBytes: 1 << 20}})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close(context.Background())
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	first := map[string]any{}
	for i := 0; i < fields; i++ {
		first[fmt.Sprintf("f%02d", i)] = int64(i)
	}
	if e = s.Write(t.Context(), "t", nil, at, first); e != nil {
		t.Fatal(e)
	}
	var batch []Record
	for i := 1; i <= 48; i++ {
		batch = append(batch, Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"f00": int64(i)}})
	}
	if e = s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	id, _ := s.testWindowID(s.clock.encode(at))
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	limit := int(int64(budget/4) / (2 * compactionValueBytes * int64(fields+2)))
	blocks := 0
	e = data.db().View(func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte("b/")
		it := tx.NewIterator(opts)
		defer it.Close()
		for it.Seek([]byte("b/")); it.ValidForPrefix([]byte("b/")); it.Next() {
			key := it.Item().Key()
			if len(key) == 0 || key[len(key)-1] != 'h' {
				continue
			}
			var h blockHeader
			if e := it.Item().Value(func(b []byte) error { return decodeMsg(b, &h) }); e != nil {
				return e
			}
			if h.Rows > limit {
				return fmt.Errorf("dense Null cells ignored by budget: rows=%d limit=%d", h.Rows, limit)
			}
			blocks++
		}
		return nil
	})
	release()
	if e != nil || blocks < 2 {
		t.Fatal(blocks, e)
	}
	check := func(replaced bool) {
		t.Helper()
		result, e := s.Query(t.Context(), &Query{Table: "t"})
		if e != nil {
			t.Fatal(e)
		}
		collected, e := result.Collect()
		if e != nil || len(collected.Series) != 1 || len(collected.Series[0].Values) != 49 {
			t.Fatal(collected, e)
		}
		for i, row := range collected.Series[0].Values {
			for f, v := range row[1:] {
				present := f == 0 || i == 0
				want := int64(i)
				if i == 0 {
					want = int64(f)
				}
				if replaced && i == 2 {
					present = f == 0 || f == 31
					if f == 31 {
						want = 777
					}
				}
				if present {
					if v.Kind != point.KindInt || v.I != want {
						t.Fatal(i, f, v, want)
					}
				} else if v.Kind != point.KindNull {
					t.Fatal("missing value reused", i, f, v)
				}
			}
		}
	}
	check(false)
	if e = s.Write(t.Context(), "t", nil, at.Add(2*time.Second), map[string]any{"f31": int64(777)}); e != nil {
		t.Fatal(e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	check(true)
	until := at.Add(time.Minute)
	result, e := s.Query(t.Context(), &Query{Table: "t", Since: &at, Until: &until, Interval: time.Minute, Fields: []QueryField{{Name: "f00", Aggregate: AggregateCount}, {Name: "f31", Aggregate: AggregateCount}, {Name: "f31", Aggregate: AggregateLast}}})
	if e != nil {
		t.Fatal(e)
	}
	collected, e := result.Collect()
	if e != nil {
		t.Fatal(e)
	}
	row := collected.Series[0].Values[0]
	if row[1].I != 49 || row[2].I != 2 || row[3].I != 777 {
		t.Fatal(row)
	}
}

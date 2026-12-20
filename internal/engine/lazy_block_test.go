package engine

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func corruptPackedFields(t *testing.T, s *Database, at time.Time) {
	t.Helper()
	id, e := s.testWindowID(s.clock.encode(at))
	if e != nil {
		t.Fatal(e)
	}
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	found := 0
	if e = data.db().Update(func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte("b/")
		it := tx.NewIterator(opts)
		defer it.Close()
		for it.Seek([]byte("b/")); it.ValidForPrefix([]byte("b/")); it.Next() {
			if bytes.Contains(it.Item().Key(), []byte("/f/")) {
				found++
				if e := tx.Set(it.Item().KeyCopy(nil), []byte{1, 2, 3, 4}); e != nil {
					return e
				}
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if found == 0 {
		t.Fatal("no field columns to corrupt")
	}
}
func TestLazyPackedFieldsOnlyReadSurvivingRows(t *testing.T) {
	for _, mode := range []string{"replace_all", "delete_all", "replace_one"} {
		t.Run(mode, func(t *testing.T) {
			s := columnTestStore(t)
			at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			var batch []Record
			for i := 0; i < 64; i++ {
				batch = append(batch, Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": i}})
			}
			if e := s.WriteBatch(t.Context(), batch); e != nil {
				t.Fatal(e)
			}
			if e := s.Compact(t.Context()); e != nil {
				t.Fatal(e)
			}
			corruptPackedFields(t, s, at)
			switch mode {
			case "replace_all":
				for i := range batch {
					batch[i].Fields["n"] = 1000 + i
				}
				if e := s.WriteBatch(t.Context(), batch); e != nil {
					t.Fatal(e)
				}
			case "delete_all":
				if e := s.Delete(t.Context(), DeleteOptions{Table: "t"}); e != nil {
					t.Fatal(e)
				}
			case "replace_one":
				if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 1000}); e != nil {
					t.Fatal(e)
				}
			}
			// Replaced/deleted field bytes need not be decoded, but visible old rows
			// must still validate their original column checksum.
			rows, e := s.queryPoints(&Query{Table: "t"})
			stream, queryErr := s.Query(t.Context(), &Query{Table: "t"})
			if queryErr != nil {
				t.Fatal(queryErr)
			}
			collected, queryErr := stream.Collect()
			if (queryErr == nil) != (e == nil) {
				t.Fatalf("projection and point paths disagree: projection=%v points=%v", queryErr, e)
			}
			if queryErr == nil {
				count := 0
				for _, series := range collected.Series {
					count += len(series.Values)
				}
				if count != len(rows) {
					t.Fatalf("projection=%d points=%d", count, len(rows))
				}
			}
			if mode == "replace_one" {
				if e == nil {
					t.Fatal("visible corrupt column was ignored")
				}
				if e = s.Compact(t.Context()); e == nil {
					t.Fatal("compaction ignored needed corrupt field")
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			want := 64
			if mode == "delete_all" {
				want = 0
			}
			if len(rows) != want {
				t.Fatal(len(rows), want)
			}
			if e = s.Compact(t.Context()); e != nil {
				t.Fatal(e)
			}
			if s.MaintenanceStats().Compaction.SkippedBlockRows < 64 {
				t.Fatal("did not skip superseded/hidden block rows")
			}
			rows, e = s.queryPoints(&Query{Table: "t"})
			if e != nil || len(rows) != want {
				t.Fatal(len(rows), e)
			}
			for i, row := range rows {
				if row.Fields["n"].I != int64(1000+i) {
					t.Fatal(i, row)
				}
			}
		})
	}
}
func TestReclaimCursorPreservesFilteredKeysAcrossPages(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); e != nil {
		t.Fatal(e)
	}
	id, _ := s.testWindowID(s.clock.encode(at))
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	if e = data.db().Update(func(tx *namespaceTxn) error {
		for i := 1; i <= 2500; i++ {
			if e := tx.Set([]byte(fmt.Sprintf("scratch/%016x", i)), []byte(fmt.Sprintf("value:%d", i))); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	metrics := &compactionMetrics{}
	ctx := context.WithValue(t.Context(), compactionMetricsKey{}, metrics)
	if e = data.erasePrefix(ctx, "scratch/", func(key []byte) bool { n, ok := storedRevision(key[len("scratch/"):]); return ok && n <= 1500 }); e != nil {
		t.Fatal(e)
	}
	if metrics.reclaimedKeys != 1500 || metrics.reclaimScannedKeys != 2500 {
		t.Fatal(metrics)
	}
	if e = data.db().View(func(tx *namespaceTxn) error {
		n := 0
		opts := badger.DefaultIteratorOptions
		opts.Prefix = []byte("scratch/")
		it := tx.NewIterator(opts)
		defer it.Close()
		for it.Seek([]byte("scratch/")); it.ValidForPrefix([]byte("scratch/")); it.Next() {
			rev, ok := storedRevision(it.Item().Key()[len("scratch/"):])
			if !ok || rev <= 1500 {
				return fmt.Errorf("unexpected retained key")
			}
			want := []byte(fmt.Sprintf("value:%d", rev))
			if e := it.Item().Value(func(b []byte) error {
				if !bytes.Equal(b, want) {
					return fmt.Errorf("payload changed")
				}
				return nil
			}); e != nil {
				return e
			}
			n++
		}
		if n != 1000 {
			return fmt.Errorf("retained %d keys", n)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
func TestStoredRevisionValidation(t *testing.T) {
	for _, n := range []uint64{0, 1, math.MaxUint64} {
		if got, ok := storedRevision([]byte(fmt.Sprintf("%016x", n))); !ok || got != n {
			t.Fatal(got, ok)
		}
	}
	for _, b := range []string{"", "000000000000000", "00000000000000000", "000000000000000g", "000000000000000F"} {
		if _, ok := storedRevision([]byte(b)); ok {
			t.Fatal("accepted", b)
		}
	}
}

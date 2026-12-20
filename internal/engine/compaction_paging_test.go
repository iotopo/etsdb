package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

func TestDeltaPageBoundsProjectionAndVisibility(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for off := 0; off < 600; off += 50 {
		var batch []Record
		for i := off; i < off+50; i++ {
			batch = append(batch, Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": i, "blob": string(bytes.Repeat([]byte{'x'}, 2048))}})
		}
		// Exercise scalar paging specifically; packed runs have separate merge tests.
		for _, r := range batch {
			if e := s.WriteBatch(t.Context(), []Record{r}); e != nil {
				t.Fatal(e)
			}
		}
	}
	id, _ := s.testWindowID(s.clock.encode(at))
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	m := identifyID("t", s.state.resolveTable("t"), nil)
	fields, e := s.Schema(t.Context(), "t")
	if e != nil {
		t.Fatal(e)
	}
	var fid uint32
	for _, f := range fields {
		if f.Name == "n" {
			fid = f.ID
		}
	}
	var visible uint64
	if e = data.db().View(func(tx *namespaceTxn) error { var e error; visible, e = revision(tx); return e }); e != nil {
		t.Fatal(e)
	}
	// A later complete-row rewrite must not replace the captured version.
	if e = s.Write(t.Context(), "t", nil, at.Add(300*time.Second), map[string]any{"n": 99999}); e != nil {
		t.Fatal(e)
	}
	base := windowBase(m.Key, max(id, windowStart(s.clock.encode(at), s.state.windowTicks)))
	for _, reverse := range []bool{false, true} {
		var after *int64
		n := 0
		for {
			page, e := data.deltaPage(t.Context(), base, 0, visible, math.MinInt64, math.MaxInt64, reverse, after, map[uint32]bool{fid: true}, 4096, false)
			if e != nil {
				t.Fatal(e)
			}
			if len(page) == 0 {
				break
			}
			if len(page) > 32 {
				t.Fatal("page ignored byte budget", len(page))
			}
			for _, row := range page {
				want := n
				if reverse {
					want = 599 - n
				}
				if len(row.fields) != 1 || row.fields[fid].I != int64(want) {
					t.Fatalf("reverse=%v row=%d: %+v", reverse, n, row)
				}
				n++
			}
			last := page[len(page)-1].ts
			after = &last
		}
		if n != 600 {
			t.Fatal(n)
		}
	}
}
func TestPagedReaderSurvivesDeleteRewriteAndCompact(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	var batch []Record
	for i := 0; i < 600; i++ {
		batch = append(batch, Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": i}})
	}
	if e := s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	r, e := s.Query(t.Context(), &Query{Table: "t"})
	if e != nil {
		t.Fatal(e)
	}
	n := 0
	for series, e := range r.Series {
		if e != nil {
			t.Fatal(e)
		}
		for row, e := range series.Rows {
			if e != nil {
				t.Fatal(e)
			}
			if row[1].I != int64(n) {
				t.Fatalf("row=%d got=%v", n, row)
			}
			if n == 0 {
				if e = s.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(at.Add(100 * time.Second)), Until: new(at.Add(400 * time.Second))}); e != nil {
					t.Fatal(e)
				}
				if e = s.Write(t.Context(), "t", nil, at.Add(300*time.Second), map[string]any{"n": 99999}); e != nil {
					t.Fatal(e)
				}
				if e = s.Compact(t.Context()); e != nil {
					t.Fatal(e)
				}
			}
			n++
		}
	}
	if n != 600 {
		t.Fatal(n)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	rows, e := s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 301 {
		t.Fatal(len(rows), e)
	}
}
func TestReclaimAllowsCurrentGenerationReaderAndWriter(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	var batch []Record
	for i := 0; i < 80; i++ {
		batch = append(batch, Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": i}})
	}
	if e := s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	entered, proceed := make(chan struct{}), make(chan struct{})
	s.state.compactionHook = func(phase string) {
		if phase == "reclaim" {
			close(entered)
			<-proceed
		}
	}
	done := make(chan error, 1)
	go func() { done <- s.Compact(context.Background()) }()
	released := false
	defer func() {
		if !released {
			close(proceed)
			<-done
		}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("reclaim did not start")
	}
	result, e := s.Query(t.Context(), &Query{Table: "t"})
	if e != nil {
		t.Fatal(e)
	}
	n := 0
	for series, e := range result.Series {
		if e != nil {
			t.Fatal(e)
		}
		for row, e := range series.Rows {
			if e != nil {
				t.Fatal(e)
			}
			if row[1].I != int64(n) {
				t.Fatal(row)
			}
			if n == 0 {
				if e = s.Write(t.Context(), "t", nil, at.Add(100*time.Second), map[string]any{"n": 100}); e != nil {
					t.Fatal(e)
				}
				close(proceed)
				released = true
				if e = <-done; e != nil {
					t.Fatal(e)
				}
			}
			n++
		}
	}
	if n != 80 {
		t.Fatal(n)
	}
	s.state.compactionHook = nil
	rows, e := s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 81 {
		t.Fatal(len(rows), e)
	}
}
func TestStageColumnsSplitsAndRecoversCancelledBuild(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelled), func(t *testing.T) {
			engine, e := openBadgerDB(badgerOptions(t.TempDir(), logger.NopLogger{}).WithValueThreshold(1 << 20).WithSyncWrites(true))
			if e != nil {
				t.Fatal(e)
			}
			defer engine.Close()
			db := &namespaceDB{engine: engine, prefix: namespacePrefix(1)}
			s := &Database{backend: db, columns: &columnState{}, state: &databaseState{}}
			const base = "series/8000000000000000"
			job := columnJob{Base: base, New: 1}
			if e = db.Update(func(tx *namespaceTxn) error { return putObject(tx, "j/"+base, job) }); e != nil {
				t.Fatal(e)
			}
			values := map[string][]byte{}
			value := bytes.Repeat([]byte{7}, 128<<10)
			for i := 0; i < 32; i++ {
				values[fmt.Sprintf("%sf/%08x", blockPrefix(base, 1), i)] = value
			}
			metrics := &compactionMetrics{}
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), compactionMetricsKey{}, metrics))
			defer cancel()
			if cancelled {
				s.state.compactionHook = func(p string) {
					if p == "staged" {
						cancel()
					}
				}
			}
			e = s.stageColumns(ctx, values)
			if cancelled {
				if !errors.Is(e, context.Canceled) || metrics.stagedTransactions != 1 {
					t.Fatal(e, metrics)
				}
			} else {
				if e != nil || metrics.stagedTransactions < 2 {
					t.Fatal(e, metrics)
				}
				if e = db.View(func(tx *namespaceTxn) error {
					for key, want := range values {
						got, e := getBytes(tx, key)
						if e != nil {
							return e
						}
						if !bytes.Equal(got, want) {
							return fmt.Errorf("payload mismatch")
						}
					}
					return nil
				}); e != nil {
					t.Fatal(e)
				}
			}
			s.state.compactionHook = nil
			if e = s.recoverColumnJobs(t.Context()); e != nil {
				t.Fatal(e)
			}
			if e = db.View(func(tx *namespaceTxn) error {
				it := tx.NewIterator(badger.DefaultIteratorOptions)
				defer it.Close()
				for _, prefix := range []string{"b/", "j/"} {
					it.Seek([]byte(prefix))
					if it.ValidForPrefix([]byte(prefix)) {
						return fmt.Errorf("unpublished input remains: %s", prefix)
					}
				}
				return nil
			}); e != nil {
				t.Fatal(e)
			}
		})
	}
}

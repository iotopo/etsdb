package engine

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

func TestTruncateRangeOverlappingWatermarks(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for n := 0; n < 8; n++ {
		if err := d.Write(ctx, "t", nil, at.Add(time.Duration(n)*time.Second), map[string]any{"v": n}); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Truncate(ctx, TruncateOptions{Tables: []string{"t"}, Since: new(at.Add(time.Second)), Until: new(at.Add(5 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{2, 4} {
		if err := d.Write(ctx, "t", nil, at.Add(time.Duration(n)*time.Second), map[string]any{"v": n + 100}); err != nil {
			t.Fatal(err)
		}
	}
	// The newer database scope overlaps the older table scope. Only the
	// rewrite at 2s lies outside the newer deletion, so it must survive.
	if err := d.Truncate(ctx, TruncateOptions{Since: new(at.Add(3 * time.Second)), Until: new(at.Add(7 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 2; pass++ {
		rows, err := d.queryPoints(&Query{Table: "t"})
		if err != nil || len(rows) != 3 {
			t.Fatal(rows, err)
		}
		for i, want := range []int64{0, 102, 7} {
			if rows[i].Fields["v"].I != want {
				t.Fatal("overlapping range selected wrong watermark", rows)
			}
		}
		if err := d.Compact(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTruncateRangePausedWindowKeepsCapturedMarks(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	records := make([]Record, 600)
	for i := range records {
		records[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"v": i}}
	}
	if err := d.WriteBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	opts := TruncateOptions{Since: new(at.Add(100 * time.Second)), Until: new(at.Add(200 * time.Second))}
	if err := d.Truncate(ctx, opts); err != nil {
		t.Fatal(err)
	}
	r, err := d.Query(ctx, &Query{Table: "t", Fields: []QueryField{{Name: "v"}}})
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for series, err := range r.Series {
		if err != nil {
			t.Fatal(err)
		}
		for row, err := range series.Rows {
			if err != nil {
				t.Fatal(err)
			}
			if n := row[1].I; n >= 100 && n < 200 || n == 999 {
				t.Fatal("captured mark lost or later write leaked", row)
			}
			if count == 0 {
				if err := d.Write(ctx, "t", nil, at.Add(150*time.Second), map[string]any{"v": 999}); err != nil {
					t.Fatal(err)
				}
				// Replace the marker key and add a distinct overlapping scope
				// while the reader is paused in a pinned old block generation.
				if err := d.Truncate(ctx, opts); err != nil {
					t.Fatal(err)
				}
				if err := d.Truncate(ctx, TruncateOptions{Since: new(at.Add(300 * time.Second)), Until: new(at.Add(400 * time.Second))}); err != nil {
					t.Fatal(err)
				}
				if err := d.Compact(ctx); err != nil {
					t.Fatal(err)
				}
			}
			count++
		}
	}
	if count != 500 {
		t.Fatal("paused window changed deletion view", count)
	}
	if n, err := d.Count(ctx, &Query{Table: "t"}); err != nil || n != 400 {
		t.Fatal("new query did not see latest deletions", n, err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestTruncateRangeRecoveryBarrierAndRetentionReclaim(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	ctx, at := t.Context(), time.Now().UTC().Truncate(time.Hour).Add(-3*time.Hour)
	for n := 0; n < 4; n++ {
		if err := d.Write(ctx, "t", nil, at.Add(time.Duration(n)*time.Hour), map[string]any{"v": n}); err != nil {
			t.Fatal(err)
		}
	}
	since, until := at.Add(time.Hour), at.Add(2*time.Hour)
	if err := d.Truncate(ctx, TruncateOptions{Since: &since, Until: &until}); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if n := rangeMarkCount(t, d); n != 1 {
		t.Fatal("ordinary compaction removed recovery barrier", n)
	}
	for _, ts := range []time.Time{since, since.Add(15 * time.Minute)} {
		sample := RecoverySample{Database: "app", DatabaseInstance: d.InstanceID(), Table: "t", TableInstance: d.state.resolveTable("t"), Timestamp: ts, Fields: map[string]point.Value{"v": point.NewInt(99)}}
		got, err := d.recoverMissing(ctx, d.InstanceID(), "", "", []RecoverySample{sample})
		if err != nil || len(got) != 1 || got[0].Reason != "new_primary_tombstone" {
			t.Fatal("recovery resurrected a range-covered point", got, err)
		}
	}
	if err := d.Write(ctx, "t", nil, since, map[string]any{"v": 88}); err != nil {
		t.Fatal(err)
	}
	if p, err := d.GetAt(t.Context(), "t", since); err != nil || p.Fields["v"].I != 88 {
		t.Fatal("normal historical write rejected", p, err)
	}
	if err := d.SetRetention(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if n := rangeMarkCount(t, d); n != 0 {
		t.Fatal("expired range marker not reclaimed", n)
	}
	s.mu.Lock()
	floor := d.record.Floor
	s.mu.Unlock()
	if floor.Before(until) {
		t.Fatal("recovery barrier pruned before retention floor persisted", floor, until)
	}
	if err := d.SetRetention(ctx, 0); err != nil {
		t.Fatal(err)
	}
	root := s.root
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(root, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	rd, err := reopened.Database(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := rd.Count(ctx, &Query{Table: "t"}); err != nil || n != 1 {
		t.Fatal("retention relaxation/reopen resurrected samples", n, err)
	}
	if err := rd.Write(ctx, "t", nil, since, nil); !errors.Is(err, ErrExpired) {
		t.Fatal("expired range became writable after pruning", err)
	}
}

func TestTruncateRangePreservesStorageFormat(t *testing.T) {
	if StorageFormatVersion() != 9 {
		t.Fatal("Truncate must preserve storage format v9")
	}
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	at := time.Now().UTC()
	if err := d.Write(t.Context(), "t", nil, at, nil); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(t.Context(), TruncateOptions{Since: &at}); err != nil {
		t.Fatal(err)
	}
	if err := s.engine.View(func(tx *badger.Txn) error {
		item, err := tx.Get([]byte{1})
		if err != nil {
			return err
		}
		return item.Value(func(b []byte) error {
			if len(b) != 1 || b[0] != 9 {
				t.Fatal("range truncation changed the on-disk version", b)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	root := s.root
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(filepath.Clean(root), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	copyDB, err := reopened.Database(t.Context(), "app")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := copyDB.Count(t.Context(), &Query{Table: "t"}); err != nil || n != 0 {
		t.Fatal("v9 range tombstone lost on reopen", n, err)
	}
}

func TestConcurrentTruncateRangeReadersAndWriters(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Now().UTC().Truncate(time.Hour)
	if err := d.WriteBatch(ctx, []Record{{Table: "a", Timestamp: at.Add(-time.Hour)}, {Table: "b", Timestamp: at.Add(-time.Hour)}}); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{"a": d.state.resolveTable("a"), "b": d.state.resolveTable("b")}
	done := make(chan error, 3)
	go func() {
		for n := 0; n < 30; n++ {
			if err := d.WriteBatch(ctx, []Record{{Table: "a", Timestamp: at.Add(time.Duration(n) * time.Second)}, {Table: "b", Timestamp: at.Add(time.Duration(n) * time.Second)}}); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	go func() {
		for n := 0; n < 30; n++ {
			opts := TruncateOptions{Since: &at, Until: new(at.Add(time.Hour))}
			if n%2 == 0 {
				opts.Tables = []string{"a", "b"}
			}
			if err := d.Truncate(ctx, opts); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	go func() {
		for i := 0; i < 30; i++ {
			for _, table := range []string{"a", "b"} {
				if n, err := d.Count(ctx, &Query{Table: table}); err != nil || n < 1 || n > 31 {
					if err == nil {
						err = errors.New("concurrent range count lost outside data")
					}
					done <- err
					return
				}
			}
		}
		done <- nil
	}()
	for i := 0; i < 3; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent range clear deadlocked")
		}
	}
	if err := d.Truncate(ctx, TruncateOptions{Since: &at, Until: new(at.Add(time.Hour))}); err != nil {
		t.Fatal(err)
	}
	for table, id := range ids {
		if d.state.resolveTable(table) != id {
			t.Fatal("range clear replaced an instance", table)
		}
		if n, err := d.Count(ctx, &Query{Table: table}); err != nil || n != 1 {
			t.Fatal("final range clear missed old writes", table, n, err)
		}
		if err := d.Write(ctx, table, nil, at, nil); err != nil {
			t.Fatal(err)
		}
		if n, err := d.Count(ctx, &Query{Table: table}); err != nil || n != 2 {
			t.Fatal("later range write hidden", table, n, err)
		}
	}
}

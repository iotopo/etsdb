package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func pointDeleteFixture(t *testing.T, n int) (*Database, time.Time) {
	t.Helper()
	d := newSingleTestDatabase(t)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for start := 0; start < n; start += 1000 {
		records := make([]Record, min(1000, n-start))
		for i := range records {
			records[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(start+i) * time.Second), Fields: map[string]any{"v": start + i}}
		}
		if err := d.WriteBatch(t.Context(), records); err != nil {
			t.Fatal(err)
		}
	}
	return d, at
}

func assertNoWindowPins(t *testing.T, d *Database) {
	t.Helper()
	d.owner.engine.mu.Lock()
	defer d.owner.engine.mu.Unlock()
	if len(d.owner.engine.windowPins) != 0 || len(d.owner.engine.readers) != 0 {
		t.Fatal("leaked window version pin or active transaction", d.owner.engine.windowPins, d.owner.engine.readers)
	}
}

func TestPointDeleteCursorPagesAreBounded(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) {
			d, at := pointDeleteFixture(t, 1000)
			if err := d.Delete(t.Context(), DeleteOptions{Table: "t"}); err != nil {
				t.Fatal(err)
			}
			meta := identifyID("t", d.state.resolveTable("t"), nil)
			from, to := d.clock.encode(at), d.clock.encode(at.Add(999*time.Second))
			var cursor *pointDeleteCursor
			if err := d.db().view(t.Context(), func(tx *namespaceTxn) error {
				visible, err := revision(tx)
				if err != nil {
					return err
				}
				ranges, err := loadRangeDeleteIndex(t.Context(), tx, meta, 0, visible, from, to)
				if err != nil || len(ranges) != 0 {
					t.Fatal("point marks entered the range index", len(ranges), err)
				}
				cursor, err = newPointDeleteCursor(t.Context(), tx, d.db(), meta, 0, visible, from, to, reverse)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if cursor == nil || cursor.pin == nil {
				t.Fatal("expected a multi-page tombstone stream")
			}
			defer cursor.Close()
			for n := 0; n < 1000; n++ {
				i := n
				if reverse {
					i = 999 - n
				}
				ts := d.clock.encode(at.Add(time.Duration(i) * time.Second))
				if hidden, err := cursor.hidden(t.Context(), ts, 1); err != nil || !hidden {
					t.Fatal("lost point deletion at page boundary", i, hidden, err)
				}
				if len(cursor.page) > pointDeletePageSize || cap(cursor.page) > pointDeletePageSize {
					t.Fatal("point tombstone memory grew beyond one page", len(cursor.page), cap(cursor.page))
				}
			}
			cursor.Close()
			assertNoWindowPins(t, d)
		})
	}
}

func TestPagedPointDeletesKeepCapturedValuesAfterOverwrite(t *testing.T) {
	for _, reverse := range []bool{false, true} {
		t.Run(fmt.Sprint(reverse), func(t *testing.T) {
			d, at := pointDeleteFixture(t, 1000)
			ctx := t.Context()
			if err := d.Compact(ctx); err != nil {
				t.Fatal(err)
			}
			if err := d.Delete(ctx, DeleteOptions{Table: "t", Since: new(at.Add(200 * time.Second)), Until: new(at.Add(800 * time.Second))}); err != nil {
				t.Fatal(err)
			}
			r, err := d.Query(ctx, &Query{Table: "t", Fields: []QueryField{{Name: "v"}}, Reverse: reverse})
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
					n := row[1].I
					if n >= 200 && n < 800 || n == -999 {
						t.Fatal("old point deletion lost its captured revision", row)
					}
					if count == 0 {
						d.owner.engine.mu.Lock()
						pinned := len(d.owner.engine.windowPins) > 0
						d.owner.engine.mu.Unlock()
						if !pinned {
							t.Fatal("reader did not retain its old tombstone versions")
						}
						if err := d.Write(ctx, "t", nil, at.Add(350*time.Second), map[string]any{"v": -999}); err != nil {
							t.Fatal(err)
						}
						// Overwrite an old mark that lies beyond the initial page.
						for _, n := range []int{350, 900} {
							if err := d.Delete(ctx, DeleteOptions{Table: "t", Since: new(at.Add(time.Duration(n) * time.Second)), Until: new(at.Add(time.Duration(n+1) * time.Second))}); err != nil {
								t.Fatal(err)
							}
						}
						if err := d.Compact(ctx); err != nil {
							t.Fatal(err)
						}
					}
					count++
				}
			}
			if count != 400 {
				t.Fatal("paused window saw a later deletion or resurrected old values", count)
			}
			assertNoWindowPins(t, d)
			if n, err := d.Count(ctx, &Query{Table: "t"}); err != nil || n != 399 {
				t.Fatal("new query missed current point marks", n, err)
			}
			if err := d.Compact(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPointDeletePinReleasedOnEarlyStopAndClose(t *testing.T) {
	for _, mode := range []string{"break", "cancel", "close", "limit"} {
		t.Run(mode, func(t *testing.T) {
			d, at := pointDeleteFixture(t, 1000)
			if err := d.Delete(t.Context(), DeleteOptions{Table: "t", Since: new(at.Add(200 * time.Second)), Until: new(at.Add(800 * time.Second))}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			q := &Query{Table: "t", Fields: []QueryField{{Name: "v"}}}
			if mode == "limit" {
				q.Limit = 1
			}
			r, err := d.Query(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			rows := 0
			for series, err := range r.Series {
				if err != nil {
					t.Fatal(err)
				}
				for _, err := range series.Rows {
					if err != nil {
						if !(mode == "close" && errors.Is(err, ErrClosed)) && !(mode == "cancel" && errors.Is(err, context.Canceled)) {
							t.Fatal(err)
						}
						break
					}
					rows++
					if mode == "close" {
						ctx, cancel := context.WithTimeout(t.Context(), time.Second)
						err := d.Close(ctx)
						cancel()
						if err != nil {
							t.Fatal("idle point cursor prevented Close", err)
						}
					} else if mode == "cancel" {
						cancel()
					} else if mode == "break" {
						break
					}
				}
				break
			}
			if rows != 1 {
				t.Fatal("unexpected rows before stopping", rows)
			}
			assertNoWindowPins(t, d)
		})
	}
}

func TestPointDeleteReadErrorReleasesWindowPin(t *testing.T) {
	d, at := pointDeleteFixture(t, 1000)
	if err := d.Delete(t.Context(), DeleteOptions{Table: "t"}); err != nil {
		t.Fatal(err)
	}
	meta := identifyID("t", d.state.resolveTable("t"), nil)
	if err := d.db().Update(func(tx *namespaceTxn) error {
		return tx.Set([]byte(pointTombstoneKey(meta.Key, d.clock.encode(at.Add(900*time.Second)))), []byte{0xc1})
	}); err != nil {
		t.Fatal(err)
	}
	r, err := d.Query(t.Context(), &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Collect(); err == nil {
		t.Fatal("corrupt later tombstone page did not report an error")
	}
	assertNoWindowPins(t, d)
}

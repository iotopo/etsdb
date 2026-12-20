package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func corruptScalarField(t *testing.T, db *Database, at time.Time, field string) {
	t.Helper()
	schema, err := db.Schema(t.Context(), "t")
	if err != nil {
		t.Fatal(err)
	}
	var id uint32
	for _, f := range schema {
		if f.Name == field {
			id = f.ID
		}
	}
	meta := identifyID("t", db.state.resolveTable("t"), nil)
	base := windowBase(meta.Key, windowStart(db.clock.encode(at), db.state.windowTicks))
	prefix := fmt.Sprintf("d/%s/%s/", base, orderTick(db.clock.encode(at)))
	if err := db.db().Update(func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.Reverse, opts.PrefetchValues = true, false
		it := tx.NewIterator(opts)
		defer it.Close()
		it.Seek(prefixEnd([]byte(prefix)))
		if !it.ValidForPrefix([]byte(prefix)) {
			return fmt.Errorf("scalar row missing")
		}
		key := it.Item().KeyCopy(nil)
		blob, err := it.Item().ValueCopy(nil)
		if err != nil {
			return err
		}
		off := 1
		count, n := binary.Uvarint(blob[off:])
		off += n
		for range count {
			fieldID, n := binary.Uvarint(blob[off:])
			off += n
			size, n := binary.Uvarint(blob[off:])
			off += n
			if fieldID == uint64(id) {
				blob[off] = 0xff // Invalid scalar kind, with intact length framing.
				return tx.Set(key, blob)
			}
			off += int(size)
		}
		return fmt.Errorf("field missing")
	}); err != nil {
		t.Fatal(err)
	}
}

func TestWriteFieldMergeScalarProjectionPerTimestamp(t *testing.T) {
	db := columnTestStore(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Cross the scalar page boundary, leaving most timestamps untouched.
	for i := 0; i < 300; i++ {
		if err := db.Write(ctx, "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"a": 1, "b": 2}); err != nil {
			t.Fatal(err)
		}
	}
	corruptScalarField(t, db, at, "a")
	corruptScalarField(t, db, at.Add(150*time.Second), "a")
	if err := db.WriteBatch(ctx, []Record{
		{Table: "t", Timestamp: at, Fields: map[string]any{"a": 10}},
		{Table: "t", Timestamp: at.Add(299 * time.Second), Fields: map[string]any{"b": 20}},
	}); err != nil {
		t.Fatal("decoded an overwritten field or an untouched timestamp", err)
	}
	// Repair the untouched corrupt value before querying the whole window.
	if err := db.Write(ctx, "t", nil, at.Add(150*time.Second), map[string]any{"a": 30}); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 10, "b": 2})
	requireSampleFields(t, db, "t", nil, at.Add(150*time.Second), map[string]any{"a": 30, "b": 2})
	requireSampleFields(t, db, "t", nil, at.Add(299*time.Second), map[string]any{"a": 1, "b": 20})
	if err := db.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 10, "b": 2})
	requireSampleFields(t, db, "t", nil, at.Add(150*time.Second), map[string]any{"a": 30, "b": 2})
	requireSampleFields(t, db, "t", nil, at.Add(299*time.Second), map[string]any{"a": 1, "b": 20})
}

func TestWriteFieldMergeScalarNeededFieldRollback(t *testing.T) {
	db := columnTestStore(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := db.Write(ctx, "t", nil, at, map[string]any{"a": 1, "b": 2}); err != nil {
		t.Fatal(err)
	}
	corruptScalarField(t, db, at, "b")
	if err := db.WriteBatch(ctx, []Record{
		{Table: "t", Timestamp: at, Fields: map[string]any{"a": 10}},
		{Table: "uncommitted", Timestamp: at, Fields: map[string]any{"new": 3}},
	}); err == nil {
		t.Fatal("ignored corrupt retained field")
	}
	if db.state.resolveTable("uncommitted") != "" {
		t.Fatal("failed merge published a table")
	}
	if err := db.Write(ctx, "t", nil, at, map[string]any{"b": 40}); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 1, "b": 40})
}

func mergeTestWindow(t *testing.T, db *Database, at time.Time) (string, windowManifest) {
	t.Helper()
	meta := identifyID("t", db.state.resolveTable("t"), nil)
	base := windowBase(meta.Key, windowStart(db.clock.encode(at), db.state.windowTicks))
	var manifest windowManifest
	if err := db.db().View(func(tx *namespaceTxn) error { return getObject(tx, "w/"+base, &manifest) }); err != nil {
		t.Fatal(err)
	}
	return base, manifest
}

func TestWriteFieldMergeNonoverlappingRowsSkipHistory(t *testing.T) {
	db := columnTestStore(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 15, 0, 0, time.UTC)
	if err := db.WriteBatch(ctx, []Record{
		{Table: "t", Timestamp: at, Fields: map[string]any{"a": 1, "b": 2}},
		{Table: "t", Timestamp: at.Add(time.Second), Fields: map[string]any{"a": 3}},
	}); err != nil {
		t.Fatal(err)
	}
	base, _ := mergeTestWindow(t, db, at)
	// A malformed historical key proves that append/prepend do not even enter
	// the pending-run metadata scan. Remove it before checking existing points.
	poison := []byte("p/" + base + "/not-a-run")
	if err := db.db().Update(func(tx *namespaceTxn) error { return tx.Set(poison, []byte{0}) }); err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBatch(ctx, []Record{
		{Table: "t", Timestamp: at.Add(-time.Second), Fields: map[string]any{"a": 4}},
		{Table: "t", Timestamp: at.Add(2 * time.Second), Fields: map[string]any{"a": 5}},
	}); err != nil {
		t.Fatal("nonoverlapping rows scanned history", err)
	}
	if err := db.db().Update(func(tx *namespaceTxn) error { return tx.Delete(poison) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Write(ctx, "t", nil, at.Add(2*time.Second), map[string]any{"b": 6}); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 1, "b": 2})
	requireSampleFields(t, db, "t", nil, at.Add(-time.Second), map[string]any{"a": 4})
	requireSampleFields(t, db, "t", nil, at.Add(2*time.Second), map[string]any{"a": 5, "b": 6})
}

func TestWriteFieldMergeLegacyBoundsAcrossStorageAndReopen(t *testing.T) {
	for _, storage := range []string{"scalar", "packed", "compacted", "mixed"} {
		for _, negative := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/negative=%v", storage, negative), func(t *testing.T) {
				db := columnTestStore(t)
				ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 15, 0, 0, time.UTC)
				if negative {
					at = time.Unix(-30, 0).UTC()
				}
				batch := []Record{
					{Table: "t", Timestamp: at, Fields: map[string]any{"a": 1, "b": 2}},
					{Table: "t", Timestamp: at.Add(2 * time.Second), Fields: map[string]any{"a": 3, "b": 4}},
				}
				if storage == "scalar" {
					for _, r := range batch {
						if err := db.Write(ctx, r.Table, nil, r.Timestamp, r.Fields); err != nil {
							t.Fatal(err)
						}
					}
				} else if err := db.WriteBatch(ctx, batch); err != nil {
					t.Fatal(err)
				}
				if storage == "compacted" || storage == "mixed" {
					if err := db.Compact(ctx); err != nil {
						t.Fatal(err)
					}
				}
				last := at.Add(2 * time.Second)
				if storage == "mixed" {
					if err := db.Write(ctx, "t", nil, at.Add(time.Second), map[string]any{"a": 5, "b": 6}); err != nil {
						t.Fatal(err)
					}
					if err := db.WriteBatch(ctx, []Record{
						{Table: "t", Timestamp: at.Add(3 * time.Second), Fields: map[string]any{"a": 7}},
						{Table: "t", Timestamp: at.Add(5 * time.Second), Fields: map[string]any{"a": 8}},
					}); err != nil {
						t.Fatal(err)
					}
					last = at.Add(5 * time.Second)
				}
				base, m := mergeTestWindow(t, db, at)
				// Missing bounds are how an unchanged pre-upgrade v9 window opens.
				m.BoundsKnown, m.MinTime, m.MaxTime = false, 0, 0
				if err := db.db().Update(func(tx *namespaceTxn) error { return putObject(tx, "w/"+base, m) }); err != nil {
					t.Fatal(err)
				}
				root := db.owner.root
				if err := db.Close(ctx); err != nil {
					t.Fatal(err)
				}
				var err error
				db, err = openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close(context.Background())
				if err := db.Write(ctx, "t", nil, last.Add(time.Second), map[string]any{"a": 9}); err != nil {
					t.Fatal(err)
				}
				_, m = mergeTestWindow(t, db, at)
				if !m.BoundsKnown || m.MinTime != db.clock.encode(at) || m.MaxTime != db.clock.encode(last.Add(time.Second)) {
					t.Fatalf("legacy bounds not captured: %+v", m)
				}
				if err := db.WriteBatch(ctx, []Record{
					{Table: "t", Timestamp: at, Fields: map[string]any{"a": 10}},
					{Table: "t", Timestamp: last.Add(time.Second), Fields: map[string]any{"b": 11}},
					{Table: "t", Timestamp: at.Add(-time.Second), Fields: map[string]any{"a": 12}},
				}); err != nil {
					t.Fatal(err)
				}
				requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 10, "b": 2})
				requireSampleFields(t, db, "t", nil, last.Add(time.Second), map[string]any{"a": 9, "b": 11})
				requireSampleFields(t, db, "t", nil, at.Add(-time.Second), map[string]any{"a": 12})
				if err := db.Compact(ctx); err != nil {
					t.Fatal(err)
				}
				requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 10, "b": 2})
			})
		}
	}
}

func TestWriteFieldMergeLegacyEmptyWindowBounds(t *testing.T) {
	db := columnTestStore(t)
	ctx, at := t.Context(), time.Unix(0, 0).UTC()
	if err := db.Write(ctx, "t", nil, at, map[string]any{"a": 1, "b": 2}); err != nil {
		t.Fatal(err)
	}
	if err := db.Truncate(ctx, TruncateOptions{Since: &at, Until: new(at.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	base, m := mergeTestWindow(t, db, at)
	m.BoundsKnown = false
	if err := db.db().Update(func(tx *namespaceTxn) error { return putObject(tx, "w/"+base, m) }); err != nil {
		t.Fatal(err)
	}
	if err := db.Write(ctx, "t", nil, at, map[string]any{"a": 3}); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 3})
	_, m = mergeTestWindow(t, db, at)
	if !m.BoundsKnown || m.MinTime != 0 || m.MaxTime != 0 {
		t.Fatal("zero timestamp bounds lost", m)
	}
}

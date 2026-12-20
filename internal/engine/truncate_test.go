package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestTruncatePreservesSchemaAndReplacesInstance(t *testing.T) {
	for _, compact := range []bool{false, true} {
		name := "delta"
		if compact {
			name = "compacted"
		}
		t.Run(name, func(t *testing.T) {
			d := newSingleTestDatabase(t)
			ctx := t.Context()
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			tags := map[string]string{"device": "a"}
			if err := d.WriteBatch(ctx, []Record{
				{Table: "t", Tags: tags, Timestamp: at, Fields: map[string]any{"v": 1, "label": "old"}},
				{Table: "t", Tags: tags, Timestamp: at.Add(2 * time.Hour), Fields: map[string]any{"v": 2}},
				{Table: "t", Tags: map[string]string{"device": "b"}, Timestamp: at, Fields: map[string]any{"v": 3}},
			}); err != nil {
				t.Fatal(err)
			}
			if compact {
				if err := d.Compact(ctx); err != nil {
					t.Fatal(err)
				}
			}
			old, err := d.Get(t.Context(), "t", tags)
			if err != nil {
				t.Fatal(err)
			}
			schema, err := d.Schema(ctx, "t")
			if err != nil {
				t.Fatal(err)
			}
			oldID, databaseID := d.state.resolveTable("t"), d.InstanceID()
			// Lazy results bind their table incarnation when prepared. Neither
			// old rows nor new rows may leak through this old query after clear.
			stream, err := d.Query(ctx, &Query{Table: "t"})
			if err != nil {
				t.Fatal(err)
			}
			sample := RecoverySample{Database: d.Name(), DatabaseInstance: databaseID, Table: "t", TableInstance: oldID, Tags: old.Tags, Timestamp: old.Timestamp, Fields: old.Fields}
			if err = d.Truncate(ctx, TruncateOptions{Tables: []string{"t"}}); err != nil {
				t.Fatal(err)
			}
			newID := d.state.resolveTable("t")
			if newID == "" || newID == oldID || d.InstanceID() != databaseID {
				t.Fatal("unexpected database/table identity", databaseID, oldID, newID)
			}
			if got, err := d.Schema(ctx, "t"); err != nil || !reflect.DeepEqual(got, schema) {
				t.Fatal("schema changed", got, schema, err)
			}
			for _, query := range []*Query{
				{Table: "t"},
				{Table: "t", Tags: tags},
				{Table: "t", SeriesID: old.SeriesID},
				{Table: "t", Fields: []QueryField{{Name: "v"}}},
				{Table: "t", Since: &at, Until: new(at.Add(3 * time.Hour)), Interval: time.Hour, Fields: []QueryField{{Name: "v", Aggregate: AggregateSum}}},
			} {
				if n, err := d.Count(ctx, query); err != nil || n != 0 {
					t.Fatal("old samples visible to count", query, n, err)
				}
				r, err := d.Query(ctx, query)
				if err != nil {
					t.Fatal(err)
				}
				collected, err := r.Collect()
				if err != nil || len(collected.Series) != 0 {
					t.Fatal("old samples visible to query", collected, err)
				}
			}
			if _, err := d.Get(t.Context(), "t"); !errors.Is(err, ErrNotFound) {
				t.Fatal("old latest sample visible", err)
			}
			if _, err := d.GetAt(t.Context(), "t", at); !errors.Is(err, ErrNotFound) {
				t.Fatal("old historical sample visible", err)
			}
			if results, err := d.recoverMissing(ctx, databaseID, "", "", []RecoverySample{sample}); err != nil || len(results) != 1 || results[0].Reason != "table_instance_mismatch" {
				t.Fatal("recovery resurrected truncated instance", results, err)
			}
			if err := d.Write(ctx, "t", tags, at, map[string]any{"v": "wrong type"}); !errors.Is(err, ErrFieldTypeConflict) {
				t.Fatal("schema no longer enforces field types", err)
			}
			if err := d.Write(ctx, "t", tags, at, map[string]any{"v": 99}); err != nil {
				t.Fatal(err)
			}
			fresh, err := d.Get(t.Context(), "t", tags)
			if err != nil || fresh.SeriesID == old.SeriesID || fresh.Fields["v"].I != 99 || len(fresh.Fields) != 1 {
				t.Fatal("new generation mixed with old fields", fresh, err)
			}
			if collected, err := stream.Collect(); err != nil || len(collected.Series) != 0 {
				t.Fatal("old query rebound to replacement instance", collected, err)
			}
			if err := d.Compact(ctx); err != nil {
				t.Fatal(err)
			}
			// No point tombstones or deletion task are needed. The old table's
			// schema, series and samples are retained as recovery evidence.
			if err := d.db().View(func(tx *namespaceTxn) error {
				for _, key := range []string{"_sample_delete_task", pointTombstoneKey(old.SeriesID, d.clock.encode(at))} {
					if _, err := tx.Get([]byte(key)); !errors.Is(err, badger.ErrKeyNotFound) {
						t.Fatalf("unexpected sample deletion key %q: %v", key, err)
					}
				}
				for _, key := range [][]byte{schemaKey(oldID), []byte(metadataKey(old.SeriesID)), []byte(dropKey(oldID))} {
					if _, err := tx.Get(key); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			root := d.owner.root
			if err := d.Close(ctx); err != nil {
				t.Fatal(err)
			}
			reopened, err := openTestDatabase(root, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close(context.Background())
			if reopened.state.resolveTable("t") != newID {
				t.Fatal("replacement identity not durable")
			}
			if n, err := reopened.Count(ctx, &Query{Table: "t"}); err != nil || n != 1 {
				t.Fatal("reopen resurrected old data", n, err)
			}
			if got, err := reopened.Schema(ctx, "t"); err != nil || !reflect.DeepEqual(got, schema) {
				t.Fatal("schema not durable", got, err)
			}
			if err := reopened.Delete(ctx, DeleteOptions{Table: "t"}); err != nil {
				t.Fatal(err)
			}
			if n, err := reopened.Count(ctx, &Query{Table: "t"}); err != nil || n != 0 {
				t.Fatal("delete failed on replacement instance", n, err)
			}
		})
	}
}

func TestTruncateSelectionAndIsolation(t *testing.T) {
	s := lifecycleStore(t)
	a, b := mustDatabase(t, s, "a"), mustDatabase(t, s, "b")
	ctx, at := t.Context(), time.Now()
	for _, d := range []*Database{a, b} {
		if err := d.WriteBatch(ctx, []Record{{Table: "t", Timestamp: at}, {Table: "u", Timestamp: at}}); err != nil {
			t.Fatal(err)
		}
	}
	oldU := a.state.resolveTable("u")
	if err := a.Truncate(ctx, TruncateOptions{Tables: []string{"t", "t", "missing"}}); err != nil {
		t.Fatal(err)
	}
	if a.state.resolveTable("missing") != "" || a.state.resolveTable("u") != oldU || len(a.state.tables.dropped) != 1 {
		t.Fatal("wrong target selection")
	}
	if n, err := a.Count(ctx, &Query{Table: "u"}); err != nil || n != 1 {
		t.Fatal("unselected table cleared", n, err)
	}
	if err := a.Truncate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"t", "u"} {
		if n, err := a.Count(ctx, &Query{Table: table}); err != nil || n != 0 {
			t.Fatal("all-tables clear missed data", table, n, err)
		}
		if n, err := b.Count(ctx, &Query{Table: table}); err != nil || n != 1 {
			t.Fatal("clear escaped database", table, n, err)
		}
	}
	empty := mustDatabase(t, s, "empty")
	version := ReplicationPosition(s)
	for _, err := range []error{empty.Truncate(ctx), empty.Truncate(ctx, TruncateOptions{Since: &at}), empty.Truncate(ctx, TruncateOptions{Tables: []string{"missing"}}), a.Truncate(ctx, TruncateOptions{Tables: []string{"missing"}})} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if ReplicationPosition(s) != version {
		t.Fatal("no-op clear wrote metadata")
	}
	sys, err := s.Database(ctx, internalDatabaseName)
	if err != nil {
		t.Fatal(err)
	}
	if err := sys.Truncate(ctx); !errors.Is(err, ErrSystemDatabase) {
		t.Fatal("cleared system database", err)
	}
}

func TestTruncateAtomicRollback(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Now()
	if err := d.WriteBatch(ctx, []Record{{Table: "a", Timestamp: at}, {Table: "b", Timestamp: at}}); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{"a": d.state.resolveTable("a"), "b": d.state.resolveTable("b")}
	// The first table can rotate, but the second exhausts the ID counter.
	// None of the first table's metadata may become visible or durable.
	if err := d.db().Update(func(tx *namespaceTxn) error {
		return tx.Set([]byte("_table_id"), binary.BigEndian.AppendUint64(nil, math.MaxUint64-1))
	}); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(ctx); err == nil {
		t.Fatal("expected table ID exhaustion")
	}
	if len(d.state.tables.dropped) != 0 {
		t.Fatal("failed transaction published dropped instances")
	}
	for name, id := range ids {
		if d.state.resolveTable(name) != id {
			t.Fatal("failed transaction published a new instance", name)
		}
		if n, err := d.Count(ctx, &Query{Table: name}); err != nil || n != 1 {
			t.Fatal("failed transaction cleared data", name, n, err)
		}
	}
	if err := d.db().View(func(tx *namespaceTxn) error {
		for name, id := range ids {
			var record tableRecord
			item, err := tx.Get([]byte(tableKey(name)))
			if err != nil {
				return err
			}
			if err := item.Value(func(b []byte) error { return json.Unmarshal(b, &record) }); err != nil {
				return err
			}
			if record.ID != id {
				t.Fatal("partial catalog commit", name, record)
			}
			if _, err := tx.Get([]byte(dropKey(id))); !errors.Is(err, badger.ErrKeyNotFound) {
				t.Fatal("partial tombstone commit", err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTruncateValidationAndAccess(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	ctx, at := t.Context(), time.Now()
	if err := d.Write(ctx, "t", nil, at, nil); err != nil {
		t.Fatal(err)
	}
	id := d.state.resolveTable("t")
	for _, names := range [][]string{{""}, {"t", ""}} {
		if err := d.Truncate(ctx, TruncateOptions{Tables: names}); err == nil || d.state.resolveTable("t") != id {
			t.Fatal("empty name allowed/partially applied", names, err)
		}
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := d.Truncate(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	leave, err := d.changes.enter(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	defer leave()
	waiting, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := d.Truncate(waiting); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("clear ignored cancellation while waiting for writes", err)
	}
	leave()
	s.businessBlocked.Store(true)
	if err := d.Truncate(ctx); !errors.Is(err, ErrReplicaAccess) {
		t.Fatal("replica accepted clear", err)
	}
	s.businessBlocked.Store(false)
	d.state.deletePending.Store(true)
	if err := d.Truncate(ctx); !errors.Is(err, ErrDeleteInProgress) {
		t.Fatal("clear bypassed pending sample delete", err)
	}
	d.state.deletePending.Store(false)
	if d.state.resolveTable("t") != id {
		t.Fatal("rejected clear changed identity")
	}
	if err := s.DropDatabase(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(ctx); !errors.Is(err, ErrDatabaseDropped) {
		t.Fatal("dropped database handle cleared data", err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Truncate(ctx); !errors.Is(err, ErrClosed) {
		t.Fatal("closed database accepted clear", err)
	}
}

func TestConcurrentTruncateAndWrite(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Now()
	done := make(chan error, 2)
	go func() {
		for i := 0; i < 30; i++ {
			if err := d.WriteBatch(ctx, []Record{{Table: "a", Timestamp: at.Add(time.Duration(i))}, {Table: "b", Timestamp: at.Add(time.Duration(i))}}); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	go func() {
		for i := 0; i < 30; i++ {
			if err := d.Truncate(ctx); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("truncate/write deadlock")
		}
	}
	if err := d.Truncate(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		if n, err := d.Count(ctx, &Query{Table: name}); err != nil || n != 0 {
			t.Fatal("old writes survived final truncate", name, n, err)
		}
		if err := d.Write(ctx, name, nil, at, nil); err != nil {
			t.Fatal(err)
		}
		if n, err := d.Count(ctx, &Query{Table: name}); err != nil || n != 1 {
			t.Fatal("write after truncate failed", name, n, err)
		}
	}
}

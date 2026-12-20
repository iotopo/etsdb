package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestPointTombstoneSurvivesCompactionAndAbsentWrite(t *testing.T) {
	d := singleDatabaseTestStore(t, 1)
	at := time.Now().UTC().Truncate(time.Hour)
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 1}); e != nil {
		t.Fatal(e)
	}
	end := at.Add(time.Minute)
	if e := d.Delete(t.Context(), DeleteOptions{Table: "t", Since: &at, Until: &end}); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e := d.db().View(func(tx *namespaceTxn) error {
		_, e := tx.Get([]byte("_delete_dirty"))
		if !errors.Is(e, badger.ErrKeyNotFound) {
			return errors.New("delete dirty marker was not cleared after compaction")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	n := 0
	if e := d.db().View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek([]byte("x/")); it.ValidForPrefix([]byte("x/")); it.Next() {
			n++
		}
		return nil
	}); e != nil || n != 1 {
		t.Fatal(n, e)
	}
	missing := at.Add(time.Second)
	if e := d.Write(t.Context(), "t", nil, missing, map[string]any{"v": 2}); e != nil {
		t.Fatal(e)
	}
	if n, e := d.Count(t.Context(), &Query{Table: "t"}); e != nil || n != 1 {
		t.Fatal(n, e)
	}
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 3}); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	root := d.owner.root
	if e := d.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	r, e := openTestDatabase(root, Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	if n, e := r.Count(t.Context(), &Query{Table: "t"}); e != nil || n != 2 {
		t.Fatal(n, e)
	}
}
func TestPendingSampleDeletionRecoversBeforeOpen(t *testing.T) {
	d := singleDatabaseTestStore(t, 1)
	at := time.Now()
	if e := d.Write(t.Context(), "t", nil, at, nil); e != nil {
		t.Fatal(e)
	}
	task := sampleDeleteTask{Options: DeleteOptions{Table: "t"}, TableID: d.state.resolveTable("t"), From: d.clock.encode(at), To: d.clock.encode(at)}
	if e := d.db().Update(func(tx *namespaceTxn) error { return putObject(tx, "_sample_delete_task", task) }); e != nil {
		t.Fatal(e)
	}
	d.state.deletePending.Store(true)
	if e := d.Write(t.Context(), "t", nil, at, nil); !errors.Is(e, ErrDeleteInProgress) {
		t.Fatal(e)
	}
	if _, e := d.Count(t.Context(), &Query{Table: "t"}); !errors.Is(e, ErrDeleteInProgress) {
		t.Fatal(e)
	}
	root := d.owner.root
	if e := d.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	r, e := openTestDatabase(root, Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	if n, e := r.Count(t.Context(), &Query{Table: "t"}); e != nil || n != 0 {
		t.Fatal(n, e)
	}
}

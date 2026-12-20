package engine

import (
	"context"
	"errors"
	"iter"
	"reflect"
	"testing"
	"time"
)

func TestListTables(t *testing.T) {
	ctx := context.Background()
	s := lifecycleStore(t)
	db := mustDatabase(t, s, "app")
	if names, err := db.ListTables(ctx); err != nil || len(names) != 0 {
		t.Fatalf("empty database tables=%v err=%v", names, err)
	}
	at := time.Now().UTC()
	if err := db.WriteBatch(ctx, []Record{
		{Table: "z/table", Timestamp: at, Fields: map[string]any{"v": 1}},
		{Table: "a", Timestamp: at, Fields: map[string]any{"v": 2}},
	}); err != nil {
		t.Fatal(err)
	}
	want := []string{"a", "z/table"}
	if names, err := db.ListTables(ctx); err != nil || !reflect.DeepEqual(names, want) {
		t.Fatalf("database tables=%v err=%v, want %v", names, err, want)
	}
	if err := db.DropTable(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if names, err := db.ListTables(ctx); err != nil || !reflect.DeepEqual(names, []string{"z/table"}) {
		t.Fatalf("after drop tables=%v err=%v", names, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := db.ListTables(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled listing error=%v", err)
	}
	if _, err := s.Database(ctx, "missing"); !errors.Is(err, ErrNotExist) {
		t.Fatalf("missing database lookup error=%v", err)
	}
}

func TestTableListPagesAndIterator(t *testing.T) {
	ctx := context.Background()
	s := lifecycleStore(t)
	db := mustDatabase(t, s, "pages")
	var records []Record
	for _, name := range []string{"plant/a-temp", "plant/b-temp", "plant/c-humidity", "other/temp"} {
		records = append(records, Record{Table: name, Timestamp: time.Now(), Fields: map[string]any{"v": 1}})
	}
	if err := db.WriteBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	opts := TableListOptions{Prefix: "plant/", Contains: "temp", Limit: 1}
	var got []string
	for {
		page, err := db.ListTablesPage(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, page.Tables...)
		if page.Next == "" {
			break
		}
		opts.Cursor = page.Next
	}
	if want := []string{"plant/a-temp", "plant/b-temp"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("paged tables=%v, want %v", got, want)
	}
	page, err := db.ListTablesPage(ctx, TableListOptions{Prefix: "plant/", Order: TableOrderDesc, Limit: 2})
	if err != nil || !reflect.DeepEqual(page.Tables, []string{"plant/c-humidity", "plant/b-temp"}) || page.Next == "" {
		t.Fatalf("descending page=%+v err=%v", page, err)
	}
	descCursor := page.Next
	page, err = db.ListTablesPage(ctx, TableListOptions{Prefix: "plant/", Order: TableOrderDesc, Limit: 2, Cursor: page.Next})
	if err != nil || !reflect.DeepEqual(page.Tables, []string{"plant/a-temp"}) || page.Next != "" {
		t.Fatal(err)
	}
	if _, err := db.ListTablesPage(ctx, TableListOptions{Prefix: "other/", Cursor: descCursor}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("mismatched cursor error=%v", err)
	}
	forged := encodeTableListCursor(tableListCursor{
		Version: 1, Database: db.InstanceID(), Prefix: "plant/", Order: TableOrderAsc, Last: "other/z",
	})
	if _, err := db.ListTablesPage(ctx, TableListOptions{Prefix: "plant/", Cursor: forged}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("out-of-prefix cursor position error=%v", err)
	}

	// Cursor encoding must preserve arbitrary table-name bytes exactly.
	oddName := string([]byte{'p', 'l', 'a', 'n', 't', '/', 0xff})
	encoded := encodeTableListCursor(tableListCursor{
		Version: 1, Database: db.InstanceID(), Prefix: "plant/", Order: TableOrderAsc, Last: oddName,
	})
	decoded, err := decodeTableListCursor(encoded, TableListOptions{Prefix: "plant/", Order: TableOrderAsc}, db.InstanceID())
	if err != nil || decoded.Last != oddName {
		t.Fatalf("cursor round trip last=%q err=%v", decoded.Last, err)
	}
	var iterated []string
	for name, err := range db.IterTables(ctx, TableListOptions{Prefix: "plant/", Limit: 1}) {
		if err != nil {
			t.Fatal(err)
		}
		iterated = append(iterated, name)
	}
	if want := []string{"plant/a-temp", "plant/b-temp", "plant/c-humidity"}; !reflect.DeepEqual(iterated, want) {
		t.Fatalf("iterated=%v, want %v", iterated, want)
	}
	var stopped iter.Seq2[string, error] = db.IterTables(ctx, TableListOptions{})
	count := 0
	for _, err := range stopped {
		if err != nil {
			t.Fatal(err)
		}
		count++
		break
	}
	if count != 1 {
		t.Fatalf("early stop yielded %d values", count)
	}
}

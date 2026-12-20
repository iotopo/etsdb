package engine

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func requireSampleFields(t *testing.T, db *Database, table string, tags map[string]string, at time.Time, fields map[string]any) {
	t.Helper()
	want, err := point.FieldsFromValues(fields)
	if err != nil {
		t.Fatal(err)
	}
	got, err := db.GetAt(t.Context(), table, at, tags)
	if err != nil || !got.Timestamp.Equal(at.Truncate(db.TimestampResolution())) || !reflect.DeepEqual(got.Fields, want) {
		t.Fatalf("sample at %s: got=%+v want=%+v err=%v", at, got, want, err)
	}
}

func TestWriteFieldMergeAcrossStorageAndReopen(t *testing.T) {
	for _, storage := range []string{"scalar", "packed", "compacted"} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch=%v", storage, batch), func(t *testing.T) {
				db := columnTestStore(t)
				ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				tags := map[string]string{"device": "a", "site": "factory"}
				original := map[string]any{"n": int64(1), "ratio": 2.5, "active": true, "label": "old", "observed": at, "retained": "yes"}
				records := []Record{
					{Table: "t", Tags: tags, Timestamp: at, Fields: original},
					{Table: "t", Tags: tags, Timestamp: at.Add(time.Second), Fields: original},
					{Table: "t", Tags: tags, Timestamp: at.Add(2 * time.Second), Fields: original},
				}
				if storage == "scalar" {
					for _, r := range records {
						if err := db.Write(ctx, r.Table, r.Tags, r.Timestamp, r.Fields); err != nil {
							t.Fatal(err)
						}
					}
				} else if err := db.WriteBatch(ctx, records); err != nil {
					t.Fatal(err)
				}
				if storage == "compacted" {
					if err := db.Compact(ctx); err != nil {
						t.Fatal(err)
					}
				}
				updates := []Record{
					{Table: "t", Tags: map[string]string{"site": "factory", "device": "a"}, Timestamp: at, Fields: map[string]any{"n": 9, "added": 60}},
					{Table: "t", Tags: tags, Timestamp: at, Fields: map[string]any{"n": 0, "ratio": 0.0, "active": false, "label": "", "observed": nil, "unknown": nil}},
					{Table: "t", Tags: tags, Timestamp: at, Fields: nil},
					{Table: "t", Tags: tags, Timestamp: at.Add(2 * time.Second), Fields: map[string]any{"added": 70}},
				}
				if batch {
					if err := db.WriteBatch(ctx, updates); err != nil {
						t.Fatal(err)
					}
				} else {
					for _, r := range updates {
						if err := db.Write(ctx, r.Table, r.Tags, r.Timestamp, r.Fields); err != nil {
							t.Fatal(err)
						}
					}
				}
				check := func(db *Database) {
					t.Helper()
					requireSampleFields(t, db, "t", tags, at, map[string]any{"n": int64(0), "ratio": 0.0, "active": false, "label": "", "observed": at, "retained": "yes", "added": int64(60)})
					requireSampleFields(t, db, "t", tags, at.Add(time.Second), original)
					requireSampleFields(t, db, "t", tags, at.Add(2*time.Second), map[string]any{"n": int64(1), "ratio": 2.5, "active": true, "label": "old", "observed": at, "retained": "yes", "added": int64(70)})
					for _, reverse := range []bool{false, true} {
						q, err := db.Query(ctx, &Query{Table: "t", Reverse: reverse, Fields: []QueryField{{Name: "added"}, {Name: "retained"}}})
						if err != nil {
							t.Fatal(err)
						}
						result, err := q.Collect()
						if err != nil || len(result.Series) != 1 || len(result.Series[0].Values) != 3 {
							t.Fatal(result, err)
						}
						for i, row := range result.Series[0].Values {
							index := i
							if reverse {
								index = 2 - i
							}
							if row[2].S != "yes" || (index == 1 && row[1].Kind != point.KindNull) || (index != 1 && row[1].I != []int64{60, 0, 70}[index]) {
								t.Fatal("merged projection", row)
							}
						}
					}
				}
				check(db)
				if err := db.Compact(ctx); err != nil {
					t.Fatal(err)
				}
				check(db)
				root := db.owner.root
				if err := db.Close(ctx); err != nil {
					t.Fatal(err)
				}
				reopened, err := openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close(context.Background())
				check(reopened)
			})
		}
	}
}

func TestWriteFieldMergeWithinBatchAndPrecision(t *testing.T) {
	db, err := createTestDatabase(t.TempDir(), DatabaseOptions{Precision: PrecisionSecond}, Options{Compaction: CompactionOptions{Disabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := db.WriteBatch(t.Context(), []Record{
		{Table: "t", Timestamp: at.Add(100 * time.Millisecond), Fields: map[string]any{"a": 1, "b": 2}},
		{Table: "t", Timestamp: at.Add(500 * time.Millisecond), Fields: map[string]any{"a": 3, "b": nil, "c": "new"}},
		{Table: "t", Timestamp: at.Add(900 * time.Millisecond)},
		{Table: "t", Timestamp: at.Add(time.Second), Fields: map[string]any{"other": 4}},
		{Table: "t", Tags: map[string]string{"device": "other"}, Timestamp: at, Fields: map[string]any{"other": 5}},
		{Table: "other", Timestamp: at, Fields: map[string]any{"other": 6}},
	}); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"a": 3, "b": 2, "c": "new"})
	requireSampleFields(t, db, "t", nil, at.Add(time.Second), map[string]any{"other": 4})
	requireSampleFields(t, db, "t", map[string]string{"device": "other"}, at, map[string]any{"other": 5})
	requireSampleFields(t, db, "other", nil, at, map[string]any{"other": 6})
}

func TestWriteFieldMergeDoesNotResurrectDeletedFields(t *testing.T) {
	for _, deletion := range []string{"point", "range", "clear", "drop"} {
		for _, compact := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/compact=%v", deletion, compact), func(t *testing.T) {
				db := columnTestStore(t)
				ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				if err := db.WriteBatch(ctx, []Record{
					{Table: "t", Timestamp: at, Fields: map[string]any{"old": 7, "shared": 10}},
					{Table: "t", Timestamp: at.Add(time.Second), Fields: map[string]any{"old": 8, "shared": 20}},
				}); err != nil {
					t.Fatal(err)
				}
				if err := db.Compact(ctx); err != nil {
					t.Fatal(err)
				}
				var err error
				switch deletion {
				case "point":
					err = db.Delete(ctx, DeleteOptions{Table: "t", Since: &at, Until: new(at.Add(time.Second))})
				case "range":
					err = db.Truncate(ctx, TruncateOptions{Tables: []string{"t"}, Since: &at, Until: new(at.Add(time.Second))})
				case "clear":
					err = db.Truncate(ctx)
				case "drop":
					err = db.DropTable(ctx, "t")
				}
				if err != nil {
					t.Fatal(err)
				}
				if compact {
					if err := db.Compact(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err := db.Write(ctx, "t", nil, at, map[string]any{"new": 1, "shared": 11, "old": nil}); err != nil {
					t.Fatal(err)
				}
				requireSampleFields(t, db, "t", nil, at, map[string]any{"new": 1, "shared": 11})
				if err := db.Write(ctx, "t", nil, at, map[string]any{"extra": 2}); err != nil {
					t.Fatal(err)
				}
				if err := db.Compact(ctx); err != nil {
					t.Fatal(err)
				}
				requireSampleFields(t, db, "t", nil, at, map[string]any{"new": 1, "shared": 11, "extra": 2})
			})
		}
	}
}

func TestWriteFieldMergeConcurrentWritersAndCompaction(t *testing.T) {
	db := columnTestStore(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := db.Write(ctx, "t", nil, at, map[string]any{"seed": "retained"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, 9)
	want := map[string]any{"seed": "retained"}
	for worker := 0; worker < 8; worker++ {
		for round := 0; round < 4; round++ {
			want[fmt.Sprintf("f%d_%d", worker, round)] = worker*10 + round
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for round := 0; round < 4; round++ {
				if err := db.Write(ctx, "t", nil, at, map[string]any{fmt.Sprintf("f%d_%d", worker, round): worker*10 + round}); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for range 8 {
			if err := db.Compact(ctx); err != nil {
				errs <- err
				return
			}
		}
	}()
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := db.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, want)
}

func TestWriteFieldMergeReadFailureRollsBackBatch(t *testing.T) {
	db := columnTestStore(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := db.Write(ctx, "t", nil, at, map[string]any{"old": 1}); err != nil {
		t.Fatal(err)
	}
	if err := db.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	corruptPackedFields(t, db, at)
	if err := db.WriteBatch(ctx, []Record{
		{Table: "uncommitted", Timestamp: at, Fields: map[string]any{"v": 1}},
		{Table: "t", Timestamp: at, Fields: map[string]any{"new": 2}},
	}); err == nil {
		t.Fatal("ignored corrupt field needed for merge")
	}
	if db.state.resolveTable("uncommitted") != "" {
		t.Fatal("failed batch published a table")
	}
	if schema, err := db.Schema(ctx, "t"); err != nil || len(schema) != 1 || schema[0].Name != "old" {
		t.Fatal("failed batch published schema", schema, err)
	}
	// Supplying every field must still allow replacing damaged old values.
	if err := db.Write(ctx, "t", nil, at, map[string]any{"old": 3}); err != nil {
		t.Fatal(err)
	}
	requireSampleFields(t, db, "t", nil, at, map[string]any{"old": 3})
}

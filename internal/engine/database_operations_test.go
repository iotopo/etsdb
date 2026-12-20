package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestDatabaseOperationsIsolation(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	a := mustDatabase(t, s, "a")
	b := mustDatabase(t, s, "b")
	at := time.Now().UTC().Truncate(time.Second)
	tags := map[string]string{"device": "one"}
	if err := a.Write(ctx, "t", tags, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if err := a.WriteBatch(ctx, []Record{
		{Table: "t", Tags: tags, Timestamp: at.Add(time.Second), Fields: map[string]any{"v": 2}},
		{Table: "t", Tags: map[string]string{"device": "two"}, Timestamp: at, Fields: map[string]any{"v": 3}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.Write(ctx, "t", tags, at, map[string]any{"v": "separate schema"}); err != nil {
		t.Fatal(err)
	}
	latest, err := a.Get(ctx, "t", tags)
	if err != nil || latest.Fields["v"].I != 2 {
		t.Fatalf("latest=%+v err=%v", latest, err)
	}
	previous, err := a.GetAt(ctx, "t", at, tags)
	if err != nil || previous.Fields["v"].I != 1 {
		t.Fatalf("previous=%+v err=%v", previous, err)
	}
	other, err := b.Get(ctx, "t", tags)
	if err != nil || other.Fields["v"].S != "separate schema" {
		t.Fatalf("other=%+v err=%v", other, err)
	}
	q := &Query{Table: "t", Tags: tags}
	result, err := a.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	var rows int64
	for series, err := range result.Series {
		if err != nil {
			t.Fatal(err)
		}
		for _, err := range series.Rows {
			if err != nil {
				t.Fatal(err)
			}
			rows++
		}
	}
	if n, err := a.Count(ctx, q); err != nil || n != 2 || rows != n {
		t.Fatalf("rows=%d count=%d err=%v", rows, n, err)
	}
	if schema, err := a.Schema(ctx, "t"); err != nil || len(schema) != 1 || schema[0].Name != "v" {
		t.Fatalf("schema=%+v err=%v", schema, err)
	}
	stats := a.Stats()
	if stats.ID != a.ID() || stats.Operations["write"].RequestsTotal != 1 || stats.Operations["write_batch"].RequestsTotal != 1 {
		t.Fatalf("stats=%+v", stats)
	}
	if err := a.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Delete(ctx, DeleteOptions{Table: "t", Tags: tags, Since: &at, Until: new(at.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	if n, err := a.Count(ctx, q); err != nil || n != 1 {
		t.Fatalf("after delete: count=%d err=%v", n, err)
	}
	if err := a.DropTable(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Get(ctx, "t"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("dropped table: %v", err)
	}
	if _, err := b.Get(ctx, "t"); err != nil {
		t.Fatalf("drop escaped namespace: %v", err)
	}
}

func TestDatabaseOperationsLookupAndRecreation(t *testing.T) {
	ctx := t.Context()
	s := lifecycleStore(t)
	at := time.Now().UTC()
	if _, err := s.Database(ctx, "missing"); !errors.Is(err, ErrNotExist) {
		t.Fatal(err)
	}
	old := mustDatabase(t, s, "app")
	if err := s.DropDatabase(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	fresh := mustDatabase(t, s, "app")
	if err := old.Write(ctx, "t", nil, at, nil); !errors.Is(err, ErrDatabaseDropped) {
		t.Fatalf("old handle still works: %v", err)
	}
	if err := fresh.Write(ctx, "t", nil, at, map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	if reopened, err := s.Database(ctx, "app"); err != nil || reopened != fresh || reopened.ID() == old.ID() {
		t.Fatalf("fresh database=%v err=%v", reopened, err)
	}
	sample := RecoverySample{Database: "app", DatabaseInstance: fresh.InstanceID(), Table: "t", TableInstance: fresh.state.resolveTable("t"), Timestamp: at.Add(time.Second), Fields: map[string]point.Value{"v": point.NewInt(2)}}
	if results, err := fresh.recoverMissing(ctx, old.InstanceID(), "", "", []RecoverySample{sample}); err != nil || len(results) != 1 || results[0].Reason != "database_instance_mismatch" {
		t.Fatalf("old recovery identity: %+v %v", results, err)
	}
	if results, err := RecoverMissingBatch(ctx, fresh, fresh.InstanceID(), "batch", "hash", []RecoverySample{sample}); err != nil || len(results) != 1 || results[0].Outcome != "inserted" {
		t.Fatalf("recovery: %+v %v", results, err)
	}
	if results, err := RecoverMissingBatch(ctx, fresh, fresh.InstanceID(), "batch", "hash", []RecoverySample{sample}); err != nil || len(results) != 1 || results[0].Outcome != "inserted" {
		t.Fatalf("replay: %+v %v", results, err)
	}
	if n, err := fresh.Count(ctx, &Query{Table: "t"}); err != nil || n != 2 {
		t.Fatalf("count=%d err=%v", n, err)
	}
	s.businessBlocked.Store(true)
	if _, err := s.Database(ctx, "app"); !errors.Is(err, ErrReplicaAccess) {
		t.Fatalf("replica access: %v", err)
	}
	s.businessBlocked.Store(false)
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Database(ctx, "app"); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed access: %v", err)
	}
}

func TestWriteContextCancelsWhileWaiting(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "app")
	at := time.Now()
	leave, err := d.changes.enter(t.Context(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer leave()
	batch := []Record{{Table: "t", Timestamp: at, Fields: map[string]any{"v": 1}}}
	writes := map[string]func(context.Context) error{
		"database_write": func(ctx context.Context) error { return d.Write(ctx, "t", nil, at, nil) },
		"database_batch": func(ctx context.Context) error { return d.WriteBatch(ctx, batch) },
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- write(ctx) }()
			select {
			case err := <-done:
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("write cancellation: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("write ignored its context while waiting for admission")
			}
		})
	}
	leave()
	if n, err := d.Count(t.Context(), &Query{Table: "t"}); err != nil || n != 0 {
		t.Fatalf("canceled writes committed data: count=%d err=%v", n, err)
	}
}

func TestDatabaseConfigurationAndReadContext(t *testing.T) {
	s := lifecycleStore(t)
	d, err := s.CreateDatabase(t.Context(), "app", DatabaseOptions{Precision: PrecisionMillisecond, CompressionWindow: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.SetRetention(t.Context(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if retention := d.Retention(); retention != time.Hour {
		t.Fatalf("retention=%v", retention)
	}
	if precision := d.TimestampPrecision(); precision != PrecisionMillisecond {
		t.Fatalf("precision=%v", precision)
	}
	if resolution := d.TimestampResolution(); resolution != time.Millisecond {
		t.Fatalf("resolution=%v", resolution)
	}
	if window := d.CompressionWindow(); window != time.Minute {
		t.Fatalf("window=%v", window)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := d.Get(ctx, "t"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := d.GetAt(ctx, "t", time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	if err := d.Write(ctx, "t", nil, time.Now(), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	result, err := d.Query(ctx, &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	for _, err := range result.Series {
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lazy query ignored cancellation: %v", err)
		}
		return
	}
	t.Fatal("canceled query ended without reporting cancellation")
}

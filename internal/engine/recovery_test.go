package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestRecoveryUsesExactSeriesIdentity(t *testing.T) {
	ctx := t.Context()
	s, err := Create(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	db, err := CreateDatabaseWithPrepare(ctx, s, "app", DatabaseOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	if err = db.Write(t.Context(), "t", map[string]string{"host": "a", "region": "b"}, at, map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	samples := []RecoverySample{
		{Database: "app", DatabaseInstance: db.InstanceID(), Table: "t", TableInstance: db.state.resolveTable("t"), Tags: map[string]string{"host": "a"}, Timestamp: at, Fields: map[string]point.Value{"v": point.NewInt(2)}},
		{Database: "app", DatabaseInstance: db.InstanceID(), Table: "t", TableInstance: db.state.resolveTable("t"), Timestamp: at, Fields: map[string]point.Value{"v": point.NewInt(3)}},
	}
	results, err := db.recoverMissing(ctx, db.InstanceID(), "", "", samples)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range results {
		if result.Outcome != "inserted" {
			t.Fatalf("wrong series conflict: %+v", results)
		}
	}
	count, err := db.Count(ctx, &Query{Table: "t"})
	if err != nil || count != 3 {
		t.Fatalf("count %d error %v", count, err)
	}
	replay := samples[0]
	replay.Tags = map[string]string{"region": "b", "host": "a"}
	results, err = db.recoverMissing(ctx, db.InstanceID(), "", "", []RecoverySample{replay})
	if err != nil || results[0].Reason != "new_primary_conflict" {
		t.Fatalf("tag order: %+v %v", results, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = db.recoverMissing(canceled, db.InstanceID(), "", "", samples); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation became a skip: %v", err)
	}
}

func TestRecoverMissingPreservesPrimaryAndTombstone(t *testing.T) {
	ctx := context.Background()
	store, err := Create(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(ctx)
	db, err := CreateDatabaseWithPrepare(ctx, store, "app", DatabaseOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	if err = db.Write(t.Context(), "t", nil, at, map[string]any{"v": int64(100)}); err != nil {
		t.Fatal(err)
	}
	if err = db.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"v": int64(2)}); err != nil {
		t.Fatal(err)
	}
	if err = db.Delete(ctx, DeleteOptions{Table: "t", Since: new(at.Add(time.Second)), Until: new(at.Add(2 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	instance, tableID := db.InstanceID(), db.state.resolveTable("t")
	input := []RecoverySample{
		{Database: "app", DatabaseInstance: instance, Table: "t", TableInstance: tableID, Timestamp: at, Fields: map[string]point.Value{"v": point.NewInt(1)}},
		{Database: "app", DatabaseInstance: instance, Table: "t", TableInstance: tableID, Timestamp: at.Add(time.Second), Fields: map[string]point.Value{"v": point.NewInt(2)}},
		{Database: "app", DatabaseInstance: instance, Table: "t", TableInstance: tableID, Timestamp: at.Add(2 * time.Second), Fields: map[string]point.Value{"v": point.NewInt(3)}},
	}
	got, err := db.recoverMissing(ctx, instance, "", "", input)
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Reason != "new_primary_conflict" || got[1].Reason != "new_primary_tombstone" || got[2].Outcome != "inserted" {
		t.Fatalf("unexpected recovery outcomes: %+v", got)
	}
	rows, err := db.queryPoints(&Query{Table: "t"})
	if err != nil || len(rows) != 2 || rows[0].Fields["v"].I != 100 || rows[1].Fields["v"].I != 3 {
		t.Fatalf("recovered rows=%+v err=%v", rows, err)
	}
}

func TestRecoverMissingBatchIsIdempotentAndRejectsIDReuse(t *testing.T) {
	ctx := context.Background()
	s, err := Create(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(ctx)
	db, err := CreateDatabaseWithPrepare(ctx, s, "app", DatabaseOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	if err = db.WriteBatch(t.Context(), []Record{{Table: "t", Timestamp: at.Add(time.Hour), Fields: map[string]any{"v": int64(1)}}}); err != nil {
		t.Fatal(err)
	}
	sample := RecoverySample{Database: "app", DatabaseInstance: db.InstanceID(), Table: "t", TableInstance: db.state.resolveTable("t"), Timestamp: at, Fields: map[string]point.Value{"v": point.NewInt(2)}}
	first, err := RecoverMissingBatch(ctx, db, db.InstanceID(), "batch-1", "content-1", []RecoverySample{sample})
	if err != nil || first[0].Outcome != "inserted" {
		t.Fatalf("first recovery=%+v err=%v", first, err)
	}
	replay, err := RecoverMissingBatch(ctx, db, db.InstanceID(), "batch-1", "content-1", []RecoverySample{sample})
	if err != nil || replay[0].Outcome != "inserted" {
		t.Fatalf("replayed recovery=%+v err=%v", replay, err)
	}
	if _, err = RecoverMissingBatch(ctx, db, db.InstanceID(), "batch-1", "different-content", []RecoverySample{sample}); err == nil {
		t.Fatal("batch ID reuse with different content was accepted")
	}
	count, err := db.Count(ctx, &Query{Table: "t"})
	if err != nil || count != 2 {
		t.Fatalf("sample count=%d err=%v", count, err)
	}
}

func TestRecoveryReceiptSurvivesNamespaceRecreationAndExpires(t *testing.T) {
	ctx := t.Context()
	s, err := Create(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	db, err := CreateDatabaseWithPrepare(ctx, s, "app", DatabaseOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	if err = db.Write(t.Context(), "t", nil, at, map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	recoveryID := strings.Repeat("a", 64)
	batchID := recoveryID + "-00000000000000000001:app"
	sample := RecoverySample{Database: "app", DatabaseInstance: db.InstanceID(), Table: "t", TableInstance: db.state.resolveTable("t"), Timestamp: at.Add(time.Second), Fields: map[string]point.Value{"v": point.NewInt(2)}}
	if _, err = RecoverMissingBatch(ctx, db, db.InstanceID(), batchID, "hash", []RecoverySample{sample}); err != nil {
		t.Fatal(err)
	}
	if err = s.DropDatabase(ctx, "app"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.CreateDatabase(ctx, "app", DatabaseOptions{}); err != nil {
		t.Fatal(err)
	}
	results, exists, err := RecoveryBatchReceipt(ctx, s, batchID, "hash")
	if err != nil || !exists || len(results) != 1 || results[0].Outcome != "inserted" {
		t.Fatalf("receipt %+v %v %v", results, exists, err)
	}
	if err = PruneRecoveryReceipts(ctx, s, recoveryID); err != nil {
		t.Fatal(err)
	}
	if _, exists, err = RecoveryBatchReceipt(ctx, s, batchID, "hash"); err != nil || exists {
		t.Fatalf("receipt not expired %v %v", exists, err)
	}
}

func TestRecoverySourceCutoffAndLogicalCursorAreFrozen(t *testing.T) {
	ctx := t.Context()
	s, err := Create(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	db, err := CreateDatabaseWithPrepare(ctx, s, "app", DatabaseOptions{Retention: time.Hour}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(-30 * time.Minute).Truncate(time.Second)
	if err = db.Write(t.Context(), "t", nil, at, map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	control, e := AttachReplication(ctx, s)
	if e != nil {
		t.Fatal(e)
	}
	defer control.Release()
	if e = control.SetRole(ctx, false); e != nil {
		t.Fatal(e)
	}
	view, err := FreezeRecovery(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	db.observed.Store(time.Now().Add(time.Hour).UnixNano())
	var cursor RecoveryCursor
	count := 0
	if err = WalkRecoveryFrom(ctx, s, view, RecoveryCursor{}, func(_ RecoverySample, next RecoveryCursor) error { count++; cursor = next; return nil }); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("moving cutoff changed frozen scan: %d", count)
	}
	if err = WalkRecoveryFrom(ctx, s, view, cursor, func(RecoverySample, RecoveryCursor) error {
		t.Fatal("cursor replayed an acknowledged sample")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

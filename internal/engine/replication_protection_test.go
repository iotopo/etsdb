package engine

import (
	"context"
	"testing"
)

func TestReplicationHistoryFloorPinsDiscardAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir()
	db, err := Create(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	floor := ReplicationPosition(db)
	if err = SetReplicationHistoryFloor(ctx, db, floor); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err = db.CreateDatabase(ctx, "db"+string(rune('a'+i)), DatabaseOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	db.engine.mu.Lock()
	discard := db.engine.discard
	db.engine.mu.Unlock()
	if discard > floor {
		t.Fatalf("discard watermark %d crossed replication floor %d", discard, floor)
	}
	if err = db.Close(ctx); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	if got := ReplicationHistoryFloor(db); got != floor {
		t.Fatalf("persisted floor=%d, want %d", got, floor)
	}
	if db.engine.discard > floor {
		t.Fatalf("reopened discard watermark %d crossed replication floor %d", db.engine.discard, floor)
	}
}

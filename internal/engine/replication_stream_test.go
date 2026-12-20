package engine

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestExportReplicationStreamUsesExclusiveVersionBounds(t *testing.T) {
	s, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	db, err := s.CreateDatabase(context.Background(), "replica", DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Write(t.Context(), "metrics", nil, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	s.engine.mu.Lock()
	since := s.engine.version
	s.engine.mu.Unlock()
	if err = db.Write(t.Context(), "metrics", nil, time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC), map[string]any{"v": int64(2)}); err != nil {
		t.Fatal(err)
	}

	var stream bytes.Buffer
	info, err := s.exportReplicationStream(t.Context(), since, &stream)
	if err != nil {
		t.Fatal(err)
	}
	if info.From != since || info.To <= since || info.StorageVersion != storageVersion || stream.Len() == 0 {
		t.Fatalf("unexpected stream info: %+v, bytes=%d", info, stream.Len())
	}

	raw, err := badger.OpenManaged(badgerOptions(t.TempDir(), nil))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if err = raw.Load(bytes.NewReader(stream.Bytes()), 1); err != nil {
		t.Fatal(err)
	}
	if raw.MaxVersion() != info.To {
		t.Fatalf("loaded max version=%d, export To=%d", raw.MaxVersion(), info.To)
	}
}

func TestApplyReplicationStreamAdvancesReplicaVersion(t *testing.T) {
	source, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close(context.Background())
	db, err := source.CreateDatabase(context.Background(), "replica", DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	if err = db.Write(t.Context(), "metrics", nil, at, map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	backupDir := t.TempDir() + string(os.PathSeparator) + "base"
	base, err := source.BackupStore(t.Context(), backupDir)
	if err != nil {
		t.Fatal(err)
	}
	replicaPath := t.TempDir() + string(os.PathSeparator) + "replica"
	if _, err = Restore(t.Context(), backupDir, replicaPath); err != nil {
		t.Fatal(err)
	}
	replica, err := openStoreContextMonitoring(t.Context(), replicaPath, Options{}, modeOpen, false, false)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close(context.Background())
	if err = db.Write(t.Context(), "metrics", nil, at.Add(time.Second), map[string]any{"v": int64(2)}); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	info, err := source.exportReplicationStream(t.Context(), base.ReadVersion, &stream)
	if err != nil {
		t.Fatal(err)
	}
	if err = replica.applyReplicationStream(t.Context(), bytes.NewReader(stream.Bytes()), info.To); err != nil {
		t.Fatal(err)
	}
	copyDB, err := replica.Database(context.Background(), "replica")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := copyDB.Count(t.Context(), &Query{Table: "metrics"}); err != nil || got != 2 {
		t.Fatalf("replica count=%d err=%v", got, err)
	}
	if replica.engine.version != info.To {
		t.Fatalf("replica version=%d, stream To=%d", replica.engine.version, info.To)
	}
}

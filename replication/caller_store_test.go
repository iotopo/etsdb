package replication

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func TestCallerOwnedStoreLifecycle(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	db, err := etsdb.OpenOrCreate(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	app, err := db.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := newManager(ctx, db.(*engine.Store), Options{role: RolePrimary, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	at := time.Now().UTC().Truncate(time.Second)
	if err = app.Write(t.Context(), "t", nil, at, map[string]any{"v": int64(1)}); err != nil {
		t.Fatalf("attach invalidated existing handle: %v", err)
	}
	server := httptest.NewServer(m.Handler())
	defer server.Close()

	replicaRoot := t.TempDir()
	replica, err := etsdb.OpenOrCreate(replicaRoot, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close(ctx)
	rm, err := newManager(ctx, replica.(*engine.Store), Options{role: RoleReplica, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer rm.Close()
	if _, err = replica.Database(ctx, "app"); !errors.Is(err, etsdb.ErrReplicaAccess) {
		t.Fatalf("replica business access: %v", err)
	}
	if _, err = rm.syncDiagnostic(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
	if rm.store != replica.(*engine.Store) {
		t.Fatal("full rebuild replaced caller Store")
	}
	if replica.RootPath() != replicaRoot {
		t.Fatal("full rebuild changed logical root")
	}
	if _, err = rm.failover(ctx, rm.Status().HistoryID, true, true); err != nil {
		t.Fatal(err)
	}
	live, err := replica.Database(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	if err = live.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"v": int64(2)}); err != nil {
		t.Fatal(err)
	}
	if _, err = rm.demote(ctx, rm.Status().HistoryID); err != nil {
		t.Fatal(err)
	}
	if err = live.Write(t.Context(), "t", nil, at, map[string]any{"v": int64(3)}); !errors.Is(err, etsdb.ErrReplicaAccess) {
		t.Fatalf("old handle bypassed fencing: %v", err)
	}
	if err = rm.Close(); err != nil {
		t.Fatal(err)
	}
	if err = replica.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := etsdb.OpenOrCreate(replicaRoot, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(ctx)
	if _, err = reopened.Database(ctx, "app"); !errors.Is(err, etsdb.ErrReplicaAccess) {
		t.Fatalf("restart bypassed persisted role: %v", err)
	}
	reopenedManager, err := newManager(ctx, reopened.(*engine.Store), Options{role: RolePrimary, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedManager.Close()
	if reopenedManager.Status().Role != RoleFenced {
		t.Fatal("initial role overrode persisted role")
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = app.Write(t.Context(), "t", nil, at.Add(2*time.Second), map[string]any{"v": int64(4)}); err != nil {
		t.Fatalf("Manager.Close closed caller Store: %v", err)
	}
}

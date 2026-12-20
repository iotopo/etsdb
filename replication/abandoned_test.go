package replication

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func TestAbandonedBuildCrashAndFailedControlCommit(t *testing.T) {
	root := t.TempDir()
	db, err := engine.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := newManager(t.Context(), db, Options{role: RoleReplica, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := randomID()
	transfer := snapshotTransfer{ID: id, Path: filepath.Join(m.root, "generations", "gen-interrupted")}
	if err = os.MkdirAll(transfer.Path, 0700); err != nil {
		t.Fatal(err)
	}
	if err = writeAtomicJSON(filepath.Join(m.root, "transfers", id, "pending.json"), map[string]bool{"loaded": true}); err != nil {
		t.Fatal(err)
	}
	m.state.Transfer, m.state.Applying = &transfer, true
	if err = m.persistLocked(); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash after the abandonment ledger, before pointer removal.
	if err = writeAtomicJSON(filepath.Join(m.root, "abandoned", id+".json"), abandonedTransfer{ID: id, Path: filepath.Join("generations", "gen-interrupted")}); err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err = newManager(t.Context(), db, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err = m.cleanupOldGenerations(time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(transfer.Path); err != nil {
		t.Fatalf("ledger removed referenced build after restart: %v", err)
	}
	// A failed pointer commit must retain the in-memory protection too.
	intent := filepath.Join(m.root, "intent.json")
	if err = os.Mkdir(intent, 0700); err != nil {
		t.Fatal(err)
	}
	if err = m.abandonTransfer(transfer); err == nil {
		t.Fatal("injected control commit failure ignored")
	}
	if m.Status().Transfer == nil || !m.Status().Applying {
		t.Fatal("failed commit forgot active build")
	}
	if err = m.cleanupOldGenerations(time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(transfer.Path); err != nil {
		t.Fatal("failed commit allowed deletion")
	}
	if err = os.Remove(intent); err != nil {
		t.Fatal(err)
	}
	// Simulate the other crash boundary: the pointer removal is durable, but
	// no resource has been deleted yet. Startup maintenance must finish it.
	m.state.Transfer, m.state.Applying, m.state.FullRequired = nil, false, true
	if err = m.persistLocked(); err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err = newManager(t.Context(), db, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err = m.cleanupOldGenerations(time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{transfer.Path, filepath.Join(m.root, "transfers", id), filepath.Join(m.root, "abandoned", id+".json")} {
		if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("abandoned resource remains %s: %v", path, err)
		}
	}
	if _, err = os.Stat(engine.DataPath(db)); err != nil {
		t.Fatal("deleted sole complete engine")
	}
}

func TestAbandonedIncrementRetainsPartialEngine(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err := newManager(t.Context(), db, Options{role: RoleReplica, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	id, _ := randomID()
	transfer := snapshotTransfer{ID: id, Since: 1, Path: engine.DataPath(db)}
	m.state.Transfer, m.state.Applying, m.state.Partial = &transfer, true, true
	if err = m.persistLocked(); err != nil {
		t.Fatal(err)
	}
	if err = writeAtomicJSON(filepath.Join(m.root, "transfers", id, "pending.json"), transfer); err != nil {
		t.Fatal(err)
	}
	if err = m.abandonTransfer(transfer); err != nil {
		t.Fatal(err)
	}
	if !m.Status().Partial || !m.Status().FullRequired || m.Status().CanPromote {
		t.Fatal("partial increment became promotable")
	}
	if _, err = os.Stat(engine.DataPath(db)); err != nil {
		t.Fatal("deleted partial active engine")
	}
	if _, err = os.Stat(filepath.Join(m.root, "transfers", id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("increment staging leaked: %v", err)
	}
}

func TestRebuildAdmissionCountsAllUnfinishedCopies(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err := newManager(t.Context(), db, Options{role: RoleReplica, MaxPackageBytes: 2048, RebuildBudgetBytes: 50})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	for name, size := range map[string]int{"gen-unregistered": 20, "gen-current-build": 10, "gen-complete": 100} {
		path := filepath.Join(m.root, "generations", name)
		if err = os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(path, "data"), make([]byte, size), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err = m.retireGeneration(filepath.Join(m.root, "generations", "gen-complete")); err != nil {
		t.Fatal(err)
	}
	if got, err := m.unfinishedBuildBytes(); err != nil || got != 30 {
		t.Fatalf("unfinished bytes=%d error=%v", got, err)
	}
	if err = m.admitFrame(8, true); !errors.Is(err, ErrDiskBudget) {
		t.Fatalf("aggregate budget not enforced: %v", err)
	}
	if err = m.admitFrame(6, true); err != nil {
		t.Fatal(err)
	}
}

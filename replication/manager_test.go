package replication

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func TestRolePersistsAndPromotionRequiresFullReplica(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	root := filepath.Join(t.TempDir(), "replication")
	m, err := openManager(context.Background(), db, Options{root: root, role: RoleReplica, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	before := m.Status()
	if _, err = m.failover(context.Background(), before.HistoryID, true, true); err != ErrHistoryMismatch {
		t.Fatalf("promotion before full sync: %v", err)
	}
	if _, err = m.failover(context.Background(), before.HistoryID, false, true); err != ErrConfirmation {
		t.Fatalf("promotion without isolation: %v", err)
	}
	if err = m.beginApply(context.Background(), before.ClusterID, before.HistoryID, "source"); err != nil {
		t.Fatal(err)
	}
	if _, err = m.recordAppliedPosition(context.Background(), before.HistoryID, engine.ReplicationPosition(db), true); err != nil {
		t.Fatal(err)
	}
	t.Logf("state before promote: %+v", m.Status())
	after, err := m.failover(context.Background(), before.HistoryID, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if after.Role != RolePrimary || after.Generation != before.Generation || after.HistoryID == before.HistoryID {
		t.Fatalf("unexpected promoted state: %+v", after)
	}
	if err = reopenedPrimaryWritable(m); err != nil {
		t.Fatalf("promoted store was not reopened for primary use: %v", err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := openManagerFromRoot(context.Background(), Options{root: root, role: RoleReplica, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.Status(); got.Role != RolePrimary || got.HistoryID != after.HistoryID {
		t.Fatalf("persisted role was not authoritative: %+v", got)
	}
	if err = reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func reopenedPrimaryWritable(m *Manager) error {
	return m.withPrimary(context.Background(), func(db *engine.Store) error {
		_, err := db.CreateDatabase(context.Background(), "promoted", etsdb.DatabaseOptions{})
		return err
	})
}

func TestExportHandlerReturnsBoundedSessionManifest(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := openManager(t.Context(), db, Options{root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	req := httptest.NewRequest(http.MethodPost, "/etsdb/replication/v1/exports", strings.NewReader(`{"max_bytes":2048,"receiver":"replica-b"}`))
	response := httptest.NewRecorder()
	m.Handler().ServeHTTP(response, req)
	if response.Code != 200 {
		t.Fatalf("status %d: %s", response.Code, response.Body.String())
	}
	var manifest snapshotTransfer
	if err = json.Unmarshal(response.Body.Bytes(), &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.ID == "" || manifest.Cluster == "" || manifest.History == "" || manifest.Protocol != 1 || manifest.Limit != 2048 {
		t.Fatalf("manifest %+v", manifest)
	}
}

func TestControlManifestIsDurableJSON(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	root := filepath.Join(t.TempDir(), "replication")
	m, err := openManager(context.Background(), db, Options{root: root})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	info, err := os.Stat(filepath.Join(root, "control.json"))
	if err != nil || info.Size() == 0 {
		t.Fatalf("control manifest missing: %v", err)
	}
}

func TestSyncOncePullsVerifiesAndAcknowledgesFullStream(t *testing.T) {
	source, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close(context.Background())
	db, err := source.CreateDatabase(context.Background(), "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Write(t.Context(), "t", nil, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	sourceManager, err := openManager(context.Background(), source, Options{root: filepath.Join(t.TempDir(), "source")})
	if err != nil {
		t.Fatal(err)
	}
	defer sourceManager.Close()
	server := httptest.NewServer(sourceManager.Handler())
	defer server.Close()

	replicaStore, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer replicaStore.Close(context.Background())
	replicaManager, err := openManager(context.Background(), replicaStore, Options{
		root: filepath.Join(t.TempDir(), "replica"), role: RoleReplica, MaxPackageBytes: 1 << 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer replicaManager.Close()
	status, err := replicaManager.syncDiagnostic(t.Context(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if status.FullRequired || status.Position == 0 || status.ClusterID != sourceManager.Status().ClusterID || status.LastPackageBytes <= 0 || status.LastSyncAt.IsZero() {
		t.Fatalf("replica did not publish the imported position: %+v", status)
	}
	if err = replicaManager.Close(); err != nil {
		t.Fatal(err)
	}
	active, _ := replicaManager.generationPaths()
	replicaGeneration, err := engine.OpenForReplication(active, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer replicaGeneration.Close(context.Background())
	app, err := replicaGeneration.Database(context.Background(), "app")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := app.Count(t.Context(), &etsdb.Query{Table: "t"}); err != nil || got != 1 {
		t.Fatalf("replica count=%d err=%v", got, err)
	}
	if got := sourceManager.Status().Position; got != status.Position {
		t.Fatalf("source ACK position=%d, replica position=%d", got, status.Position)
	}
}

func TestDemotedPrimaryReconcilesThenRebuildsAsReplica(t *testing.T) {
	ctx := context.Background()
	oldStore, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	oldDB, err := oldStore.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	if err = oldDB.Write(t.Context(), "t", map[string]string{"host": "a"}, base, map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	old, err := openManager(ctx, oldStore, Options{root: filepath.Join(t.TempDir(), "old"), MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	oldServer := httptest.NewServer(old.Handler())
	defer oldServer.Close()

	newStore, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	newPrimary, err := openManager(ctx, newStore, Options{root: filepath.Join(t.TempDir(), "new"), role: RoleReplica, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer newPrimary.Close()
	if _, err = newPrimary.syncDiagnostic(ctx, oldServer.URL); err != nil {
		t.Fatal(err)
	}
	if err = old.withPrimary(ctx, func(db *engine.Store) error {
		d, err := db.Database(ctx, "app")
		if err != nil {
			return err
		}
		if err = d.Write(t.Context(), "t", map[string]string{"host": "a"}, base, map[string]any{"v": int64(2)}); err != nil {
			return err
		}
		return d.Write(t.Context(), "t", map[string]string{"host": "a"}, base.Add(time.Second), map[string]any{"v": int64(3)})
	}); err != nil {
		t.Fatal(err)
	}
	newStatus := newPrimary.Status()
	if _, err = newPrimary.failover(ctx, newStatus.HistoryID, true, true); err != nil {
		t.Fatal(err)
	}
	newServer := httptest.NewServer(newPrimary.Handler())
	defer newServer.Close()
	oldStatus := old.Status()
	if status, err := old.demote(ctx, oldStatus.HistoryID); err != nil || status.Role != RoleFenced {
		t.Fatalf("demote status=%+v err=%v", status, err)
	}
	op, err := old.rejoin(ctx, newServer.URL, "rejoin-1")
	if err != nil {
		t.Fatalf("rejoin op=%+v err=%v", op, err)
	}
	if op.State != "completed" || old.Status().Role != RoleReplica || old.Status().FullRequired {
		t.Fatalf("rejoin did not finish and rebuild: op=%+v status=%+v", op, old.Status())
	}
	report, err := newPrimary.RecoveryReport(op.Recovery)
	if err != nil || report.State != "completed" || report.Counts["kept:new_primary_conflict"] != 1 || report.Counts["inserted"] != 1 {
		t.Fatalf("recovery report=%+v err=%v", report, err)
	}
	items, total, err := newPrimary.RecoveryItems(op.Recovery, 0, 10)
	if err != nil || total != 2 || len(items) != 2 {
		t.Fatalf("recovery items=%+v total=%d err=%v", items, total, err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	if err = newPrimary.Close(); err != nil {
		t.Fatal(err)
	}
	active, _ := old.generationPaths()
	rebuilt, err := engine.OpenForReplication(active, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close(ctx)
	db, err := rebuilt.Database(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	count, err := db.Count(ctx, &etsdb.Query{Table: "t"})
	if err != nil || count != 2 {
		t.Fatalf("rebuilt count=%d err=%v", count, err)
	}
	first, err := db.GetAt(t.Context(), "t", base, map[string]string{"host": "a"})
	if err != nil || first.Fields["v"].I != 1 {
		t.Fatalf("primary sample was overwritten: point=%+v err=%v", first, err)
	}
	second, err := db.GetAt(t.Context(), "t", base.Add(time.Second), map[string]string{"host": "a"})
	if err != nil || second.Fields["v"].I != 3 {
		t.Fatalf("missing old-primary sample was not restored: point=%+v err=%v", second, err)
	}
}

func TestPlannedRoleChangeReturnsBeforeOldPrimaryRepair(t *testing.T) {
	ctx := t.Context()
	aStore, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer aStore.Close(context.Background())
	db, err := aStore.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Write(t.Context(), "t", nil, time.Now().UTC().Truncate(time.Second), map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	aServer := httptest.NewUnstartedServer(nil)
	a, err := startForTest(ctx, aStore, Options{InitialRole: RolePrimary, AdvertiseURL: "http://" + aServer.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	aServer.Config.Handler = a.Handler()
	aServer.Start()
	defer aServer.Close()
	bServer := httptest.NewUnstartedServer(nil)
	bStore, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer bStore.Close(context.Background())
	b, err := startForTest(ctx, bStore, Options{InitialRole: RoleReplica, InitialPrimaryURL: aServer.URL, AdvertiseURL: "http://" + bServer.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	bServer.Config.Handler = b.Handler()
	bServer.Start()
	defer bServer.Close()
	deadline := time.Now().Add(5 * time.Second)
	for !b.Status().CanPromote {
		if time.Now().After(deadline) {
			t.Fatalf("sync: %+v", b.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	op, err := b.ChangeRole(ctx, RoleChange{Target: RolePrimary, Mode: Planned, ExpectedHistory: b.Status().HistoryID, RequestID: "planned-1"})
	if err != nil {
		t.Fatal(err)
	}
	for {
		got, e := b.Operation(op.ID)
		if e != nil {
			t.Fatal(e)
		}
		if got.State == "completed" {
			if got.TargetURL != bServer.URL {
				t.Fatalf("planned handoff target = %q; want %q", got.TargetURL, bServer.URL)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("operation %+v status %+v", got, b.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !b.Status().Serving || a.Status().Role != RoleFenced {
		t.Fatalf("a=%+v b=%+v", a.Status(), b.Status())
	}
	if err = db.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": int64(2)}); err != etsdb.ErrReplicaAccess {
		t.Fatalf("old primary admission: %v", err)
	}
	if b.Status().Handoff != nil {
		t.Fatal("new primary retained consumed handoff grant")
	}
	// Exercise the public API for a complete return trip. Wake the automatic
	// repair worker rather than waiting the ordinary ten-second sync interval.
	a.wake <- struct{}{}
	waitFor(t, func() bool {
		pending, e := a.pendingOperation()
		return e == nil && pending == nil && a.Status().CanPromote && a.Status().PrimaryURL == bServer.URL
	})
	if a.Status().Handoff != nil {
		t.Fatal("repaired replica retained old grant")
	}
	back, err := a.ChangeRole(ctx, RoleChange{Target: RolePrimary, Mode: Planned, ExpectedHistory: a.Status().HistoryID, RequestID: "planned-return"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { op, e := a.Operation(back.ID); return e == nil && op.State == "completed" })
	if !a.Status().Serving || b.Status().Role != RoleFenced {
		t.Fatalf("return handoff failed: a=%+v b=%+v", a.Status(), b.Status())
	}
	b.wake <- struct{}{}
	waitFor(t, func() bool {
		pending, e := b.pendingOperation()
		return e == nil && pending == nil && b.Status().CanPromote && b.Status().PrimaryURL == aServer.URL
	})
}

func TestExpiredHistoryProtectionRequiresFullExport(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := openManager(context.Background(), db, Options{root: filepath.Join(t.TempDir(), "control")})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.mu.Lock()
	m.state.PositionTime = time.Now().Add(-2 * time.Hour)
	m.mu.Unlock()
	m.expireHistoryProtection()
	if m.Status().ProtectedPosition != engine.ReplicationPosition(db) {
		t.Fatalf("history floor did not advance: status=%+v position=%d", m.Status(), engine.ReplicationPosition(db))
	}
	req := httptest.NewRequest("GET", "/etsdb/replication/v1/exports?since=1", nil)
	response := httptest.NewRecorder()
	m.Handler().ServeHTTP(response, req)
	if response.Code != http.StatusGone {
		t.Fatalf("stale incremental export status=%d body=%q", response.Code, response.Body.String())
	}
}

func TestInterruptedImportRestartsAsFullRebuild(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "data")
	db, err := engine.Create(dbPath, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "replication")
	opts := Options{root: root, role: RoleReplica, MaxPackageBytes: 1 << 30}
	m, err := openManager(context.Background(), db, opts)
	if err != nil {
		t.Fatal(err)
	}
	before := m.Status()
	if err = m.beginApply(context.Background(), before.ClusterID, before.HistoryID, "source"); err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openManagerFromRoot(context.Background(), Options{root: root, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if status := reopened.Status(); status.Applying || !status.FullRequired {
		t.Fatalf("interrupted import was not fenced for rebuild: %+v", status)
	}
}

func TestOldGenerationsAreRetainedForSevenDays(t *testing.T) {
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "replication")
	m, err := openManager(context.Background(), db, Options{root: root})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	generations := filepath.Join(db.RootPath(), "_replication", "generations")
	old := filepath.Join(generations, "gen-old")
	recent := filepath.Join(generations, "gen-recent")
	active := filepath.Join(generations, "gen-active")
	for _, path := range []string{old, recent, active} {
		if err = os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	m.mu.Lock()
	m.state.DataPath = active
	m.mu.Unlock()
	now := time.Now()
	if err = os.Chtimes(old, now.Add(-8*24*time.Hour), now.Add(-8*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err = os.Chtimes(recent, now.Add(-time.Hour), now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	for path, age := range map[string]time.Duration{old: 8 * 24 * time.Hour, recent: time.Hour, active: 8 * 24 * time.Hour} {
		rel, _ := filepath.Rel(db.RootPath(), path)
		if err = writeAtomicJSON(filepath.Join(m.root, "retired", hashID(rel)+".json"), retiredGeneration{Path: rel, Retired: now.Add(-age)}); err != nil {
			t.Fatal(err)
		}
	}
	if err = m.cleanupOldGenerations(now); err != nil {
		t.Fatal(err)
	}
	for path, wantExists := range map[string]bool{old: false, recent: true, active: true} {
		_, statErr := os.Stat(path)
		if os.IsNotExist(statErr) == wantExists {
			t.Fatalf("generation %s existence mismatch: err=%v", path, statErr)
		}
	}
}

func TestPromotionRejectsActiveDownloadAndMissingGrant(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := openManager(ctx, db, Options{root: t.TempDir(), role: RoleReplica, MaxPackageBytes: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	m.mu.Lock()
	m.state.FullRequired = false
	m.syncing = true
	history := m.state.HistoryID
	m.mu.Unlock()
	if _, err = m.failover(ctx, history, true, true); err == nil {
		t.Fatal("promotion accepted an active download")
	}
	m.mu.Lock()
	m.syncing = false
	m.mu.Unlock()
	if _, err = m.promotePlanned(ctx, history, 0); err == nil {
		t.Fatal("planned promotion accepted missing handoff")
	}
}

func TestStatusSnapshotAndControlJSON(t *testing.T) {
	const persisted = `{
		"format_version": 2, "role": "replica", "data_path": "generations/current",
		"handoff": {"target": "target"},
		"histories": [{"id": "history"}],
		"snapshot_transfer": {
			"id": "snapshot", "path": "generations/staging", "cursor": "AQI=",
			"histories": [{"id": "source"}], "chunks": 2
		}
	}`
	var m Manager
	if err := json.Unmarshal([]byte(persisted), &m.state); err != nil {
		t.Fatal(err)
	}
	public := m.Status()
	if public.Transfer == nil || public.Transfer.ID != "snapshot" || public.Transfer.Chunks != 2 {
		t.Fatalf("missing public snapshot progress: %+v", public.Transfer)
	}
	public.Handoff.Target = "changed"
	public.Histories[0].ID = "changed"
	public.Transfer.Chunks = 10
	fresh := m.Status()
	if fresh.Handoff.Target != "target" || fresh.Histories[0].ID != "history" || fresh.Transfer.Chunks != 2 {
		t.Fatalf("mutating public status changed the manager: %+v", fresh)
	}

	wire := m.protocolStatus()
	wire.Transfer.Cursor[0] = 0
	wire.Transfer.Histories[0].ID = "changed"
	for name, state := range map[string]any{"control": m.state, "protocol": m.protocolStatus()} {
		t.Run(name, func(t *testing.T) {
			data, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			var decoded statusResponse
			if err := json.Unmarshal(data, &decoded); err != nil {
				t.Fatal(err)
			}
			if decoded.DataPath != "generations/current" || decoded.Transfer == nil ||
				decoded.Transfer.Path != "generations/staging" || len(decoded.Transfer.Cursor) != 2 ||
				decoded.Transfer.Cursor[0] != 1 || len(decoded.Transfer.Histories) != 1 || decoded.Transfer.Histories[0].ID != "source" {
				t.Fatalf("snapshot resume state lost: %s", data)
			}
		})
	}
}

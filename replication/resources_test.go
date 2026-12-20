package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func newResourceTestStore(t *testing.T) *engine.Store {
	t.Helper()
	monitoring := etsdb.DefaultMonitoringConfig()
	monitoring.Enabled = false
	store, err := engine.Create(t.TempDir(), etsdb.Options{Monitoring: &monitoring})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return store
}

func newResourceTestManager(t *testing.T, store *engine.Store, opts Options) *Manager {
	t.Helper()
	m, err := newManager(t.Context(), store, opts)
	if err != nil {
		t.Fatal(err)
	}
	// Provide the context normally installed by Start for maintenance.
	m.ctx = t.Context()
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Error(err)
		}
	})
	return m
}

func requestResourceSnapshot(t *testing.T, m *Manager, since uint64) *httptest.ResponseRecorder {
	t.Helper()
	body := fmt.Sprintf(`{"max_bytes":2048,"receiver":"receiver","since":%d}`, since)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, HTTPPathPrefix+"exports/snapshot", strings.NewReader(body))
	response := httptest.NewRecorder()
	m.Handler().ServeHTTP(response, request)
	return response
}

func createResourceSnapshot(t *testing.T, m *Manager) snapshotTransfer {
	t.Helper()
	response := requestResourceSnapshot(t, m, 0)
	if response.Code != http.StatusOK {
		t.Fatalf("create snapshot returned %d: %s", response.Code, response.Body)
	}
	var info snapshotTransfer
	if err := json.NewDecoder(response.Body).Decode(&info); err != nil {
		t.Fatal(err)
	}
	if info.ID == "" || info.Expires.IsZero() {
		t.Fatalf("invalid snapshot: %+v", info)
	}
	return info
}

func assertResourcePath(t *testing.T, path string, wantExists bool) {
	t.Helper()
	_, err := os.Stat(path)
	if wantExists && err != nil || !wantExists && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stat %s: want exists=%v, error=%v", path, wantExists, err)
	}
}

func assertResourceSession(t *testing.T, m *Manager, id string, wantExists bool) {
	t.Helper()
	m.sessionMu.Lock()
	_, exists := m.sessions[id]
	m.sessionMu.Unlock()
	if exists != wantExists {
		t.Fatalf("session %s in memory = %v, want %v", id, exists, wantExists)
	}
	assertResourcePath(t, m.sessionPath(id), wantExists)
}

func TestReclaimSnapshotSessions(t *testing.T) {
	m := newResourceTestManager(t, newResourceTestStore(t), Options{})
	snapshot := createResourceSnapshot(t, m)
	if err := m.reclaimSessions(snapshot.Expires); err != nil {
		t.Fatal(err)
	}
	assertResourceSession(t, m, snapshot.ID, true)
	if err := m.reclaimSessions(snapshot.Expires.Add(time.Nanosecond)); err != nil {
		t.Fatal(err)
	}
	assertResourceSession(t, m, snapshot.ID, false)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, HTTPPathPrefix+"exports/snapshot?id="+snapshot.ID, nil)
	response := httptest.NewRecorder()
	m.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusGone {
		t.Fatalf("resume expired snapshot returned %d: %s", response.Code, response.Body)
	}
}

func TestHistoryBudgetRevokesSnapshotBeforeAdvancingFloor(t *testing.T) {
	const budget = 64
	store := newResourceTestStore(t)
	// Reopen after flushing the initial store so Badger samples a populated
	// directory at startup, without waiting for its periodic size refresh.
	if err := store.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := engine.Open(store.RootPath(), engine.ReplicationOptions(store))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	m := newResourceTestManager(t, reopened, Options{HistoryBudgetBytes: budget})
	snapshot := createResourceSnapshot(t, m)
	pinned := engine.ReplicationHistoryFloor(m.store)
	// Make the current version advance past the snapshot's retained floor.
	if _, err := m.store.CreateDatabase(t.Context(), "new-db", etsdb.DatabaseOptions{}); err != nil {
		t.Fatal(err)
	}
	if current := engine.ReplicationPosition(m.store); pinned == 0 || current <= pinned {
		t.Fatalf("expected current position %d past nonzero retained floor %d", current, pinned)
	}
	stats, err := m.store.StorageStats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	size := stats.LSMBytes + stats.ValueLogBytes
	if size <= budget+1 {
		t.Fatalf("expected storage size above %d bytes, got %d", budget+1, size)
	}
	readControl := func() controlState {
		t.Helper()
		var state controlState
		if err := readJSON(filepath.Join(m.root, "control.json"), &state); err != nil {
			t.Fatal(err)
		}
		return state
	}
	if err := m.enforceHistoryBudget(t.Context()); err != nil {
		t.Fatal(err)
	}
	if initialized := readControl().HistoryBaselineBytes; initialized != size {
		t.Fatalf("initial baseline = %d, want %d", initialized, size)
	}
	// Adjust the baseline to exercise both sides of the threshold with a fixed data set.
	m.state.HistoryBaselineBytes = size - budget
	if err := m.enforceHistoryBudget(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertResourceSession(t, m, snapshot.ID, true)
	if got := engine.ReplicationHistoryFloor(m.store); got != pinned {
		t.Fatalf("floor at the budget = %d, want %d", got, pinned)
	}

	m.state.HistoryBaselineBytes--
	if err := m.enforceHistoryBudget(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertResourceSession(t, m, snapshot.ID, false)
	floor := engine.ReplicationHistoryFloor(m.store)
	if current := engine.ReplicationPosition(m.store); floor <= pinned || floor > current {
		t.Fatalf("floor over the budget = %d, want a position in (%d, %d]", floor, pinned, current)
	}
	if got := m.Status().ProtectedPosition; got != floor {
		t.Fatalf("protected position = %d, want %d", got, floor)
	}
	if state := readControl(); state.HistoryBaselineBytes != size || state.ProtectedPosition != floor {
		t.Fatalf("persisted baseline and position = %d, %d; want %d, %d", state.HistoryBaselineBytes, state.ProtectedPosition, size, floor)
	}
	response := requestResourceSnapshot(t, m, pinned)
	if response.Code != http.StatusGone {
		t.Fatalf("snapshot below the floor returned %d: %s", response.Code, response.Body)
	}
}

func TestReclaimReplicationArtifacts(t *testing.T) {
	const retention = 24 * time.Hour
	m := newResourceTestManager(t, newResourceTestStore(t), Options{AuditRetention: retention})
	now := time.Date(2025, 1, 2, 10, 0, 0, 0, time.UTC)
	expired := now.Add(-retention)
	write := func(path string, value any) {
		t.Helper()
		if err := writeAtomicJSON(path, value); err != nil {
			t.Fatal(err)
		}
	}
	op := Operation{
		ID: hashID("completed"), RequestID: "request", Fingerprint: "fingerprint",
		State: "completed", Updated: expired,
		Result: Status{Role: RolePrimary, HistoryID: "history", Position: 42, LastError: "details"},
	}
	opPath := filepath.Join(m.root, "operations", op.ID+".json")
	pendingOp := filepath.Join(m.root, "operations", hashID("pending")+".json")
	recentOp := filepath.Join(m.root, "operations", hashID("recent")+".json")
	write(opPath, op)
	write(pendingOp, Operation{State: "pending", Updated: expired})
	write(recentOp, Operation{State: "completed", Updated: now})

	report := RecoveryReport{
		ID: hashID("recovery"), State: "completed", Completed: expired,
		Cursor: 3, Counts: map[string]uint64{"inserted": 3},
	}
	db, err := m.store.CreateDatabase(t.Context(), "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	const batchHash = "batch-hash"
	batchID := report.ID + "-00000000000000000001:app"
	if _, err := engine.RecoverMissingBatch(t.Context(), db.(*engine.Database), db.InstanceID(), batchID, batchHash, nil); err != nil {
		t.Fatal(err)
	}
	if _, exists, err := engine.RecoveryBatchReceipt(t.Context(), m.store, batchID, batchHash); err != nil || !exists {
		t.Fatalf("expected recovery batch receipt: exists=%v, error=%v", exists, err)
	}
	recoveryDir := filepath.Join(m.root, "recoveries", report.ID)
	write(filepath.Join(m.root, "recoveries", report.ID+".json"), report)
	write(filepath.Join(recoveryDir, "pages", "00000000000000000001.json"), recoveryBatch{})

	m.state.Transfer = &snapshotTransfer{ID: "active"}
	transfers := []struct {
		id        string
		published time.Time
		keep      bool
	}{
		{id: "stale", published: now.Add(-time.Hour)},
		{id: "recent", published: now.Add(-time.Minute), keep: true},
		{id: "pending", keep: true},
		{id: "active", published: now.Add(-time.Hour), keep: true},
	}
	for _, transfer := range transfers {
		dir := filepath.Join(m.root, "transfers", transfer.id)
		if transfer.published.IsZero() {
			write(filepath.Join(dir, "pending.json"), snapshotTransfer{ID: transfer.id})
		} else {
			path := filepath.Join(dir, "published.json")
			write(path, snapshotTransfer{ID: transfer.id})
			if err := os.Chtimes(path, transfer.published, transfer.published); err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := m.reclaimArtifacts(now); err != nil {
		t.Fatal(err)
	}
	assertResourcePath(t, opPath, false)
	assertResourcePath(t, pendingOp, true)
	assertResourcePath(t, recentOp, true)
	assertResourcePath(t, recoveryDir, false)
	if _, exists, err := engine.RecoveryBatchReceipt(t.Context(), m.store, batchID, batchHash); err != nil || exists {
		t.Fatalf("expected expired batch receipt to be pruned: exists=%v, error=%v", exists, err)
	}
	for _, transfer := range transfers {
		assertResourcePath(t, filepath.Join(m.root, "transfers", transfer.id), transfer.keep)
	}
	receipt, err := m.Operation(op.ID)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.ID != op.ID || receipt.RequestID != op.RequestID || receipt.Fingerprint != op.Fingerprint || receipt.State != op.State ||
		receipt.Result.Role != op.Result.Role || receipt.Result.HistoryID != op.Result.HistoryID || receipt.Result.Position != op.Result.Position || receipt.Result.LastError != "" {
		t.Fatalf("unexpected compacted operation: %+v", receipt)
	}
	summary, err := m.RecoveryReport(report.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !summary.DetailsExpired || summary.State != report.State || summary.Counts["inserted"] != 3 {
		t.Fatalf("unexpected recovery summary: %+v", summary)
	}
	if items, total, err := m.RecoveryItems(report.ID, 0, 1); err == nil || total != report.Cursor || len(items) != 0 {
		t.Fatalf("expired recovery returned items=%v total=%d error=%v", items, total, err)
	}
}

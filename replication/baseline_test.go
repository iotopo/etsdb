package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func waitFor(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatal("condition did not complete")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStartRequiresETSDBStore(t *testing.T) {
	store := struct{ etsdb.Store }{}
	opts := Options{StagingBudgetBytes: 1 << 20, RebuildBudgetBytes: 1 << 20, HistoryBudgetBytes: 1 << 20}
	if manager, err := Start(t.Context(), store, opts); manager != nil || err == nil {
		t.Fatalf("unsupported store: %v, %v", manager, err)
	}
}

func TestStartOwnsWorkersButNotStoreAndRejectsDuplicate(t *testing.T) {
	db, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err := startForTest(t.Context(), db, Options{InitialRole: RolePrimary})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = startForTest(t.Context(), db, Options{InitialRole: RoleReplica}); err == nil {
		t.Fatal("second controller accepted")
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = db.CreateDatabase(t.Context(), "after_close", etsdb.DatabaseOptions{}); err != nil {
		t.Fatalf("controller closed caller Store: %v", err)
	}
}

func TestChangeRoleRequestFingerprintAndRequestCancellation(t *testing.T) {
	aStore, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer aStore.Close(context.Background())
	a, err := startForTest(t.Context(), aStore, Options{InitialRole: RolePrimary})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	server := httptest.NewServer(a.Handler())
	defer server.Close()
	bStore, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer bStore.Close(context.Background())
	b, err := startForTest(t.Context(), bStore, Options{InitialRole: RoleReplica, InitialPrimaryURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	waitFor(t, func() bool { return b.Status().CanPromote })
	req := RoleChange{Target: RolePrimary, Mode: Failover, RequestID: "takeover", ExpectedHistory: b.Status().HistoryID, OldPrimaryIsolated: true, AcceptDataLoss: true}
	ctx, cancel := context.WithCancel(context.Background())
	op, err := b.ChangeRole(ctx, req)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	replay, err := b.ChangeRole(t.Context(), req)
	if err != nil || op.ID != replay.ID {
		t.Fatalf("replay=%+v error=%v", replay, err)
	}
	req.AcceptDataLoss = false
	if _, err = b.ChangeRole(t.Context(), req); err == nil {
		t.Fatal("different confirmations accepted")
	}
	waitFor(t, func() bool { got, e := b.Operation(op.ID); return e == nil && got.State == "completed" })
	if !b.Status().Serving {
		t.Fatalf("promotion %+v", b.Status())
	}
}

func TestStartRejectsFirstReplicaJoinWithExistingUserNamespaces(t *testing.T) {
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	if _, err = db.CreateDatabase(t.Context(), "existing", etsdb.DatabaseOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = startForTest(t.Context(), db, Options{InitialRole: RoleReplica, InitialPrimaryURL: "http://127.0.0.1:1"}); err == nil {
		t.Fatal("destructive first join accepted")
	}
	app, err := db.Database(t.Context(), "existing")
	if err != nil {
		t.Fatalf("failed join fenced standalone Store: %v", err)
	}
	if err = app.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"MANAGED", "control.json", "intent.json"} {
		if _, err = os.Stat(filepath.Join(root, "_replication", name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed preflight wrote %s: %v", name, err)
		}
	}
	if err = db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	db, err = etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err := startForTest(t.Context(), db, Options{InitialRole: RolePrimary})
	if err != nil {
		t.Fatalf("rejected replica join prevents primary startup: %v", err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	// Persisted primary data is valid on restart, regardless of bootstrap role.
	m, err = startForTest(t.Context(), db, Options{InitialRole: RoleReplica})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if !m.Status().Serving {
		t.Fatalf("persisted primary role overridden: %+v", m.Status())
	}
}

func TestStartPreflightDoesNotMutateStandaloneStore(t *testing.T) {
	for _, scenario := range []string{"missing-upstream", "invalid-role", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			db, err := etsdb.Create(t.TempDir(), etsdb.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(context.Background())
			opts := Options{InitialRole: RoleReplica}
			ctx := t.Context()
			if scenario == "invalid-role" {
				opts.InitialRole = Role("invalid")
			}
			if scenario == "canceled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if _, err = startForTest(ctx, db, opts); err == nil {
				t.Fatal("invalid startup accepted")
			}
			if _, err = db.CreateDatabase(t.Context(), "still-usable", etsdb.DatabaseOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err = os.Stat(filepath.Join(db.RootPath(), "_replication", "MANAGED")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("managed marker after rejected startup: %v", err)
			}
		})
	}
}

func TestStartWithClosedStoreDoesNotLeaveManagedState(t *testing.T) {
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := startForTest(t.Context(), db, Options{InitialRole: RolePrimary}); !errors.Is(err, etsdb.ErrClosed) {
		t.Fatalf("Start() error = %v; want ErrClosed", err)
	}
	for _, name := range []string{"MANAGED", "control.json", "intent.json"} {
		if _, err := os.Stat(filepath.Join(root, "_replication", name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed Start left %s: %v", name, err)
		}
	}
	reopened, err := etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatalf("reopen standalone Store: %v", err)
	}
	defer reopened.Close(context.Background())
}

func TestStartAdvertiseURL(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	for _, address := range []string{"invalid-url", "ftp://node", "https://:9443", "https://node?", "https://node#fragment", "https://user@node"} {
		if _, err := startForTest(ctx, db, Options{AdvertiseURL: address}); err == nil || !strings.Contains(err.Error(), "AdvertiseURL") {
			t.Fatalf("Start() with AdvertiseURL %q returned %v", address, err)
		}
	}
	for _, name := range []string{"MANAGED", "control.json", "intent.json"} {
		if _, err := os.Stat(filepath.Join(root, "_replication", name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("invalid AdvertiseURL left %s: %v", name, err)
		}
	}
	cases := []struct{ address, want string }{
		{"https://first.example:9443/", "https://first.example:9443"},
		{"http://second.example///", "http://second.example"},
		{"", "http://second.example"},
	}
	for i, tc := range cases {
		if i > 0 {
			db, err = etsdb.Open(root, etsdb.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(context.Background())
		}
		m, err := startForTest(ctx, db, Options{AdvertiseURL: tc.address})
		if err != nil {
			t.Fatal(err)
		}
		got := m.Status().AdvertiseURL
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		if got != tc.want {
			t.Fatalf("AdvertiseURL = %q; want %q", got, tc.want)
		}
		if err := db.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStartAdvertiseURLKeepsPendingHandoffTarget(t *testing.T) {
	ctx := t.Context()
	db, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	const oldURL, newURL = "https://old.example", "https://new.example"
	m, err := newManager(ctx, db.(*engine.Store), Options{
		role: RoleReplica, InitialPrimaryURL: "https://source.example", AdvertiseURL: oldURL, MaxPackageBytes: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	history := m.Status().HistoryID
	op := Operation{
		ID: "test-pending", State: "retrying", Phase: "precaught", ExpectedHistory: history,
		Change: &RoleChange{Target: RolePrimary, Mode: Planned, ExpectedHistory: history},
	}
	// The old primary may have persisted its grant before the response was lost.
	if err := m.saveOperation(op); err != nil {
		m.Close()
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	requests := make(chan handoffRequest, 1)
	client := &http.Client{Transport: chunkTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == HTTPPathPrefix+"internal/handoff" {
			var req handoffRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return nil, err
			}
			select {
			case requests <- req:
			default:
			}
		}
		return nil, errors.New("simulated lost response")
	})}
	m, err = startForTest(ctx, db, Options{AdvertiseURL: newURL, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	select {
	case req := <-requests:
		if req.Operation != op.ID || req.TargetURL != oldURL {
			t.Fatalf("retried handoff request = %+v; want operation %q at %q", req, op.ID, oldURL)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("pending handoff did not resume")
	}
	if got := m.Status().AdvertiseURL; got != newURL {
		t.Fatalf("AdvertiseURL = %q; want %q", got, newURL)
	}
}

func TestBoundReplicaRejectsAnotherClusterFullRebuild(t *testing.T) {
	ctx := t.Context()
	makeSource := func() (*Manager, *httptest.Server) {
		db, e := etsdb.Create(t.TempDir(), etsdb.Options{})
		if e != nil {
			t.Fatal(e)
		}
		m, e := openManager(ctx, db.(*engine.Store), Options{root: t.TempDir()})
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { m.Close() })
		server := httptest.NewServer(m.Handler())
		t.Cleanup(server.Close)
		return m, server
	}
	_, one := makeSource()
	_, two := makeSource()
	db, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := openManager(ctx, db.(*engine.Store), Options{root: t.TempDir(), role: RoleReplica, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err = m.syncDiagnostic(ctx, one.URL); err != nil {
		t.Fatal(err)
	}
	before := m.Status()
	beforePath, _ := m.generationPaths()
	m.requireFull("test rebuild")
	if _, err = m.syncDiagnostic(ctx, two.URL); !errors.Is(err, ErrHistoryMismatch) {
		t.Fatalf("wrong source: %v", err)
	}
	after := m.Status()
	afterPath, _ := m.generationPaths()
	if before.ClusterID != after.ClusterID || beforePath != afterPath {
		t.Fatal("wrong cluster replaced replica")
	}
}

func TestSupervisorRetriesRequestTimeout(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{Transport: chunkTransport(func(r *http.Request) (*http.Response, error) { attempts.Add(1); return nil, context.DeadlineExceeded })}
	db, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err := startForTest(t.Context(), db, Options{InitialRole: RoleReplica, InitialPrimaryURL: "http://127.0.0.1:1", HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	waitFor(t, func() bool { return attempts.Load() >= 2 })
}

func TestManagedMarkerFailsClosedWithoutControl(t *testing.T) {
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := startForTest(t.Context(), db, Options{InitialRole: RolePrimary})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(filepath.Join(root, "_replication", "control.json")); err != nil {
		t.Fatal(err)
	}
	if _, err = etsdb.Open(root, etsdb.Options{}); !errors.Is(err, etsdb.ErrManagedState) {
		t.Fatalf("unmanaged fallback: %v", err)
	}
}

func TestChunkSourceRestartResumesSameFixedSnapshot(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	app, err := db.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = app.Write(t.Context(), "t", nil, time.Now().UTC(), map[string]any{"v": int64(1)}); err != nil {
		t.Fatal(err)
	}
	m, err := startForTest(ctx, db, Options{InitialRole: RolePrimary})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(m.Handler())
	req, _ := json.Marshal(map[string]any{"max_bytes": 2048, "receiver": "b"})
	var manifest snapshotTransfer
	if err = m.snapshotRequest(ctx, http.MethodPost, server.URL, "", nil, bytes.NewReader(req), &manifest, 64<<10); err != nil {
		t.Fatal(err)
	}
	var before snapshotChunk
	if err = m.snapshotRequest(ctx, http.MethodGet, server.URL, manifest.ID, nil, nil, &before, 8192); err != nil {
		t.Fatal(err)
	}
	server.Close()
	m.Close()
	if err = db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	db, err = etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err = startForTest(ctx, db, Options{InitialRole: RoleReplica})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	server = httptest.NewServer(m.Handler())
	defer server.Close()
	var after snapshotChunk
	if err = m.snapshotRequest(ctx, http.MethodGet, server.URL, manifest.ID, nil, nil, &after, 8192); err != nil {
		t.Fatal(err)
	}
	if after.Hash != before.Hash || after.Target != before.Target {
		t.Fatal("snapshot changed across source restart")
	}
}

func TestHistoryChainSupportsMultipleForks(t *testing.T) {
	st := Status{HistoryID: "h2", Histories: []HistoryRecord{{ID: "h0"}, {ID: "h1", Parent: "h0"}, {ID: "h2", Parent: "h1"}}}
	if !hasAncestor(st, "h0") || !hasAncestor(st, "h1") || hasAncestor(st, "alien") {
		t.Fatal("bad ancestry proof")
	}
}

func TestIncrementalFramesResumeAfterReplicaRestart(t *testing.T) {
	ctx := t.Context()
	sourceDB, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := openManager(ctx, sourceDB.(*engine.Store), Options{root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	app, err := sourceDB.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	if err = app.Write(t.Context(), "t", nil, at, map[string]any{"v": int64(0)}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(source.Handler())
	defer server.Close()
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := newManager(ctx, db.(*engine.Store), Options{role: RoleReplica, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.syncDiagnostic(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
	before := m.Status()
	for i := 1; i <= 40; i++ {
		if err = app.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"v": int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	// Delete a previously replicated sample, and overwrite another one. The
	// interval must include physical deletion versions and logical tombstones.
	if err = app.Delete(ctx, etsdb.DeleteOptions{Table: "t", Since: &at, Until: new(at.Add(time.Second))}); err != nil {
		t.Fatal(err)
	}
	var gets int
	m.client = &http.Client{Transport: chunkTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			gets++
			if gets > 1 {
				return nil, errors.New("link interrupted")
			}
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	if _, err = m.syncDiagnostic(ctx, server.URL); err == nil {
		t.Fatal("expected interrupted interval")
	}
	partial := m.Status()
	if partial.Transfer == nil || partial.Transfer.Since != before.Position || partial.Transfer.Chunks == 0 || !partial.Applying || partial.Position != before.Position {
		t.Fatalf("not a staged increment: %+v", partial)
	}
	if err = m.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	db, err = etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err = newManager(ctx, db.(*engine.Store), Options{role: RolePrimary, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err = m.syncDiagnostic(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
	if m.Status().Generation != before.Generation || m.Status().Partial {
		t.Fatal("increment rebuilt generation or stayed partial")
	}
	if _, err = m.failover(ctx, m.Status().HistoryID, true, true); err != nil {
		t.Fatal(err)
	}
	live, err := db.Database(ctx, "app")
	if err != nil {
		t.Fatal(err)
	}
	count, err := live.Count(ctx, &etsdb.Query{Table: "t"})
	if err != nil || count != 40 {
		t.Fatalf("count=%d error=%v", count, err)
	}
}

func TestRoleOperationSurvivesRestartBeforeExecution(t *testing.T) {
	ctx := t.Context()
	sourceDB, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := openManager(ctx, sourceDB.(*engine.Store), Options{root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	server := httptest.NewServer(source.Handler())
	defer server.Close()
	root := t.TempDir()
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := newManager(ctx, db.(*engine.Store), Options{role: RoleReplica, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.syncDiagnostic(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
	op, err := m.ChangeRole(ctx, RoleChange{Target: RolePrimary, Mode: Failover, RequestID: "resume-on-restart", ExpectedHistory: m.Status().HistoryID, OldPrimaryIsolated: true, AcceptDataLoss: true})
	if err != nil {
		t.Fatal(err)
	}
	m.Close()
	db.Close(context.Background())
	db, err = etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err = startForTest(ctx, db, Options{InitialRole: RoleReplica})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	waitFor(t, func() bool { operation, e := m.Operation(op.ID); return e == nil && operation.State == "completed" })
	if !m.Status().Serving || m.Status().RoleOperation != op.ID {
		t.Fatal("wrong operation recovered")
	}
}

func startForTest(ctx context.Context, db etsdb.Store, opts Options) (*Manager, error) {
	if opts.StagingBudgetBytes == 0 {
		opts.StagingBudgetBytes = 32 << 20
	}
	if opts.RebuildBudgetBytes == 0 {
		opts.RebuildBudgetBytes = 8 << 30
	}
	if opts.HistoryBudgetBytes == 0 {
		opts.HistoryBudgetBytes = 64 << 20
	}
	return Start(ctx, db, opts)
}

func TestIdleTimeoutAllowsContinuouslyProgressingResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher := w.(http.Flusher)
		for i := 0; i < 8; i++ {
			_, _ = w.Write([]byte("a"))
			flusher.Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(25 * time.Millisecond):
			}
		}
	}))
	defer server.Close()
	client := &http.Client{Transport: idleTransport{base: http.DefaultTransport, idle: 150 * time.Millisecond}}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil || len(data) != 8 {
		t.Fatalf("active stream interrupted: %q %v", data, err)
	}
}

func TestManagedRootMayMoveWithoutChangingPersistedIdentity(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "before")
	moved := filepath.Join(parent, "after")
	db, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := startForTest(t.Context(), db, Options{InitialRole: RolePrimary})
	if err != nil {
		t.Fatal(err)
	}
	before := m.Status()
	m.Close()
	db.Close(context.Background())
	if err = os.Rename(root, moved); err != nil {
		t.Fatal(err)
	}
	db, err = etsdb.Open(moved, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	m, err = startForTest(t.Context(), db, Options{InitialRole: RoleReplica})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if m.Status().NodeID != before.NodeID || m.Status().HistoryID != before.HistoryID || m.Status().Role != RolePrimary {
		t.Fatalf("moved root lost identity: %+v", m.Status())
	}
}

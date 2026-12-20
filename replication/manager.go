// Package replication provides the persistent role and control plane for
// managed ETSDB replication. The host application supplies network listeners,
// TLS, authentication, and business endpoint routing.
package replication

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/durable"
	"github.com/iotopo/etsdb/internal/engine"
)

// HTTPPathPrefix is the fixed HTTP path prefix for replication endpoints,
// including the trailing slash. Register Handler with this prefix on the host mux.
const HTTPPathPrefix = "/etsdb/replication/v1/"

type Role string

const (
	RolePrimary            Role = "primary"
	RoleReplica            Role = "replica"
	RoleFenced             Role = "fenced"
	historyProtectionTTL        = time.Hour
	oldGenerationRetention      = 7 * 24 * time.Hour
)

var (
	ErrNotPrimary       = errors.New("replication node is not primary")
	ErrConfirmation     = errors.New("promotion requires isolation and data-loss confirmation")
	ErrHistoryMismatch  = errors.New("replication history mismatch")
	ErrManagerClosed    = errors.New("replication manager is closed")
	ErrInvalidOperation = errors.New("invalid replication operation")
)

type Options struct {
	callerOwned bool

	InitialRole       Role
	InitialPrimaryURL string
	// AdvertiseURL is the HTTP(S) peer base URL. A nonempty value replaces the saved URL.
	AdvertiseURL string
	// Resource budgets are admission/stop thresholds, not exact Badger quotas.
	StagingBudgetBytes     int64
	RebuildBudgetBytes     int64
	MinFreeBytes           int64
	HistoryBudgetBytes     int64
	AuditBudgetBytes       int64
	AuditRetention         time.Duration
	HistoryIdleTimeout     time.Duration
	RecoveryBytesPerSecond int64

	root            string
	storePath       string
	NodeID          string
	role            Role   // Used only when initializing a new control directory.
	ClusterID       string // Used only when initializing a new control directory.
	MaxPackageBytes int64  // Maximum received package size in bytes; required for replica sync, not a disk quota.
	HTTPClient      *http.Client
	storeOptions    etsdb.Options
}

// Status is a point-in-time view of replication and role changes.
type Status struct {
	Partial bool `json:"partial_generation"`

	PromotionPending bool `json:"promotion_pending"`

	PrimaryURL       string          `json:"primary_url,omitempty"`
	AdvertiseURL     string          `json:"advertise_url,omitempty"`
	Bound            bool            `json:"bound"`
	Serving          bool            `json:"serving"`
	CanPromote       bool            `json:"can_promote"`
	PromotionBlocked string          `json:"promotion_blocked,omitempty"`
	PromotedAt       time.Time       `json:"promoted_at,omitempty"`
	AppliedAt        time.Time       `json:"applied_at,omitempty"`
	LastAckAt        time.Time       `json:"last_ack_at,omitempty"`
	RoleOperation    string          `json:"role_operation,omitempty"`
	Histories        []HistoryRecord `json:"histories"`

	Transfer          *TransferProgress `json:"snapshot_transfer,omitempty"`
	NodeID            string            `json:"node_id"`
	ClusterID         string            `json:"cluster_id"`
	HistoryID         string            `json:"history_id"`
	PreviousHistoryID string            `json:"previous_history_id,omitempty"`
	RejoinHistoryID   string            `json:"rejoin_history_id,omitempty"`
	Role              Role              `json:"role"`
	Generation        uint64            `json:"generation"`
	Position          uint64            `json:"position"`
	ProtectedPosition uint64            `json:"protected_position"`
	PositionTime      time.Time         `json:"position_time,omitempty"`
	LastSyncAt        time.Time         `json:"last_sync_at,omitempty"`
	LastSyncDuration  time.Duration     `json:"last_sync_duration,omitempty"`
	LastPackageBytes  int64             `json:"last_package_bytes,omitempty"`
	Applying          bool              `json:"applying"`
	FullRequired      bool              `json:"full_required"`
	LastError         string            `json:"last_error,omitempty"`
	UpstreamNodeID    string            `json:"upstream_node_id,omitempty"`
	Handoff           *Handoff          `json:"handoff,omitempty"`
}

// TransferProgress reports the active snapshot transfer.
type TransferProgress struct {
	ID     string `json:"id"`
	Since  uint64 `json:"since"`
	Target uint64 `json:"target"`
	Chunks uint64 `json:"chunks"`
	Bytes  int64  `json:"bytes"`
	Done   bool   `json:"done"`
}

type Handoff struct {
	Operation string `json:"operation,omitempty"`
	TargetURL string `json:"target_url,omitempty"`

	Target   string `json:"target"`
	History  string `json:"history"`
	Position uint64 `json:"position"`
}

// statusResponse retains the node protocol's status fields.
type statusResponse struct {
	Status
	DataPath string            `json:"data_path"`
	Transfer *snapshotTransfer `json:"snapshot_transfer,omitempty"`
}

type controlState struct {
	Status
	DataPath             string            `json:"data_path"`
	Transfer             *snapshotTransfer `json:"snapshot_transfer,omitempty"`
	FormatVersion        int               `json:"format_version"`
	HistoryBaselineBytes int64             `json:"history_baseline_bytes"`
}

type Manager struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	wake   chan struct{}
	jobMu  sync.Mutex
	opts   Options

	sessionMu sync.Mutex
	sessions  map[string]*snapshotSession

	mu              sync.RWMutex
	store           *engine.Store
	control         *engine.ReplicationControl
	root            string
	state           controlState
	ownsStore       bool
	closed          bool
	syncing         bool
	maxPackageBytes int64
	client          *http.Client
	storeOptions    etsdb.Options
	recoveryMu      sync.Mutex
	switchMu        sync.Mutex
	resourceMu      sync.Mutex
}

// openManager opens the durable role control plane around an already-open
// Store. This legacy constructor owns the Store; prefer newManager for a
// caller-owned Store with a single root directory. Persisted role and history
// take precedence over the supplied initialization options.
func openManager(ctx context.Context, db *engine.Store, opts Options) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if db == nil || opts.root == "" {
		return nil, fmt.Errorf("store and replication root are required")
	}
	root, err := filepath.Abs(opts.root)
	if err != nil {
		return nil, err
	}
	control, err := engine.AttachReplication(ctx, db)
	if err != nil {
		return nil, err
	}
	var m *Manager
	attached := false
	defer func() {
		if !attached {
			if m != nil {
				m.closeSnapshots()
			}
			control.Release()
		}
	}()
	m = &Manager{store: db, control: control, root: root, storeOptions: opts.storeOptions, ownsStore: !opts.callerOwned, opts: opts}
	path := filepath.Join(root, "control.json")
	b, err := os.ReadFile(path)
	if intent, intentErr := os.ReadFile(filepath.Join(root, "intent.json")); intentErr == nil {
		var pending controlState
		if err = json.Unmarshal(intent, &pending); err != nil {
			return nil, err
		}
		if err = writeAtomicJSON(path, pending); err != nil {
			return nil, err
		}
		b, err = intent, nil
	} else if !errors.Is(intentErr, os.ErrNotExist) {
		return nil, intentErr
	}
	if err == nil {
		if err = json.Unmarshal(b, &m.state); err != nil {
			return nil, fmt.Errorf("read replication control state: %w", err)
		}
		if m.state.FormatVersion != 2 || m.state.NodeID == "" || m.state.ClusterID == "" || m.state.HistoryID == "" || m.state.DataPath == "" || !validRole(m.state.Role) {
			return nil, fmt.Errorf("invalid replication control state")
		}
		if !filepath.IsAbs(m.state.DataPath) {
			m.state.DataPath = filepath.Join(db.RootPath(), m.state.DataPath)
		}
		if m.state.Transfer != nil && !filepath.IsAbs(m.state.Transfer.Path) {
			m.state.Transfer.Path = filepath.Join(db.RootPath(), m.state.Transfer.Path)
		}
		if filepath.Clean(m.state.DataPath) != filepath.Clean(engine.DataPath(db)) {
			return nil, fmt.Errorf("opened Store path does not match persisted replication generation")
		}
		if opts.NodeID != "" && opts.NodeID != m.state.NodeID {
			return nil, fmt.Errorf("configured node ID differs from persisted identity")
		}
		m.maxPackageBytes = opts.MaxPackageBytes
		m.client = opts.HTTPClient
		if m.client == nil {
			m.client = http.DefaultClient
		}
		if err = m.restoreSessions(ctx); err != nil {
			return nil, err
		}
		if m.state.Role == RolePrimary {
			floor := m.sessionFloor(m.state.Position)
			if floor == 0 && engine.ReplicationHistoryFloor(db) == 0 {
				floor = engine.ReplicationPosition(db)
			}
			if engine.ReplicationHistoryFloor(db) < floor {
				if err = engine.SetReplicationHistoryFloor(ctx, db, floor); err != nil {
					return nil, err
				}
			}
			m.state.ProtectedPosition = engine.ReplicationHistoryFloor(db)
			if m.state.PositionTime.IsZero() {
				m.state.PositionTime = time.Now().UTC()
			}
			if err = m.persistLocked(); err != nil {
				return nil, err
			}
		}
		if m.state.Role == RoleReplica && m.state.Applying && m.state.Transfer == nil {
			m.state.Applying = false
			m.state.FullRequired = true
			m.state.LastError = "replication import was interrupted; full rebuild required"
			if err = m.persistLocked(); err != nil {
				return nil, err
			}
		}
		err = m.control.SetRole(ctx, m.state.Role == RolePrimary)
		if err != nil {
			return nil, err
		}
		attached = true
		return m, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	role := opts.role
	if role == "" {
		role = RolePrimary
	}
	if !validRole(role) {
		return nil, fmt.Errorf("invalid initial role %q", role)
	}
	if role == RoleReplica && opts.MaxPackageBytes <= 0 {
		return nil, fmt.Errorf("replica maximum package size must be positive")
	}
	m.maxPackageBytes = opts.MaxPackageBytes
	m.client = opts.HTTPClient
	if m.client == nil {
		m.client = http.DefaultClient
	}
	nodeID := opts.NodeID
	if nodeID == "" {
		nodeID, err = randomID()
		if err != nil {
			return nil, err
		}
	}
	clusterID := opts.ClusterID
	if clusterID == "" {
		clusterID, err = randomID()
		if err != nil {
			return nil, err
		}
	}
	historyID, err := randomID()
	if err != nil {
		return nil, err
	}
	m.state = controlState{
		FormatVersion: 2,
		DataPath:      engine.DataPath(db),
		Status: Status{
			NodeID:       nodeID,
			ClusterID:    clusterID,
			HistoryID:    historyID,
			Role:         role,
			Generation:   1,
			PositionTime: time.Now().UTC(),
			FullRequired: role == RoleReplica,
			Bound:        role == RolePrimary,
			PrimaryURL:   opts.InitialPrimaryURL,
			AdvertiseURL: opts.AdvertiseURL,
		},
	}
	m.state.Histories = []HistoryRecord{{ID: historyID, Node: nodeID, Created: time.Now().UTC()}}
	if err = m.persistLocked(); err != nil {
		return nil, err
	}
	if role == RolePrimary {
		floor := engine.ReplicationPosition(db)
		if err = engine.SetReplicationHistoryFloor(ctx, db, floor); err != nil {
			return nil, err
		}
		m.state.ProtectedPosition = floor
		if err = m.persistLocked(); err != nil {
			return nil, err
		}
	}
	err = m.control.SetRole(ctx, role == RolePrimary)
	if err != nil {
		return nil, err
	}
	attached = true
	return m, nil
}

// openManagerFromRoot reopens the persisted data generation and manager state.
// Replica roles reopen without local monitoring or maintenance writers.
func openManagerFromRoot(ctx context.Context, opts Options) (*Manager, error) {
	if opts.root == "" {
		return nil, fmt.Errorf("replication root is required")
	}
	root, err := filepath.Abs(opts.root)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(root, "control.json"))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) || opts.storePath == "" {
			return nil, err
		}
		var db *engine.Store
		if opts.role == RoleReplica {
			db, err = engine.OpenForReplication(opts.storePath, opts.storeOptions)
		} else {
			db, err = engine.Open(opts.storePath, opts.storeOptions)
		}
		if err != nil {
			return nil, err
		}
		m, openErr := openManager(ctx, db, opts)
		if openErr != nil {
			_ = db.Close(context.Background())
			return nil, openErr
		}
		return m, nil
	}
	var persisted controlState
	if err = json.Unmarshal(b, &persisted); err != nil {
		return nil, err
	}
	var db *engine.Store
	if persisted.Role == RoleReplica || persisted.Role == RoleFenced {
		db, err = engine.OpenForReplication(persisted.DataPath, opts.storeOptions)
	} else {
		db, err = engine.Open(persisted.DataPath, opts.storeOptions)
	}
	if err != nil {
		return nil, err
	}
	m, err := openManager(ctx, db, opts)
	if err != nil {
		_ = db.Close(context.Background())
		return nil, err
	}
	return m, nil
}

func validRole(r Role) bool { return r == RolePrimary || r == RoleReplica || r == RoleFenced }

func randomID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func (m *Manager) persistLocked() error {
	state := m.state
	if !m.ownsStore {
		rel, err := filepath.Rel(m.store.RootPath(), state.DataPath)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return etsdb.ErrManagedState
		}
		state.DataPath = rel
		if state.Transfer != nil {
			t := *state.Transfer
			rel, err := filepath.Rel(m.store.RootPath(), t.Path)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
				return etsdb.ErrManagedState
			}
			t.Path = rel
			state.Transfer = &t
		}
	}
	intent := filepath.Join(m.root, "intent.json")
	if err := writeAtomicJSON(intent, state); err != nil {
		return err
	}
	err := writeAtomicJSON(filepath.Join(m.root, "control.json"), state)
	if err == nil {
		err = durable.Remove(intent)
	}
	if err != nil {
		// No role may be reopened after an ambiguous metadata publication.
		_ = m.control.SetRole(context.Background(), false)
	}
	return err
}

// Status returns an independent copy of the current replication status.
func (m *Manager) Status() Status {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.statusLocked()
}

func (m *Manager) statusLocked() Status {
	status := m.state.Status
	if t := m.state.Transfer; t != nil {
		status.Transfer = &TransferProgress{
			ID: t.ID, Since: t.Since, Target: t.Target, Chunks: t.Chunks, Bytes: t.Bytes, Done: t.Done,
		}
	}
	if status.Handoff != nil {
		status.Handoff = new(*status.Handoff)
	}
	status.Histories = append([]HistoryRecord(nil), status.Histories...)
	status.Serving = !m.closed && status.Role == RolePrimary && !status.PromotionPending && m.control.Ready()
	status.CanPromote = !m.closed && status.Role == RoleReplica && !status.FullRequired && !status.Applying && status.Position > 0
	if !status.CanPromote {
		status.PromotionBlocked = "requires an idle, complete replica checkpoint"
	}
	return status
}

func (m *Manager) protocolStatus() statusResponse {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.protocolStatusLocked()
}

func (m *Manager) protocolStatusLocked() statusResponse {
	response := statusResponse{Status: m.statusLocked(), DataPath: m.state.DataPath}
	if transfer := m.state.Transfer; transfer != nil {
		copy := *transfer
		copy.Cursor = append([]byte(nil), transfer.Cursor...)
		copy.Histories = append([]HistoryRecord(nil), transfer.Histories...)
		response.Transfer = &copy
	}
	return response
}

func (m *Manager) generationPaths() (active, staging string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.state.Transfer != nil {
		staging = m.state.Transfer.Path
	}
	return m.state.DataPath, staging
}

func (m *Manager) recordSyncMetrics(at time.Time, elapsed time.Duration, size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.state.Role != RoleReplica {
		return ErrInvalidOperation
	}
	previous := m.state
	m.state.LastSyncAt = at.UTC()
	m.state.LastSyncDuration = elapsed
	m.state.LastPackageBytes = size
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return err
	}
	return nil
}

func (m *Manager) completeRejoinHistory(expected string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.RejoinHistoryID == "" {
		return nil
	}
	if m.state.RejoinHistoryID != expected || m.state.HistoryID != expected || m.state.Role != RoleReplica || m.state.FullRequired || m.state.Applying {
		return ErrHistoryMismatch
	}
	previous := m.state
	m.state.RejoinHistoryID = ""
	m.state.Handoff = nil
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return err
	}
	return nil
}

// withPrimary holds a role read lock for the complete callback. Callers must
// not retain Store handles or query streams beyond the callback.
func (m *Manager) withPrimary(ctx context.Context, fn func(*engine.Store) error) error {
	if fn == nil {
		return fmt.Errorf("primary callback is required")
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrManagerClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.state.Role != RolePrimary {
		return ErrNotPrimary
	}
	return fn(m.store)
}

// promote performs an explicit failover takeover. The caller's isolation and
// data-loss acknowledgements are persisted with the new history before return.
func (m *Manager) failover(ctx context.Context, expectedHistory string, isolated, acceptLoss bool) (Status, error) {
	if !isolated || !acceptLoss {
		return m.Status(), ErrConfirmation
	}
	return m.promote(ctx, expectedHistory, 0)
}

// promotePlanned completes the second half of a planned handoff after this
// replica has applied and acknowledged the source's fixed final position.
func (m *Manager) promotePlanned(ctx context.Context, expectedHistory string, finalPosition uint64) (Status, error) {
	m.mu.RLock()
	grant := m.state.Handoff
	valid := grant != nil && grant.Target == m.state.NodeID && grant.History == expectedHistory && grant.Position == finalPosition
	m.mu.RUnlock()
	if !valid {
		return m.Status(), ErrInvalidOperation
	}
	return m.promote(ctx, expectedHistory, finalPosition)
}

func (m *Manager) promote(ctx context.Context, expectedHistory string, finalPosition uint64) (Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return m.statusLocked(), ErrManagerClosed
	}
	if err := ctx.Err(); err != nil {
		return m.statusLocked(), err
	}
	if expectedHistory != m.state.HistoryID || m.state.Role != RoleReplica || m.syncing || m.state.Applying || m.state.FullRequired || m.state.Position < finalPosition {
		return m.statusLocked(), ErrHistoryMismatch
	}
	history, err := randomID()
	if err != nil {
		return m.statusLocked(), err
	}
	previous := m.state
	m.state.PreviousHistoryID = m.state.HistoryID
	m.state.HistoryID = history
	// The incoming grant belongs to the parent history, and has now been
	// consumed. HistoryRecord retains its operation for the old primary's repair.
	m.state.Handoff = nil
	m.state.Role = RolePrimary
	m.state.PromotionPending = true
	m.state.FullRequired = false
	m.state.PromotedAt = time.Now().UTC()
	m.state.Histories = append(append([]HistoryRecord(nil), m.state.Histories...), HistoryRecord{ID: history, Parent: previous.HistoryID, ForkPosition: previous.Position, Node: m.state.NodeID, Operation: m.state.RoleOperation, Created: m.state.PromotedAt})
	if err = m.persistLocked(); err != nil {
		m.state = previous
		return m.statusLocked(), err
	}
	if m.store != nil {
		floor := engine.ReplicationPosition(m.store)
		if err = engine.SetReplicationHistoryFloor(ctx, m.store, floor); err != nil {
			m.state.Role = RoleFenced
			_ = m.persistLocked()
			return m.statusLocked(), err
		}
		m.state.ProtectedPosition = floor
		if err = m.persistLocked(); err != nil {
			m.state.Role = RoleFenced
			return m.statusLocked(), err
		}
	}
	if m.store != nil {
		if err = m.control.SetRole(ctx, true); err != nil {
			m.state.Role = RoleFenced
			_ = m.persistLocked()
			return m.statusLocked(), err
		}
	}

	m.state.PromotionPending = false
	if err = m.persistLocked(); err != nil {
		return m.statusLocked(), err
	}
	return m.statusLocked(), nil
}

// demote fences this node and preserves local data. rejoin must reconcile that
// data before allowing a full replica rebuild.
func (m *Manager) demote(ctx context.Context, expectedHistory string) (Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return m.statusLocked(), ErrManagerClosed
	}
	if err := ctx.Err(); err != nil {
		return m.statusLocked(), err
	}
	if m.state.Role != RolePrimary || expectedHistory != m.state.HistoryID {
		return m.statusLocked(), ErrHistoryMismatch
	}
	previous := m.state
	m.state.Role = RoleFenced
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return m.statusLocked(), err
	}
	if err := m.control.SetRole(ctx, false); err != nil {
		return m.statusLocked(), err
	}

	return m.statusLocked(), nil
}

// Handler exposes the initial management endpoints. Hosts should wrap it with
// authentication, authorization, and TLS before publishing it.
// Register it with mux.Handle(HTTPPathPrefix, m.Handler()).
func (m *Manager) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(HTTPPathPrefix+"status", m.handleStatus)
	mux.HandleFunc(HTTPPathPrefix+"exports", m.handleSnapshot)
	mux.HandleFunc(HTTPPathPrefix+"exports/snapshot", m.handleSnapshot)
	mux.HandleFunc(HTTPPathPrefix+"acks", m.handleAck)
	mux.HandleFunc(HTTPPathPrefix+"role-changes", m.handleRoleChange)
	mux.HandleFunc(HTTPPathPrefix+"internal/handoff", m.handleHandoff)
	mux.HandleFunc(HTTPPathPrefix+"operations/", m.handleOperation)
	mux.HandleFunc(HTTPPathPrefix+"recoveries/", m.handleRecovery)
	mux.HandleFunc(HTTPPathPrefix+"recoveries/batches", m.handleRecoveryBatch)
	mux.HandleFunc(HTTPPathPrefix+"recoveries/complete", m.handleRecoveryComplete)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			http.Error(w, ErrManagerClosed.Error(), 503)
			return
		}
		m.wg.Add(1)
		workerCtx := m.ctx
		m.mu.Unlock()
		defer m.wg.Done()
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		if workerCtx != nil {
			stop := context.AfterFunc(workerCtx, cancel)
			defer stop()
		}
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (m *Manager) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, m.protocolStatus())
}

func (m *Manager) expireHistoryProtection() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || (m.state.Role != RolePrimary && m.state.Role != RoleFenced) || m.store == nil || m.state.PositionTime.IsZero() || time.Since(func() time.Time {
		if !m.state.LastAckAt.IsZero() {
			return m.state.LastAckAt
		}
		return m.state.PositionTime
	}()) <= func() time.Duration {
		if m.opts.HistoryIdleTimeout > 0 {
			return m.opts.HistoryIdleTimeout
		}
		return historyProtectionTTL
	}() {
		return
	}
	position := m.sessionFloor(engine.ReplicationPosition(m.store))
	if err := engine.SetReplicationHistoryFloor(context.Background(), m.store, position); err != nil {
		m.state.LastError = err.Error()
		_ = m.persistLocked()
		return
	}
	m.state.ProtectedPosition = position
	m.state.LastError = "replica history protection expired; full rebuild required"
	_ = m.persistLocked()
}

type ackRequest struct {
	Session  string `json:"session"`
	Receiver string `json:"receiver"`
	Source   string `json:"source"`

	HistoryID string `json:"history_id"`
	Position  uint64 `json:"position"`
}

// recordAppliedPosition is called only after an imported stream is durable and
// validated. Full imports clear FullRequired; incremental imports may advance
// only the existing history.
func (m *Manager) recordAppliedPosition(ctx context.Context, history string, position uint64, full bool) (Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return m.statusLocked(), ErrManagerClosed
	}
	if err := ctx.Err(); err != nil {
		return m.statusLocked(), err
	}
	if m.state.Role != RoleReplica || !m.state.Applying || history != m.state.HistoryID || (!full && m.state.FullRequired) || position < m.state.Position {
		return m.statusLocked(), ErrHistoryMismatch
	}
	previous := m.state
	m.state.Position = position
	m.state.AppliedAt = time.Now().UTC()
	m.state.Applying = false
	m.state.Partial = false
	m.state.LastError = ""
	if full {
		m.state.FullRequired = false
	}
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return m.statusLocked(), err
	}
	return m.statusLocked(), nil
}

func (m *Manager) handleAck(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req ackRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		http.Error(w, ErrManagerClosed.Error(), http.StatusConflict)
		return
	}
	if (m.state.Role != RolePrimary && m.state.Role != RoleFenced) || req.HistoryID != m.state.HistoryID || req.Position < m.state.Position {
		http.Error(w, ErrHistoryMismatch.Error(), http.StatusConflict)
		return
	}
	if m.store == nil || req.Position > engine.ReplicationPosition(m.store) {
		http.Error(w, "ACK position is ahead of source", http.StatusConflict)
		return
	}
	if req.Session == "" {
		http.Error(w, "ACK requires a bound session", 400)
		return
	}
	if req.Session != "" {
		m.sessionMu.Lock()
		session := m.sessions[req.Session]
		m.sessionMu.Unlock()
		if session == nil || session.info.Receiver != req.Receiver || session.info.Source != req.Source || session.info.Target != req.Position || session.info.History != req.HistoryID {
			http.Error(w, "ACK session mismatch", 409)
			return
		}
		if err := m.closeSnapshot(req.Session); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
	}
	previous := m.state
	m.state.Position = req.Position
	m.state.LastAckAt = time.Now().UTC()
	if err := m.persistLocked(); err != nil {
		m.state = previous
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := engine.SetReplicationHistoryFloor(r.Context(), m.store, m.sessionFloor(req.Position)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	m.state.ProtectedPosition = engine.ReplicationHistoryFloor(m.store)
	if err := m.persistLocked(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, m.protocolStatusLocked())
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	if m.cancel != nil {
		m.cancel()
	}
	db := m.store
	m.mu.Unlock()
	m.wg.Wait()
	m.closeSnapshots()
	m.control.Release()
	if db != nil && m.ownsStore {
		return db.Close(context.Background())
	}
	return nil
}

func (m *Manager) String() string {
	s := m.Status()
	return fmt.Sprintf("replication node %s (%s, generation %d)", s.NodeID, strings.ToUpper(string(s.Role)), s.Generation)
}

// newManager attaches replication to a caller-owned Store. The caller retains
// the Store pointer and closes it after stopping the Manager and its tasks.
// The replication directory is derived from Store.RootPath; no extra path is needed.
func newManager(ctx context.Context, db *engine.Store, opts Options) (*Manager, error) {
	if db == nil {
		return nil, fmt.Errorf("store is required")
	}
	if opts.root != "" || opts.storePath != "" {
		return nil, fmt.Errorf("newManager derives all paths from the Store")
	}
	opts.root = filepath.Join(db.RootPath(), "_replication")
	opts.storeOptions = engine.ReplicationOptions(db)
	opts.callerOwned = true
	m, err := openManager(ctx, db, opts)
	if err != nil {
		return nil, err
	}
	// Publish the marker only after the Store has recoverable control state.
	if err := m.control.MarkManaged(); err != nil {
		_ = m.Close()
		return nil, err
	}
	return m, nil
}

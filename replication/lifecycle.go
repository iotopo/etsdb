package replication

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

type ChangeMode string

const (
	Planned  ChangeMode = "planned"
	Failover ChangeMode = "failover"
	Rejoin   ChangeMode = "rejoin"
)

type RoleChange struct {
	Target             Role       `json:"target"`
	Mode               ChangeMode `json:"mode"`
	RequestID          string     `json:"request_id"`
	ExpectedHistory    string     `json:"expected_history"`
	PrimaryURL         string     `json:"primary_url,omitempty"`
	OldPrimaryIsolated bool       `json:"old_primary_isolated"`
	AcceptDataLoss     bool       `json:"accept_data_loss"`
}

type HistoryRecord struct {
	ID           string    `json:"id"`
	Parent       string    `json:"parent,omitempty"`
	ForkPosition uint64    `json:"fork_position"`
	Node         string    `json:"node"`
	Operation    string    `json:"operation,omitempty"`
	Created      time.Time `json:"created"`
}

// Start attaches one controller to a caller-owned Store and starts its workers.
// Pass a Store opened by ETSDB. Persisted roles and upstream addresses take
// precedence over bootstrap defaults. A nonempty AdvertiseURL updates the
// local peer address.
func Start(ctx context.Context, store etsdb.Store, opts Options) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	db, ok := store.(*engine.Store)
	if !ok || db == nil {
		return nil, fmt.Errorf("a Store opened by ETSDB is required")
	}
	if opts.root != "" || opts.storePath != "" || opts.role != "" {
		return nil, fmt.Errorf("use InitialRole and the Store's root directory")
	}
	opts.role = opts.InitialRole
	if opts.StagingBudgetBytes <= 0 || opts.RebuildBudgetBytes <= 0 || opts.HistoryBudgetBytes <= 0 {
		return nil, fmt.Errorf("StagingBudgetBytes, RebuildBudgetBytes, and HistoryBudgetBytes must be configured")
	}
	if opts.MaxPackageBytes == 0 {
		opts.MaxPackageBytes = 8 << 20
	}
	if opts.MaxPackageBytes < 16 || opts.MinFreeBytes < 0 || opts.AuditBudgetBytes < 0 || opts.RecoveryBytesPerSecond < 0 || opts.AuditRetention < 0 || opts.HistoryIdleTimeout < 0 {
		return nil, fmt.Errorf("invalid replication limits or timeouts")
	}
	if opts.HistoryIdleTimeout == 0 {
		opts.HistoryIdleTimeout = time.Hour
	}
	if opts.AuditBudgetBytes == 0 {
		opts.AuditBudgetBytes = 512 << 20
	}
	if opts.AuditRetention == 0 {
		opts.AuditRetention = 30 * 24 * time.Hour
	}
	if opts.RecoveryBytesPerSecond == 0 {
		opts.RecoveryBytesPerSecond = 1 << 20
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = defaultHTTPClient()
	}
	if opts.InitialPrimaryURL != "" {
		upstream, err := normalizeURL(opts.InitialPrimaryURL)
		if err != nil {
			return nil, fmt.Errorf("InitialPrimaryURL: %w", err)
		}
		opts.InitialPrimaryURL = upstream
	}
	if opts.AdvertiseURL != "" {
		address, err := normalizeURL(opts.AdvertiseURL)
		if err != nil {
			return nil, fmt.Errorf("AdvertiseURL: %w", err)
		}
		opts.AdvertiseURL = address
	}
	// Reject an unsafe first join before writing the managed marker or fencing
	// the caller's standalone Store. Either durable file makes bootstrap options
	// irrelevant: an intent may be the only surviving role commit after a crash.
	existing := false
	for _, name := range []string{"control.json", "intent.json"} {
		_, err := os.Stat(filepath.Join(db.RootPath(), "_replication", name))
		if err == nil {
			existing = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if !existing {
		if opts.role != "" && opts.role != RolePrimary && opts.role != RoleReplica {
			return nil, fmt.Errorf("invalid initial role %q", opts.role)
		}
		if opts.role == RoleReplica {
			if opts.InitialPrimaryURL == "" {
				return nil, fmt.Errorf("InitialPrimaryURL is required for a new replica")
			}
			empty, err := engine.EmptyForReplication(ctx, db)
			if err != nil || !empty {
				return nil, errors.Join(fmt.Errorf("first replica join requires an empty user namespace"), err)
			}
		}
	}
	m, err := newManager(ctx, db, opts)
	if err != nil {
		return nil, err
	}
	fail := func(err error) (*Manager, error) { _ = m.Close(); return nil, err }
	if !m.state.Bound && m.state.Role == RoleReplica {
		if opts.InitialPrimaryURL == "" && m.state.PrimaryURL == "" {
			return fail(fmt.Errorf("InitialPrimaryURL is required for a new replica"))
		}
		// A first join may never silently overwrite business data.
		empty, e := engine.EmptyForReplication(ctx, db)
		if e != nil || !empty {
			return fail(errors.Join(fmt.Errorf("first replica join requires an empty user namespace"), e))
		}
	}
	if m.state.PrimaryURL == "" && opts.InitialPrimaryURL != "" {
		m.state.PrimaryURL = opts.InitialPrimaryURL
	}
	if opts.AdvertiseURL != "" && opts.AdvertiseURL != m.state.AdvertiseURL {
		// A pending operation from an older version may already have a grant
		// tied to the previous valid address, so preserve it before updating.
		if _, err := normalizeURL(m.state.AdvertiseURL); err == nil {
			pending, err := m.pendingOperation()
			if err != nil {
				return fail(err)
			}
			if pending != nil && pending.Change.Mode == Planned && pending.Phase != "submitted" && pending.TargetURL == "" {
				pending.TargetURL = m.state.AdvertiseURL
				if err = m.saveOperation(*pending); err != nil {
					return fail(err)
				}
			}
		}
		m.state.AdvertiseURL = opts.AdvertiseURL
	}
	if m.state.Role == RolePrimary {
		m.state.Bound = true
	}
	if len(m.state.Histories) == 0 {
		m.state.Histories = []HistoryRecord{{ID: m.state.HistoryID, Node: m.state.NodeID, Created: time.Now().UTC()}}
	}
	if err = m.persistLocked(); err != nil {
		return fail(err)
	}
	m.ctx, m.cancel = context.WithCancel(ctx)
	m.wake = make(chan struct{}, 1)

	m.wg.Add(2)
	go m.supervise()
	go m.maintainReplication()
	return m, nil
}

func normalizeURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimRight(raw, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return "", fmt.Errorf("a plain HTTP(S) peer URL is required")
	}
	return u.String(), nil
}

// ChangeRole durably submits an idempotent operation. Work uses the Manager
// context, not the submitting request's lifetime.
func (m *Manager) ChangeRole(ctx context.Context, req RoleChange) (Operation, error) {
	if err := ctx.Err(); err != nil {
		return Operation{}, err
	}
	if req.RequestID == "" || req.ExpectedHistory == "" {
		return Operation{}, fmt.Errorf("request ID and expected history are required")
	}
	if (req.Target == RolePrimary && req.Mode != Planned && req.Mode != Failover) || (req.Target == RoleReplica && req.Mode != Rejoin) || (req.Target != RolePrimary && req.Target != RoleReplica) {
		return Operation{}, ErrInvalidOperation
	}
	if req.Mode == Failover && (!req.OldPrimaryIsolated || !req.AcceptDataLoss) {
		return Operation{}, ErrConfirmation
	}
	if req.PrimaryURL != "" {
		var err error
		req.PrimaryURL, err = normalizeURL(req.PrimaryURL)
		if err != nil {
			return Operation{}, err
		}
	}
	m.jobMu.Lock()
	defer m.jobMu.Unlock()
	m.mu.RLock()
	st, closed := m.state.Status, m.closed
	m.mu.RUnlock()
	if closed {
		return Operation{}, ErrManagerClosed
	}
	payload, _ := json.Marshal(req)
	id := hashID(st.NodeID + ":role-change:" + req.RequestID)
	fingerprint := hashID(string(payload))
	if op, err := m.Operation(id); err == nil {
		if op.Fingerprint != fingerprint {
			return Operation{}, fmt.Errorf("request ID reused with different parameters")
		}
		return op, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return Operation{}, err
	}
	if st.HistoryID != req.ExpectedHistory {
		return Operation{}, ErrHistoryMismatch
	}
	if req.Mode == Rejoin && req.PrimaryURL == "" {
		return Operation{}, fmt.Errorf("rejoin requires PrimaryURL")
	}
	if req.Mode != Rejoin && st.Role != RoleReplica {
		return Operation{}, ErrInvalidOperation
	}
	if req.Mode == Planned {
		if st.PrimaryURL == "" {
			return Operation{}, fmt.Errorf("planned promotion requires a persisted upstream URL")
		}
		if _, err := normalizeURL(st.AdvertiseURL); err != nil {
			return Operation{}, fmt.Errorf("planned promotion requires a valid AdvertiseURL: %w", err)
		}
	}
	if req.Mode == Failover && (st.Applying || st.FullRequired || st.Position == 0) {
		return Operation{}, ErrInvalidOperation
	}
	pending, err := m.pendingOperation()
	if err != nil {
		return Operation{}, err
	}
	if pending != nil {
		return Operation{}, fmt.Errorf("role operation %s is unfinished", pending.ID)
	}
	op := Operation{ID: id, RequestID: req.RequestID, Kind: "role-change", State: "queued", Phase: "submitted", ExpectedHistory: req.ExpectedHistory, Fingerprint: fingerprint, Change: &req, Started: time.Now().UTC()}
	if err = m.admitAudit(16 << 10); err != nil {
		return Operation{}, err
	}
	if err = m.saveOperation(op); err != nil {
		return Operation{}, err
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
	return op, nil
}

func (m *Manager) pendingOperation() (*Operation, error) {
	entries, err := os.ReadDir(filepath.Join(m.root, "operations"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		var op Operation
		if err = readJSON(filepath.Join(m.root, "operations", e.Name()), &op); err != nil {
			return nil, err
		}
		if op.Change != nil && op.State != "completed" && op.State != "rejected" {
			return &op, nil
		}
	}
	return nil, nil
}

func (m *Manager) supervise() {
	defer m.wg.Done()
	delay := time.Duration(0)
	retry := time.Second
	for {
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-m.ctx.Done():
				timer.Stop()
				return
			case <-m.wake:
				timer.Stop()
			case <-timer.C:
			}
		}
		if m.ctx.Err() != nil {
			return
		}
		m.jobMu.Lock()
		op, err := m.pendingOperation()
		m.jobMu.Unlock()
		if err == nil && op != nil {
			err = m.runRoleOperation(m.ctx, op)
		} else if err == nil {
			st := m.Status()
			if st.Role == RoleReplica && st.PrimaryURL != "" {
				_, err = m.syncInterval(m.ctx, st.PrimaryURL, "")
			}
			if st.Role == RoleFenced && st.Handoff != nil && st.Handoff.TargetURL != "" {
				err = m.followHandoff(m.ctx, st)
			}
		}
		if err != nil {
			m.setTaskError(err)
			delay = retry + time.Duration(time.Now().UnixNano()%int64(retry/4+1))
			retry = min(retry*2, time.Minute)
		} else {
			retry = time.Second
			delay = defaultSyncInterval
		}
	}
}

func (m *Manager) runRoleOperation(ctx context.Context, op *Operation) error {
	req := *op.Change
	if op.State == "queued" {
		op.State = "running"
		if err := m.saveOperation(*op); err != nil {
			return err
		}
	}
	st := m.Status()
	if req.Target == RolePrimary && st.RoleOperation == op.ID && st.PromotionPending {
		if err := m.control.SetRole(ctx, true); err != nil {
			return err
		}
		m.mu.Lock()
		m.state.Role = RolePrimary
		m.state.PromotionPending = false
		err := m.persistLocked()
		m.mu.Unlock()
		if err != nil {
			return err
		}
		st = m.Status()
	}
	// Only the exact committed operation may be recognized after a crash.
	if req.Target == RolePrimary && st.Role == RolePrimary && st.RoleOperation == op.ID {
		op.State, op.Phase, op.Result = "completed", "serving", m.Status()
		return m.saveOperation(*op)
	}
	var err error
	switch req.Mode {
	case Failover:
		err = m.setRoleOperation(op.ID)
		if err == nil {
			_, err = m.promote(ctx, req.ExpectedHistory, 0)
		}
	case Planned:
		err = m.runPlanned(ctx, op)
	case Rejoin:
		if st.Role == RolePrimary {
			_, err = m.demote(ctx, req.ExpectedHistory)
		}
		if err == nil {
			var inner Operation
			inner, err = m.rejoin(ctx, req.PrimaryURL, op.ID)
			op.Recovery = inner.Recovery
			if err == nil {
				m.mu.Lock()
				m.state.PrimaryURL = req.PrimaryURL
				err = m.persistLocked()
				m.mu.Unlock()
			}
		}
	}
	if err != nil {
		op.State, op.Error = "retrying", err.Error()
		_ = m.saveOperation(*op)
		return err
	}
	op.State, op.Phase, op.Error, op.Result = "completed", "serving", "", m.Status()
	if req.Mode == Rejoin {
		op.Phase = "protected"
	}
	return m.saveOperation(*op)
}

func (m *Manager) setRoleOperation(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.RoleOperation = id
	return m.persistLocked()
}

func (m *Manager) handleRoleChange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req RoleChange
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		http.Error(w, "invalid role change", 400)
		return
	}
	op, err := m.ChangeRole(r.Context(), req)
	if err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	writeJSON(w, http.StatusAccepted, op)
}

func (m *Manager) setTaskError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.closed {
		m.state.LastError = err.Error()
		_ = m.persistLocked()
	}
}

func (m *Manager) maintainReplication() {
	defer m.wg.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case now := <-ticker.C:
			if err := m.reclaimSessions(now); err != nil {
				m.setTaskError(err)
			}
			m.expireHistoryProtection()
			if err := m.enforceHistoryBudget(m.ctx); err != nil {
				m.setTaskError(err)
			}
			if err := m.reclaimArtifacts(now); err != nil {
				m.setTaskError(err)
			}
			if err := m.cleanupOldGenerations(now); err != nil {
				m.setTaskError(err)
			}
		}
	}
}

func hasAncestor(st Status, id string) bool {
	current := st.HistoryID
	for n := 0; n <= len(st.Histories); n++ {
		if current == id {
			return true
		}
		parent := ""
		for _, h := range st.Histories {
			if h.ID == current {
				parent = h.Parent
				break
			}
		}
		if parent == "" {
			return false
		}
		current = parent
	}
	return false
}

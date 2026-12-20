package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/iotopo/etsdb/internal/engine"
)

type handoffRequest struct {
	Operation string `json:"operation"`
	Cluster   string `json:"cluster"`
	History   string `json:"history"`
	Target    string `json:"target"`
	TargetURL string `json:"target_url"`
}

func (m *Manager) runPlanned(ctx context.Context, op *Operation) error {
	st := m.Status()
	if op.Phase == "submitted" {
		if _, err := m.syncInterval(ctx, st.PrimaryURL, op.ExpectedHistory); err != nil {
			return err
		}
		// Retries must match any grant the old primary has already persisted.
		op.TargetURL = st.AdvertiseURL
		op.Phase = "precaught"
		if err := m.saveOperation(*op); err != nil {
			return err
		}
	}
	st = m.Status()
	targetURL := op.TargetURL
	if targetURL == "" {
		targetURL = st.AdvertiseURL
	}
	body, _ := json.Marshal(handoffRequest{Operation: op.ID, Cluster: st.ClusterID, History: op.ExpectedHistory, Target: st.NodeID, TargetURL: targetURL})
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(st.PrimaryURL, "/")+HTTPPathPrefix+"internal/handoff", bytes.NewReader(body))
	if err != nil {
		return err
	}
	response, err := m.client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		msg, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("handoff returned %s: %s", response.Status, msg)
	}
	var source Status
	if err = json.NewDecoder(response.Body).Decode(&source); err != nil {
		return err
	}
	grant := source.Handoff
	if source.Role != RoleFenced || source.ClusterID != st.ClusterID || source.HistoryID != op.ExpectedHistory || grant == nil || grant.Operation != op.ID || grant.Target != st.NodeID {
		return ErrHistoryMismatch
	}
	op.Phase, op.Position = "fenced", grant.Position
	if err = m.saveOperation(*op); err != nil {
		return err
	}
	if _, err = m.syncInterval(ctx, st.PrimaryURL, op.ExpectedHistory); err != nil {
		return err
	}
	m.mu.Lock()
	if m.state.Position != grant.Position {
		m.mu.Unlock()
		return ErrHistoryMismatch
	}
	m.state.Handoff = grant
	m.state.RoleOperation = op.ID
	err = m.persistLocked()
	m.mu.Unlock()
	if err != nil {
		return err
	}
	_, err = m.promotePlanned(ctx, op.ExpectedHistory, grant.Position)
	return err
}

// This is an internal handshake. The host must authorize it separately from
// the user-facing role-changes endpoint.
func (m *Manager) handleHandoff(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", 405)
		return
	}
	var req handoffRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil || req.Operation == "" || req.Target == "" {
		http.Error(w, "invalid handoff", 400)
		return
	}
	if _, err := normalizeURL(req.TargetURL); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	m.switchMu.Lock()
	defer m.switchMu.Unlock()
	st := m.Status()
	if st.ClusterID != req.Cluster || st.HistoryID != req.History {
		http.Error(w, ErrHistoryMismatch.Error(), 409)
		return
	}
	if st.Handoff != nil && st.Handoff.History == st.HistoryID {
		grant := st.Handoff
		if grant.Operation != req.Operation || grant.Target != req.Target || grant.TargetURL != req.TargetURL {
			http.Error(w, ErrInvalidOperation.Error(), 409)
			return
		}
		if err := m.ensureFencedStore(r.Context()); err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		writeJSON(w, 200, m.protocolStatus())
		return
	}
	// Persist fencing before stopping workers. A lost response or process exit
	// can never bring the old primary back into service.
	if st.Role == RolePrimary {
		if _, _, err := m.fenceForSwitchover(r.Context(), req.History); err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
	}
	if err := m.ensureFencedStore(r.Context()); err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	m.mu.Lock()
	m.state.Handoff = &Handoff{Operation: req.Operation, Target: req.Target, TargetURL: req.TargetURL, History: req.History, Position: engine.ReplicationPosition(m.store)}
	err := m.persistLocked()
	m.mu.Unlock()
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, 200, m.protocolStatus())
}

func (m *Manager) followHandoff(ctx context.Context, st Status) error {
	target, err := fetchStatus(ctx, m.client, st.Handoff.TargetURL)
	if err != nil {
		return err
	}
	if target.NodeID != st.Handoff.Target || target.ClusterID != st.ClusterID || target.Role != RolePrimary || target.RoleOperation != st.Handoff.Operation || !hasAncestor(target, st.HistoryID) {
		return ErrHistoryMismatch
	}
	_, err = m.ChangeRole(ctx, RoleChange{Target: RoleReplica, Mode: Rejoin, RequestID: st.Handoff.Operation + ":repair", ExpectedHistory: st.HistoryID, PrimaryURL: st.Handoff.TargetURL})
	return err
}

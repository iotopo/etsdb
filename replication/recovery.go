package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/durable"
	"github.com/iotopo/etsdb/internal/engine"
)

type Operation struct {
	Fingerprint     string      `json:"fingerprint,omitempty"`
	Phase           string      `json:"phase,omitempty"`
	Change          *RoleChange `json:"change,omitempty"`
	ID              string      `json:"id"`
	RequestID       string      `json:"request_id"`
	Kind            string      `json:"kind"`
	State           string      `json:"state"`
	Started         time.Time   `json:"started"`
	Updated         time.Time   `json:"updated"`
	Error           string      `json:"error,omitempty"`
	Recovery        string      `json:"recovery_id,omitempty"`
	Position        uint64      `json:"position,omitempty"`
	ExpectedHistory string      `json:"expected_history,omitempty"`
	// TargetURL is the peer address used throughout a planned handoff.
	TargetURL string `json:"target_url,omitempty"`
	Result    Status `json:"result,omitempty"`
}

// RecoveryView describes the source snapshot used for reconciliation.
type RecoveryView = engine.RecoveryView

// RecoveryCursor identifies the last sample examined in the source snapshot.
type RecoveryCursor = engine.RecoveryCursor

// RecoverySample describes one sample submitted for reconciliation.
type RecoverySample = engine.RecoverySample

// RecoveryResult records the outcome of reconciling a sample.
type RecoveryResult = engine.RecoveryResult

type RecoveryReport struct {
	DetailsExpired bool           `json:"details_expired"`
	View           *RecoveryView  `json:"view,omitempty"`
	LogicalCursor  RecoveryCursor `json:"logical_cursor"`
	Sequence       uint64         `json:"sequence"`

	ID            string            `json:"id"`
	SourceNode    string            `json:"source_node_id"`
	SourceCluster string            `json:"source_cluster_id"`
	SourceHistory string            `json:"source_history_id"`
	TargetHistory string            `json:"target_history_id"`
	State         string            `json:"state"`
	Started       time.Time         `json:"started"`
	Completed     time.Time         `json:"completed,omitempty"`
	Cursor        uint64            `json:"cursor"`
	Counts        map[string]uint64 `json:"counts"`
}

type recoveryBatch struct {
	Offset uint64 `json:"offset"`

	ID       string           `json:"id"`
	Sequence uint64           `json:"sequence"`
	Hash     string           `json:"hash"`
	Samples  []RecoverySample `json:"samples"`
	Results  []RecoveryResult `json:"results"`
}

type RecoveryItem struct {
	Sample RecoverySample `json:"sample"`
	Result RecoveryResult `json:"result"`
}

type recoveryBatchRequest struct {
	ID            string           `json:"id"`
	Sequence      uint64           `json:"sequence"`
	Source        string           `json:"source_node_id"`
	SourceCluster string           `json:"source_cluster_id"`
	SourceHistory string           `json:"source_history_id"`
	TargetHistory string           `json:"target_history_id"`
	Samples       []RecoverySample `json:"samples"`
}

func writeAtomicJSON(path string, value any) error { return durable.JSON(path, value) }

func (m *Manager) saveOperation(op Operation) error {
	op.Updated = time.Now().UTC()
	return writeAtomicJSON(filepath.Join(m.root, "operations", op.ID+".json"), op)
}

func (m *Manager) Operation(id string) (Operation, error) {
	var op Operation
	if !validRecordID(id) {
		return op, ErrInvalidOperation
	}
	err := readJSON(filepath.Join(m.root, "operations", id+".json"), &op)
	if errors.Is(err, os.ErrNotExist) {
		err = readJSON(filepath.Join(m.root, "requests", id+".json"), &op)
	}
	return op, err
}

func (m *Manager) RecoveryReport(id string) (RecoveryReport, error) {
	var report RecoveryReport
	if !validRecordID(id) {
		return report, ErrInvalidOperation
	}
	err := readJSON(filepath.Join(m.root, "recoveries", id+".json"), &report)

	return report, err
}

func (m *Manager) RecoveryItems(id string, offset, limit uint64) ([]RecoveryItem, uint64, error) {
	if !validRecordID(id) {
		return nil, 0, ErrInvalidOperation
	}
	if limit == 0 || limit > 1000 {
		limit = 256
	}
	report, err := m.RecoveryReport(id)
	if err != nil {
		return nil, 0, err
	}
	if report.DetailsExpired {
		return nil, report.Cursor, fmt.Errorf("recovery details expired; summary retained")
	}
	total := report.Cursor
	items := make([]RecoveryItem, 0, limit)
	lo, hi := uint64(1), report.Sequence+1
	for lo < hi {
		mid := lo + (hi-lo)/2
		var batch recoveryBatch
		if err = readJSON(filepath.Join(m.root, "recoveries", id, "pages", fmt.Sprintf("%020d.json", mid)), &batch); err != nil {
			return nil, total, err
		}
		if batch.Offset+uint64(len(batch.Results)) <= offset {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	// Each numbered batch is bounded. Only the requested page retains items;
	// no batch payload or Fields are collected into a whole-report slice.
	for seq := lo; seq <= report.Sequence && uint64(len(items)) < limit; seq++ {
		var batch recoveryBatch
		if err = readJSON(filepath.Join(m.root, "recoveries", id, "pages", fmt.Sprintf("%020d.json", seq)), &batch); err != nil {
			return nil, total, err
		}
		index := batch.Offset
		for i, result := range batch.Results {
			if index >= offset && uint64(len(items)) < limit {
				if i >= len(batch.Samples) {
					return nil, total, fmt.Errorf("recovery report mismatch")
				}
				items = append(items, RecoveryItem{Sample: batch.Samples[i], Result: result})
			}
			index++
		}
	}
	return items, total, nil
}
func validRecordID(id string) bool {
	if len(id) != 64 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func readJSON(path string, out any) error {
	b, err := durable.Read(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func recoveryBatchPath(root, recoveryID, batchID string) string {
	return filepath.Join(root, "recoveries", recoveryID, "batches", hashID(batchID)+".json")
}

func loadRecoveryBatch(root, recoveryID, batchID string) (recoveryBatch, error) {
	var batch recoveryBatch
	err := readJSON(recoveryBatchPath(root, recoveryID, batchID), &batch)
	if err == nil && batch.ID != batchID {
		return recoveryBatch{}, fmt.Errorf("recovery batch identity mismatch")
	}
	return batch, err
}

func saveRecoveryBatch(root, recoveryID string, batch recoveryBatch) error {
	samples := make([]RecoverySample, len(batch.Samples))
	for i, sample := range batch.Samples {
		sample.Fields = nil
		samples[i] = sample
	}
	batch.Samples = samples
	if err := writeAtomicJSON(recoveryBatchPath(root, recoveryID, batch.ID), batch); err != nil {
		return err
	}
	return writeAtomicJSON(filepath.Join(root, "recoveries", recoveryID, "pages", fmt.Sprintf("%020d.json", batch.Sequence)), batch)
}

// rejoin reconciles a fenced former primary into the new primary, persists the
// final report, and only then turns the old generation into a replica and
// performs its normal full rebuild from the new primary.
func (m *Manager) rejoin(ctx context.Context, primaryURL, requestID string) (Operation, error) {
	if requestID == "" || primaryURL == "" {
		return Operation{}, fmt.Errorf("request ID and new primary URL are required")
	}
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	status := m.Status()
	id := hashID(status.NodeID + ":rejoin:" + requestID)
	old, operationErr := m.Operation(id)
	if operationErr == nil {
		if old.State == "completed" {
			return old, nil
		}
	}
	if status.Role == RoleReplica && operationErr == nil {
		primaryStatus, statusErr := fetchStatus(ctx, m.client, primaryURL)
		if statusErr != nil {
			return m.failOperation(old, statusErr)
		}
		if primaryStatus.Role != RolePrimary || primaryStatus.ClusterID != status.ClusterID || old.ExpectedHistory == "" {
			return m.failOperation(old, ErrHistoryMismatch)
		}
		if primaryStatus.HistoryID == old.ExpectedHistory {
			if status.FullRequired {
				if _, err := m.syncInterval(ctx, primaryURL, old.ExpectedHistory); err != nil {
					return m.failOperation(old, err)
				}
			}
			old.State, old.Error = "completed", ""
			if err := m.saveOperation(old); err != nil {
				return Operation{}, err
			}
			return old, nil
		}
		// A target history change invalidates completion in the previous target.
		// Preserve the current complete source and reauthorize/reconcile it into
		// the descendant history, rather than rebuilding away that source.
		if !hasAncestor(primaryStatus, old.ExpectedHistory) || status.Partial {
			return m.failOperation(old, ErrHistoryMismatch)
		}
		m.mu.Lock()
		m.state.Role = RoleFenced
		m.state.RejoinHistoryID = ""
		m.state.Transfer = nil
		m.state.Applying = false
		err := m.persistLocked()
		m.mu.Unlock()
		if err != nil {
			return m.failOperation(old, err)
		}
		status = m.Status()
	}

	if status.Role != RoleFenced {
		return Operation{}, ErrInvalidOperation
	}
	if err := m.ensureFencedStore(ctx); err != nil {
		return Operation{}, err
	}
	op := Operation{ID: id, RequestID: requestID, Kind: "rejoin", State: "running", Started: time.Now().UTC()}
	if err := m.saveOperation(op); err != nil {
		return Operation{}, err
	}
	reportID := hashID(status.NodeID + ":snapshot:" + id)
	op.Recovery = reportID
	_ = m.saveOperation(op)
	var report RecoveryReport
	if err := readJSON(filepath.Join(m.root, "recoveries", reportID+".json"), &report); err != nil {
		report = RecoveryReport{ID: reportID, SourceNode: status.NodeID, SourceCluster: status.ClusterID, SourceHistory: status.HistoryID, State: "running", Started: time.Now().UTC(), Counts: map[string]uint64{}}
		if writeErr := writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID+".json"), report); writeErr != nil {
			return m.failOperation(op, writeErr)
		}
	}
	base := strings.TrimRight(primaryURL, "/")
	primaryStatus, err := fetchStatus(ctx, m.client, base)
	if err != nil {
		return m.failOperation(op, err)
	}
	if primaryStatus.Role != RolePrimary || primaryStatus.ClusterID != status.ClusterID || !hasAncestor(primaryStatus, status.HistoryID) {
		return m.failOperation(op, ErrHistoryMismatch)
	}
	if report.TargetHistory != "" && report.TargetHistory != primaryStatus.HistoryID {
		reportID = hashID(status.NodeID + ":snapshot:" + id + ":" + primaryStatus.HistoryID)
		op.Recovery = reportID
		var next RecoveryReport
		e := readJSON(filepath.Join(m.root, "recoveries", reportID+".json"), &next)
		if errors.Is(e, os.ErrNotExist) {
			next = RecoveryReport{ID: reportID, SourceNode: status.NodeID, SourceCluster: status.ClusterID, SourceHistory: status.HistoryID, TargetHistory: primaryStatus.HistoryID, State: "running", Started: time.Now().UTC(), Counts: map[string]uint64{}}
		} else if e != nil {
			return m.failOperation(op, e)
		}
		report = next
	}
	report.TargetHistory = primaryStatus.HistoryID
	if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID+".json"), report); err != nil {
		return m.failOperation(op, err)
	}
	op.ExpectedHistory = primaryStatus.HistoryID
	if err = m.saveOperation(op); err != nil {
		return m.failOperation(op, err)
	}
	if report.State != "completed" {
		if remote, remoteErr := fetchRecovery(ctx, m.client, base, reportID); remoteErr == nil && remote.State == "completed" {
			report.State, report.Completed = remote.State, remote.Completed
			report.Cursor, report.Counts = remote.Cursor, remote.Counts
			if saveErr := writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID+".json"), report); saveErr != nil {
				return m.failOperation(op, saveErr)
			}
		}
	}
	var batch []RecoverySample
	var batchBytes int
	sequence := report.Sequence
	var nextCursor RecoveryCursor
	if report.View == nil {
		view, e := engine.FreezeRecovery(ctx, m.store)
		if e != nil {
			return m.failOperation(op, e)
		}
		report.View = &view
		if e = writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID+".json"), report); e != nil {
			return m.failOperation(op, e)
		}
	}
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		sequence++
		payload, err := json.Marshal(recoveryBatchRequest{ID: reportID, Sequence: sequence, Source: status.NodeID, SourceCluster: status.ClusterID, SourceHistory: status.HistoryID, TargetHistory: primaryStatus.HistoryID, Samples: batch})
		if err != nil {
			return err
		}
		batchID := fmt.Sprintf("%s-%020d", reportID, sequence)
		if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID, "pending.json"), struct {
			Payload json.RawMessage
			Cursor  RecoveryCursor
		}{payload, nextCursor}); err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+HTTPPathPrefix+"recoveries/batches?batch_id="+batchID, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := m.client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			return fmt.Errorf("recovery batch returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
		}
		var results []RecoveryResult
		if err = json.NewDecoder(resp.Body).Decode(&results); err != nil {
			return err
		}
		if len(results) != len(batch) {
			return fmt.Errorf("recovery batch result count mismatch")
		}
		previous, batchErr := loadRecoveryBatch(m.root, reportID, batchID)
		if batchErr != nil && !errors.Is(batchErr, os.ErrNotExist) {
			return batchErr
		}
		if batchErr == nil && previous.Hash != hashID(string(payload)) {
			return fmt.Errorf("recovery batch replay changed contents")
		}
		if batchErr != nil {
			if err = saveRecoveryBatch(m.root, reportID, recoveryBatch{Offset: report.Cursor, ID: batchID, Sequence: sequence, Hash: hashID(string(payload)), Samples: append([]RecoverySample(nil), batch...), Results: results}); err != nil {
				return err
			}
		}
		report.Sequence = sequence
		report.LogicalCursor = nextCursor
		addResults(&report, results)
		if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID+".json"), report); err != nil {
			return err
		}
		batch = batch[:0]
		batchBytes = 0
		if rate := m.opts.RecoveryBytesPerSecond; rate > 0 {
			timer := time.NewTimer(time.Duration(int64(len(payload)) * int64(time.Second) / rate))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		return durable.Remove(filepath.Join(m.root, "recoveries", reportID, "pending.json"))
	}
	if report.State != "completed" {
		var pending struct {
			Payload json.RawMessage
			Cursor  RecoveryCursor
		}
		pendingPath := filepath.Join(m.root, "recoveries", reportID, "pending.json")
		if e := readJSON(pendingPath, &pending); e == nil {
			var request recoveryBatchRequest
			if e = json.Unmarshal(pending.Payload, &request); e != nil {
				return m.failOperation(op, e)
			}
			if request.Sequence > report.Sequence {
				batch = request.Samples
				sequence = request.Sequence - 1
				nextCursor = pending.Cursor
				if e = flush(); e != nil {
					return m.failOperation(op, e)
				}
			} else {
				if e = durable.Remove(pendingPath); e != nil {
					return m.failOperation(op, e)
				}
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return m.failOperation(op, e)
		}
		err = engine.WalkRecoveryFrom(ctx, m.store, *report.View, report.LogicalCursor, func(sample RecoverySample, cursor RecoveryCursor) error {
			encoded, err := json.Marshal(sample)
			if err != nil {
				return err
			}
			if len(batch) > 0 && (len(batch) >= 256 || batchBytes+len(encoded) > 512<<10 || batch[0].Database != sample.Database) {
				if err = flush(); err != nil {
					return err
				}
			}
			if len(encoded) > 16<<20 {
				return fmt.Errorf("logical sample exceeds recovery protocol limit")
			}
			nextCursor = cursor
			batch = append(batch, sample)
			batchBytes += len(encoded)
			return nil
		})
		if err == nil {
			err = flush()
		}
	}
	if err != nil {
		return m.failOperation(op, err)
	}
	completeBody, _ := json.Marshal(map[string]any{"id": reportID, "source_node_id": status.NodeID, "source_cluster_id": status.ClusterID, "source_history_id": status.HistoryID, "target_history_id": primaryStatus.HistoryID, "sequence": report.Sequence})
	completeReq, requestErr := http.NewRequestWithContext(ctx, http.MethodPost, base+HTTPPathPrefix+"recoveries/complete", bytes.NewReader(completeBody))
	if requestErr != nil {
		return m.failOperation(op, requestErr)
	}
	completeReq.Header.Set("Content-Type", "application/json")
	completeResp, requestErr := m.client.Do(completeReq)
	if requestErr != nil {
		return m.failOperation(op, requestErr)
	}
	if completeResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(completeResp.Body, 4096))
		_ = completeResp.Body.Close()
		return m.failOperation(op, fmt.Errorf("recovery completion returned %s: %s", completeResp.Status, strings.TrimSpace(string(body))))
	}
	_ = completeResp.Body.Close()
	report.State = "completed"
	report.Completed = time.Now().UTC()
	if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", reportID+".json"), report); err != nil {
		return m.failOperation(op, err)
	}
	if err = m.prepareForFullRebuild(ctx, primaryStatus.HistoryID); err != nil {
		return m.failOperation(op, err)
	}
	if _, err = m.syncInterval(ctx, primaryURL, primaryStatus.HistoryID); err != nil {
		return m.failOperation(op, err)
	}
	op.State = "completed"
	if err = m.saveOperation(op); err != nil {
		return Operation{}, err
	}
	return op, nil
}

func (m *Manager) ensureFencedStore(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.state.Role != RoleFenced {
		return ErrInvalidOperation
	}
	return m.control.SetRole(ctx, false)
}

func (m *Manager) prepareForFullRebuild(ctx context.Context, expectedHistory string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.Role != RoleFenced || m.closed {
		return ErrInvalidOperation
	}
	previous := m.state
	m.state.Role = RoleReplica
	m.state.FullRequired = true
	m.state.Applying = false
	m.state.RejoinHistoryID = expectedHistory
	m.state.LastError = ""
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return err
	}
	return ctx.Err()
}

func (m *Manager) failOperation(op Operation, cause error) (Operation, error) {
	op.State, op.Error = "failed", cause.Error()
	_ = m.saveOperation(op)
	return op, cause
}

func fetchStatus(ctx context.Context, client *http.Client, base string) (Status, error) {
	var status Status
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+HTTPPathPrefix+"status", nil)
	if err != nil {
		return status, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return status, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return status, fmt.Errorf("status request returned %s", resp.Status)
	}
	err = json.NewDecoder(resp.Body).Decode(&status)
	return status, err
}

func fetchRecovery(ctx context.Context, client *http.Client, base, id string) (RecoveryReport, error) {
	var report RecoveryReport
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+HTTPPathPrefix+"recoveries/"+id, nil)
	if err != nil {
		return report, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return report, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return report, fmt.Errorf("recovery status returned %s", resp.Status)
	}
	err = json.NewDecoder(resp.Body).Decode(&report)
	return report, err
}

func (m *Manager) fenceForSwitchover(ctx context.Context, expectedHistory string) (Status, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return m.statusLocked(), 0, ErrManagerClosed
	}
	if m.state.Role != RolePrimary || m.state.HistoryID != expectedHistory {
		return m.statusLocked(), 0, ErrHistoryMismatch
	}
	previous := m.state
	m.state.Role = RoleFenced
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return m.statusLocked(), 0, err
	}
	if err := m.control.SetRole(ctx, false); err != nil {
		return m.statusLocked(), 0, err
	}
	return m.statusLocked(), engine.ReplicationPosition(m.store), nil
}

func hashID(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func (m *Manager) handleRecoveryBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if m.Status().Role != RolePrimary {
		http.Error(w, ErrNotPrimary.Error(), http.StatusConflict)
		return
	}
	batchID := r.URL.Query().Get("batch_id")
	if batchID == "" {
		http.Error(w, "batch ID is required", http.StatusBadRequest)
		return
	}
	var req recoveryBatchRequest
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 17<<20))
	if err != nil || json.Unmarshal(body, &req) != nil || req.ID == "" || req.Source == "" || req.SourceCluster == "" || req.SourceHistory == "" || req.TargetHistory == "" || req.Sequence == 0 {
		http.Error(w, "invalid recovery batch", http.StatusBadRequest)
		return
	}
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed || m.state.Role != RolePrimary {
		http.Error(w, ErrNotPrimary.Error(), 409)
		return
	}
	report, err := m.RecoveryReport(req.ID)
	if errors.Is(err, os.ErrNotExist) {
		report = RecoveryReport{ID: req.ID, SourceNode: req.Source, SourceCluster: req.SourceCluster, SourceHistory: req.SourceHistory, TargetHistory: req.TargetHistory, State: "running", Started: time.Now().UTC(), Counts: map[string]uint64{}}
	} else if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if report.SourceNode != req.Source || report.SourceCluster != req.SourceCluster || report.SourceHistory != req.SourceHistory || report.TargetHistory != req.TargetHistory || report.State != "running" || m.state.ClusterID != req.SourceCluster || m.state.HistoryID != req.TargetHistory || !hasAncestor(m.state.Status, req.SourceHistory) {
		http.Error(w, "recovery identity or state mismatch", http.StatusConflict)
		return
	}
	if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", req.ID+".json"), report); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	hash := hashID(string(body))
	if previous, batchErr := loadRecoveryBatch(m.root, req.ID, batchID); batchErr == nil {
		if previous.Hash != hash {
			http.Error(w, "batch ID reused with different contents", http.StatusConflict)
			return
		}
		if req.Sequence > report.Sequence {
			if req.Sequence != report.Sequence+1 {
				http.Error(w, "recovery sequence gap", 409)
				return
			}
			report.Sequence = req.Sequence
			addResults(&report, previous.Results)
			if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", req.ID+".json"), report); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
		}
		writeJSON(w, http.StatusOK, previous.Results)
		return
	} else if !errors.Is(batchErr, os.ErrNotExist) {
		http.Error(w, batchErr.Error(), http.StatusInternalServerError)
		return
	}
	if req.Sequence != report.Sequence+1 || len(req.Samples) > 256 {
		http.Error(w, "recovery sequence or batch size invalid", 409)
		return
	}
	if err = m.admitAudit(int64(len(body))); err != nil {
		http.Error(w, err.Error(), 507)
		return
	}
	results := make([]RecoveryResult, 0, len(req.Samples))
	if len(req.Samples) > 0 {
		results, err = m.applyRecoveryBatchInOrder(r.Context(), batchID, hash, req.Samples)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
	}
	if err = saveRecoveryBatch(m.root, req.ID, recoveryBatch{Offset: report.Cursor, ID: batchID, Sequence: req.Sequence, Hash: hash, Samples: req.Samples, Results: results}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	report.Sequence = req.Sequence
	addResults(&report, results)
	if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", req.ID+".json"), report); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, results)
}

func (m *Manager) applyRecoveryBatchInOrder(ctx context.Context, batchID, batchHash string, samples []RecoverySample) ([]RecoveryResult, error) {
	results := make([]RecoveryResult, len(samples))
	groups := map[string][]int{}
	for i, sample := range samples {
		groups[sample.Database] = append(groups[sample.Database], i)
	}
	for name, indexes := range groups {
		dbBatchID := batchID + ":" + name
		dbHash := hashID(batchHash + ":" + name)
		part, exists, receiptErr := engine.RecoveryBatchReceipt(ctx, m.store, dbBatchID, dbHash)
		if receiptErr != nil {
			return nil, receiptErr
		}
		if exists {
			if len(part) != len(indexes) {
				return nil, fmt.Errorf("receipt result count mismatch")
			}
			for j, i := range indexes {
				results[i] = part[j]
			}
			continue
		}
		db, err := engine.LookupDatabase(ctx, m.store, name)
		if err != nil {
			if !errors.Is(err, etsdb.ErrNotExist) && !errors.Is(err, etsdb.ErrDatabaseDropped) {
				return nil, err
			}
			for _, i := range indexes {
				results[i] = RecoveryResult{Outcome: "skipped", Reason: "database_missing"}
			}
			continue
		}
		group := make([]RecoverySample, 0, len(indexes))
		for _, i := range indexes {
			group = append(group, samples[i])
		}
		part, err = engine.RecoverMissingBatch(ctx, db, group[0].DatabaseInstance, dbBatchID, dbHash, group)
		if err != nil {
			return nil, err
		}
		for j, i := range indexes {
			results[i] = part[j]
		}
	}
	return results, nil
}

func (m *Manager) handleOperation(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, HTTPPathPrefix+"operations/")
	op, err := m.Operation(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, op)
}

func (m *Manager) handleRecovery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, HTTPPathPrefix+"recoveries/")
	if strings.HasSuffix(id, "/items") {
		id = strings.TrimSuffix(id, "/items")
		offset, _ := strconv.ParseUint(r.URL.Query().Get("offset"), 10, 64)
		limit, _ := strconv.ParseUint(r.URL.Query().Get("limit"), 10, 64)
		items, total, err := m.RecoveryItems(id, offset, limit)
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Offset uint64         `json:"offset"`
			Total  uint64         `json:"total"`
			Items  []RecoveryItem `json:"items"`
		}{offset, total, items})
		return
	}
	if id == "batches" || id == "complete" {
		http.NotFound(w, r)
		return
	}
	report, err := m.RecoveryReport(id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (m *Manager) handleRecoveryComplete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if m.Status().Role != RolePrimary {
		http.Error(w, ErrNotPrimary.Error(), http.StatusConflict)
		return
	}
	var req struct {
		ID            string `json:"id"`
		Sequence      uint64 `json:"sequence"`
		Source        string `json:"source_node_id"`
		SourceCluster string `json:"source_cluster_id"`
		SourceHistory string `json:"source_history_id"`
		TargetHistory string `json:"target_history_id"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.ID == "" || req.Source == "" || req.SourceCluster == "" || req.SourceHistory == "" || req.TargetHistory == "" {
		http.Error(w, "invalid recovery completion", http.StatusBadRequest)
		return
	}
	m.recoveryMu.Lock()
	defer m.recoveryMu.Unlock()
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed || m.state.Role != RolePrimary {
		http.Error(w, ErrNotPrimary.Error(), 409)
		return
	}
	report, err := m.RecoveryReport(req.ID)
	if errors.Is(err, os.ErrNotExist) && req.Sequence == 0 {
		report = RecoveryReport{ID: req.ID, SourceNode: req.Source, SourceCluster: req.SourceCluster, SourceHistory: req.SourceHistory, TargetHistory: req.TargetHistory, State: "running", Started: time.Now().UTC(), Counts: map[string]uint64{}}
		err = nil
	}
	if report.Sequence != req.Sequence {
		http.Error(w, "recovery sequence mismatch", 409)
		return
	}
	if err != nil || report.SourceNode != req.Source || report.SourceCluster != req.SourceCluster || report.SourceHistory != req.SourceHistory || report.TargetHistory != req.TargetHistory || m.state.ClusterID != req.SourceCluster || m.state.HistoryID != req.TargetHistory || !hasAncestor(m.state.Status, req.SourceHistory) {
		http.Error(w, "recovery not found", http.StatusNotFound)
		return
	}
	if report.State == "completed" {
		writeJSON(w, http.StatusOK, report)
		return
	}
	report.State, report.Completed = "completed", time.Now().UTC()

	if err = writeAtomicJSON(filepath.Join(m.root, "recoveries", req.ID+".json"), report); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func addResults(report *RecoveryReport, results []RecoveryResult) {
	if report.Counts == nil {
		report.Counts = map[string]uint64{}
	}
	for _, result := range results {
		key := result.Outcome
		if result.Reason != "" {
			key += ":" + result.Reason
		}
		report.Counts[key]++
		report.Cursor++
	}
}

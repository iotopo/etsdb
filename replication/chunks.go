package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/iotopo/etsdb/internal/durable"
	"github.com/iotopo/etsdb/internal/engine"
)

// snapshotTransfer is durable import progress. Cursor/Chunks are staging
// progress only; Position remains the last complete, published timeline marker.
type snapshotTransfer struct {
	Protocol int    `json:"protocol"`
	Engine   string `json:"engine"`

	Since          uint64          `json:"since"`
	Histories      []HistoryRecord `json:"histories"`
	CheckpointTime time.Time       `json:"checkpoint_time"`

	Receiver  string    `json:"receiver"`
	Expires   time.Time `json:"expires"`
	ID        string    `json:"id"`
	SourceURL string    `json:"source_url"`
	Cluster   string    `json:"cluster"`
	History   string    `json:"history"`
	Source    string    `json:"source"`
	Target    uint64    `json:"target"`
	Floor     uint64    `json:"floor"`
	Format    int       `json:"format"`
	Limit     int64     `json:"limit"`
	Path      string    `json:"path"`
	Cursor    []byte    `json:"cursor,omitempty"`
	Chunks    uint64    `json:"chunks"`
	Bytes     int64     `json:"bytes"`
	Done      bool      `json:"done"`
}

type snapshotSession struct {
	mu     sync.Mutex
	export *engine.ReplicationExport
	info   snapshotTransfer
	timer  *time.Timer
}

type snapshotChunk struct {
	ID     string `json:"id"`
	Target uint64 `json:"target"`
	Cursor []byte `json:"cursor"`
	Next   []byte `json:"next"`
	Data   []byte `json:"data"`
	Hash   string `json:"sha256"`
	Done   bool   `json:"done"`
}

func (m *Manager) closeSnapshot(id string) error {
	m.sessionMu.Lock()
	defer m.sessionMu.Unlock()
	session := m.sessions[id]
	if session == nil {
		return nil
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if err := durable.Remove(m.sessionPath(id)); err != nil {
		return err
	}
	delete(m.sessions, id)
	if session.timer != nil {
		session.timer.Stop()
	}
	session.export.Close()
	return nil
}

func (m *Manager) closeSnapshots() {
	m.sessionMu.Lock()
	defer m.sessionMu.Unlock()
	for id, session := range m.sessions {
		session.mu.Lock()
		if session.timer != nil {
			session.timer.Stop()
		}
		session.export.Close()
		session.mu.Unlock()
		delete(m.sessions, id)
	}
}
func (m *Manager) sessionPath(id string) string { return filepath.Join(m.root, "sessions", id+".json") }
func (m *Manager) restoreSessions(ctx context.Context) error {
	entries, err := os.ReadDir(filepath.Join(m.root, "sessions"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	m.sessionMu.Lock()
	defer m.sessionMu.Unlock()
	if m.sessions == nil {
		m.sessions = map[string]*snapshotSession{}
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		var info snapshotTransfer
		if err = readJSON(filepath.Join(m.root, "sessions", entry.Name()), &info); err != nil {
			return err
		}
		if info.History != m.state.HistoryID || time.Now().After(info.Expires) {
			if err = durable.Remove(m.sessionPath(info.ID)); err != nil {
				return err
			}
			continue
		}
		export, e := engine.ResumeReplicationExport(ctx, m.store, info.Since, info.Target)
		if e != nil {
			if err = durable.Remove(m.sessionPath(info.ID)); err != nil {
				return err
			}
			continue
		}
		m.sessions[info.ID] = &snapshotSession{export: export, info: info}
	}
	return nil
}
func (m *Manager) sessionFloor(position uint64) uint64 {
	m.sessionMu.Lock()
	defer m.sessionMu.Unlock()
	for _, s := range m.sessions {
		floor := s.info.Target
		if s.info.Since > 0 {
			floor = s.info.Since
		}
		position = min(position, floor)
	}
	return position
}

func (m *Manager) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if r.Method == http.MethodDelete {
		if err := m.closeSnapshot(id); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method == http.MethodPost {
		var request struct {
			MaxBytes int64  `json:"max_bytes"`
			Receiver string `json:"receiver"`
			Since    uint64 `json:"since"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil || request.MaxBytes < 16 || request.Receiver == "" {
			http.Error(w, "invalid chunk limit", 400)
			return
		}
		m.mu.RLock()
		defer m.mu.RUnlock()
		if m.closed || (m.state.Role != RolePrimary && m.state.Role != RoleFenced) {
			http.Error(w, "source unavailable", 409)
			return
		}
		m.sessionMu.Lock()
		for id, active := range m.sessions {
			active.mu.Lock()
			expires := active.info.Expires
			active.mu.Unlock()
			if active.info.History != m.state.HistoryID || time.Now().After(expires) || (active.info.Receiver == request.Receiver && (active.info.Limit != request.MaxBytes || active.info.Since != request.Since)) {
				active.mu.Lock()
				if err := durable.Remove(m.sessionPath(id)); err != nil {
					active.mu.Unlock()
					m.sessionMu.Unlock()
					http.Error(w, err.Error(), 500)
					return
				}
				delete(m.sessions, id)
				if active.timer != nil {
					active.timer.Stop()
				}
				active.export.Close()
				active.mu.Unlock()
			}
		}
		if len(m.sessions) >= 1 {
			for _, active := range m.sessions {
				if active.info.Receiver == request.Receiver && active.info.History == m.state.HistoryID && active.info.Limit == request.MaxBytes && active.info.Since == request.Since {
					active.mu.Lock()
					info := active.info
					active.mu.Unlock()
					m.sessionMu.Unlock()
					writeJSON(w, 200, info)
					return
				}
			}
			m.sessionMu.Unlock()
			http.Error(w, "snapshot export already active", 409)
			return
		}
		if request.Since > 0 && request.Since < engine.ReplicationHistoryFloor(m.store) {
			m.sessionMu.Unlock()
			http.Error(w, "incremental history expired", 410)
			return
		}
		export, err := engine.PrepareReplicationExport(r.Context(), m.store, request.Since)
		if err != nil {
			m.sessionMu.Unlock()
			http.Error(w, err.Error(), 409)
			return
		}
		id, err = randomID()
		if err != nil {
			export.Close()
			m.sessionMu.Unlock()
			http.Error(w, err.Error(), 500)
			return
		}
		lease := m.opts.HistoryIdleTimeout
		if lease == 0 {
			lease = historyProtectionTTL
		}
		info := snapshotTransfer{Protocol: 1, Engine: "badger-v4.9.6-etsdb1", Since: request.Since, Histories: append([]HistoryRecord(nil), m.state.Histories...), CheckpointTime: time.Now().UTC(), Receiver: request.Receiver, Expires: time.Now().Add(lease), ID: id, Cluster: m.state.ClusterID, History: m.state.HistoryID, Source: m.state.NodeID, Target: export.Info.To, Floor: engine.ReplicationHistoryFloor(m.store), Format: storeFormatVersion, Limit: request.MaxBytes}
		session := &snapshotSession{export: export, info: info}
		// The durable engine pin is established before a session is exposed.
		floor := engine.ReplicationHistoryFloor(m.store)
		if floor == 0 {
			floor = export.Info.To
		}
		if request.Since > 0 {
			floor = min(floor, request.Since)
		}
		if err = engine.SetReplicationHistoryFloor(r.Context(), m.store, floor); err == nil {
			err = writeAtomicJSON(m.sessionPath(id), info)
		}
		if err != nil {
			export.Close()
			m.sessionMu.Unlock()
			http.Error(w, err.Error(), 500)
			return
		}
		if m.sessions == nil {
			m.sessions = map[string]*snapshotSession{}
		}
		m.sessions[id] = session
		m.sessionMu.Unlock()
		writeJSON(w, 200, info)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", 405)
		return
	}
	cursor, err := base64.RawURLEncoding.DecodeString(r.URL.Query().Get("cursor"))
	if err != nil {
		http.Error(w, "invalid cursor", 400)
		return
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	m.sessionMu.Lock()
	session := m.sessions[id]
	m.sessionMu.Unlock()
	if session == nil {
		http.Error(w, "snapshot session expired; rebuild required", 410)
		return
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	if m.closed || session.export == nil || session.info.History != m.state.HistoryID || session.info.Cluster != m.state.ClusterID {
		http.Error(w, "snapshot history changed", 410)
		return
	}
	data, next, done, err := session.export.Chunk(r.Context(), cursor, session.info.Limit)
	if err != nil {
		http.Error(w, err.Error(), 409)
		return
	}
	lease := m.opts.HistoryIdleTimeout
	if lease == 0 {
		lease = historyProtectionTTL
	}
	if session.info.Chunks == 0 || bytes.Equal(cursor, session.info.Cursor) {
		session.info.Expires = time.Now().Add(lease)
		session.info.Cursor = append([]byte(nil), next...)
		session.info.Chunks++
	}
	if err = writeAtomicJSON(m.sessionPath(id), session.info); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	hash := sha256.Sum256(data)
	writeJSON(w, 200, snapshotChunk{ID: id, Target: session.info.Target, Cursor: cursor, Next: next, Data: data, Hash: hex.EncodeToString(hash[:]), Done: done})
}

func (m *Manager) snapshotRequest(ctx context.Context, method, base, id string, cursor []byte, body io.Reader, out any, limit int64) error {
	endpoint := base + HTTPPathPrefix + "exports/snapshot"
	if id != "" {
		endpoint += "?id=" + url.QueryEscape(id) + "&cursor=" + base64.RawURLEncoding.EncodeToString(cursor)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusGone {
		return errSnapshotExpired
	}
	if resp.StatusCode != 200 && resp.StatusCode != 204 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("snapshot request %s: %s", resp.Status, msg)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(io.LimitReader(resp.Body, limit)).Decode(out)
}

var errSnapshotExpired = errors.New("snapshot session expired")

func (m *Manager) syncFullChunks(ctx context.Context, base, expected string) (Status, error) {
	started := time.Now()
	m.mu.RLock()
	var transfer snapshotTransfer
	if m.state.Transfer != nil {
		transfer = *m.state.Transfer
	}
	m.mu.RUnlock()
	if transfer.ID != "" && transfer.SourceURL != base {
		return m.Status(), ErrHistoryMismatch
	}
	if transfer.ID == "" {
		request, _ := json.Marshal(map[string]any{"max_bytes": m.maxPackageBytes, "receiver": m.Status().NodeID, "since": func() uint64 {
			local := m.Status()
			if !local.FullRequired {
				return local.Position
			}
			return 0
		}()})
		if err := m.snapshotRequest(ctx, http.MethodPost, base, "", nil, bytes.NewReader(request), &transfer, 64<<10); err != nil {
			if errors.Is(err, errSnapshotExpired) {
				m.requireFull("source no longer retains the requested interval")
			}
			return m.Status(), err
		}
		if transfer.ID == "" || transfer.History == "" || transfer.Cluster == "" || transfer.Source == "" || transfer.Format != storeFormatVersion || transfer.Protocol != 1 || transfer.Engine != "badger-v4.9.6-etsdb1" || transfer.Limit < 16 || transfer.Limit > m.maxPackageBytes || transfer.Floor > transfer.Target {
			return m.Status(), fmt.Errorf("invalid snapshot manifest")
		}
		local := m.Status()
		if local.Bound && transfer.History == local.HistoryID && transfer.Target < local.Position {
			return local, ErrHistoryMismatch
		}
		if local.Bound && (transfer.Cluster != local.ClusterID || (local.UpstreamNodeID != "" && local.RejoinHistoryID == "" && transfer.Source != local.UpstreamNodeID && transfer.History == local.HistoryID)) {
			return local, ErrHistoryMismatch
		}
		if (expected != "" && transfer.History != expected) || (local.RejoinHistoryID != "" && transfer.History != local.RejoinHistoryID) {
			return local, ErrHistoryMismatch
		}
		if local.Bound && local.Position > 0 && transfer.History != local.HistoryID && !hasAncestor(Status{HistoryID: transfer.History, Histories: transfer.Histories}, local.HistoryID) {
			return local, ErrHistoryMismatch
		}
		if transfer.Since > 0 && (transfer.History != local.HistoryID || transfer.Since != local.Position) {
			m.requireFull("validated source history changed")
			return local, ErrHistoryMismatch
		}
		transfer.SourceURL = base
		generation, err := randomID()
		if err != nil {
			return local, err
		}
		transfer.Path = filepath.Join(m.root, "generations", "gen-"+generation)
		if transfer.Since > 0 {
			transfer.Path = engine.DataPath(m.store)
		}
		m.mu.Lock()
		previous := m.state
		initialProgress := transfer
		m.state.Transfer = &initialProgress
		m.state.Applying = true
		if transfer.Since > 0 {
			m.state.Partial = true
		}
		m.state.UpstreamNodeID = transfer.Source
		m.state.Bound = true
		m.state.ClusterID = transfer.Cluster
		m.state.Histories = transfer.Histories
		// Keep the previously complete history/position until publication.
		err = m.persistLocked()
		if err != nil {
			m.state = previous
		}
		m.mu.Unlock()
		if err != nil {
			return m.Status(), err
		}
	}
	if (expected != "" && transfer.History != expected) || transfer.Format != storeFormatVersion {
		return m.Status(), ErrHistoryMismatch
	}
	var build *engine.ReplicationBuild
	var err error
	if transfer.Since == 0 {
		// Account for earlier unfinished copies before allocating another
		// native engine (which can preallocate substantial disk space).
		if err = m.admitFrame(0, true); err != nil {
			return m.Status(), err
		}
		build, err = engine.OpenReplicationBuild(transfer.Path, m.storeOptions)
		if err != nil {
			return m.Status(), err
		}
		defer build.Close()
	}
	for !transfer.Done {
		var chunk snapshotChunk
		pending := filepath.Join(m.root, "transfers", transfer.ID, "pending.json")
		err = readJSON(pending, &chunk)
		if err == nil && !bytes.Equal(chunk.Cursor, transfer.Cursor) && bytes.Equal(chunk.Next, transfer.Cursor) {
			err = durable.Remove(pending)
			if err == nil {
				err = os.ErrNotExist
			}
		}
		if errors.Is(err, os.ErrNotExist) {
			err = m.snapshotRequest(ctx, http.MethodGet, base, transfer.ID, transfer.Cursor, nil, &chunk, 2*transfer.Limit+(128<<10))
		}
		if errors.Is(err, errSnapshotExpired) {
			// Windows cannot remove an open Badger directory. Close before
			// recording abandonment or exposing it to background reclamation.
			if build != nil {
				if closeErr := build.Close(); closeErr != nil {
					return m.Status(), errors.Join(err, closeErr)
				}
			}
			abandonErr := m.abandonTransfer(transfer)
			return m.Status(), errors.Join(err, abandonErr)
		}
		if err != nil {
			return m.Status(), err
		}
		hash := sha256.Sum256(chunk.Data)
		if chunk.ID != transfer.ID || chunk.Target != transfer.Target || !bytes.Equal(chunk.Cursor, transfer.Cursor) || int64(len(chunk.Data)) > transfer.Limit || len(chunk.Data) < 8 || chunk.Hash != hex.EncodeToString(hash[:]) || (!chunk.Done && bytes.Equal(chunk.Next, transfer.Cursor)) {
			return m.Status(), fmt.Errorf("invalid snapshot chunk")
		}
		if err = m.admitFrame(int64(len(chunk.Data)), build != nil); err != nil {
			return m.Status(), err
		}
		if err = writeAtomicJSON(pending, chunk); err != nil {
			return m.Status(), err
		}
		if build != nil {
			err = build.Load(ctx, chunk.Data, transfer.Target)
		} else {
			err = engine.LoadReplicationChunk(ctx, m.store, chunk.Data, transfer.Target)
		}
		if err != nil {
			return m.Status(), err
		}
		// Load+Sync happens before the durable cursor. A crash before the cursor
		// write replays the same immutable chunk, which is idempotent in Badger.
		transfer.Cursor = chunk.Next
		transfer.Chunks++
		transfer.Bytes += int64(len(chunk.Data))
		transfer.Done = chunk.Done
		progress := transfer
		if err = writeAtomicJSON(filepath.Join(m.root, "transfers", transfer.ID, fmt.Sprintf("%020d.json", transfer.Chunks)), struct {
			Target    uint64 `json:"snapshot_target"`
			Chunks    uint64 `json:"chunks"`
			Cursor    []byte `json:"cursor"`
			Bytes     int64  `json:"bytes"`
			Hash      string `json:"sha256"`
			Published bool   `json:"published"`
		}{transfer.Target, transfer.Chunks, transfer.Cursor, transfer.Bytes, chunk.Hash, false}); err != nil {
			return m.Status(), err
		}
		m.mu.Lock()
		m.state.Transfer = &progress
		m.state.Applying = true
		err = m.persistLocked()
		m.mu.Unlock()
		if err != nil {
			return m.Status(), err
		}
		if err = durable.Remove(pending); err != nil {
			return m.Status(), err
		}
	}
	var candidate *engine.Store
	if build != nil {
		candidate, err = build.Finish(ctx, transfer.Target, transfer.Floor)
	} else {
		err = engine.FinishReplicationInterval(ctx, m.store, transfer.Target)
	}
	if err != nil {
		return m.Status(), err
	}
	m.mu.Lock()
	m.state.ClusterID = transfer.Cluster
	m.state.HistoryID = transfer.History
	m.state.Applying = true
	m.mu.Unlock()
	if candidate != nil {
		err = m.publishGeneration(ctx, candidate, transfer.Path, transfer.History, transfer.Target)
	} else {
		_, err = m.recordAppliedPosition(ctx, transfer.History, transfer.Target, false)
	}
	if err != nil {
		if candidate != nil {
			_ = candidate.Close(context.Background())
		}
		return m.Status(), err
	}
	if err = writeAtomicJSON(filepath.Join(m.root, "transfers", transfer.ID, "published.json"), map[string]any{"position": transfer.Target, "history": transfer.History, "published": true}); err != nil {
		return m.Status(), err
	}
	m.mu.Lock()
	m.state.Transfer = nil
	m.state.PositionTime = transfer.CheckpointTime
	m.state.AppliedAt = time.Now().UTC()
	err = m.persistLocked()
	m.mu.Unlock()
	if err != nil {
		return m.Status(), err
	}
	body, _ := json.Marshal(ackRequest{HistoryID: transfer.History, Position: transfer.Target, Session: transfer.ID, Receiver: m.Status().NodeID, Source: transfer.Source})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+HTTPPathPrefix+"acks", bytes.NewReader(body))
	if err != nil {
		return m.Status(), err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return m.Status(), err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return m.Status(), fmt.Errorf("snapshot ACK returned %s", resp.Status)
	}
	if err = m.completeRejoinHistory(transfer.History); err != nil {
		return m.Status(), err
	}
	if err = m.recordSyncMetrics(time.Now(), time.Since(started), transfer.Bytes); err != nil {
		return m.Status(), err
	}
	return m.Status(), nil
}

// invalidateSnapshots is used before retiring an engine. Unlike Manager.Close,
// it revokes durable continuations before releasing their in-memory leases.
func (m *Manager) invalidateSnapshots() error {
	m.sessionMu.Lock()
	ids := make([]string, 0, len(m.sessions))
	for id := range m.sessions {
		ids = append(ids, id)
	}
	m.sessionMu.Unlock()
	for _, id := range ids {
		if err := m.closeSnapshot(id); err != nil {
			return err
		}
	}
	return nil
}

package replication

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/durable"
	"github.com/iotopo/etsdb/internal/engine"
)

// cleanupOldGenerations removes only inactive generations after the documented
// recovery window. The currently published data path is always retained.
func (m *Manager) cleanupOldGenerations(now time.Time) error {
	m.resourceMu.Lock()
	defer m.resourceMu.Unlock()
	if err := m.cleanupAbandoned(); err != nil {
		return err
	}
	entries, err := os.ReadDir(filepath.Join(m.root, "retired"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	active, staging := m.generationPaths()
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		recordPath := filepath.Join(m.root, "retired", entry.Name())
		var retired retiredGeneration
		if err = readJSON(recordPath, &retired); err != nil {
			return err
		}
		path := filepath.Join(m.store.RootPath(), retired.Path)
		rel, e := filepath.Rel(m.store.RootPath(), path)
		if e != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return etsdb.ErrManagedState
		}
		if filepath.Clean(path) == filepath.Clean(active) || (staging != "" && filepath.Clean(path) == filepath.Clean(staging)) || now.Sub(retired.Retired) < oldGenerationRetention {
			continue
		}
		if retired.Path == "." {
			for _, name := range retired.Files {
				if filepath.Base(name) != name {
					return etsdb.ErrManagedState
				}
				if err = os.Remove(filepath.Join(path, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
		} else {
			if err = os.RemoveAll(path); err != nil {
				return err
			}
		}
		if err = durable.Remove(recordPath); err != nil {
			return err
		}
	}
	return nil
}

// syncOnce makes one follower initiated pull. A response is staged and
// checksum-verified before import. The receiver persists Applying before
// Badger Load and advances Position only after Load has completed.
func (m *Manager) syncDiagnostic(ctx context.Context, primaryURL string) (Status, error) {
	return m.syncInterval(ctx, primaryURL, "")
}

func (m *Manager) syncInterval(ctx context.Context, primaryURL, expectedHistory string) (Status, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return m.Status(), ErrManagerClosed
	}
	if m.state.Role != RoleReplica || m.syncing {
		m.mu.Unlock()
		return m.Status(), ErrInvalidOperation
	}
	m.syncing = true
	m.mu.Unlock()
	defer func() { m.mu.Lock(); m.syncing = false; m.mu.Unlock() }()
	return m.syncFullChunks(ctx, strings.TrimRight(primaryURL, "/"), expectedHistory)
}

func (m *Manager) publishGeneration(ctx context.Context, candidate *engine.Store, path, history string, position uint64) error {
	m.mu.Lock()
	if m.closed || m.state.Role != RoleReplica || !m.state.Applying || m.state.HistoryID != history {
		m.mu.Unlock()
		return ErrInvalidOperation
	}
	if err := m.invalidateSnapshots(); err != nil {
		m.mu.Unlock()
		return err
	}
	previous := m.state
	if err := m.retireGeneration(previous.DataPath); err != nil {
		m.mu.Unlock()
		return err
	}
	old := m.store
	m.state.DataPath = path
	m.state.Generation++
	m.state.Position = position
	m.state.AppliedAt = time.Now().UTC()
	m.state.Applying = false
	m.state.FullRequired = false
	m.state.Partial = false
	m.state.LastError = ""
	m.state.Transfer = nil
	m.state.Handoff = nil
	if err := m.persistLocked(); err != nil {
		m.state = previous
		m.mu.Unlock()
		return err
	}
	if err := m.control.Adopt(ctx, candidate); err != nil {
		m.state = previous
		m.state.Applying = true
		m.state.FullRequired = true
		m.state.LastError = err.Error()
		_ = m.persistLocked()
		m.mu.Unlock()
		return err
	}
	m.mu.Unlock()
	if old != nil {

		oldPath, pathErr := filepath.Abs(previous.DataPath)
		generationRoot, rootErr := filepath.Abs(filepath.Join(m.root, "generations"))
		if pathErr == nil && rootErr == nil {
			if rel, relErr := filepath.Rel(generationRoot, oldPath); relErr == nil && rel != "." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)) && rel != ".." {
				now := time.Now()
				if err := os.Chtimes(oldPath, now, now); err != nil && !errors.Is(err, os.ErrNotExist) {
					m.recordMaintenanceError(err)
				}
			}
		}
	}
	if err := m.cleanupOldGenerations(time.Now().UTC()); err != nil {
		m.recordMaintenanceError(err)
	}
	return nil
}

// SetApplying is persisted before a caller begins an exclusive stream import.
// Full imports bind the local replica to the source cluster and history.
func (m *Manager) beginApply(ctx context.Context, clusterID, historyID, sourceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.closed || m.state.Role != RoleReplica || m.state.Applying {
		return ErrInvalidOperation
	}
	if !m.state.FullRequired && (m.state.ClusterID != clusterID || m.state.HistoryID != historyID) {
		return ErrHistoryMismatch
	}
	previous := m.state
	if m.state.FullRequired {
		m.state.ClusterID, m.state.HistoryID = clusterID, historyID
		m.state.Position = 0
		m.state.PositionTime = time.Time{}
	}
	m.state.UpstreamNodeID = sourceID
	m.state.Applying = true
	m.state.LastError = ""
	if err := m.persistLocked(); err != nil {
		m.state = previous
		return err
	}
	return nil
}

func (m *Manager) failApply(cause error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.Applying = false
	m.state.FullRequired = true
	m.state.LastError = cause.Error()
	_ = m.persistLocked()
}

func (m *Manager) requireFull(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.FullRequired = true
	m.state.LastError = reason
	_ = m.persistLocked()
}

var storeFormatVersion = etsdb.StorageFormatVersion()

func (m *Manager) recordMaintenanceError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.LastError = "generation maintenance: " + err.Error()
	_ = m.persistLocked()
}

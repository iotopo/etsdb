package replication

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/durable"
)

// Incomplete builds are not recovery copies. Keep a separate durable ledger,
// relative to the control root, so they can be reclaimed immediately after the
// apply pointer has been removed, including after a crash between those writes.
type abandonedTransfer struct {
	ID   string `json:"id"`
	Path string `json:"path,omitempty"`
}

func (m *Manager) abandonTransfer(transfer snapshotTransfer) error {
	m.resourceMu.Lock()
	defer m.resourceMu.Unlock()
	if !validTransferID(transfer.ID) {
		return etsdb.ErrManagedState
	}
	record := abandonedTransfer{ID: transfer.ID}
	if transfer.Since == 0 {
		rel, err := filepath.Rel(m.root, transfer.Path)
		if err != nil || !validBuildPath(rel) {
			return etsdb.ErrManagedState
		}
		record.Path = rel
	}
	if err := writeAtomicJSON(filepath.Join(m.root, "abandoned", transfer.ID+".json"), record); err != nil {
		return err
	}
	m.mu.Lock()
	previous := m.state
	m.state.Transfer = nil
	m.state.Applying = false
	m.state.FullRequired = true
	err := m.persistLocked()
	if err != nil {
		// A failed commit may still have left a durable intent. Protect the
		// build until restart resolves it; never delete based on a failed write.
		m.state = previous
	}
	m.mu.Unlock()
	if err != nil {
		return err
	}
	return m.cleanupAbandoned()
}

func validBuildPath(rel string) bool {
	return !filepath.IsAbs(rel) && filepath.Dir(rel) == "generations" && strings.HasPrefix(filepath.Base(rel), "gen-")
}

func validTransferID(id string) bool {
	if len(id) != 32 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// Caller holds resourceMu. Active paths also protect records committed before
// the control update: the ledger alone never authorizes removing an active DB.
func (m *Manager) cleanupAbandoned() error {
	entries, err := os.ReadDir(filepath.Join(m.root, "abandoned"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		ledger := filepath.Join(m.root, "abandoned", entry.Name())
		var record abandonedTransfer
		if err := readJSON(ledger, &record); err != nil {
			return err
		}
		if !validTransferID(record.ID) || (record.Path != "" && !validBuildPath(record.Path)) {
			return etsdb.ErrManagedState
		}
		if m.state.Transfer != nil && m.state.Transfer.ID == record.ID {
			continue
		}
		if record.Path != "" {
			path := filepath.Join(m.root, record.Path)
			if filepath.Clean(path) == filepath.Clean(m.state.DataPath) || (m.state.Transfer != nil && filepath.Clean(path) == filepath.Clean(m.state.Transfer.Path)) {
				continue
			}
			if err := os.RemoveAll(path); err != nil {
				return err
			}
		}
		if err := os.RemoveAll(filepath.Join(m.root, "transfers", record.ID)); err != nil {
			return err
		}
		if err := durable.Remove(ledger); err != nil {
			return err
		}
	}
	return nil
}

// Unknown generations count against admission too. Only the published engine
// and explicitly registered complete recovery copies are outside this budget.
func (m *Manager) unfinishedBuildBytes() (int64, error) {
	active, _ := m.generationPaths()
	complete := map[string]bool{filepath.Clean(active): true}
	records, err := os.ReadDir(filepath.Join(m.root, "retired"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	for _, entry := range records {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		var record retiredGeneration
		if err := readJSON(filepath.Join(m.root, "retired", entry.Name()), &record); err != nil {
			return 0, err
		}
		complete[filepath.Clean(filepath.Join(m.store.RootPath(), record.Path))] = true
	}
	entries, err := os.ReadDir(filepath.Join(m.root, "generations"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return 0, err
	}
	var total int64
	for _, entry := range entries {
		path := filepath.Join(m.root, "generations", entry.Name())
		if complete[filepath.Clean(path)] {
			continue
		}
		size, err := directoryBytes(path)
		if err != nil {
			return 0, err
		}
		total += size
	}
	return total, nil
}

package replication

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/iotopo/etsdb/internal/durable"
	"github.com/iotopo/etsdb/internal/engine"
)

var ErrDiskBudget = errors.New("replication disk budget or free-space reserve exhausted; operation paused")

func directoryBytes(root string) (int64, error) {
	var size int64
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlink in managed resource directory")
		}
		if !d.IsDir() {
			i, e := d.Info()
			if e != nil {
				return e
			}
			size += i.Size()
		}
		return nil
	})
	return size, err
}

func (m *Manager) admitFrame(size int64, build bool) error {
	if m.opts.MinFreeBytes > 0 {
		free, err := diskFree(m.store.RootPath())
		if err != nil {
			return err
		}
		if free < uint64(m.opts.MinFreeBytes+size) {
			return ErrDiskBudget
		}
	}
	staging, err := directoryBytes(filepath.Join(m.root, "transfers"))
	if err != nil {
		return err
	}
	if m.opts.StagingBudgetBytes > 0 && staging+size*2 > m.opts.StagingBudgetBytes {
		return ErrDiskBudget
	}
	if build && m.opts.RebuildBudgetBytes > 0 {
		used, err := m.unfinishedBuildBytes()
		if err != nil {
			return err
		}
		// Admission allows for write amplification; this is deliberately a pause
		// threshold rather than a promise to cap native engine disk allocation.
		if used+size*3 > m.opts.RebuildBudgetBytes {
			return fmt.Errorf("%w: rebuild bytes=%d incoming=%d budget=%d", ErrDiskBudget, used, size, m.opts.RebuildBudgetBytes)
		}
	}
	return nil
}

type retiredGeneration struct {
	Path    string    `json:"path"`
	Retired time.Time `json:"retired"`
	Files   []string  `json:"files,omitempty"`
}

func (m *Manager) retireGeneration(path string) error {
	rel, err := filepath.Rel(m.store.RootPath(), path)
	if err != nil {
		return err
	}
	record := retiredGeneration{Path: rel, Retired: time.Now().UTC()}
	if rel == "." {
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !e.IsDir() {
				record.Files = append(record.Files, e.Name())
			}
		}
	}
	return writeAtomicJSON(filepath.Join(m.root, "retired", hashID(rel)+".json"), record)
}

func (m *Manager) reclaimSessions(now time.Time) error {
	m.sessionMu.Lock()
	ids := []string{}
	for id, s := range m.sessions {
		s.mu.Lock()
		expired := now.After(s.info.Expires)
		s.mu.Unlock()
		if expired {
			ids = append(ids, id)
		}
	}
	m.sessionMu.Unlock()
	for _, id := range ids {
		if err := m.closeSnapshot(id); err != nil {
			return err
		}
	}
	return nil
}

func (m *Manager) enforceHistoryBudget(ctx context.Context) error {
	if m.opts.HistoryBudgetBytes <= 0 {
		return nil
	}
	stats, err := m.store.StorageStats(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || m.state.Role != RolePrimary {
		return nil
	}
	bytes := stats.LSMBytes + stats.ValueLogBytes
	if m.state.HistoryBaselineBytes == 0 {
		m.state.HistoryBaselineBytes = bytes
		return m.persistLocked()
	}
	if bytes-m.state.HistoryBaselineBytes <= m.opts.HistoryBudgetBytes {
		return nil
	}
	// Revoke resumable sessions durably before allowing the engine to discard
	// their versions. The approximation includes growth in live data as well.
	m.sessionMu.Lock()
	ids := []string{}
	for id := range m.sessions {
		ids = append(ids, id)
	}
	m.sessionMu.Unlock()
	for _, id := range ids {
		if err := m.closeSnapshot(id); err != nil {
			return err
		}
	}
	floor := m.sessionFloor(engine.ReplicationPosition(m.store))
	if err = engine.SetReplicationHistoryFloor(ctx, m.store, floor); err != nil {
		return err
	}
	m.state.ProtectedPosition = floor
	m.state.HistoryBaselineBytes = bytes
	m.state.LastError = "history budget reached; expired continuations require a full rebuild"
	return m.persistLocked()
}

func (m *Manager) admitAudit(incoming int64) error {
	if m.opts.AuditBudgetBytes <= 0 {
		return nil
	}
	var total int64
	for _, name := range []string{"operations", "recoveries", "requests"} {
		size, err := directoryBytes(filepath.Join(m.root, name))
		if err != nil {
			return err
		}
		total += size
	}
	if total+incoming > m.opts.AuditBudgetBytes {
		return fmt.Errorf("%w: audit records", ErrDiskBudget)
	}
	return nil
}

func (m *Manager) reclaimArtifacts(now time.Time) error {
	retention := m.opts.AuditRetention
	if retention == 0 {
		retention = 30 * 24 * time.Hour
	}
	entries, err := os.ReadDir(filepath.Join(m.root, "operations"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(m.root, "operations", entry.Name())
		var op Operation
		if err = readJSON(path, &op); err != nil {
			return err
		}
		if op.State != "completed" || now.Sub(op.Updated) < retention {
			continue
		}
		// Retain a compact idempotency receipt even after detailed audit expires.
		op.Result = Status{Role: op.Result.Role, HistoryID: op.Result.HistoryID, Position: op.Result.Position}
		if err = writeAtomicJSON(filepath.Join(m.root, "requests", entry.Name()), op); err != nil {
			return err
		}
		if err = durable.Remove(path); err != nil {
			return err
		}
	}
	entries, err = os.ReadDir(filepath.Join(m.root, "recoveries"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(m.root, "recoveries", entry.Name())
		var report RecoveryReport
		if err = readJSON(path, &report); err != nil {
			return err
		}
		if report.State != "completed" || report.Completed.IsZero() || now.Sub(report.Completed) < retention {
			continue
		}
		m.mu.RLock()
		if m.state.Role == RolePrimary && m.control.Ready() {
			err = engine.PruneRecoveryReceipts(m.ctx, m.store, report.ID)
		}
		m.mu.RUnlock()
		if err != nil {
			return err
		}
		report.DetailsExpired = true
		if err = writeAtomicJSON(path, report); err != nil {
			return err
		}
		if !validRecordID(report.ID) {
			return ErrInvalidOperation
		}
		if err = os.RemoveAll(filepath.Join(m.root, "recoveries", report.ID)); err != nil {
			return err
		}
	}
	status := m.Status()
	entries, err = os.ReadDir(filepath.Join(m.root, "transfers"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || (status.Transfer != nil && entry.Name() == status.Transfer.ID) {
			continue
		}
		dir := filepath.Join(m.root, "transfers", entry.Name())
		info, e := os.Stat(filepath.Join(dir, "published.json"))
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return e
		}
		if now.Sub(info.ModTime()) >= time.Hour {
			if err = os.RemoveAll(dir); err != nil {
				return err
			}
		}
	}
	return nil
}

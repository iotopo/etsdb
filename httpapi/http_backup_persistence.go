package httpapi

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/iotopo/etsdb/internal/durable"
)

const backupRecordName = "metadata.json"

var errBackupMetadata = errors.New("invalid backup metadata")
var errBackupBusy = errors.New("backup directory is in use")

type incompleteBackup struct {
	removeAt time.Time
}

func (e *incompleteBackup) Error() string { return "backup metadata is missing" }

type backupRecord struct {
	Version   int              `json:"version"`
	Instance  string           `json:"instance"`
	Retention time.Duration    `json:"retention"`
	Status    backupTaskStatus `json:"status"`
}

// The caller holds the registry lock, or has not published the job yet.
func (job *backupTask) persist() error {
	return durable.JSON(filepath.Join(filepath.Dir(job.path), backupRecordName), backupRecord{
		Version: 1, Instance: job.instance, Retention: job.retention, Status: job.status,
	})
}

func (tasks *backupTasks) createDirectory(id string) (string, func(bool) error, *os.File, error) {
	if err := os.MkdirAll(tasks.root, 0700); err != nil {
		return "", nil, nil, err
	}
	dir := filepath.Join(tasks.root, "backup-"+id)
	if err := os.Mkdir(dir, 0700); err != nil {
		return "", nil, nil, err
	}
	lease, err := stageLease(dir)
	if err != nil || lease == nil {
		if err == nil {
			err = errors.New("backup directory is locked")
		}
		return "", nil, nil, err
	}
	return dir, stageCleanup(dir, lease), lease, nil
}

func (h *storeHTTPHandler) recoverBackups() (err error) {
	tasks := &h.backups
	// Keep backups outside the live store. Scope the shared cache by the stable
	// absolute store path so separate instances cannot recover each other's jobs.
	key := sha256.Sum256([]byte(h.store.RootPath()))
	tasks.root = filepath.Join(h.stagingDir, "backups", fmt.Sprintf("%x", key))
	tasks.jobs = make(map[string]*backupTask)
	tasks.orphans = make(map[string]*time.Timer)
	orphans := make(map[string]time.Time)
	entries, err := os.ReadDir(tasks.root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	// On initialization failure, leave the records on disk for a later retry.
	defer func() {
		if err != nil {
			for _, job := range tasks.jobs {
				_ = job.lease.Close()
			}
		}
	}()
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "backup-") {
			continue
		}
		var job *backupTask
		dir := filepath.Join(tasks.root, entry.Name())
		job, err = recoverBackup(dir, false)
		var incomplete *incompleteBackup
		if errors.As(err, &incomplete) {
			orphans[dir] = incomplete.removeAt
			err = nil
			continue
		}
		if errors.Is(err, errBackupMetadata) || errors.Is(err, errBackupBusy) || errors.Is(err, os.ErrNotExist) {
			// Preserve unrecognized or damaged records for inspection, while
			// allowing the remaining backups and the HTTP service to recover.
			err = nil
			continue
		}
		if err != nil {
			return fmt.Errorf("recover HTTP backup %s: %w", entry.Name(), err)
		}
		if job != nil {
			tasks.jobs[job.status.ID] = job
		}
	}
	tasks.mu.Lock()
	for _, job := range tasks.jobs {
		job.timer = time.AfterFunc(time.Until(*job.status.ExpiresAt), func() { tasks.cleanupExpired(job) })
	}
	for dir, removeAt := range orphans {
		tasks.scheduleOrphan(dir, time.Until(removeAt))
	}
	tasks.mu.Unlock()
	return nil
}

// The caller holds the registry lock.
func (tasks *backupTasks) scheduleOrphan(dir string, delay time.Duration) {
	tasks.orphans[dir] = time.AfterFunc(delay, func() { tasks.cleanOrphan(dir) })
}

func (tasks *backupTasks) cleanOrphan(dir string) {
	// Reacquire the directory lease and read its current metadata. A writer may
	// have completed the record since startup, or may still own the directory.
	job, err := recoverBackup(dir, true)
	tasks.mu.Lock()
	defer tasks.mu.Unlock()
	delete(tasks.orphans, dir)
	var incomplete *incompleteBackup
	switch {
	case errors.As(err, &incomplete):
		tasks.scheduleOrphan(dir, time.Until(incomplete.removeAt))
	case errors.Is(err, os.ErrNotExist), errors.Is(err, errBackupMetadata):
		return
	case err != nil:
		tasks.scheduleOrphan(dir, backupCleanupRetry)
	case job != nil:
		tasks.jobs[job.status.ID] = job
		job.timer = time.AfterFunc(time.Until(*job.status.ExpiresAt), func() { tasks.cleanupExpired(job) })
	}
}

func recoverBackup(dir string, cleanOrphan bool) (_ *backupTask, err error) {
	dirInfo, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	lease, err := stageLease(dir)
	if err != nil {
		return nil, err
	}
	if lease == nil {
		return nil, errBackupBusy
	}
	keepLease := false
	defer func() {
		if !keepLease {
			_ = lease.Close()
		}
	}()
	cleanup := stageCleanup(dir, lease)
	data, err := durable.Read(filepath.Join(dir, backupRecordName))
	if errors.Is(err, os.ErrNotExist) {
		removeAt := dirInfo.ModTime().Add(time.Hour)
		if cleanOrphan && !time.Now().Before(removeAt) {
			return nil, cleanup(false)
		}
		return nil, &incompleteBackup{removeAt: removeAt}
	}
	if err != nil {
		return nil, err
	}
	var record backupRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, fmt.Errorf("%w: %v", errBackupMetadata, err)
	}
	status := record.Status
	if record.Version != 1 || record.Instance == "" || record.Retention <= 0 || status.CreatedAt.IsZero() ||
		status.ID == "" || filepath.Base(dir) != "backup-"+status.ID || status.Database == "" ||
		(status.Kind != "full" && status.Kind != "incremental") ||
		(status.State != "running" && status.State != "succeeded" && status.State != "failed") ||
		(status.State != "running" && (status.ExpiresAt == nil || status.CompletedAt == nil)) {
		return nil, errBackupMetadata
	}
	job := &backupTask{status: status, instance: record.Instance, retention: record.Retention,
		path: filepath.Join(dir, "database.etsdb"), cleanup: cleanup, lease: lease}
	if job.expired() {
		// Cleanup runs after handler construction. A temporarily occupied file
		// must not prevent startup, and keeps its slot until cleanup succeeds.
		keepLease = true
		return job, nil
	}
	changed := false
	if status.State == "running" {
		now := time.Now().UTC()
		expires := now.Add(min(record.Retention, backupRetention))
		job.status.CompletedAt = &now
		job.status.ExpiresAt = &expires
		job.status.State = "failed"
		job.status.ErrorCode = "backup_interrupted"
		changed = true
	}
	if status.State == "succeeded" {
		info, statErr := os.Lstat(job.path)
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return nil, statErr
		}
		if statErr != nil || !info.Mode().IsRegular() || info.Size() != status.SizeBytes {
			job.status.State = "failed"
			job.status.ErrorCode = "backup_file_unavailable"
			changed = true
		}
	}
	if job.status.State == "succeeded" {
		job.status.Download = PathPrefix + "databases/" + httpEscapeName(status.Database) + "/backups/" + status.ID + "/file"
	} else {
		job.status.Download = ""
		job.status.SizeBytes = 0
	}
	if changed {
		if err := job.persist(); err != nil {
			return nil, err
		}
	}
	keepLease = true
	return job, nil
}

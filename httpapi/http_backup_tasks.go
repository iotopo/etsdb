package httpapi

import (
	"context"
	"crypto/rand"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/iotopo/etsdb"
)

const backupRetention = time.Hour
const backupCleanupRetry = time.Minute
const maxRetainedBackups = 8
const maxRetainedChainBackups = 128

type backupTasks struct {
	mu      sync.Mutex
	running bool
	jobs    map[string]*backupTask
}

type backupTask struct {
	status          backupTaskStatus
	instance        string
	path            string
	files           sync.RWMutex
	cleanup         func(retry bool) error
	parents         []*backupTask
	retention       time.Duration
	maxScratchBytes int64
}

type backupTaskStatus struct {
	ID        string     `json:"backup_id"`
	Database  string     `json:"database"`
	Kind      string     `json:"kind"`
	BaseID    string     `json:"base_backup_id,omitempty"`
	Chainable bool       `json:"chainable,omitempty"`
	State     string     `json:"state"`
	ErrorCode string     `json:"error_code,omitempty"`
	SizeBytes int64      `json:"size_bytes,omitempty"`
	Download  string     `json:"download,omitempty"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

func (h *storeHTTPHandler) startBackup(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	info, err := db.Info(r.Context())
	if err != nil {
		return err
	}
	if info.System {
		return etsdb.ErrSystemDatabase
	}

	var req struct {
		Kind      string `json:"kind"`
		BaseID    string `json:"base_backup_id"`
		Chainable bool   `json:"chainable"`
	}
	if r.ContentLength != 0 && r.Body != nil && r.Body != http.NoBody {
		if err := h.decode(w, r, &req); err != nil {
			return err
		}
	}
	if req.Kind == "" {
		req.Kind = "full"
	}
	switch {
	case req.Kind == "full" && req.BaseID == "":
	case req.Kind == "incremental" && req.BaseID != "":
		req.Chainable = true
	default:
		return httpBadRequest("use kind full or kind incremental with base_backup_id")
	}
	id := rand.Text()
	location := PathPrefix + "databases/" + httpEscapeName(info.Name) + "/backups/" + id
	status := backupTaskStatus{ID: id, Database: info.Name, Kind: req.Kind, BaseID: req.BaseID, Chainable: req.Chainable, State: "running"}
	body, err := h.encodeJSON(status)
	if err != nil {
		return err
	}
	tasks := &h.backups
	tasks.mu.Lock()
	limit, retention := maxRetainedBackups, backupRetention
	if req.Chainable {
		limit, retention = maxRetainedChainBackups, h.opts.BackupChainRetention
	}
	retained := 0
	for _, job := range tasks.jobs {
		if job.status.Chainable == req.Chainable {
			retained++
		}
	}
	if tasks.running || retained >= limit {
		tasks.mu.Unlock()
		httpWriteAPIError(w, http.StatusConflict, "backup_capacity", "a backup is running or the retained backup limit was reached")
		return nil
	}
	var parents []*backupTask
	if req.BaseID != "" {
		base := tasks.jobs[req.BaseID]
		if base == nil || base.expired() || base.status.Database != info.Name || base.instance != db.InstanceID() {
			tasks.mu.Unlock()
			return etsdb.ErrNotFound
		}
		parents = append(append([]*backupTask(nil), base.parents...), base)
		for _, parent := range parents {
			if tasks.jobs[parent.status.ID] != parent || !parent.status.Chainable || parent.status.State != "succeeded" ||
				parent.expired() {
				tasks.mu.Unlock()
				httpWriteAPIError(w, http.StatusConflict, "backup_unavailable", "backup chain is unavailable")
				return nil
			}
		}
	}
	dir, cleanup, err := h.stageWithCleanup()
	if err != nil {
		tasks.mu.Unlock()
		return err
	}
	job := &backupTask{status: status, instance: db.InstanceID(), path: filepath.Join(dir, "database.etsdb"), cleanup: cleanup, parents: parents,
		retention: retention, maxScratchBytes: h.opts.MaxBackupScratchBytes}
	for _, parent := range parents {
		parent.files.RLock()
	}
	if tasks.jobs == nil {
		tasks.jobs = make(map[string]*backupTask)
	}
	tasks.jobs[id] = job
	tasks.running = true
	tasks.mu.Unlock()

	go tasks.run(db, job, location+"/file")
	w.Header().Set("Location", location)
	w.Header().Set("Cache-Control", "no-store")
	httpSendJSON(w, http.StatusAccepted, body)
	return nil
}

func (tasks *backupTasks) run(db etsdb.Database, job *backupTask, download string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	opts := etsdb.BackupOptions{Chainable: job.status.Chainable, MaxScratchBytes: job.maxScratchBytes}
	for _, parent := range job.parents {
		opts.BaseBackups = append(opts.BaseBackups, parent.path)
	}
	info, err := db.Backup(ctx, job.path, opts)
	for _, parent := range job.parents {
		parent.files.RUnlock()
	}
	expires := time.Now().UTC().Add(job.retention)
	if err != nil {
		expires = time.Now().UTC().Add(min(job.retention, backupRetention))
	}
	tasks.mu.Lock()
	job.status.ExpiresAt = &expires
	if err != nil {
		job.status.State = "failed"
		_, job.status.ErrorCode = httpClassifyError(err)
	} else {
		job.status.State = "succeeded"
		job.status.SizeBytes = info.TotalBytes
		job.status.Download = download
	}
	tasks.running = false
	tasks.mu.Unlock()
	time.AfterFunc(time.Until(expires), func() { tasks.cleanupExpired(job) })
}

// Call under the task registry lock.
func (job *backupTask) expired() bool {
	return job.status.ExpiresAt != nil && !time.Now().Before(*job.status.ExpiresAt)
}

func (tasks *backupTasks) cleanupExpired(job *backupTask) {
	// Expired tasks are inaccessible but still count against staging capacity.
	job.files.Lock()
	err := job.cleanup(true)
	job.files.Unlock()
	if err != nil {
		time.AfterFunc(backupCleanupRetry, func() { tasks.cleanupExpired(job) })
		return
	}
	tasks.mu.Lock()
	delete(tasks.jobs, job.status.ID)
	tasks.mu.Unlock()
}

func (h *storeHTTPHandler) backupStatus(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	h.backups.mu.Lock()
	job := h.backups.jobs[r.PathValue("backup_id")]
	if job == nil || job.expired() || job.status.Database != db.Name() || job.instance != db.InstanceID() {
		h.backups.mu.Unlock()
		return etsdb.ErrNotFound
	}
	status := job.status
	h.backups.mu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, http.StatusOK, status)
}

func (h *storeHTTPHandler) backupFile(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	h.backups.mu.Lock()
	job := h.backups.jobs[r.PathValue("backup_id")]
	if job == nil || job.expired() || job.status.Database != db.Name() || job.instance != db.InstanceID() {
		h.backups.mu.Unlock()
		return etsdb.ErrNotFound
	}
	if job.status.State != "succeeded" {
		h.backups.mu.Unlock()
		httpWriteAPIError(w, http.StatusConflict, "backup_unavailable", "backup file is unavailable")
		return nil
	}
	id := job.status.ID
	job.files.RLock()
	h.backups.mu.Unlock()
	defer job.files.RUnlock()
	f, err := os.Open(job.path)
	if err != nil {
		return err
	}
	defer f.Close()
	w.Header().Set("ETag", `"`+id+`"`)
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="database.etsdb"`)
	http.ServeContent(w, r, "database.etsdb", time.Time{}, f)
	return nil
}

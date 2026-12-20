package httpapi

import (
	"context"
	"crypto/rand"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	root    string
	orphans map[string]*time.Timer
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
	lease           *os.File
	timer           *time.Timer
}

type backupTaskStatus struct {
	ID          string     `json:"backup_id"`
	Database    string     `json:"database"`
	Kind        string     `json:"kind"`
	BaseID      string     `json:"base_backup_id,omitempty"`
	Chainable   bool       `json:"chainable,omitempty"`
	State       string     `json:"state"`
	ErrorCode   string     `json:"error_code,omitempty"`
	SizeBytes   int64      `json:"size_bytes,omitempty"`
	Download    string     `json:"download,omitempty"`
	ExpiresAt   *time.Time `json:"expires_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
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
	status := backupTaskStatus{ID: id, Database: info.Name, Kind: req.Kind, BaseID: req.BaseID, Chainable: req.Chainable, State: "running", CreatedAt: time.Now().UTC()}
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
		for parent := base; ; parent = tasks.jobs[parent.status.BaseID] {
			if parent == nil || len(parents) >= maxRetainedChainBackups || slices.Contains(parents, parent) ||
				parent.status.Database != info.Name || parent.instance != db.InstanceID() ||
				!parent.status.Chainable || parent.status.State != "succeeded" || parent.expired() {
				tasks.mu.Unlock()
				httpWriteAPIError(w, http.StatusConflict, "backup_unavailable", "backup chain is unavailable")
				return nil
			}
			parents = append(parents, parent)
			if parent.status.BaseID == "" {
				break
			}
		}
		slices.Reverse(parents)
	}
	dir, cleanup, lease, err := tasks.createDirectory(id)
	if err != nil {
		tasks.mu.Unlock()
		return err
	}
	job := &backupTask{status: status, instance: db.InstanceID(), path: filepath.Join(dir, "database.etsdb"), cleanup: cleanup, parents: parents,
		retention: retention, maxScratchBytes: h.opts.MaxBackupScratchBytes, lease: lease}
	if err := job.persist(); err != nil {
		_ = cleanup(false)
		tasks.mu.Unlock()
		return err
	}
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
	completed := time.Now().UTC()
	job.status.CompletedAt = &completed
	job.status.ExpiresAt = &expires
	if err != nil {
		job.status.State = "failed"
		_, job.status.ErrorCode = httpClassifyError(err)
	} else {
		job.status.State = "succeeded"
		job.status.SizeBytes = info.TotalBytes
		job.status.Download = download
	}
	if err := job.persist(); err != nil {
		job.status.State = "failed"
		job.status.ErrorCode = "backup_metadata_failed"
		job.status.Download = ""
		job.status.SizeBytes = 0
	}
	tasks.running = false
	job.timer = time.AfterFunc(time.Until(expires), func() { tasks.cleanupExpired(job) })
	tasks.mu.Unlock()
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
		tasks.mu.Lock()
		job.timer = time.AfterFunc(backupCleanupRetry, func() { tasks.cleanupExpired(job) })
		tasks.mu.Unlock()
		return
	}
	tasks.mu.Lock()
	delete(tasks.jobs, job.status.ID)
	tasks.mu.Unlock()
}

func (h *storeHTTPHandler) listBackups(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	items := make([]backupTaskStatus, 0)
	h.backups.mu.Lock()
	for _, job := range h.backups.jobs {
		if !job.expired() && job.status.Database == db.Name() && job.instance == db.InstanceID() {
			items = append(items, job.status)
		}
	}
	h.backups.mu.Unlock()
	slices.SortFunc(items, func(a, b backupTaskStatus) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, http.StatusOK, struct {
		Backups []backupTaskStatus `json:"backups"`
	}{items})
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

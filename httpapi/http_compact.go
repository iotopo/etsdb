package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"sync"

	"github.com/iotopo/etsdb"
)

// A bounded set of recent operations is kept for this handler's lifetime.
type compactionTasks struct {
	mu    sync.Mutex
	next  uint64
	order []uint64
	jobs  map[uint64]*compactionTask
}
type compactionTask struct {
	id   uint64
	db   etsdb.Database
	err  error
	done chan struct{}
}

func (h *storeHTTPHandler) compact(w http.ResponseWriter, r *http.Request) error {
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

	tasks := &h.compactions
	tasks.mu.Lock()
	if tasks.jobs == nil {
		tasks.jobs = make(map[uint64]*compactionTask)
	}
	if len(tasks.order) > 0 {
		latest := tasks.jobs[tasks.order[len(tasks.order)-1]]
		select {
		case <-latest.done:
		default:
			tasks.mu.Unlock()
			httpWriteAPIError(w, http.StatusConflict, "operation_in_progress", "a manual compaction is running")
			return nil
		}
	}
	if len(tasks.order) == 64 {
		delete(tasks.jobs, tasks.order[0])
		tasks.order = tasks.order[1:]
	}
	tasks.next++
	job := &compactionTask{id: tasks.next, db: db, done: make(chan struct{})}
	tasks.jobs[job.id] = job
	tasks.order = append(tasks.order, job.id)
	tasks.mu.Unlock()
	go func() {
		job.err = db.Compact(context.Background())
		close(job.done)
	}()
	w.Header().Set("Location", PathPrefix+"databases/"+httpEscapeName(info.Name)+"/compact/"+strconv.FormatUint(job.id, 10))
	return h.compactionResponse(w, http.StatusAccepted, job.id, "running", "")
}

func (h *storeHTTPHandler) compactStatus(w http.ResponseWriter, r *http.Request) error {
	id, err := strconv.ParseUint(r.PathValue("task"), 10, 64)
	if err != nil {
		return etsdb.ErrNotFound
	}
	h.compactions.mu.Lock()
	job := h.compactions.jobs[id]
	h.compactions.mu.Unlock()
	if job == nil || job.db.Name() != r.PathValue("database") {
		return etsdb.ErrNotFound
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	if db.InstanceID() != job.db.InstanceID() {
		return etsdb.ErrNotFound
	}
	w.Header().Set("Cache-Control", "no-store")
	select {
	case <-job.done:
		if job.err != nil {
			_, code := httpClassifyError(job.err)
			return h.compactionResponse(w, http.StatusOK, id, "failed", code)
		}
		return h.compactionResponse(w, http.StatusOK, id, "succeeded", "")
	default:
		return h.compactionResponse(w, http.StatusOK, id, "running", "")
	}
}

func (h *storeHTTPHandler) compactionResponse(w http.ResponseWriter, status int, id uint64, state, code string) error {
	return h.json(w, status, struct {
		ID        string `json:"id"`
		State     string `json:"state"`
		ErrorCode string `json:"error_code,omitempty"`
	}{strconv.FormatUint(id, 10), state, code})
}

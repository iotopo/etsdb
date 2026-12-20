package httpapi

import (
	"crypto/rand"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iotopo/etsdb"
)

const restoreUploadLifetime = time.Hour
const maxRestoreUploads = 4
const maxRestoreSessions = 128
const maxRestoreParts = 128

type restoreUploads struct {
	mu       sync.Mutex
	sessions map[string]*restoreUpload
}

type restoreUpload struct {
	mu        sync.Mutex
	database  string
	path      string
	length    int64
	partSizes []int64
	offset    int64
	expires   time.Time
	state     string
	released  atomic.Bool
	cleanup   func()
	timer     *time.Timer
}

func (h *storeHTTPHandler) startRestoreUpload(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		SizeBytes int64   `json:"size_bytes"`
		PartSizes []int64 `json:"part_sizes"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if req.SizeBytes <= 0 {
		return httpBadRequest("size_bytes must be positive")
	}
	if req.SizeBytes > h.opts.MaxRestoreBytes {
		return &http.MaxBytesError{Limit: h.opts.MaxRestoreBytes}
	}
	if len(req.PartSizes) > maxRestoreParts {
		return httpBadRequest("too many backup parts")
	}
	if len(req.PartSizes) > 0 {
		remaining := req.SizeBytes
		for _, size := range req.PartSizes {
			if size <= 0 || size > remaining {
				return httpBadRequest("part_sizes must contain positive lengths that sum to size_bytes")
			}
			remaining -= size
		}
		if remaining != 0 {
			return httpBadRequest("part_sizes must sum to size_bytes")
		}
	}
	name := r.PathValue("database")
	if name == "_internal" {
		return etsdb.ErrSystemDatabase
	}

	uploads := &h.uploads
	uploads.mu.Lock()
	defer uploads.mu.Unlock()
	active := 0
	for _, session := range uploads.sessions {
		if !session.released.Load() {
			active++
		}
	}
	if active >= maxRestoreUploads || len(uploads.sessions) >= maxRestoreSessions {
		httpWriteAPIError(w, 409, "upload_capacity", "restore upload capacity reached")
		return nil
	}
	dir, cleanup, err := h.stage()
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "upload-*")
	if err != nil {
		cleanup()
		return err
	}
	if err := f.Close(); err != nil {
		cleanup()
		return err
	}
	id := rand.Text()
	s := &restoreUpload{database: name, path: f.Name(), length: req.SizeBytes, partSizes: req.PartSizes, expires: time.Now().Add(restoreUploadLifetime), state: "uploading"}
	s.cleanup = cleanup
	if uploads.sessions == nil {
		uploads.sessions = make(map[string]*restoreUpload)
	}
	uploads.sessions[id] = s
	s.timer = time.AfterFunc(time.Until(s.expires), func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.release()
		uploads.mu.Lock()
		delete(uploads.sessions, id)
		uploads.mu.Unlock()
	})
	w.Header().Set("Location", PathPrefix+"databases/"+httpEscapeName(name)+"/restore/uploads/"+id)
	s.headers(w)
	w.WriteHeader(http.StatusCreated)
	return nil
}

// The session mutex protects file cleanup. Capacity checks read the flag
// without taking that mutex while holding the uploads map lock.
func (s *restoreUpload) release() {
	if !s.released.Load() {
		s.cleanup()
		s.released.Store(true)
	}
}

func (h *storeHTTPHandler) cancelRestoreUpload(s *restoreUpload, w http.ResponseWriter, r *http.Request) error {
	s.timer.Stop()
	s.state = "canceled"
	s.release()
	h.uploads.mu.Lock()
	delete(h.uploads.sessions, r.PathValue("upload_id"))
	h.uploads.mu.Unlock()
	s.headers(w)
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *restoreUpload) headers(w http.ResponseWriter) {
	w.Header().Set("Upload-Offset", strconv.FormatInt(s.offset, 10))
	w.Header().Set("Upload-Length", strconv.FormatInt(s.length, 10))
	w.Header().Set("Upload-Expires", s.expires.UTC().Format(http.TimeFormat))
	w.Header().Set("Upload-State", s.state)
	w.Header().Set("Cache-Control", "no-store")
}

func (h *storeHTTPHandler) withRestoreUpload(fn func(*restoreUpload, http.ResponseWriter, *http.Request) error) httpEndpoint {
	return func(w http.ResponseWriter, r *http.Request) error {
		h.uploads.mu.Lock()
		s := h.uploads.sessions[r.PathValue("upload_id")]
		h.uploads.mu.Unlock()
		if s == nil || s.database != r.PathValue("database") {
			return etsdb.ErrNotFound
		}
		if !s.mu.TryLock() {
			httpWriteAPIError(w, 409, "operation_in_progress", "another request is using the upload")
			return nil
		}
		defer s.mu.Unlock()
		if s.state == "canceled" || !time.Now().Before(s.expires) {
			return etsdb.ErrNotFound
		}
		s.headers(w)
		return fn(s, w, r)
	}
}

func restoreUploadStatus(_ *restoreUpload, w http.ResponseWriter, _ *http.Request) error {
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func appendRestoreUpload(s *restoreUpload, w http.ResponseWriter, r *http.Request) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/octet-stream" {
		httpWriteAPIError(w, 415, "unsupported_media_type", "expected application/octet-stream")
		return nil
	}
	offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
	if err != nil || offset < 0 {
		return httpBadRequest("valid Upload-Offset required")
	}
	if s.state != "uploading" || offset != s.offset {
		httpWriteAPIError(w, 409, "upload_conflict", "upload state or offset does not match")
		return nil
	}
	remaining := s.length - s.offset
	if r.ContentLength > remaining {
		return &http.MaxBytesError{Limit: remaining}
	}
	f, err := os.OpenFile(s.path, os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Seek(s.offset, io.SeekStart); err != nil {
		return err
	}
	body := http.MaxBytesReader(w, r.Body, remaining)
	n, err := io.Copy(f, body)
	if err != nil {
		if rollbackErr := f.Truncate(s.offset); rollbackErr != nil {
			s.state = "failed"
			s.headers(w)
			return rollbackErr
		}
		return err
	}
	if err := f.Close(); err != nil {
		s.state = "failed"
		s.headers(w)
		return err
	}
	s.offset += n
	s.headers(w)
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *storeHTTPHandler) finishRestoreUpload(s *restoreUpload, w http.ResponseWriter, r *http.Request) error {
	if s.state != "restored" {
		if s.state != "uploading" || s.offset != s.length {
			httpWriteAPIError(w, 409, "upload_incomplete", "upload must be complete before restoring")
			return nil
		}
		_, err := h.store.Restore(r.Context(), s.path, s.database, etsdb.RestoreOptions{PartSizes: s.partSizes})
		if errors.Is(err, etsdb.ErrRestoreDurabilityUncertain) {
			s.state = "durability_uncertain"
			s.release()
			s.headers(w)
			return err
		}
		if errors.Is(err, etsdb.ErrInvalidBackup) {
			s.state = "failed"
			s.headers(w)
			s.release()
			return etsdb.ErrInvalidBackup
		}
		if err != nil {
			return err
		}
		s.state = "restored"
		s.release()
	}
	s.headers(w)
	w.Header().Set("Location", PathPrefix+"databases/"+httpEscapeName(s.database))
	w.WriteHeader(http.StatusCreated)
	return nil
}

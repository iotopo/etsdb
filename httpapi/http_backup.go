package httpapi

import (
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"github.com/iotopo/etsdb"
)

func (h *storeHTTPHandler) backup(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	dir, cleanup, err := h.stage()
	if err != nil {
		return err
	}
	defer cleanup()
	path := filepath.Join(dir, "database.etsdb")
	info, err := db.Backup(r.Context(), path, etsdb.BackupOptions{})
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", `attachment; filename="database.etsdb"`)
	w.Header().Set("Content-Length", strconv.FormatInt(info.TotalBytes, 10))
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, f)
	return nil
}

func (h *storeHTTPHandler) restore(w http.ResponseWriter, r *http.Request) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/octet-stream" {
		httpWriteAPIError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "expected application/octet-stream")
		return nil
	}
	if r.ContentLength > h.opts.MaxRestoreBytes {
		return &http.MaxBytesError{Limit: h.opts.MaxRestoreBytes}
	}
	dir, cleanup, err := h.stage()
	if err != nil {
		return err
	}
	defer cleanup()
	f, err := os.CreateTemp(dir, "restore-*")
	if err != nil {
		return err
	}
	body := http.MaxBytesReader(w, r.Body, h.opts.MaxRestoreBytes)
	defer body.Close()
	_, copyErr := io.Copy(f, body)
	if err := errors.Join(copyErr, f.Close()); err != nil {
		return err
	}
	name := r.PathValue("database")
	_, err = h.store.Restore(r.Context(), f.Name(), name, etsdb.RestoreOptions{})
	if err != nil {
		if errors.Is(err, etsdb.ErrInvalidBackup) {
			return etsdb.ErrInvalidBackup
		}
		return err
	}
	w.Header().Set("Location", PathPrefix+"databases/"+httpEscapeName(name))
	w.WriteHeader(http.StatusCreated)
	return nil
}

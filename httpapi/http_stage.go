package httpapi

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func stagingRoot(configured string) (string, error) {
	if configured != "" {
		root, err := filepath.Abs(configured)
		if err != nil {
			return "", fmt.Errorf("resolve HTTP staging directory: %w", err)
		}
		if err := os.MkdirAll(root, 0700); err != nil {
			return "", fmt.Errorf("create HTTP staging directory: %w", err)
		}
		return root, nil
	}
	cache, err := os.UserCacheDir()
	if err != nil {
		// Service accounts and containers may have no home or user cache.
		// Keep a stable path so retained backups can still be recovered.
		cache = os.TempDir()
	}
	return filepath.Join(cache, "etsdb", "http-staging"), nil
}

func cleanStaging(root string) error {
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "transfer-") {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		// Give a newly created directory time to acquire its lease.
		if time.Since(info.ModTime()) < time.Hour {
			continue
		}
		dir := filepath.Join(root, entry.Name())
		lease, err := stageLease(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if lease != nil {
			err = removeStage(dir, lease)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *storeHTTPHandler) stage() (string, func(), error) {
	dir, cleanup, err := h.stageWithCleanup()
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = cleanup(false) }, nil
}

// The cleanup callback must be called serially. A retryable failure keeps
// the lease while temporary files remain in the directory.
func (h *storeHTTPHandler) stageWithCleanup() (string, func(retry bool) error, error) {
	root := h.stagingDir
	if err := os.MkdirAll(root, 0700); err != nil {
		return "", nil, err
	}
	dir, err := os.MkdirTemp(root, "transfer-")
	if err != nil {
		return "", nil, err
	}
	lease, err := stageLease(dir)
	if err != nil {
		return "", nil, err
	}
	if lease == nil {
		return "", nil, errors.New("temporary transfer directory is locked")
	}
	return dir, stageCleanup(dir, lease), nil
}

func stageCleanup(dir string, lease *os.File) func(bool) error {
	return func(retry bool) error {
		if lease != nil {
			err := removeStageFiles(dir)
			if err != nil && retry {
				return err
			}
			err = errors.Join(err, lease.Close())
			lease = nil
			if err != nil {
				return err
			}
		}
		return os.RemoveAll(dir)
	}
}

func removeStage(dir string, lease *os.File) error {
	if err := errors.Join(removeStageFiles(dir), lease.Close()); err != nil {
		return err
	}
	return os.RemoveAll(dir)
}

func removeStageFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err == nil {
		for _, entry := range entries {
			if entry.Name() != "lease" {
				err = errors.Join(err, os.RemoveAll(filepath.Join(dir, entry.Name())))
			}
		}
	}
	return err
}

func stageLease(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "lease"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	locked, err := tryStageLock(f)
	if !locked || err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

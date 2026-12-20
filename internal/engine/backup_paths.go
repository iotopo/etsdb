package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func canonicalPath(path string) (string, error) {
	abs, e := filepath.Abs(path)
	if e != nil {
		return "", e
	}
	tail := []string{}
	base := abs
	for {
		resolved, err := filepath.EvalSymlinks(base)
		if err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(base)
		if parent == base {
			return "", err
		}
		tail = append(tail, filepath.Base(base))
		base = parent
	}
}
func insidePath(parent, child string) bool {
	rel, e := filepath.Rel(parent, child)
	return e == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
func newTarget(dir string) (string, error) {
	if dir == "" {
		return "", fmt.Errorf("target directory is required")
	}
	abs, e := canonicalPath(dir)
	if e != nil {
		return "", e
	}
	if _, e = os.Lstat(abs); e == nil {
		return "", ErrAlreadyExists
	} else if !os.IsNotExist(e) {
		return "", e
	}
	parent, e := os.Stat(filepath.Dir(abs))
	if e != nil {
		return "", e
	}
	if !parent.IsDir() {
		return "", fmt.Errorf("target parent is not a directory")
	}
	return abs, nil
}
func publishDirectory(tmp, target string) error {
	// Cooperating ETSDB processes serialize publication without reserving a visible
	// incomplete target. An external target creation is checked again by rename.
	lock, e := os.OpenFile(target+".etsdb-publish-lock", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer os.Remove(target + ".etsdb-publish-lock")
	if e = lock.Close(); e != nil {
		return e
	}
	if _, e = os.Lstat(target); e == nil {
		return ErrAlreadyExists
	} else if !os.IsNotExist(e) {
		return e
	}
	if e = syncDirectory(tmp); e != nil {
		return e
	}
	if e = renameDirectory(tmp, target); e != nil {
		return e
	}
	return syncDirectory(filepath.Dir(target))
}

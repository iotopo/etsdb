//go:build darwin

package engine

import (
	"os"

	"golang.org/x/sys/unix"
)

// macOS provides the same no-replace directory publication semantics through
// renameatx_np with RENAME_EXCL.
func renameDirectory(source, target string) error {
	return unix.RenameatxNp(
		unix.AT_FDCWD,
		source,
		unix.AT_FDCWD,
		target,
		unix.RENAME_EXCL,
	)
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

//go:build windows

package engine

import "os"

// Windows directory rename fails if the destination already exists. Files have
// been synced and all handles closed before reaching this point.
func renameDirectory(source, target string) error { return os.Rename(source, target) }

// Directory fsync is not exposed by os on Windows. No power-loss guarantee for
// directory-entry publication is made; individual backup files are synced.
func syncDirectory(string) error { return nil }

//go:build !windows

package durable

import "os"

func replace(from, to string) error { return os.Rename(from, to) }
func syncParent(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func transient(error) bool { return false }

//go:build !linux && !windows && !darwin

package engine

import "fmt"

// Fail closed until a platform-specific no-replace publication is implemented.
func renameDirectory(string, string) error {
	return fmt.Errorf("backup publication is currently supported on Linux and Windows")
}
func syncDirectory(string) error { return nil }

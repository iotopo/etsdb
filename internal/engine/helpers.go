package engine

import (
	"context"
)

func Create(path string, opts Options) (*Store, error) {
	return openStore(path, opts, modeCreate, true)
}
func Open(path string, opts Options) (*Store, error) { return openStore(path, opts, modeOpen, true) }

// OpenForReplication opens a Store without monitoring or maintenance workers.
// Use this for a managed replica, whose contents are advanced only by imports.
func OpenForReplication(path string, opts Options) (*Store, error) {
	return openStoreContextMonitoring(context.Background(), path, opts, modeOpen, false, false)
}

// RootPath returns the absolute directory currently backing this Store.
func (s *Store) RootPath() string {
	if s.home != "" {
		return s.home
	}
	return s.root
}
func OpenOrCreate(path string, opts Options) (*Store, error) {
	return openStore(path, opts, modeOpenOrCreate, true)
}

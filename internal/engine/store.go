package engine

import (
	"context"
	"errors"
)

var (
	ErrNotFound = errors.New("key not found")
)

// kvStore is the interface for key-value storage of full points.
// Values contain serialized points.
type kvStore interface {
	// Get retrieves the value for a key. Returns ErrNotFound if key doesn't exist.
	Get(key string) ([]byte, error)

	// Set stores a key-value pair.
	Set(key string, value []byte) error

	// Delete removes a key.
	Delete(key string) error

	// ScanPrefix iterates over all keys with the given prefix.
	// The callback receives each key and value; return false to stop iteration.
	ScanPrefix(prefix string, fn func(key string, value []byte) bool) error

	// Close releases any resources held by the etsdb.
	Close() error
}

// indexStore scans ordered posting lists within one namespace and key prefix.
type indexStore interface {
	// Set stores an index entry (value is typically empty).
	Set(key []byte, value []byte) error

	// Delete removes an index entry.
	Delete(key []byte) error

	// ScanPrefixPage returns at most limit owned keys in ascending suffix order.
	// An empty after starts the posting list; otherwise after is an exclusive
	// cursor and must belong to prefix. Prefix must be nonempty and limit positive.
	ScanPrefixPage(ctx context.Context, prefix, after []byte, limit int) ([][]byte, error)

	// Close releases any resources held by the etsdb.
	Close() error
}

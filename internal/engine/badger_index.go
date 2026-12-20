package engine

import (
	"bytes"
	"context"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// badgerIndexStore is a BadgerDB implementation of etsdb.indexStore.
type badgerIndexStore struct {
	db *namespaceDB
}

var _ indexStore = (*badgerIndexStore)(nil)

// newbadgerIndexStore creates a new BadgerDB-backed index etsdb.
func newbadgerIndexStore(db *namespaceDB) *badgerIndexStore {
	return &badgerIndexStore{db: db}
}

// Set stores an index entry.
func (s *badgerIndexStore) Set(key []byte, value []byte) error {
	return s.db.Update(func(txn *namespaceTxn) error {
		return txn.Set(key, value)
	})
}

// Delete removes an index entry.
func (s *badgerIndexStore) Delete(key []byte) error {
	return s.db.Update(func(txn *namespaceTxn) error {
		return txn.Delete(key)
	})
}

// ScanPrefixPage never crosses a posting-list or family boundary. Logical key
// strings need not preserve the physical ordering between different families.
func (s *badgerIndexStore) ScanPrefixPage(ctx context.Context, prefix, after []byte, limit int) ([][]byte, error) {
	if len(prefix) == 0 || limit <= 0 {
		return nil, fmt.Errorf("nonempty index prefix and positive page limit required")
	}
	if len(after) > 0 && !bytes.HasPrefix(after, prefix) {
		return nil, fmt.Errorf("index cursor is outside prefix")
	}
	var page [][]byte
	err := s.db.view(ctx, func(txn *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()

		seek := prefix
		if len(after) > 0 {
			seek = append(bytes.Clone(after), 0)
		}
		for it.Seek(seek); it.ValidForPrefix(prefix) && len(page) < limit; it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			page = append(page, it.Item().KeyCopy(nil))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return page, nil
}

func (s *badgerIndexStore) Close() error { return nil }

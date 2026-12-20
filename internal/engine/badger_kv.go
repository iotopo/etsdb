package engine

import (
	"github.com/dgraph-io/badger/v4"
)

// badgerKVStore is a BadgerDB implementation of etsdb.kvStore.
type badgerKVStore struct {
	db *namespaceDB
}

var _ kvStore = (*badgerKVStore)(nil)

// newbadgerKVStore creates a new BadgerDB-backed KV etsdb.
func newbadgerKVStore(db *namespaceDB) *badgerKVStore {
	return &badgerKVStore{db: db}
}

// Get retrieves the value for a key.
func (s *badgerKVStore) Get(key string) ([]byte, error) {
	var val []byte
	err := s.db.View(func(txn *namespaceTxn) error {
		item, err := txn.Get([]byte(key))
		if err != nil {
			return err
		}
		val, err = item.ValueCopy(nil)
		return err
	})
	if err == badger.ErrKeyNotFound {
		return nil, ErrNotFound
	}
	return val, err
}

// Set stores a key-value pair.
func (s *badgerKVStore) Set(key string, value []byte) error {
	return s.db.Update(func(txn *namespaceTxn) error {
		return txn.Set([]byte(key), value)
	})
}

// Delete removes a key.
func (s *badgerKVStore) Delete(key string) error {
	return s.db.Update(func(txn *namespaceTxn) error {
		return txn.Delete([]byte(key))
	})
}

// ScanPrefix iterates over all keys with the given prefix.
func (s *badgerKVStore) ScanPrefix(prefix string, fn func(key string, value []byte) bool) error {
	prefixBytes := []byte(prefix)
	return s.db.View(func(txn *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefixBytes
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefixBytes); it.ValidForPrefix(prefixBytes); it.Next() {
			item := it.Item()
			key := string(item.Key())
			val, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if !fn(key, val) {
				break
			}
		}
		return nil
	})
}

func (s *badgerKVStore) Close() error { return nil }

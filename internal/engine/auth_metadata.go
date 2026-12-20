package engine

import (
	"context"
	"errors"

	"github.com/dgraph-io/badger/v4"
)

var authMetadataKey = []byte{7}

// AuthMetadata reads the protected, Store-wide identity document. The document
// is independent of user databases and follows the active replication generation.
func AuthMetadata(ctx context.Context, s *Store) ([]byte, error) {
	if err := lockLifecycle(ctx, s.life); err != nil {
		return nil, err
	}
	defer s.life.mu.Unlock()
	s = s.replicationCurrent()
	if s.life.closed.Load() {
		return nil, ErrClosed
	}
	if s.businessBlocked.Load() {
		return nil, ErrReplicaAccess
	}
	var data []byte
	err := s.engine.view(ctx, func(tx *badger.Txn) error {
		item, err := tx.Get(authMetadataKey)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return errors.Join(ErrInvalidDatabase, err)
		}
		data, err = item.ValueCopy(nil)
		if err == nil && len(data) == 0 {
			return ErrInvalidDatabase
		}
		return err
	})
	return data, err
}

// UpdateAuthMetadata serializes identity mutations with the managed clock and
// backup gate. The callback must not reenter the Store. It cannot delete state.
func UpdateAuthMetadata(ctx context.Context, s *Store, change func([]byte) ([]byte, error)) error {
	if err := lockLifecycle(ctx, s.life); err != nil {
		return err
	}
	defer s.life.mu.Unlock()
	s = s.replicationCurrent()
	if s.life.closed.Load() {
		return ErrClosed
	}
	if s.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	leave, err := s.changes.enter(ctx, false)
	if err != nil {
		return err
	}
	defer leave()
	return s.engine.update(ctx, func(tx *badger.Txn) error {
		var old []byte
		item, err := tx.Get(authMetadataKey)
		if err == nil {
			old, err = item.ValueCopy(nil)
			if err == nil && len(old) == 0 {
				return ErrInvalidDatabase
			}
		}
		if errors.Is(err, badger.ErrKeyNotFound) {
			err = nil
		}
		if err != nil {
			return errors.Join(ErrInvalidDatabase, err)
		}
		next, err := change(old)
		if err != nil {
			return err
		}
		if len(next) == 0 || len(next) > 1<<20 {
			return invalidArgumentf("identity metadata must be 1 byte to 1 MiB")
		}
		return tx.Set(authMetadataKey, next)
	})
}

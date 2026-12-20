package engine

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// EmptyForReplication includes deleted user namespaces: these are recovery
// evidence, and first join must not silently discard them.
func EmptyForReplication(ctx context.Context, s *Store) (bool, error) {
	s = s.replicationCurrent()
	read, err := s.engine.snapshot(ctx)
	if err != nil {
		return false, err
	}
	defer read.Close()
	if _, err := read.tx.Get(authMetadataKey); err == nil {
		return false, nil
	} else if err != badger.ErrKeyNotFound {
		return false, err
	}
	opts := badger.DefaultIteratorOptions
	opts.Prefix = []byte{3}
	it := read.tx.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var record databaseRecord
		if err := it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &record) }); err != nil {
			return false, err
		}
		if record.Name != internalDatabaseName {
			return false, nil
		}
	}
	return true, nil
}

// ResumeReplicationExport may reopen only history that a durable floor already
// protects. It never attempts to manufacture a past snapshot after GC.
func ResumeReplicationExport(ctx context.Context, s *Store, since, target uint64) (*ReplicationExport, error) {
	s = s.replicationCurrent()
	d := s.engine
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	floor := d.replicationFloor
	need := target
	if since > 0 {
		need = since
	}
	if err := d.state(); err != nil {
		return nil, err
	}
	if floor == 0 || floor > need || d.discard > need || target > d.version || since > target {
		return nil, fmt.Errorf("snapshot history is no longer provably retained")
	}
	d.readers[target]++
	read := &badgerRead{db: d, tx: d.raw.NewTransactionAt(target, false), version: target}
	cp := &backupSnapshot{read: read, info: BackupInfo{ReadVersion: target, StorageVersion: storageVersion, FormatVersion: backupFormat}}
	return &ReplicationExport{cp: cp, Info: ReplicationStreamInfo{From: since, To: target, StorageVersion: storageVersion}}, nil
}

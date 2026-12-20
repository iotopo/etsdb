package engine

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

func TestAuthMetadataReplication(t *testing.T) {
	source, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close(context.Background())
	if err := UpdateAuthMetadata(t.Context(), source, func([]byte) ([]byte, error) { return []byte("first"), nil }); err != nil {
		t.Fatal(err)
	}
	if empty, err := EmptyForReplication(t.Context(), source); err != nil || empty {
		t.Fatal(empty, err)
	}
	backup := filepath.Join(t.TempDir(), "backup")
	base, err := source.BackupStore(t.Context(), backup)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "replica")
	if _, err := Restore(t.Context(), backup, target); err != nil {
		t.Fatal(err)
	}
	replica, err := openStoreContextMonitoring(t.Context(), target, Options{}, modeOpen, false, false)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close(context.Background())
	if err := UpdateAuthMetadata(t.Context(), source, func([]byte) ([]byte, error) { return []byte("revoked"), nil }); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	info, err := source.exportReplicationStream(t.Context(), base.ReadVersion, &stream)
	if err != nil || info.StorageVersion != 9 {
		t.Fatal(info, err)
	}
	if err := replica.applyReplicationStream(t.Context(), bytes.NewReader(stream.Bytes()), info.To); err != nil {
		t.Fatal(err)
	}
	if data, err := AuthMetadata(t.Context(), replica); err != nil || string(data) != "revoked" {
		t.Fatal(string(data), err)
	}
	if err := replica.setReplicationRole(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if _, err := AuthMetadata(t.Context(), replica); !errors.Is(err, ErrReplicaAccess) {
		t.Fatal(err)
	}
	if err := UpdateAuthMetadata(t.Context(), replica, func([]byte) ([]byte, error) { return []byte("bad"), nil }); !errors.Is(err, ErrReplicaAccess) {
		t.Fatal(err)
	}
}
func TestAuthMetadataPreservesStorageFormat(t *testing.T) {
	s, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if data, err := AuthMetadata(t.Context(), s); err != nil || len(data) != 0 {
		t.Fatal(err)
	}
	for _, state := range []string{"initialized", "updated"} {
		if err := UpdateAuthMetadata(t.Context(), s, func([]byte) ([]byte, error) { return []byte(state), nil }); err != nil {
			t.Fatal(err)
		}
		if err := s.engine.view(t.Context(), func(tx *badger.Txn) error {
			item, err := tx.Get([]byte{1})
			if err != nil {
				return err
			}
			return item.Value(func(value []byte) error {
				if !bytes.Equal(value, []byte{9}) {
					t.Fatalf("identity mutation changed storage format: %v", value)
				}
				return nil
			})
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEmptyAuthMetadataFailsClosed(t *testing.T) {
	s, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	if err := UpdateAuthMetadata(t.Context(), s, func([]byte) ([]byte, error) { return []byte("state"), nil }); err != nil {
		t.Fatal(err)
	}
	if err := s.engine.update(t.Context(), func(tx *badger.Txn) error { return tx.Set(authMetadataKey, nil) }); err != nil {
		t.Fatal(err)
	}
	if _, err := AuthMetadata(t.Context(), s); !errors.Is(err, ErrInvalidDatabase) {
		t.Fatal(err)
	}
	if err := UpdateAuthMetadata(t.Context(), s, func([]byte) ([]byte, error) {
		t.Fatal("corrupt identity must not be reinitialized")
		return nil, nil
	}); !errors.Is(err, ErrInvalidDatabase) {
		t.Fatal(err)
	}
}

func TestAuthMetadataFollowsGeneration(t *testing.T) {
	root, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close(context.Background())
	candidate, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer candidate.Close(context.Background())
	if err := UpdateAuthMetadata(t.Context(), candidate, func([]byte) ([]byte, error) { return []byte("new credentials"), nil }); err != nil {
		t.Fatal(err)
	}
	if err := root.setReplicationRole(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if err := root.adoptReplicationGeneration(t.Context(), candidate); err != nil {
		t.Fatal(err)
	}
	if err := root.setReplicationRole(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	if data, err := AuthMetadata(t.Context(), root); err != nil || string(data) != "new credentials" {
		t.Fatal(string(data), err)
	}
	if err := UpdateAuthMetadata(t.Context(), root, func(old []byte) ([]byte, error) {
		return append(old, []byte(" updated")...), nil
	}); err != nil {
		t.Fatal(err)
	}
	if data, err := AuthMetadata(t.Context(), candidate); err != nil || string(data) != "new credentials updated" {
		t.Fatal(string(data), err)
	}
}

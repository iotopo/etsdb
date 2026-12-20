package engine

import (
	"context"
	"encoding/binary"
	"fmt"
	"path/filepath"

	"github.com/iotopo/etsdb/internal/durable"
)

// ReplicationPosition returns the current managed transaction version.
func ReplicationPosition(s *Store) uint64 {
	s = s.replicationCurrent()
	s.engine.mu.Lock()
	defer s.engine.mu.Unlock()
	return s.engine.version
}

// ReplicationHistoryFloor returns the lowest managed version retained for
// incremental replication. Positions below this floor require a full rebuild.
func ReplicationHistoryFloor(s *Store) uint64 {
	return s.replicationCurrent().engine.replicationHistoryFloor()
}

// SetReplicationHistoryFloor durably advances the history retention pin.
// Persist the pin in the engine before returning; a lower requested floor is
// rejected because Badger cannot recover already discarded versions.
func SetReplicationHistoryFloor(ctx context.Context, s *Store, floor uint64) error {
	s = s.replicationCurrent()
	d := s.engine
	d.pinMu.Lock()
	defer d.pinMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	invalid := floor < d.discard || (d.replicationFloor > 0 && floor < d.replicationFloor) || floor > d.version
	d.mu.Unlock()
	if invalid {
		return fmt.Errorf("replication floor cannot precede released history or exceed the current version")
	}
	value := binary.BigEndian.AppendUint64(nil, floor)
	// Never let GC advance until the new durable floor has been published.
	if err := durable.Write(filepath.Join(s.root, "replication.floor"), value); err != nil {
		return err
	}
	return d.setReplicationFloor(floor)
}

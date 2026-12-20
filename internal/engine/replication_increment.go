package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

// LoadReplicationChunk is replayable only on a fenced managed replica. It does
// not publish a version or rebuild the catalog from a partial physical prefix.
// The caller retains the verified frame until its cursor has committed.
func LoadReplicationChunk(ctx context.Context, s *Store, data []byte, target uint64) error {
	s = s.replicationCurrent()
	if !s.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	d := s.engine
	if err = d.writePermit(ctx); err != nil {
		return err
	}
	defer func() { <-d.writer }()
	d.mu.Lock()
	if d.closing || d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	if len(d.readers) > 0 {
		d.mu.Unlock()
		return fmt.Errorf("replica still has active readers")
	}
	d.replicationApplying.Store(true)
	d.mu.Unlock()
	if err = d.raw.Load(contextReader{ctx: ctx, r: bytes.NewReader(data)}, 1); err != nil {
		return errors.Join(ErrReplicationApplyIncomplete, err)
	}
	if d.raw.MaxVersion() > target {
		return fmt.Errorf("frame exceeds interval target")
	}
	return d.raw.Sync()
}

// FinishReplicationInterval is the sole completion boundary. A failed catalog
// check leaves admission blocked and the verified input available for retry.
func FinishReplicationInterval(ctx context.Context, s *Store, target uint64) error {
	s = s.replicationCurrent()
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	d := s.engine
	d.mu.Lock()
	d.version = max(d.version, target)
	d.allocated = max(d.allocated, target)
	d.replicationApplying.Store(false)
	d.mu.Unlock()
	if err = s.refreshReplicationCatalog(ctx); err != nil {
		d.replicationApplying.Store(true)
		return err
	}
	if err = s.initMonitoring(ctx, false); err != nil {
		d.replicationApplying.Store(true)
		return err
	}
	close(s.monitoring.done)
	return d.raw.Sync()
}

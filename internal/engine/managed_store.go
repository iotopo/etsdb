package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iotopo/etsdb/internal/durable"
)

var ErrStaleGeneration = errors.New("database handle belongs to a retired generation; reopen it from the Store")
var ErrManagedState = errors.New("managed Store control state is missing or invalid; refusing standalone startup")

type storeLifecycle struct {
	mu       sync.Mutex
	closed   atomic.Bool
	attached bool
}

func lockLifecycle(ctx context.Context, l *storeLifecycle) error {
	for !l.mu.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return nil
}

// ReplicationControl is the exclusive capability used by the replication package.
type ReplicationControl struct {
	root     *Store
	released bool
}

func (c *ReplicationControl) Ready() bool {
	s := c.root.replicationCurrent()
	return !c.root.life.closed.Load() && !s.businessBlocked.Load() && !s.closedFlag.Load()
}

func AttachReplication(ctx context.Context, s *Store) (*ReplicationControl, error) {
	if err := lockLifecycle(ctx, s.life); err != nil {
		return nil, err
	}
	defer s.life.mu.Unlock()
	if s.life.closed.Load() {
		return nil, ErrClosed
	}
	if s.life.attached {
		return nil, errors.New("Store already has a replication controller")
	}
	s.life.attached = true
	return &ReplicationControl{root: s}, nil
}
func (c *ReplicationControl) Release() {
	c.root.life.mu.Lock()
	defer c.root.life.mu.Unlock()
	if !c.released {
		c.root.life.attached = false
		c.released = true
	}
}
func (c *ReplicationControl) SetRole(ctx context.Context, primary bool) error {
	if err := lockLifecycle(ctx, c.root.life); err != nil {
		return err
	}
	defer c.root.life.mu.Unlock()
	if c.released || c.root.life.closed.Load() {
		return ErrClosed
	}
	return c.root.replicationCurrent().setReplicationRole(ctx, primary)
}
func (c *ReplicationControl) Adopt(ctx context.Context, candidate *Store) error {
	if err := lockLifecycle(ctx, c.root.life); err != nil {
		return err
	}
	defer c.root.life.mu.Unlock()
	if c.released || c.root.life.closed.Load() {
		return ErrClosed
	}
	return c.root.adoptReplicationGeneration(ctx, candidate)
}
func (c *ReplicationControl) MarkManaged() error {
	return durable.Write(filepath.Join(c.root.RootPath(), "_replication", "MANAGED"), []byte("ETSDB managed Store v2\n"))
}

var ErrReplicaAccess = errors.New("managed Store does not currently allow business access")

type replicationAccessKey struct{}
type replicationPartialOpenKey struct{}

func (s *Store) replicationCurrent() *Store {
	for {
		next := s.redirect.Load()
		if next == nil {
			return s
		}
		s = next
	}
}

// DataPath identifies the current physical generation. RootPath stays stable.
func DataPath(s *Store) string { return s.replicationCurrent().root }

// SetReplicationRole changes admission and background workers without reopening Badger.
func (s *Store) setReplicationRole(ctx context.Context, primary bool) error {
	s = s.replicationCurrent()
	s.roleMu.Lock()
	defer s.roleMu.Unlock()
	if s.closedFlag.Load() {
		return ErrClosed
	}
	if primary && s.workersRunning && !s.businessBlocked.Load() {
		return nil
	}
	if !primary {
		s.businessBlocked.Store(true)
	}
	s.mu.Lock()
	s.cancel()
	restore := s.restore
	s.mu.Unlock()
	if err := restore.wait(ctx); err != nil {
		return err
	}
	select {
	case <-s.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.monitoring.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.workersRunning = false
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	if primary {
		recoveryCtx := context.WithValue(ctx, replicationAccessKey{}, true)
		for _, d := range s.databases {
			if d.state.deletePending.Load() {
				if err = d.resumeSampleDelete(recoveryCtx); err != nil {
					return err
				}
			}
			if err = d.recoverColumnJobs(recoveryCtx); err != nil {
				return err
			}
		}
		if s.databases[internalDatabaseName] == nil {
			if err = s.initMonitoring(ctx, true); err != nil {
				return err
			}
		} else {
			s.monitoring.done = make(chan struct{})
		}
		s.mu.Lock()
		s.ctx, s.cancel = context.WithCancel(context.Background())
		s.mu.Unlock()
		s.done = make(chan struct{})
		s.workersRunning = true
		s.businessBlocked.Store(false)
		go s.runMaintenance()
		go s.runMonitoring()
	}
	return nil
}

// AdoptReplicationGeneration keeps the caller's Store pointer stable. Old
// Database handles remain tied to the retired engine and fail after retirement.
// candidate must be a private, validated generation without background workers.
func (s *Store) adoptReplicationGeneration(ctx context.Context, candidate *Store) error {
	old := s.replicationCurrent()
	if !old.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	if err := old.closeGeneration(ctx); err != nil {
		return err
	}
	candidate.home = s.RootPath()
	candidate.life = s.life
	candidate.businessBlocked.Store(true)
	old.redirect.Store(candidate)
	if s != old {
		s.redirect.Store(candidate)
	}
	return nil
}

// openManagedPath resolves a persisted generation before any worker can write.
func openManagedPath(path string, opts Options, mode openMode, maintenance bool) (*Store, bool, error) {
	root, err := filepath.Abs(path)
	if err != nil {
		return nil, true, err
	}
	b, err := os.ReadFile(filepath.Join(root, "_replication", "control.json"))
	if intent, intentErr := os.ReadFile(filepath.Join(root, "_replication", "intent.json")); intentErr == nil {
		b, err = intent, nil
	} else if !errors.Is(intentErr, os.ErrNotExist) {
		return nil, true, intentErr
	}
	if errors.Is(err, os.ErrNotExist) {
		if _, markerErr := os.Stat(filepath.Join(root, "_replication", "MANAGED")); markerErr == nil {
			return nil, true, ErrManagedState
		}
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	var state struct {
		DataPath string `json:"data_path"`
		Role     string `json:"role"`
		Applying bool   `json:"applying"`
		Partial  bool   `json:"partial_generation"`
		Transfer *struct {
			Since uint64 `json:"since"`
		} `json:"snapshot_transfer"`
	}
	if err = json.Unmarshal(b, &state); err != nil {
		return nil, true, err
	}
	if state.DataPath == "" || (state.Role != "primary" && state.Role != "replica" && state.Role != "fenced") {
		return nil, true, errors.New("invalid managed Store control state")
	}
	if mode == modeCreate {
		return nil, true, ErrAlreadyExists
	}
	if !filepath.IsAbs(state.DataPath) {
		resolved := filepath.Join(root, state.DataPath)
		rel, err := filepath.Rel(root, resolved)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			return nil, true, ErrManagedState
		}
		state.DataPath = resolved
	}
	primary := state.Role == "primary"
	if _, err := os.Stat(filepath.Join(root, "_replication", "intent.json")); err == nil {
		primary = false
	}
	openCtx := context.Background()
	if state.Partial || (state.Applying && state.Transfer != nil && state.Transfer.Since > 0) {
		primary = false
		openCtx = context.WithValue(openCtx, replicationPartialOpenKey{}, true)
	}
	db, err := openStoreContextMonitoring(openCtx, state.DataPath, opts, modeOpen, maintenance && primary, primary)
	if err == nil {
		db.home = root
		db.businessBlocked.Store(!primary)
	}
	return db, true, err
}

// ReplicationOptions returns a copy of the configuration used for future replica generations.
func ReplicationOptions(s *Store) Options { return s.replicationCurrent().opts.copy() }

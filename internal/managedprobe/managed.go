// Package managedprobe is an isolated feasibility prototype, not a Store backend.
package managedprobe

import (
	"context"
	"errors"
	"math"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

var (
	ErrOverflow  = errors.New("managed version exhausted")
	ErrSnapshots = errors.New("active snapshots prevent close")
	ErrPoisoned  = errors.New("commit failed; close and reopen before writing")
)

// DB owns its Badger instance. Callbacks must not retain transactions or reenter DB.
type DB struct {
	raw                       *badger.DB
	writer                    chan struct{}
	mu                        sync.Mutex
	water, allocated, discard uint64
	active                    map[uint64]int
	closed, poisoned          bool
	// commit is replaceable only by same-package fault-injection tests.
	commit func(*badger.Txn, uint64) error
}

func Open(opts badger.Options) (*DB, error) {
	raw, err := badger.OpenManaged(opts)
	if err != nil {
		return nil, err
	}
	v := raw.MaxVersion()
	d := &DB{raw: raw, writer: make(chan struct{}, 1), water: v, allocated: v, active: make(map[uint64]int)}
	d.commit = func(tx *badger.Txn, ts uint64) error { return tx.CommitAt(ts, nil) }
	return d, nil
}

func (d *DB) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case d.writer <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		<-d.writer
		return err
	}
	return nil
}

// Update serializes callback reads and writes through synchronous commit.
// Cancellation is honored before commit. Once commit starts its actual outcome wins.
func (d *DB) Update(ctx context.Context, fn func(*badger.Txn) error) error {
	if err := d.lock(ctx); err != nil {
		return err
	}
	defer func() { <-d.writer }()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return badger.ErrDBClosed
	}
	if d.poisoned {
		d.mu.Unlock()
		return ErrPoisoned
	}
	if d.allocated == math.MaxUint64 {
		d.mu.Unlock()
		return ErrOverflow
	}
	tx := d.raw.NewTransactionAt(d.water, true)
	d.mu.Unlock()
	defer tx.Discard()
	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	d.allocated++
	ts := d.allocated
	d.mu.Unlock()
	if err := d.commit(tx, ts); err != nil {
		d.mu.Lock()
		d.poisoned = true
		d.mu.Unlock()
		return err
	}
	d.mu.Lock()
	d.water = ts
	d.advance()
	d.mu.Unlock()
	return nil
}

// Snapshot is single-consumer; Close must not run concurrently with its use.
// The transaction and version must not escape the snapshot lifetime.
type Snapshot struct {
	owner *DB
	tx    *badger.Txn
	ts    uint64
}

func (d *DB) Snapshot(ctx context.Context) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, badger.ErrDBClosed
	}
	if d.poisoned {
		return nil, ErrPoisoned
	}
	d.active[d.water]++
	return &Snapshot{owner: d, tx: d.raw.NewTransactionAt(d.water, false), ts: d.water}, nil
}
func (s *Snapshot) Read(fn func(*badger.Txn) error) error {
	if s.tx == nil {
		return badger.ErrDiscardedTxn
	}
	return fn(s.tx)
}
func (s *Snapshot) Close() {
	d := s.owner
	d.mu.Lock()
	defer d.mu.Unlock()
	if s.tx == nil {
		return
	}
	s.tx.Discard()
	s.tx = nil
	d.active[s.ts]--
	if d.active[s.ts] == 0 {
		delete(d.active, s.ts)
	}
	d.advance()
}
func (d *DB) View(ctx context.Context, fn func(*badger.Txn) error) error {
	s, err := d.Snapshot(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	return s.Read(fn)
}

// Stream uses the pinned version; unlike Stream.Backup it accepts cancellation.
func (s *Snapshot) Stream(ctx context.Context, configure func(*badger.Stream)) error {
	if s.tx == nil {
		return badger.ErrDiscardedTxn
	}
	// Badger treats readTs=0 specially in Stream. An empty snapshot has no records.
	if s.ts == 0 {
		return ctx.Err()
	}
	st := s.owner.raw.NewStreamAt(s.ts)
	st.NumGo = 1
	configure(st)
	return st.Orchestrate(ctx)
}
func (d *DB) advance() {
	safe := d.water
	for v := range d.active {
		if v < safe {
			safe = v
		}
	}
	// Deliberately retain one extra version below the oldest protected snapshot.
	if safe > 0 {
		safe--
	}
	if safe > d.discard {
		d.raw.SetDiscardTs(safe)
		d.discard = safe
	}
}

// Batch is one atomic transaction, not Badger's auto-splitting WriteBatch.
func (d *DB) Batch(ctx context.Context, entries []*badger.Entry) error {
	return d.Update(ctx, func(tx *badger.Txn) error {
		for _, e := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := tx.SetEntry(e); err != nil {
				return err
			}
		}
		return nil
	})
}
func (d *DB) Close(ctx context.Context) error {
	if err := d.lock(ctx); err != nil {
		return err
	}
	defer func() { <-d.writer }()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	if len(d.active) > 0 {
		return ErrSnapshots
	}
	d.closed = true
	return d.raw.Close()
}

package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

var (
	errVersionExhausted           = errors.New("Badger managed transaction version exhausted")
	errStorageFailed              = errors.New("Badger commit failed; close and reopen the database")
	ErrReplicationApplyIncomplete = errors.New("replication import was interrupted; rebuild the replica")
)

// badgerDB owns exactly one managed instance and its transaction clock. Never
// construct separate adapters for its KV and index facades. Callbacks may not
// commit/discard transactions, retain them, or reenter a write on this instance.
// Business revisions in column manifests are independent of this clock.
type badgerDB struct {
	raw                         *badger.DB
	backupLog                   *backupReadLogger
	pinMu                       sync.Mutex
	writer                      chan struct{}
	stop                        chan struct{}
	mu                          sync.Mutex
	version, allocated, discard uint64
	replicationFloor            uint64
	readers                     map[uint64]int
	windowPins                  map[uint64]int
	changed                     chan struct{}
	closing, closed             bool
	failure                     error
	// Hook is private and only replaced by deterministic fault-injection tests.
	commit              func(*badger.Txn, uint64) error
	replicationApplying atomic.Bool
}

func openBadgerDB(opts badger.Options) (*badgerDB, error) {
	log := opts.Logger
	if log == nil {
		log = logger.NopLogger{}
	}
	backupLog := &backupReadLogger{Logger: log}
	raw, e := badger.OpenManaged(opts.WithLogger(backupLog))
	if e != nil {
		return nil, e
	}
	v := raw.MaxVersion()
	d := &badgerDB{raw: raw, backupLog: backupLog, writer: make(chan struct{}, 1), stop: make(chan struct{}), version: v, allocated: v, readers: make(map[uint64]int), changed: make(chan struct{})}
	d.commit = func(tx *badger.Txn, v uint64) error { return tx.CommitAt(v, nil) }
	return d, nil
}
func (d *badgerDB) writePermit(ctx context.Context) error { return d.permit(ctx, false) }
func (d *badgerDB) permit(ctx context.Context, forClose bool) error {
	stop := d.stop
	if forClose {
		stop = nil
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	select {
	case d.writer <- struct{}{}:
	case <-stop:
		return badger.ErrDBClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	if e := ctx.Err(); e != nil {
		<-d.writer
		return e
	}
	return nil
}

// state requires mu. Closing is terminal for accepting new operations even if
// CloseContext times out; it may be retried after outstanding readers release.
func (d *badgerDB) state() error {
	if d.closing || d.closed {
		return badger.ErrDBClosed
	}
	if d.failure != nil {
		return errors.Join(errStorageFailed, d.failure)
	}
	if d.replicationApplying.Load() {
		return ErrReplicationApplyIncomplete
	}
	return nil
}
func (d *badgerDB) Update(fn func(*badger.Txn) error) error {
	return d.update(context.Background(), fn)
}
func (d *badgerDB) update(ctx context.Context, fn func(*badger.Txn) error) error {
	if e := d.writePermit(ctx); e != nil {
		return e
	}
	defer func() { <-d.writer }()
	d.mu.Lock()
	if e := d.state(); e != nil {
		d.mu.Unlock()
		return e
	}
	if d.allocated == math.MaxUint64 {
		d.mu.Unlock()
		return errVersionExhausted
	}
	tx := d.raw.NewTransactionAt(d.version, true)
	d.mu.Unlock()
	defer tx.Discard()
	if e := fn(tx); e != nil {
		return e
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	d.mu.Lock()
	d.allocated++
	v := d.allocated
	d.mu.Unlock()
	// Once commit starts, report its actual outcome, even if ctx is cancelled.
	if e := d.commit(tx, v); e != nil {
		d.mu.Lock()
		d.failure = e
		d.mu.Unlock()
		return e
	}
	d.mu.Lock()
	d.version = v
	d.advanceDiscard()
	d.mu.Unlock()
	return nil
}

// badgerRead is single-consumer. Backup additionally pins column generations
// until its managed snapshot is released. Close must
// not race reads or iterator use. No past version can be pinned after the fact.
type badgerRead struct {
	db      *badgerDB
	tx      *badger.Txn
	version uint64
}

func (d *badgerDB) snapshot(ctx context.Context) (*badgerRead, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if e := d.state(); e != nil {
		return nil, e
	}
	d.readers[d.version]++
	return &badgerRead{db: d, tx: d.raw.NewTransactionAt(d.version, false), version: d.version}, nil
}
func (r *badgerRead) Close() {
	d := r.db
	d.mu.Lock()
	defer d.mu.Unlock()
	if r.tx == nil {
		return
	}
	r.tx.Discard()
	r.tx = nil
	d.readers[r.version]--
	if d.readers[r.version] == 0 {
		delete(d.readers, r.version)
	}
	close(d.changed)
	d.changed = make(chan struct{})
	d.advanceDiscard()
	if d.closing {
		close(d.changed)
		d.changed = make(chan struct{})
	}
}
func (d *badgerDB) View(fn func(*badger.Txn) error) error { return d.view(context.Background(), fn) }
func (d *badgerDB) view(ctx context.Context, fn func(*badger.Txn) error) error {
	r, e := d.snapshot(ctx)
	if e != nil {
		return e
	}
	defer r.Close()
	return fn(r.tx)
}
func (d *badgerDB) advanceDiscard() {
	safe := d.version
	for v := range d.readers {
		if v < safe {
			safe = v
		}
	}
	for v := range d.windowPins {
		if v < safe {
			safe = v
		}
	}
	// Keep one extra version conservatively; never move the discard watermark back.
	if safe > 0 {
		safe--
	}
	if d.replicationFloor > 0 && safe > d.replicationFloor {
		safe = d.replicationFloor
	}
	if safe > d.discard {
		d.raw.SetDiscardTs(safe)
		d.discard = safe
	}
}

func (d *badgerDB) setReplicationFloor(floor uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if floor < d.discard {
		return fmt.Errorf("replication history at %d was already discarded through %d", floor, d.discard)
	}
	d.replicationFloor = floor
	d.advanceDiscard()
	return nil
}

func (d *badgerDB) replicationHistoryFloor() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.replicationFloor
}
func (d *badgerDB) IsClosed() bool { d.mu.Lock(); defer d.mu.Unlock(); return d.closed }
func (d *badgerDB) Close() error   { return d.CloseContext(context.Background()) }
func (d *badgerDB) CloseContext(ctx context.Context) error {
	if e := d.permit(ctx, true); e != nil {
		return e
	}
	defer func() { <-d.writer }()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	if !d.closing {
		d.closing = true
		close(d.stop)
	}
	close(d.changed)
	d.changed = make(chan struct{})
	for len(d.readers) > 0 {
		ch := d.changed
		d.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
		d.mu.Lock()
	}
	d.mu.Unlock()
	e := d.raw.Close()
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	return e
}

// Maintenance takes a read lease so Close cannot release the underlying DB.
func (d *badgerDB) Sync() error { return d.View(func(*badger.Txn) error { return d.raw.Sync() }) }
func (d *badgerDB) RunValueLogGC(ratio float64) error {
	return d.View(func(*badger.Txn) error { return d.raw.RunValueLogGC(ratio) })
}
func (d *badgerDB) Flatten(workers int) error {
	return d.View(func(*badger.Txn) error { return d.raw.Flatten(workers) })
}
func (d *badgerDB) Tables() []badger.TableInfo {
	var tables []badger.TableInfo
	_ = d.View(func(*badger.Txn) error { tables = d.raw.Tables(); return nil })
	return tables
}

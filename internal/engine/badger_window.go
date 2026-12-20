package engine

import (
	"context"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// badgerWindowPin retains MVCC versions for bounded, repeatable page reads.
// It owns neither a transaction nor a mutex between pages. Unlike an active
// transaction, an idle pin does not prevent Close; resumed reads then fail.
type badgerWindowPin struct {
	db      *badgerDB
	version uint64
	closed  bool // protected by db.mu
}

// pinWindow must run inside an existing managed read at this version. A past
// version cannot be acquired after the discard watermark has advanced.
func (d *badgerDB) pinWindow(version uint64) (*badgerWindowPin, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.state(); err != nil {
		return nil, err
	}
	if d.readers[version] == 0 {
		return nil, fmt.Errorf("window version must have an active read")
	}
	if d.windowPins == nil {
		d.windowPins = make(map[uint64]int)
	}
	d.windowPins[version]++
	return &badgerWindowPin{db: d, version: version}, nil
}

func (p *badgerWindowPin) view(ctx context.Context, fn func(*badger.Txn) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d := p.db
	d.mu.Lock()
	if p.closed {
		d.mu.Unlock()
		return badger.ErrDBClosed
	}
	if err := d.state(); err != nil {
		d.mu.Unlock()
		return err
	}
	d.readers[p.version]++
	r := &badgerRead{db: d, version: p.version, tx: d.raw.NewTransactionAt(p.version, false)}
	d.mu.Unlock()
	defer r.Close()
	return fn(r.tx)
}

func (p *badgerWindowPin) Close() {
	d := p.db
	d.mu.Lock()
	defer d.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	d.windowPins[p.version]--
	if d.windowPins[p.version] == 0 {
		delete(d.windowPins, p.version)
	}
	// Close waits for active page transactions, not idle window pins. It may
	// already be closing the raw engine, so do not touch Badger in that case.
	if !d.closing && !d.closed {
		d.advanceDiscard()
	}
}

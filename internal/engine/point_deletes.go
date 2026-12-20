package engine

import (
	"context"
	"math"

	"github.com/dgraph-io/badger/v4"
)

const pointDeletePageSize = queryPageSize

type pointDeleteEntry struct {
	ts       int64
	revision uint64
}

// pointDeleteCursor merges one bounded page of timestamp-ordered tombstones
// with the data stream. The MVCC pin preserves overwritten old mark values
// across pages without keeping a transaction open across application yields.
type pointDeleteCursor struct {
	db               *namespaceDB
	pin              *badgerWindowPin
	prefix           string
	through, visible uint64
	from, to         int64
	reverse, eof     bool
	started          bool
	after            int64
	page             []pointDeleteEntry
	at               int
}

// The key already identifies the exact series and timestamp. Decode only the
// revision, skipping repeated TableID/SeriesID strings in the stored v9 value.
func pointDeleteRevision(item *badger.Item) (uint64, error) {
	var mark struct{ Revision uint64 }
	err := item.Value(func(b []byte) error { return decodeMsg(b, &mark) })
	return mark.Revision, err
}

func newPointDeleteCursor(ctx context.Context, tx *namespaceTxn, db *namespaceDB, meta seriesMeta, through, visible uint64, from, to int64, reverse bool) (*pointDeleteCursor, error) {
	c := &pointDeleteCursor{db: db, prefix: "x/" + part(meta.Key) + "/", through: through, visible: visible, from: from, to: to, reverse: reverse}
	target := from
	if reverse {
		target = to
	}
	for len(c.page) == 0 && !c.eof {
		if err := c.readPage(ctx, tx, target); err != nil {
			return nil, err
		}
	}
	if len(c.page) == 0 {
		return nil, nil
	}
	if !c.eof {
		var err error
		c.pin, err = db.engine.pinWindow(tx.raw.ReadTs())
		if err != nil {
			return nil, err
		}
	}
	return c, nil
}

func (c *pointDeleteCursor) Close() {
	if c != nil && c.pin != nil {
		c.pin.Close()
		c.pin = nil
	}
}

func (c *pointDeleteCursor) readPage(ctx context.Context, tx *namespaceTxn, target int64) error {
	c.page, c.at = c.page[:0], 0
	if c.started {
		if !c.reverse && target <= c.after {
			if c.after == math.MaxInt64 {
				c.eof = true
			} else {
				target = c.after + 1
			}
		} else if c.reverse && target >= c.after {
			if c.after == math.MinInt64 {
				c.eof = true
			} else {
				target = c.after - 1
			}
		}
	}
	if c.eof || target < c.from || target > c.to {
		c.eof = true
		c.Close()
		return nil
	}
	// Scope the raw iterator once. Decoding an entire namespace key per point
	// would allocate in proportion to deleted samples despite the bounded page.
	prefix := tx.key([]byte(c.prefix))
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = prefix
	opts.Reverse = c.reverse
	it := tx.raw.NewIterator(opts)
	defer it.Close()
	it.Seek(tx.key([]byte(c.prefix + orderTick(target))))
	scanned := 0
	for it.ValidForPrefix(prefix) && scanned < pointDeletePageSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := it.Item().Key()
		u, valid := storedRevision(key[len(prefix):])
		if !valid {
			return ErrInvalidDatabase
		}
		ts := int64(u ^ (1 << 63))
		if ts < c.from || ts > c.to {
			c.eof = true
			break
		}
		c.after, c.started = ts, true
		scanned++
		rev, err := pointDeleteRevision(it.Item())
		if err != nil {
			return err
		}
		if rev > c.through && rev <= c.visible {
			if c.page == nil {
				c.page = make([]pointDeleteEntry, 0, pointDeletePageSize)
			}
			c.page = append(c.page, pointDeleteEntry{ts: ts, revision: rev})
		}
		it.Next()
	}
	c.eof = c.eof || !it.ValidForPrefix(prefix)
	if c.eof {
		c.Close()
	}
	return nil
}

func (c *pointDeleteCursor) hidden(ctx context.Context, ts int64, revision uint64) (bool, error) {
	if c == nil {
		return false, nil
	}
	for {
		for c.at < len(c.page) {
			mark := c.page[c.at]
			if (!c.reverse && mark.ts > ts) || (c.reverse && mark.ts < ts) {
				return false, nil
			}
			c.at++
			if mark.ts == ts {
				return revision < mark.revision, nil
			}
		}
		if c.eof {
			return false, nil
		}
		if c.pin == nil {
			return false, ErrInvalidDatabase
		}
		if err := c.db.viewPinned(ctx, c.pin, func(tx *namespaceTxn) error { return c.readPage(ctx, tx, ts) }); err != nil {
			return false, err
		}
	}
}

func loadWindowDeletes(ctx context.Context, tx *namespaceTxn, db *namespaceDB, meta seriesMeta, manifest windowManifest, visible uint64, from, to int64, reverse bool) (deleteIndex, *pointDeleteCursor, error) {
	last, err := deleteRevision(tx)
	if err != nil || last <= manifest.Through {
		return nil, nil, err
	}
	ranges, err := loadRangeDeleteIndex(ctx, tx, meta, manifest.Through, visible, from, to)
	if err != nil || ranges.covers(from, to, manifest.LastWrite) {
		return ranges, nil, err
	}
	points, err := newPointDeleteCursor(ctx, tx, db, meta, manifest.Through, visible, from, to, reverse)
	return ranges, points, err
}

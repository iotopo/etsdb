package engine

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

func extendWindowBounds(m *windowManifest, rows map[int64]map[uint32]point.Value) {
	if m.LastWrite == 0 {
		m.BoundsKnown = true
		m.MinTime, m.MaxTime = math.MaxInt64, math.MinInt64
	}
	if m.BoundsKnown {
		for ts := range rows {
			m.MinTime, m.MaxTime = min(m.MinTime, ts), max(m.MaxTime, ts)
		}
	}
}

// Bootstrap old v9 manifests once, inside the write transaction. Key bounds
// and current block headers suffice; do not decode field values or old samples.
// Deleted/retired inputs may widen these bounds but cannot cause false negatives.
func loadWindowBounds(ctx context.Context, tx *namespaceTxn, base string, m *windowManifest) error {
	if m.BoundsKnown {
		return nil
	}
	lo, hi := int64(math.MaxInt64), int64(math.MinInt64)
	include := func(from, to int64) error {
		if from > to {
			return ErrInvalidDatabase
		}
		lo, hi = min(lo, from), max(hi, to)
		return nil
	}
	// Scalar keys sort by timestamp, so only the first and last are needed.
	prefix := []byte("d/" + base + "/")
	for _, reverse := range []bool{false, true} {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues, opts.Reverse, opts.Prefix = false, reverse, prefix
		it := tx.NewIterator(opts)
		seek := prefix
		if reverse {
			seek = prefixEnd(prefix)
		}
		it.Seek(seek)
		var err error
		if it.ValidForPrefix(prefix) {
			suffix := it.Item().Key()[len(prefix):]
			if len(suffix) != 33 || suffix[16] != '/' {
				err = ErrInvalidDatabase
			} else {
				var ts int64
				ts, err = parseTick(string(suffix[:16]))
				if err == nil {
					err = include(ts, ts)
				}
			}
		}
		it.Close()
		if err != nil {
			return err
		}
	}
	// Packed keys sort by revision first. Scan key bounds only on this first
	// post-upgrade sparse write, then persist the bounds with the new manifest.
	prefix = []byte("p/" + base + "/")
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues, opts.Prefix = false, prefix
	it := tx.NewIterator(opts)
	err := func() error {
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			parts := strings.Split(string(it.Item().Key()[len(prefix):]), "/")
			if len(parts) != 3 {
				return ErrInvalidDatabase
			}
			from, err := parseTick(parts[1])
			if err != nil {
				return err
			}
			to, err := parseTick(parts[2])
			if err != nil {
				return err
			}
			if err := include(from, to); err != nil {
				return err
			}
		}
		return nil
	}()
	if err != nil {
		return err
	}
	if m.Blocks > 0 {
		for _, ord := range []uint32{0, m.Blocks - 1} {
			var h blockHeader
			if err := getObject(tx, fmt.Sprintf("%s%08x/h", blockPrefix(base, m.Gen), ord), &h); err != nil {
				return err
			}
			if h.Rows <= 0 {
				return ErrInvalidDatabase
			}
			if err := include(h.Min, h.Max); err != nil {
				return err
			}
		}
	}
	m.MinTime, m.MaxTime, m.BoundsKnown = lo, hi, true
	return ctx.Err()
}

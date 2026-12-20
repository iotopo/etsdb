package engine

import (
	"context"

	"github.com/dgraph-io/badger/v4"
)

const reclaimPageKeys = 1024
const reclaimPageBytes = 128 << 10

// Stored revisions are exactly sixteen canonical hexadecimal digits.
func storedRevision(b []byte) (uint64, bool) {
	if len(b) != 16 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		var v byte
		switch {
		case c >= '0' && c <= '9':
			v = c - '0'
		case c >= 'a' && c <= 'f':
			v = c - 'a' + 10
		default:
			return 0, false
		}
		n = n<<4 | uint64(v)
	}
	return n, true
}

// One owning byte buffer keeps deletion keys valid through commit, then is
// reused for the next page. Empty/fully filtered scans need no deletion buffer.
// The cursor includes filtered-out keys; page limits include every scanned key.
func (s *Database) erasePrefix(ctx context.Context, prefix string, filter func([]byte) bool) error {
	var after []byte
	var keyBytes []byte
	var ends []int
	prefixBytes := []byte(prefix)
	for {
		keyBytes = keyBytes[:0]
		ends = ends[:0]
		scanned, scannedBytes := 0, 0
		exhausted := false
		e := s.db().view(ctx, func(tx *namespaceTxn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.Prefix = prefixBytes
			it := tx.NewIterator(opts)
			defer it.Close()
			seek := prefixBytes
			if len(after) > 0 {
				seek = append(append([]byte(nil), after...), 0)
			}
			for it.Seek(seek); it.ValidForPrefix(prefixBytes) && scanned < reclaimPageKeys && scannedBytes < reclaimPageBytes; it.Next() {
				if e := ctx.Err(); e != nil {
					return e
				}
				key := it.Item().Key()
				scanned++
				scannedBytes += len(key)
				after = append(after[:0], key...)
				if filter == nil || filter(key) {
					if keyBytes == nil {
						keyBytes = make([]byte, 0, reclaimPageBytes+256)
						ends = make([]int, 0, reclaimPageKeys)
					}
					keyBytes = append(keyBytes, key...)
					ends = append(ends, len(keyBytes))
				}
			}
			exhausted = !it.ValidForPrefix(prefixBytes)
			return nil
		})
		if e != nil {
			return e
		}
		if m := metricsFor(ctx); m != nil {
			m.reclaimScannedKeys += uint64(scanned)
			m.reclaimScannedBytes += uint64(scannedBytes)
		}
		if scanned == 0 {
			return nil
		}
		if len(ends) == 0 {
			if exhausted {
				return nil
			}
			continue
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		if e = s.db().update(ctx, func(tx *namespaceTxn) error {
			from := 0
			for _, to := range ends {
				if e := ctx.Err(); e != nil {
					return e
				}
				if e := tx.Delete(keyBytes[from:to]); e != nil {
					return e
				}
				from = to
			}
			return nil
		}); e != nil {
			return e
		}
		if m := metricsFor(ctx); m != nil {
			m.reclaimedTransactions++
			m.reclaimedKeys += uint64(len(ends))
		}
		if s.state.compactionHook != nil {
			s.state.compactionHook("reclaimed")
		}
		// The scan already proved exhaustion. Do not seek through newly written
		// tombstones solely to discover an empty final page.
		if exhausted {
			return nil
		}
	}
}

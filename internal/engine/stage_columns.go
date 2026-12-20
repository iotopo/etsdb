package engine

import (
	"context"
	"errors"
	"sort"

	"github.com/dgraph-io/badger/v4"
	"github.com/vmihailenco/msgpack/v5"
)

func encodeMsg(v any) ([]byte, error) { return msgpack.Marshal(v) }

// Stage unique unpublished keys in bounded transactions. A transaction-size
// boundary is successful partial staging, not a partially committed API batch.
// Hooks run after releasing the commit permit, so writes can continue while
// compression builds and tests can pause staging without blocking the clock.
func (s *Database) stageColumns(ctx context.Context, values map[string][]byte) error {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	db := s.db()
	for next := 0; next < len(keys); {
		begin := next
		e := db.update(ctx, func(tx *namespaceTxn) error {
			for next < len(keys) {
				if e := ctx.Err(); e != nil {
					return e
				}
				e := tx.Set([]byte(keys[next]), values[keys[next]])
				if errors.Is(e, badger.ErrTxnTooBig) && next > begin {
					return nil
				}
				if e != nil {
					return e
				}
				next++
			}
			return nil
		})
		if e != nil {
			return e
		}
		if m := metricsFor(ctx); m != nil {
			m.stagedTransactions++
		}
		if s.state.compactionHook != nil {
			s.state.compactionHook("staged")
		}
	}
	return nil
}

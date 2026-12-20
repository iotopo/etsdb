package engine

import (
	"context"
	"iter"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

const deltaPageRows = 256
const deltaPageBytes = 256 << 10

// Each page owns its decoded scalar values. No Badger transaction or iterator
// survives a yield; the window's generation pin protects inputs between pages.
func (s *Database) scalarDeltaRows(ctx context.Context, base string, through, visible uint64, from, to int64, reverse bool, fields []FieldSchema, lazy bool) iter.Seq2[diskRow, error] {
	return func(yield func(diskRow, error) bool) {
		selected := make(map[uint32]bool, len(fields))
		for _, f := range fields {
			selected[f.ID] = true
		}
		budget := int64(deltaPageBytes)
		if s.state != nil {
			budget = min(budget, max(1, s.state.compact.MemoryBytes/16))
		}
		var after *int64
		for {
			rows, e := s.deltaPage(ctx, base, through, visible, from, to, reverse, after, selected, budget, lazy)
			for _, row := range rows {
				if err := ctx.Err(); err != nil {
					yield(diskRow{}, err)
					return
				}
				if !yield(row, nil) {
					return
				}
			}
			if e != nil {
				yield(diskRow{}, e)
				return
			}
			if len(rows) == 0 {
				return
			}
			last := rows[len(rows)-1].ts
			after = &last
		}
	}
}
func (s *Database) deltaPage(ctx context.Context, base string, through, visible uint64, from, to int64, reverse bool, after *int64, selected map[uint32]bool, budget int64, lazy bool) ([]diskRow, error) {
	prefix := "d/" + base + "/"
	var rows []diskRow
	var used int64
	e := s.db().view(ctx, func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.Reverse = reverse
		opts.PrefetchValues = false
		opts.Prefix = []byte(prefix)
		it := tx.NewIterator(opts)
		defer it.Close()
		seek := prefix + orderTick(from)
		if reverse {
			seek = prefix + orderTick(to) + "/z"
		}
		if after != nil {
			seek = prefix + orderTick(*after)
			if !reverse {
				seek += "/z"
			}
		}
		var current int64
		haveTS, chosen := false, false
		var row diskRow
		var blob []byte
		emit := func() (bool, error) {
			if !chosen {
				return true, nil
			}
			if lazy {
				source, e := decodeDeltaSource(blob, selected)
				if e != nil {
					return false, e
				}
				row.source = source
				used += int64(len(blob)) + int64(len(source.present))*96 + int64(len(source.selected))*32
				// The lazy source owns the raw value across page/application yields.
				// Do not reuse its backing bytes for the next timestamp.
				blob = nil
			} else {
				fields, e := decodeSelectedDelta(blob, selected)
				if e != nil {
					return false, e
				}
				row.fields = fields
			}
			if rows == nil {
				rows = make([]diskRow, 0, min(deltaPageRows, int(max(1, budget/128))))
			}
			rows = append(rows, row)
			used += 128 + int64(len(row.fields))*96
			for _, v := range row.fields {
				used += int64(len(v.S))
			}
			chosen = false
			return len(rows) < deltaPageRows && used < budget, nil
		}
		for it.Seek([]byte(seek)); it.Valid(); it.Next() {
			if e := ctx.Err(); e != nil {
				return e
			}
			key := it.Item().Key()
			if !strings.HasPrefix(string(key), prefix) {
				break
			}
			suffix := key[len(prefix):]
			if len(suffix) != 33 || suffix[16] != '/' {
				return ErrInvalidDatabase
			}
			ts, e := parseTick(string(suffix[:16]))
			if e != nil {
				return e
			}
			if ts < from || ts > to {
				break
			}
			if haveTS && ts != current {
				more, e := emit()
				if e != nil {
					return e
				}
				if !more {
					return nil
				}
			}
			if !haveTS || ts != current {
				current = ts
				haveTS = true
				row = diskRow{}
			}
			rev, e := strconv.ParseUint(string(suffix[17:]), 16, 64)
			if e != nil {
				return e
			}
			if rev <= through || rev > visible {
				continue
			}
			if !chosen || rev > row.rev {
				row.ts, row.rev = ts, rev
				chosen = true
				blob, e = it.Item().ValueCopy(blob[:0])
				if e != nil {
					return e
				}
			}
		}
		_, e := emit()
		return e
	})
	return rows, e
}

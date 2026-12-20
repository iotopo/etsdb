package engine

import (
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"iter"
	"sort"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/internal/column"
	"github.com/iotopo/etsdb/point"
)

// A batch run contains disjoint, timestamp-ordered blocks at one revision.
// Each block is one KV: version, length-delimited time column, field count,
// then ordered (field ID, length-delimited column) pairs. Columns retain the
// shared codec's null bitmap and checksum; field decoding remains lazy.
type pendingRun struct {
	meta   seriesMeta
	rows   map[int64]map[uint32]point.Value
	writes uint64
}

func (s *Database) writePendingRun(tx *namespaceTxn, base string, rev uint64, run *pendingRun, schema map[string]FieldSchema) (uint64, error) {
	ticks := make([]int64, 0, len(run.rows))
	for ts := range run.rows {
		ticks = append(ticks, ts)
	}
	sort.Slice(ticks, func(i, j int) bool { return ticks[i] < ticks[j] })
	if len(ticks) == 1 {
		payload, e := encodeDelta(run.rows[ticks[0]])
		if e != nil {
			return 0, e
		}
		key := fmt.Sprintf("d/%s/%s/%016x", base, orderTick(ticks[0]), rev)
		return uint64(len(key) + len(payload)), tx.Set([]byte(key), payload)
	}
	fields := make([]FieldSchema, 0, len(schema))
	for _, f := range schema {
		fields = append(fields, f)
	}
	sort.Slice(fields, func(i, j int) bool { return fields[i].ID < fields[j].ID })
	buffer := newCompactionBuffer(len(fields))
	values := make([]point.Value, len(fields))
	sizes := make([]int, len(fields))
	encoder := column.Encoder{MaxRetainedBytes: int(min(1<<20, max(1, s.state.compact.MemoryBytes/16)))}
	var written, used uint64
	flush := func() error {
		if len(buffer.times) == 0 {
			return nil
		}
		times, e := encoder.Encode(buffer.times, point.KindInt)
		if e != nil {
			return e
		}
		payload := []byte{1}
		payload = binary.AppendUvarint(payload, uint64(len(times)))
		payload = append(payload, times...)
		count := 0
		for _, n := range buffer.nonNull {
			if n > 0 {
				count++
			}
		}
		payload = binary.AppendUvarint(payload, uint64(count))
		for i, f := range fields {
			if buffer.nonNull[i] == 0 {
				continue
			}
			b, e := encoder.Encode(buffer.columns[i], f.Kind)
			if e != nil {
				return e
			}
			payload = binary.AppendUvarint(payload, uint64(f.ID))
			payload = binary.AppendUvarint(payload, uint64(len(b)))
			payload = append(payload, b...)
		}
		key := fmt.Sprintf("p/%s/%016x/%s/%s", base, rev, orderTick(buffer.times[0].I), orderTick(buffer.times[len(buffer.times)-1].I))
		if e = tx.Set([]byte(key), payload); e != nil {
			return e
		}
		written += uint64(len(key) + len(payload))
		buffer.reset()
		clear(sizes)
		used = 0
		return nil
	}
	for _, ts := range ticks {
		row := run.rows[ts]
		cost := uint64(2 * compactionValueBytes * int64(2+len(fields)))
		split := false
		for i, f := range fields {
			v, ok := row[f.ID]
			if !ok {
				v = point.NewNull()
			}
			values[i] = v
			cost += uint64(len(v.S))
			if v.Kind != point.KindNull && sizes[i]+256+len(v.S) > s.state.compact.ColumnBytes {
				split = true
			}
		}
		if len(buffer.times) > 0 && (len(buffer.times) >= s.state.compact.BlockRows || used+cost > uint64(s.state.compact.MemoryBytes/4) || split) {
			if e := flush(); e != nil {
				return 0, e
			}
		}
		buffer.append(diskRow{ts: ts, rev: rev}, values)
		used += cost
		for i, v := range values {
			if v.Kind != point.KindNull {
				sizes[i] += 256 + len(v.S)
			}
		}
	}
	if e := flush(); e != nil {
		return 0, e
	}
	return written, nil
}

func decodePackedDelta(b []byte, fields []FieldSchema) ([]point.Value, *blockFields, error) {
	if len(b) == 0 || b[0] != 1 {
		return nil, nil, ErrInvalidDatabase
	}
	b = b[1:]
	take := func() (uint64, bool) {
		n, size := binary.Uvarint(b)
		if size <= 0 {
			return 0, false
		}
		b = b[size:]
		return n, true
	}
	blob := func() ([]byte, bool) {
		n, ok := take()
		if !ok || n > uint64(len(b)) {
			return nil, false
		}
		out := b[:n]
		b = b[n:]
		return out, true
	}
	timeBytes, ok := blob()
	if !ok {
		return nil, nil, ErrInvalidDatabase
	}
	decode := func(raw []byte) ([]point.Value, error) { return column.Decode(raw, max(64<<20, len(raw)*1024)) }
	times, e := decode(timeBytes)
	if e != nil {
		return nil, nil, e
	}
	if len(times) == 0 || len(times) > column.MaxRows {
		return nil, nil, ErrInvalidDatabase
	}
	for i, ts := range times {
		if ts.Kind != point.KindInt || (i > 0 && ts.I <= times[i-1].I) {
			return nil, nil, ErrInvalidDatabase
		}
	}
	count, ok := take()
	if !ok || count > uint64(len(b)/3) {
		return nil, nil, ErrInvalidDatabase
	}
	encoded := map[string][]byte{}
	source := &blockFields{selected: fields}
	var previous uint64
	for range count {
		id, ok := take()
		if !ok || id == 0 || id > 1<<32-1 || id <= previous {
			return nil, nil, ErrInvalidDatabase
		}
		previous = id
		raw, ok := blob()
		if !ok {
			return nil, nil, ErrInvalidDatabase
		}
		source.present = append(source.present, uint32(id))
		encoded[fmt.Sprintf("f/%08x", id)] = raw
	}
	if len(b) != 0 {
		return nil, nil, ErrInvalidDatabase
	}
	source.load = func(key string) ([]point.Value, error) {
		raw, ok := encoded[key]
		if !ok {
			return nil, ErrInvalidDatabase
		}
		values, e := decode(raw)
		if e == nil && len(values) != len(times) {
			return nil, ErrInvalidDatabase
		}
		return values, e
	}
	return times, source, nil
}

type packedDeltaCursor struct {
	store         *Database
	ctx           context.Context
	prefix, after string
	rev           uint64
	from, to      int64
	reverse       bool
	fields        []FieldSchema
	times         []point.Value
	source        *blockFields
	index         int
}

func (c *packedDeltaCursor) next() (diskRow, error, bool) {
	for {
		if e := c.ctx.Err(); e != nil {
			return diskRow{}, e, false
		}
		for c.index >= 0 && c.index < len(c.times) {
			i := c.index
			if c.reverse {
				c.index--
			} else {
				c.index++
			}
			ts := c.times[i].I
			if ts >= c.from && ts <= c.to {
				return diskRow{ts: ts, rev: c.rev, source: c.source, sourceIndex: i}, nil, true
			}
		}
		c.times, c.source = nil, nil
		var payload []byte
		var low, high int64
		var lowKey, highKey string
		e := c.store.db().view(c.ctx, func(tx *namespaceTxn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues, opts.Reverse = false, c.reverse
			opts.Prefix = []byte(c.prefix)
			it := tx.NewIterator(opts)
			defer it.Close()
			seek := c.prefix
			if c.reverse {
				seek += orderTick(c.to) + "/z"
			}
			if c.after != "" {
				seek = c.after
				if !c.reverse {
					seek += "\x00"
				}
			}
			for it.Seek([]byte(seek)); it.ValidForPrefix([]byte(c.prefix)); it.Next() {
				if e := c.ctx.Err(); e != nil {
					return e
				}
				key := string(it.Item().Key())
				if key == c.after {
					continue
				}
				suffix := key[len(c.prefix):]
				if len(suffix) != 33 || suffix[16] != '/' || suffix[0] < '0' || suffix[0] > 'f' {
					return fmt.Errorf("malformed packed key %q", key)
				}
				var e error
				low, e = parseTick(suffix[:16])
				if e != nil {
					return e
				}
				lowKey, highKey = suffix[:16], suffix[17:33]
				high, e = parseTick(suffix[17:33])
				if e != nil {
					return e
				}
				if low > high {
					return ErrInvalidDatabase
				}
				if low > c.to {
					if !c.reverse {
						break
					}
					continue
				}
				if high < c.from {
					if c.reverse {
						break
					}
					continue
				}
				c.after = key
				payload, e = it.Item().ValueCopy(nil)
				return e
			}
			return nil
		})
		if e != nil {
			return diskRow{}, e, false
		}
		if payload == nil {
			return diskRow{}, nil, false
		}
		c.times, c.source, e = decodePackedDelta(payload, c.fields)
		if e != nil {
			return diskRow{}, fmt.Errorf("decode packed delta %q: %w", c.after, e), false
		}
		if orderTick(c.times[0].I) != lowKey || orderTick(c.times[len(c.times)-1].I) != highKey {
			return diskRow{}, fmt.Errorf("packed key bounds %q rows %s..%s: %w", c.after, orderTick(c.times[0].I), orderTick(c.times[len(c.times)-1].I), ErrInvalidDatabase), false
		}
		c.index = 0
		if c.reverse {
			c.index = len(c.times) - 1
		}
	}
}

type deltaHead struct {
	row  diskRow
	next func() (diskRow, error, bool)
}
type deltaHeap struct {
	heads   []deltaHead
	reverse bool
}

func (h deltaHeap) Len() int { return len(h.heads) }
func (h deltaHeap) Less(i, j int) bool {
	a, b := h.heads[i].row, h.heads[j].row
	if a.ts == b.ts {
		return a.rev > b.rev
	}
	if h.reverse {
		return a.ts > b.ts
	}
	return a.ts < b.ts
}
func (h deltaHeap) Swap(i, j int) { h.heads[i], h.heads[j] = h.heads[j], h.heads[i] }
func (h *deltaHeap) Push(x any)   { h.heads = append(h.heads, x.(deltaHead)) }
func (h *deltaHeap) Pop() any {
	i := len(h.heads) - 1
	x := h.heads[i]
	h.heads[i] = deltaHead{}
	h.heads = h.heads[:i]
	return x
}

// Merge one cursor per visible batch run with legacy/single-row deltas.
// Each run retains only its current block. No transaction survives a yield;
// the caller's window pin protects these immutable inputs during publication.
func (s *Database) deltaRows(ctx context.Context, base string, through, visible uint64, from, to int64, reverse bool, fields []FieldSchema, lazyScalars bool) iter.Seq2[diskRow, error] {
	return func(yield func(diskRow, error) bool) {
		prefix := "p/" + base + "/"
		var runs []uint64
		seen := map[uint64]bool{}
		e := s.db().view(ctx, func(tx *namespaceTxn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.Prefix = []byte(prefix)
			it := tx.NewIterator(opts)
			defer it.Close()
			for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); {
				if e := ctx.Err(); e != nil {
					return e
				}
				rawKey := string(it.Item().Key())
				suffix := rawKey[len(prefix):]
				parts := strings.Split(suffix, "/")
				if len(parts) != 3 {
					return fmt.Errorf("packed key shape %q: %v", rawKey, parts)
				}
				rev, e := strconv.ParseUint(parts[0], 16, 64)
				if e != nil {
					return e
				}
				if _, e = parseTick(parts[1]); e != nil {
					return e
				}
				if _, e = parseTick(parts[2]); e != nil {
					return e
				}
				if rev > visible {
					break
				}
				if rev > through && !seen[rev] {
					runs = append(runs, rev)
					seen[rev] = true
				}
				for it.ValidForPrefix([]byte(prefix)) && strings.HasPrefix(string(it.Item().Key()), prefix+parts[0]+"/") {
					it.Next()
				}
			}
			return nil
		})
		if e != nil {
			yield(diskRow{}, fmt.Errorf("scan packed keys prefix %q: %w", prefix, e))
			return
		}
		if len(runs) == 0 {
			s.scalarDeltaRows(ctx, base, through, visible, from, to, reverse, fields, lazyScalars)(yield)
			return
		}
		h := &deltaHeap{reverse: reverse}
		add := func(next func() (diskRow, error, bool)) error {
			row, e, ok := next()
			if e != nil {
				return e
			}
			if ok {
				heap.Push(h, deltaHead{row, next})
			}
			return nil
		}
		// Scalar values may be superseded by a packed run. Select the winning
		// revision before decoding any scalar field, just as for packed columns.
		next, stop := iter.Pull2(s.scalarDeltaRows(ctx, base, through, visible, from, to, reverse, fields, true))
		defer stop()
		if e = add(next); e != nil {
			yield(diskRow{}, e)
			return
		}
		for _, rev := range runs {
			cursor := &packedDeltaCursor{store: s, ctx: ctx, prefix: fmt.Sprintf("%s%016x/", prefix, rev), rev: rev, from: from, to: to, reverse: reverse, fields: fields}
			if e = add(cursor.next); e != nil {
				yield(diskRow{}, e)
				return
			}
		}
		for h.Len() > 0 {
			if e := ctx.Err(); e != nil {
				yield(diskRow{}, e)
				return
			}
			winner := h.heads[0].row
			for h.Len() > 0 && h.heads[0].row.ts == winner.ts {
				head := heap.Pop(h).(deltaHead)
				if head.row.rev > winner.rev {
					winner = head.row
				}
				if e = add(head.next); e != nil {
					yield(diskRow{}, e)
					return
				}
			}
			if !yield(winner, nil) {
				return
			}
		}
	}
}

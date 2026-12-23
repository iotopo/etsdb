package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/internal/column"
	"github.com/iotopo/etsdb/point"
	"github.com/vmihailenco/msgpack/v5"
)

// columnState serializes only short publication/commit operations. Readers pin
// immutable generations, never a transaction or mutex across application yields.
type columnState struct {
	scanAfter  string
	scanPrefix string
	mu         sync.Mutex
	pins       int
	compact    sync.Mutex
}
type windowManifest struct {
	// Bounds conservatively include all written timestamps, even after deletion.
	// Old v9 manifests have BoundsKnown=false and are initialized on demand.
	BoundsKnown  bool
	MinTime      int64
	MaxTime      int64
	PackedRows   uint64
	PendingSince int64
	LastWrite    uint64
	PendingRows  uint64
	PendingBytes uint64
	Gen          uint64
	Through      uint64
	Blocks       uint32
	Updated      int64
	Dirty        bool
	Deleting     bool
	TableID      string
}
type columnSummary struct {
	Count               int64
	Min, Max            point.Value
	First, Last         int
	FirstTime, LastTime int64
}
type blockHeader struct {
	Stats    []columnSummary
	Min, Max int64
	Rows     int
	Fields   []uint32
	Nulls    []int
}
type deleteMark struct {
	TableID, SeriesID string
	Tags              map[string]string
	From, To          int64
	Revision          uint64
}
type diskRow struct {
	source        *blockFields
	sourceIndex   int
	summary       *blockHeader
	summaryValues map[uint32][2]point.Value
	ts            int64
	rev           uint64
	fields        map[uint32]point.Value
}

func orderTick(ts int64) string { return fmt.Sprintf("%016x", uint64(ts)^(1<<63)) }
func parseTick(s string) (int64, error) {
	n, e := strconv.ParseUint(s, 16, 64)
	return int64(n ^ (1 << 63)), e
}
func windowBase(sid string, w int64) string { return sid + "/" + orderTick(w) }
func windowKey(base string) []byte          { return []byte("w/" + base) }
func windowStart(ts, ticks int64) int64 {
	q := ts / ticks
	if ts%ticks < 0 {
		q--
	}
	if q < math.MinInt64/ticks {
		return math.MinInt64
	}
	return q * ticks
}
func (s *Database) db() *namespaceDB { return s.backend }
func getBytes(tx *namespaceTxn, key string) ([]byte, error) {
	item, e := tx.Get([]byte(key))
	if e != nil {
		return nil, e
	}
	return item.ValueCopy(nil)
}
func getObject(tx *namespaceTxn, key string, out any) error {
	b, e := getBytes(tx, key)
	if errors.Is(e, badger.ErrKeyNotFound) {
		return nil
	}
	if e != nil {
		return e
	}
	return msgpack.Unmarshal(b, out)
}
func decodeMsg(b []byte, out any) error { return msgpack.Unmarshal(b, out) }
func putObject(tx *namespaceTxn, key string, v any) error {
	b, e := msgpack.Marshal(v)
	if e != nil {
		return e
	}
	return tx.Set([]byte(key), b)
}
func revision(tx *namespaceTxn) (uint64, error) {
	b, e := getBytes(tx, "_revision")
	if errors.Is(e, badger.ErrKeyNotFound) {
		return 0, nil
	}
	if e != nil {
		return 0, e
	}
	if len(b) != 8 {
		return 0, ErrInvalidDatabase
	}
	return binary.BigEndian.Uint64(b), nil
}
func nextRevision(tx *namespaceTxn) (uint64, error) {
	n, e := revision(tx)
	if e != nil {
		return 0, e
	}
	if n >= math.MaxInt64 {
		return 0, fmt.Errorf("revision exhausted")
	}
	n++
	return n, tx.Set([]byte("_revision"), binary.BigEndian.AppendUint64(nil, n))
}
func (s *Database) writeColumnsTx(ctx context.Context, tx *namespaceTxn, points []*point.Point, ids map[string]string, schemas map[string]map[string]FieldSchema) error {
	// Merge duplicates in input order before merging with the committed sample.
	// Persist complete rows so existing readers and storage formats stay valid.
	series := map[string]seriesMeta{}
	runs := map[string]*pendingRun{}
	for _, p := range points {
		if e := ctx.Err(); e != nil {
			return e
		}
		tagBytes, e := json.Marshal(tagsOrEmpty(p.Tags))
		if e != nil {
			return e
		}
		identity := p.Table + "\x00" + string(tagBytes)
		m, ok := series[identity]
		if !ok {
			m = identifyID(p.Table, ids[p.Table], p.Tags)
			series[identity] = m
		}
		ts := s.clock.encode(p.Timestamp)
		base := windowBase(m.Key, windowStart(ts, s.state.windowTicks))
		run := runs[base]
		if run == nil {
			run = &pendingRun{meta: m, rows: map[int64]map[uint32]point.Value{}}
			runs[base] = run
		}
		values := run.rows[ts]
		if values == nil {
			values = map[uint32]point.Value{}
			run.rows[ts] = values
		}
		for name, v := range p.Fields {
			if v.Kind != point.KindNull {
				values[schemas[p.Table][name].ID] = v
			}
		}
		run.writes++
	}
	rev, e := nextRevision(tx)
	if e != nil {
		return e
	}
	windows := map[string]windowManifest{}
	for base, run := range runs {
		var manifest windowManifest
		if e = getObject(tx, string(windowKey(base)), &manifest); e != nil {
			return e
		}
		if e = s.mergeRunFields(ctx, tx, base, &manifest, rev-1, run, schemas[run.meta.Table]); e != nil {
			return e
		}
		extendWindowBounds(&manifest, run.rows)
		manifest.Updated = time.Now().UnixNano()
		if manifest.PendingSince == 0 {
			manifest.PendingSince = manifest.Updated
		}
		manifest.Dirty = true
		manifest.LastWrite = rev
		manifest.TableID = run.meta.TableID
		manifest.PendingRows += run.writes
		written, err := s.writePendingRun(tx, base, rev, run, schemas[run.meta.Table])
		if err != nil {
			return err
		}
		// Preserve the API's historical all-or-nothing transaction limit.
		// Compaction must not make an otherwise oversized batch succeed.
		if run.writes > 1<<20 || written > 1<<20 {
			return badger.ErrTxnTooBig
		}
		manifest.PendingBytes += written + run.writes*128
		windows[base] = manifest
	}
	for base, manifest := range windows {
		if e = tx.Set([]byte(timeIndexKey(base)), nil); e != nil {
			return e
		}
		if e = tx.Set([]byte("q/"+base), nil); e != nil {
			return e
		}
		if e = putObject(tx, string(windowKey(base)), manifest); e != nil {
			return e
		}
	}
	for _, m := range series {
		blob, e := json.Marshal(m)
		if e != nil {
			return e
		}
		if e = tx.Set([]byte(metadataKey(m.Key)), blob); e != nil {
			return e
		}
		for _, k := range seriesIndexKeys(m) {
			if e = tx.Set([]byte(k), nil); e != nil {
				return e
			}
		}
	}
	return nil
}

func (s *Database) nextWindow(ctx context.Context, sid string, from, to int64, reverse bool, after string) (string, error) {
	var key string
	prefix := "w/" + sid + "/"
	e := s.db().view(ctx, func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.Reverse = reverse
		opts.PrefetchValues = false
		opts.Prefix = []byte(prefix)
		it := tx.NewIterator(opts)
		defer it.Close()
		seek := []byte(prefix)
		if reverse {
			seek = prefixEnd(seek)
		}
		if after != "" {
			seek = []byte(after)
			if !reverse {
				seek = append(seek, 0)
			}
		}
		for it.Seek(seek); it.Valid(); it.Next() {
			if e := ctx.Err(); e != nil {
				return e
			}
			b := it.Item().Key()
			if !bytes.HasPrefix(b, []byte(prefix)) {
				break
			}
			if string(b) == after {
				continue
			}
			w, e := parseTick(string(b[len(prefix):]))
			if e != nil {
				return e
			}
			if w > to {
				continue
			}
			if w <= math.MaxInt64-s.state.windowTicks && w+s.state.windowTicks <= from {
				continue
			}
			key = string(b)
			break
		}
		return nil
	})
	return key, e
}

// readWindow captures a consistent logical window. Old physical inputs cannot
// be reclaimed while a reader is paused in user code.
func (s *Database) readWindow(ctx context.Context, m seriesMeta, key string, from, to int64, reverse bool, fields []FieldSchema, aggregation ...*Query) iter.Seq2[diskRow, error] {
	return s.readWindowMode(ctx, m, key, from, to, reverse, fields, true, aggregation...)
}

func (s *Database) readWindowMode(ctx context.Context, m seriesMeta, key string, from, to int64, reverse bool, fields []FieldSchema, materialize bool, aggregation ...*Query) iter.Seq2[diskRow, error] {
	return func(yield func(diskRow, error) bool) {
		base := strings.TrimPrefix(key, "w/")
		from, to, e := s.windowDeleteBounds(base, from, to)
		if e != nil {
			yield(diskRow{}, e)
			return
		}
		if from > to {
			return
		}
		var manifest windowManifest
		var visible uint64
		var deletes deleteIndex
		var points *pointDeleteCursor
		s.columns.mu.Lock()
		e = s.db().view(ctx, func(tx *namespaceTxn) error {
			var e error
			visible, e = revision(tx)
			if e != nil {
				return e
			}
			if e := getObject(tx, key, &manifest); e != nil {
				return e
			}
			deletes, points, e = loadWindowDeletes(ctx, tx, s.db(), m, manifest, visible, from, to, reverse)
			return e
		})
		if e == nil {
			s.columns.pins++
		}
		s.columns.mu.Unlock()
		if e != nil {
			points.Close()
			yield(diskRow{}, e)
			return
		}
		defer func() { s.columns.mu.Lock(); s.columns.pins--; s.columns.mu.Unlock() }()
		defer points.Close()
		if manifest.Deleting {
			return
		}
		if manifest.Dirty {
			aggregation = nil
		}
		s.mergeWindowWithDeletes(ctx, base, manifest, visible, from, to, reverse, fields, materialize, deletes, points, aggregation...)(yield)
	}
}
func (s *Database) mergeWindow(ctx context.Context, m seriesMeta, base string, manifest windowManifest, visible uint64, from, to int64, reverse bool, fields []FieldSchema, aggregation ...*Query) iter.Seq2[diskRow, error] {
	return s.mergeWindowMode(ctx, m, base, manifest, visible, from, to, reverse, fields, true, aggregation...)
}

func (s *Database) mergeWindowMode(ctx context.Context, m seriesMeta, base string, manifest windowManifest, visible uint64, from, to int64, reverse bool, fields []FieldSchema, materialize bool, aggregation ...*Query) iter.Seq2[diskRow, error] {
	return func(yield func(diskRow, error) bool) {
		from, to, e := s.windowDeleteBounds(base, from, to)
		if e != nil {
			yield(diskRow{}, e)
			return
		}
		if from > to {
			return
		}
		var deletes deleteIndex
		var points *pointDeleteCursor
		e = s.db().view(ctx, func(tx *namespaceTxn) error {
			var e error
			deletes, points, e = loadWindowDeletes(ctx, tx, s.db(), m, manifest, visible, from, to, reverse)
			return e
		})
		if e != nil {
			points.Close()
			yield(diskRow{}, e)
			return
		}
		defer points.Close()
		s.mergeWindowWithDeletes(ctx, base, manifest, visible, from, to, reverse, fields, materialize, deletes, points, aggregation...)(yield)
	}
}

func (s *Database) mergeWindowWithDeletes(ctx context.Context, base string, manifest windowManifest, visible uint64, from, to int64, reverse bool, fields []FieldSchema, materialize bool, deletes deleteIndex, points *pointDeleteCursor, aggregation ...*Query) iter.Seq2[diskRow, error] {
	return func(yield func(diskRow, error) bool) {
		if manifest.Deleting || deletes.covers(from, to, manifest.LastWrite) {
			return
		}
		hasDeletes := len(deletes) > 0 || points != nil
		if hasDeletes {
			aggregation = nil
		}
		// The captured manifest proves all committed writes in this window are
		// already represented by its immutable blocks. Later writes are beyond
		// this reader's visibility; generation pins keep these blocks alive.
		if manifest.LastWrite <= manifest.Through && !hasDeletes {
			for row, e := range s.blockRows(ctx, base, manifest, from, to, reverse, fields, aggregation...) {
				if e == nil && materialize && row.source != nil {
					row.fields, e = row.source.values(row.sourceIndex)
					row.source = nil
				}
				if e != nil {
					yield(diskRow{}, e)
					return
				}
				if !yield(row, nil) {
					return
				}
			}
			return
		}
		deltaNext, deltaStop := iter.Pull2(s.deltaRows(ctx, base, manifest.Through, visible, from, to, reverse, fields, !materialize || hasDeletes))
		defer deltaStop()
		blockNext, blockStop := iter.Pull2(s.blockRows(ctx, base, manifest, from, to, reverse, fields, aggregation...))
		defer blockStop()
		d, de, dh := deltaNext()
		b, be, bh := blockNext()
		for dh || bh {
			if e := ctx.Err(); e != nil {
				yield(diskRow{}, e)
				return
			}
			if de != nil {
				yield(diskRow{}, fmt.Errorf("delta cursor: %w", de))
				return
			}
			if be != nil {
				yield(diskRow{}, fmt.Errorf("block cursor: %w", be))
				return
			}
			var row diskRow
			if dh && bh && d.ts == b.ts {
				row = b
				if d.rev >= b.rev {
					if metrics := metricsFor(ctx); metrics != nil && b.source != nil {
						metrics.skippedBlockRows++
					}
					row = d
				}
				d, de, dh = deltaNext()
				b, be, bh = blockNext()
			} else if dh && (!bh || (!reverse && d.ts < b.ts) || (reverse && d.ts > b.ts)) {
				row = d
				d, de, dh = deltaNext()
			} else {
				row = b
				b, be, bh = blockNext()
			}
			if row.summary != nil {
				if !yield(row, nil) {
					return
				}
				continue
			}
			hidden := deletes.hidden(row.ts, row.rev)
			if !hidden {
				var err error
				hidden, err = points.hidden(ctx, row.ts, row.rev)
				if err != nil {
					yield(diskRow{}, err)
					return
				}
			}
			if hidden {
				if metrics := metricsFor(ctx); metrics != nil && row.source != nil {
					metrics.skippedBlockRows++
				}
				continue
			}
			if materialize && row.source != nil {
				var e error
				row.fields, e = row.source.values(row.sourceIndex)
				row.source = nil
				if e != nil {
					yield(diskRow{}, e)
					return
				}
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}
func blockPrefix(base string, gen uint64) string { return fmt.Sprintf("b/%s/%016x/", base, gen) }
func (s *Database) blockRows(ctx context.Context, base string, manifest windowManifest, from, to int64, reverse bool, fields []FieldSchema, aggregation ...*Query) iter.Seq2[diskRow, error] {
	return func(yield func(diskRow, error) bool) {
		for ord := uint32(0); ord < manifest.Blocks; ord++ {
			if e := ctx.Err(); e != nil {
				yield(diskRow{}, e)
				return
			}
			i := ord
			if reverse {
				i = manifest.Blocks - 1 - ord
			}
			prefix := blockPrefix(base, manifest.Gen) + fmt.Sprintf("%08x/", i)
			var h blockHeader
			headerKey := prefix + "h"
			var header []byte
			e := s.db().view(ctx, func(tx *namespaceTxn) error {
				var err error
				header, err = getBytes(tx, headerKey)
				return err
			})
			if errors.Is(e, badger.ErrKeyNotFound) {
				yield(diskRow{}, fmt.Errorf("missing column block header key=%s gen=%d block=%08x: %w", headerKey, manifest.Gen, i, ErrInvalidDatabase))
				return
			}
			if e != nil {
				yield(diskRow{}, fmt.Errorf("read column block header key=%s gen=%d block=%08x: %w", headerKey, manifest.Gen, i, e))
				return
			}
			if e = decodeMsg(header, &h); e != nil {
				yield(diskRow{}, fmt.Errorf("decode column block header key=%s gen=%d block=%08x: %w", headerKey, manifest.Gen, i, e))
				return
			}
			if h.Rows <= 0 || h.Rows > column.MaxRows {
				yield(diskRow{}, fmt.Errorf("invalid column block header key=%s gen=%d block=%08x: rows=%d max=%d: %w", headerKey, manifest.Gen, i, h.Rows, column.MaxRows, ErrInvalidDatabase))
				return
			}
			if h.Max < from || h.Min > to {
				continue
			}
			if len(aggregation) > 0 && aggregation[0].countRows && h.Min >= from && h.Max <= to {
				if !yield(diskRow{ts: h.Min, summary: &h}, nil) {
					return
				}
				continue
			}
			load := func(key string) ([]point.Value, error) {
				if v, ok := s.state.cache.get(s.columns, key); ok {
					return v, nil
				}
				var b []byte
				e := s.db().view(ctx, func(tx *namespaceTxn) error { var e error; b, e = getBytes(tx, key); return e })
				if e != nil {
					return nil, e
				}
				v, e := column.Decode(b, max(64<<20, len(b)*1024))
				if e == nil && len(v) != h.Rows {
					return nil, fmt.Errorf("invalid column block %s: decoded rows=%d header rows=%d: %w", key, len(v), h.Rows, ErrInvalidDatabase)
				}
				if e != nil {
					return nil, fmt.Errorf("decode column block %s (rows=%d): %w", key, h.Rows, e)
				}
				if e == nil {
					s.state.cache.put(s.columns, key, v)
					s.state.cache.mu.Lock()
					s.state.cache.decoded++
					s.state.cache.mu.Unlock()
				}
				return v, e
			}
			if len(aggregation) > 0 && !aggregation[0].countRows && h.Min >= from && h.Max <= to && len(h.Stats) == len(h.Fields) {
				q := aggregation[0]
				a := s.clock.decode(h.Min).Sub(*q.Since) / q.Interval
				b := s.clock.decode(h.Max).Sub(*q.Since) / q.Interval
				if a == b {
					values := map[uint32][2]point.Value{}
					for _, f := range fields {
						need := false
						for _, spec := range q.Fields {
							if spec.Name == f.Name && (spec.Aggregate == AggregateFirst || spec.Aggregate == AggregateLast) {
								need = true
							}
						}
						if need {
							for j, id := range h.Fields {
								if id == f.ID {
									col, e := load(prefix + fmt.Sprintf("f/%08x", id))
									if e != nil {
										yield(diskRow{}, e)
										return
									}
									st := h.Stats[j]
									if st.First < 0 || st.Last < st.First || st.First >= len(col) || st.Last >= len(col) {
										yield(diskRow{}, ErrInvalidDatabase)
										return
									}
									values[id] = [2]point.Value{col[st.First], col[st.Last]}
								}
							}
						}
					}
					if !yield(diskRow{ts: h.Min, summary: &h, summaryValues: values}, nil) {
						return
					}
					continue
				}
			}
			times, e := load(prefix + "t")
			if e != nil {
				yield(diskRow{}, e)
				return
			}
			revs, e := load(prefix + "r")
			if e != nil {
				yield(diskRow{}, e)
				return
			}
			source := &blockFields{load: load, prefix: prefix, present: h.Fields, selected: fields, metrics: metricsFor(ctx)}
			for n := 0; n < h.Rows; n++ {
				j := n
				if reverse {
					j = h.Rows - 1 - n
				}
				ts := times[j].I
				if ts < from || ts > to {
					continue
				}
				row := diskRow{ts: ts, rev: uint64(revs[j].I), source: source, sourceIndex: j}
				if !yield(row, nil) {
					return
				}
			}
		}
	}
}
func (s *Database) columnSeries(ctx context.Context, m seriesMeta, from, to int64, reverse bool, fields []FieldSchema) iter.Seq2[*point.Point, error] {
	return func(yield func(*point.Point, error) bool) {
		after := ""
		for {
			key, e := s.nextWindow(ctx, m.Key, from, to, reverse, after)
			if e != nil {
				yield(nil, e)
				return
			}
			if key == "" {
				return
			}
			after = key
			for row, e := range s.readWindow(ctx, m, key, from, to, reverse, fields) {
				if e != nil {
					yield(nil, e)
					return
				}
				p := &point.Point{Table: m.Table, SeriesID: m.Key, Tags: m.Tags, Timestamp: s.clock.decode(row.ts), Fields: map[string]point.Value{}}
				for _, f := range fields {
					if v, ok := row.fields[f.ID]; ok {
						p.Fields[f.Name] = v
					}
				}
				if !yield(p, nil) {
					return
				}
			}
		}
	}
}

func encodeScalar(v point.Value) ([]byte, error) {
	b := []byte{byte(v.Kind)}
	switch v.Kind {
	case point.KindInt:
		b = binary.LittleEndian.AppendUint64(b, uint64(v.I))
	case point.KindFloat:
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v.F))
	case point.KindBool:
		if v.B {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
	case point.KindString:
		b = append(b, v.S...)
	case point.KindTime:
		b = binary.LittleEndian.AppendUint64(b, uint64(v.T.Unix()))
		b = binary.LittleEndian.AppendUint32(b, uint32(v.T.Nanosecond()))
	default:
		return nil, fmt.Errorf("unsupported scalar")
	}
	return b, nil
}
func decodeScalar(b []byte) (point.Value, error) {
	if len(b) == 0 {
		return point.Value{}, ErrInvalidDatabase
	}
	kind := point.ValueKind(b[0])
	b = b[1:]
	switch kind {
	case point.KindInt:
		if len(b) == 8 {
			return point.NewInt(int64(binary.LittleEndian.Uint64(b))), nil
		}
	case point.KindFloat:
		if len(b) == 8 {
			return point.NewFloat(math.Float64frombits(binary.LittleEndian.Uint64(b))), nil
		}
	case point.KindBool:
		if len(b) == 1 && b[0] <= 1 {
			return point.NewBool(b[0] != 0), nil
		}
	case point.KindString:
		return point.NewString(string(b)), nil
	case point.KindTime:
		if len(b) == 12 {
			ns := binary.LittleEndian.Uint32(b[8:])
			if ns < 1e9 {
				return point.NewTime(time.Unix(int64(binary.LittleEndian.Uint64(b)), int64(ns))), nil
			}
		}
	}
	return point.Value{}, ErrInvalidDatabase
}

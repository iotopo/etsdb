package engine

import (
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

func rangeTombstonePrefix(tableID string) string {
	if tableID == "" {
		return "x/range/all/"
	}
	return "x/range/table/" + part(tableID) + "/"
}

func rangeTombstoneKey(tableID string, from, to int64) string {
	return rangeTombstonePrefix(tableID) + orderTick(from) + "/" + orderTick(to)
}

// deleteIndex is a disjoint, ordered set of maximum deletion watermarks.
// Building costs O(M log M); a row lookup costs O(log M) with no storage access.
// It is immutable and scoped to a captured logical window, never a live cache.
type deleteBoundary struct {
	from     int64
	revision uint64
}
type deleteIndex []deleteBoundary

func (d deleteIndex) hidden(ts int64, revision uint64) bool {
	i := sort.Search(len(d), func(i int) bool { return d[i].from > ts }) - 1
	return i >= 0 && revision < d[i].revision
}

// covers proves that every possible row in the requested window is hidden,
// without opening delta or block columns. lastWrite bounds all sample revisions.
func (d deleteIndex) covers(from, to int64, lastWrite uint64) bool {
	if from > to {
		return true
	}
	i := sort.Search(len(d), func(i int) bool { return d[i].from > from }) - 1
	if i < 0 || d[i].revision <= lastWrite {
		return false
	}
	for i++; i < len(d) && d[i].from <= to; i++ {
		if d[i].revision <= lastWrite {
			return false
		}
	}
	return true
}

type deleteEvent struct {
	at       int64
	revision uint64
	delta    int
}
type deleteRevisions []uint64

func (h deleteRevisions) Len() int           { return len(h) }
func (h deleteRevisions) Less(i, j int) bool { return h[i] > h[j] }
func (h deleteRevisions) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *deleteRevisions) Push(v any)        { *h = append(*h, v.(uint64)) }
func (h *deleteRevisions) Pop() any {
	a := *h
	v := a[len(a)-1]
	*h = a[:len(a)-1]
	return v
}

func indexDeleteMarks(marks []deleteMark) deleteIndex {
	if len(marks) == 0 {
		return nil
	}
	events := make([]deleteEvent, 0, 2*len(marks))
	for _, m := range marks {
		events = append(events, deleteEvent{m.From, m.Revision, 1})
		if m.To != math.MaxInt64 {
			events = append(events, deleteEvent{m.To + 1, m.Revision, -1})
		}
	}
	sort.Slice(events, func(i, j int) bool { return events[i].at < events[j].at })
	counts := make(map[uint64]int)
	var active deleteRevisions
	var index deleteIndex
	var previous uint64
	for i := 0; i < len(events); {
		at := events[i].at
		for i < len(events) && events[i].at == at {
			e := events[i]
			counts[e.revision] += e.delta
			if e.delta > 0 {
				heap.Push(&active, e.revision)
			}
			i++
		}
		for len(active) > 0 && counts[active[0]] == 0 {
			heap.Pop(&active)
		}
		var current uint64
		if len(active) > 0 {
			current = active[0]
		}
		if current != previous {
			index = append(index, deleteBoundary{from: at, revision: current})
			previous = current
		}
	}
	return index
}

func deleteRevision(tx *namespaceTxn) (uint64, error) {
	b, err := getBytes(tx, "_delete_revision")
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(b) != 8 {
		return 0, ErrInvalidDatabase
	}
	return binary.BigEndian.Uint64(b), nil
}

// loadRangeDeleteIndex captures only range predicates. Per-sample tombstones
// use a separate bounded cursor and never enter this event/sweep index.
func loadRangeDeleteIndex(ctx context.Context, tx *namespaceTxn, meta seriesMeta, through, visible uint64, from, to int64) (deleteIndex, error) {
	if from > to {
		return nil, nil
	}
	deleted, err := deleteRevision(tx)
	if err != nil {
		return nil, err
	}
	if deleted <= through {
		return nil, nil
	}
	var marks []deleteMark
	visit := func(item *namespaceItem) error {
		var mark deleteMark
		if err := item.Value(func(b []byte) error { return decodeMsg(b, &mark) }); err != nil {
			return err
		}
		if mark.From > mark.To {
			return ErrInvalidDatabase
		}
		// Compaction already applied marks through this manifest's cutoff.
		// Later deltas necessarily have newer revisions. Retaining these
		// marks for recovery need not disable clean-block query shortcuts.
		if mark.Revision <= through || mark.Revision > visible || mark.To < from || mark.From > to ||
			(mark.TableID != "" && mark.TableID != meta.TableID) ||
			(mark.SeriesID != "" && mark.SeriesID != meta.Key) || !matchesTags(meta.Tags, mark.Tags) {
			return nil
		}
		mark.From, mark.To = max(mark.From, from), min(mark.To, to)
		marks = append(marks, mark)
		return nil
	}
	prefixes := []string{rangeTombstonePrefix("")}
	if meta.TableID != "" {
		prefixes = append(prefixes, rangeTombstonePrefix(meta.TableID))
	}
	lastTick := orderTick(to)
	for _, prefix := range prefixes {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.Prefix = []byte(prefix)
		it := tx.NewIterator(opts)
		for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); it.Next() {
			if err := ctx.Err(); err != nil {
				it.Close()
				return nil, err
			}
			// Range keys start with their inclusive lower tick.
			suffix := it.Item().Key()[len(prefix):]
			if len(suffix) != 33 || suffix[16] != '/' {
				it.Close()
				return nil, ErrInvalidDatabase
			}
			if string(suffix[:16]) > lastTick {
				break
			}
			if err := visit(it.Item()); err != nil {
				it.Close()
				return nil, err
			}
		}
		it.Close()
	}
	if err := visitLegacyDeleteMarks(ctx, tx, through, min(visible, deleted), visit); err != nil {
		return nil, err
	}
	return indexDeleteMarks(marks), ctx.Err()
}

// Earlier v9 code also understood x/<16-digit revision> range predicates.
// Keep reading those records without rewriting the store or its version. The
// revision upper bound normally stops before any series posting; if a long
// point key sorts into this interval, skip its entire shared 16-digit prefix.
func visitLegacyDeleteMarks(ctx context.Context, tx *namespaceTxn, through, visible uint64, visit func(*namespaceItem) error) error {
	if through >= visible {
		return nil
	}
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = false
	opts.Prefix = []byte("x/")
	it := tx.NewIterator(opts)
	defer it.Close()
	last := fmt.Sprintf("%016x", visible)
	for it.Seek([]byte(fmt.Sprintf("x/%016x", through+1))); it.ValidForPrefix([]byte("x/")); {
		if err := ctx.Err(); err != nil {
			return err
		}
		suffix := it.Item().Key()[len("x/"):]
		if len(suffix) < 16 {
			return ErrInvalidDatabase
		}
		if string(suffix[:16]) > last {
			break
		}
		if len(suffix) != 16 {
			it.Seek(prefixEnd(append([]byte("x/"), suffix[:16]...)))
			continue
		}
		if _, ok := storedRevision(suffix); !ok {
			return ErrInvalidDatabase
		}
		if err := visit(it.Item()); err != nil {
			return err
		}
		it.Next()
	}
	return nil
}

func (s *Database) windowDeleteBounds(base string, from, to int64) (int64, int64, error) {
	_, tick, ok := strings.Cut(base, "/")
	if !ok {
		return 0, 0, ErrInvalidDatabase
	}
	start, err := parseTick(tick)
	if err != nil {
		return 0, 0, err
	}
	end := int64(math.MaxInt64)
	if start <= math.MaxInt64-(s.state.windowTicks-1) {
		end = start + s.state.windowTicks - 1
	}
	return max(from, start), min(to, end), nil
}

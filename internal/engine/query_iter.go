package engine

import (
	"container/heap"
	"context"
	"fmt"
	"iter"

	"github.com/iotopo/etsdb/point"
)

const queryPageSize = 128

// pointIter selects series using tag indexes and merges their timestamp-ordered
// scans. Per-series cursors retain matching range predicates and bounded key /
// point-delete pages, not a list of all samples or point tombstones. Iteration
// is live, not a transaction snapshot. No lock spans a yield.
func (s *Database) pointIter(ctx context.Context, q *Query) iter.Seq2[*point.Point, error] {
	s = s.queryView()
	return func(yield func(*point.Point, error) bool) {
		if q == nil || q.Table == "" {
			yield(nil, fmt.Errorf("table is required"))
			return
		}
		s.queryIter(ctx, q)(yield)
	}
}

// queryIter traverses the bound database with fixed options and table identity.
func (s *Database) queryIter(ctx context.Context, q *Query) iter.Seq2[*point.Point, error] {
	return func(yield func(*point.Point, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if q == nil || q.Limit < 0 || q.Offset < 0 || q.Interval < 0 {
			yield(nil, fmt.Errorf("invalid query"))
			return
		}
		if q.Offset > 0 {
			per := *q
			per.Offset, per.Limit = 0, 0
			remaining, count := q.Offset, int64(0)
			for row, err := range s.queryIter(ctx, &per) {
				if err != nil {
					yield(nil, err)
					return
				}
				if remaining > 0 {
					remaining--
					continue
				}
				if q.Limit > 0 {
					count++
				}
				if !yield(row, nil) || (q.Limit > 0 && count >= q.Limit) {
					return
				}
			}
			return
		}
		if e := s.check(ctx); e != nil {
			yield(nil, e)
			return
		}
		if q.Interval > 0 || hasAggregateFields(q.Fields) {
			for e, err := range s.queryIntervalIter(ctx, *q) {
				if !yield(e, err) {
					return
				}
			}
			return
		}
		if len(q.Fields) > 0 {
			yield(nil, fmt.Errorf("use Query for field projection"))
			return
		}
		from, to, err := s.timeBounds(q.Since, q.Until)
		if err != nil {
			yield(nil, err)
			return
		}
		if from > to {
			return
		}
		if s.state != nil {
			cp := *q
			q = &cp
			if q.tableID == "" {
				q.tableID = s.state.resolveTable(q.Table)
			}
			if !s.state.tableVisible(q.Table, q.tableID) {
				return
			}
		}
		series, err := s.selectSeries(ctx, q)
		if err != nil {
			yield(nil, err)
			return
		}
		h := &rowHeap{reverse: q.Reverse}
		for _, m := range series {
			cursor := &seriesCursor{store: s, series: m, from: from, to: to, reverse: q.Reverse, fields: q.readFields}
			defer cursor.close()
			e, err := cursor.next(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			if e != nil {
				heap.Push(h, &mergeRow{row: e, cursor: cursor})
			}
		}
		var count int64
		for h.Len() > 0 {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			item := heap.Pop(h).(*mergeRow)
			if q.Limit > 0 {
				count++
			}
			if !yield(item.row, nil) || (q.Limit > 0 && count >= q.Limit) {
				return
			}
			e, err := item.cursor.next(ctx)
			if err != nil {
				yield(nil, err)
				return
			}
			if e != nil {
				item.row = e
				heap.Push(h, item)
			}
		}
	}
}

type seriesCursor struct {
	store    *Database
	series   seriesMeta
	from, to int64
	reverse  bool
	fields   []FieldSchema
	nextRow  func() (*point.Point, error, bool)
	stop     func()
}

func (c *seriesCursor) close() {
	if c.stop != nil {
		c.stop()
	}
}
func (c *seriesCursor) next(ctx context.Context) (*point.Point, error) {
	if c.nextRow == nil {
		seq := func(yield func(*point.Point, error) bool) {
			fields := c.fields
			if fields == nil {
				var e error
				fields, e = c.store.state.schemaID(c.series.TableID)
				if e != nil {
					yield(nil, e)
					return
				}
			}
			for row, e := range c.store.columnSeries(ctx, c.series, c.from, c.to, c.reverse, fields) {
				if err := c.store.check(ctx); err != nil {
					yield(nil, err)
					return
				}
				if !c.store.state.tableVisible(c.series.Table, c.series.TableID) {
					return
				}
				if !yield(row, e) || e != nil {
					return
				}
			}
		}
		c.nextRow, c.stop = iter.Pull2(seq)
	}
	row, e, ok := c.nextRow()
	if !ok {
		return nil, nil
	}
	return row, e
}

type mergeRow struct {
	row    *point.Point
	cursor *seriesCursor
}
type rowHeap struct {
	items   []*mergeRow
	reverse bool
}

func (h rowHeap) Len() int { return len(h.items) }
func (h rowHeap) Less(i, j int) bool {
	a, b := h.items[i].row, h.items[j].row
	less := a.Timestamp.Before(b.Timestamp)
	if a.Timestamp.Equal(b.Timestamp) {
		less = a.SeriesID < b.SeriesID
	}
	if h.reverse {
		if a.Timestamp.Equal(b.Timestamp) {
			return a.SeriesID > b.SeriesID
		}
		return a.Timestamp.After(b.Timestamp)
	}
	return less
}
func (h rowHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rowHeap) Push(v any)   { h.items = append(h.items, v.(*mergeRow)) }
func (h *rowHeap) Pop() any     { n := len(h.items); v := h.items[n-1]; h.items = h.items[:n-1]; return v }

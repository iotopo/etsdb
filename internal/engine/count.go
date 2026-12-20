package engine

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/iotopo/etsdb/point"
)

// Count returns the number of matching output rows before pagination. Limit,
// Offset and Reverse are ignored. Filled aggregation windows count even if all
// their values remain null. This is a live read, not a snapshot shared with Query.
// It does not evaluate aggregate values, previous filling or interpolation.
func (s *Database) Count(ctx context.Context, q *Query) (n int64, err error) {
	counters := s.operation(3)
	start := time.Now()
	for _, c := range counters {
		c.requests.Add(1)
		c.active.Add(1)
	}
	defer func() { finishRead(counters, start, err, 0) }()
	return s.count(ctx, q)
}
func (s *Database) count(ctx context.Context, q *Query) (int64, error) {
	s = s.queryView()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if q == nil {
		return 0, invalidArgumentf("query is required")
	}
	query := *q
	query.Fields, query.Tags = slices.Clone(q.Fields), maps.Clone(q.Tags)
	query.Since, query.Until = cloneTime(q.Since), cloneTime(q.Until)
	query.Limit, query.Offset, query.Reverse = 0, 0, false
	flat, err := s.queryFlatStream(ctx, &query)
	if err != nil {
		return 0, err
	}
	if flat.wholeRangeEmpty {
		return 0, nil
	}
	query.tableID = flat.tableID
	query.fillValue = flat.fillValue
	query.Since = cloneTime(flat.effectiveSince)
	if query.tableID == "" {
		query.tableID = "missing"
	}
	from, to, err := s.timeBounds(query.Since, query.Until)
	if err != nil {
		return 0, err
	}
	if from > to {
		return 0, nil
	}
	view := s
	series, err := view.selectSeries(ctx, &query)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, m := range series {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		var n int64
		hasTransform := false
		for _, field := range query.Fields {
			if field.Transform != nil {
				hasTransform = true
				break
			}
		}
		if hasTransform || (query.Interval == 0 && hasAggregateFields(query.Fields)) {
			per := query
			per.SeriesID = m.Key
			stream, streamErr := view.queryFlatStream(ctx, &per)
			if streamErr != nil {
				return 0, streamErr
			}
			for _, rowErr := range stream.Rows {
				if rowErr != nil {
					return 0, rowErr
				}
				if rowErr = addCount(&total, 1); rowErr != nil {
					return 0, rowErr
				}
			}
			continue
		} else if query.Interval == 0 {
			n, err = view.countSeries(ctx, m, from, to)
		} else if normalizedFill(query.Fill) != FillNone {
			// Ceiling without duration addition or multiplication overflow.
			n = int64((query.Until.Sub(*query.Since)-1)/query.Interval) + 1
		} else {
			per := query
			per.SeriesID = m.Key
			n, err = view.countSparseWindows(ctx, &per)
		}
		if err != nil {
			return 0, err
		}
		if err = addCount(&total, n); err != nil {
			return 0, err
		}
	}
	return total, nil
}

func addCount(total *int64, n int64) error {
	if n < 0 || n > math.MaxInt64-*total {
		return fmt.Errorf("count exceeds int64")
	}
	*total += n
	return nil
}

func (s *Database) countSeries(ctx context.Context, m seriesMeta, from, to int64) (int64, error) {
	var total int64
	after := ""
	for from <= to {
		if e := s.check(ctx); e != nil {
			return 0, e
		}
		if !s.state.tableVisible(m.Table, m.TableID) {
			break
		}
		key, e := s.nextWindow(ctx, m.Key, from, to, false, after)
		if e != nil {
			return 0, e
		}
		if key == "" {
			break
		}
		after = key
		for row, e := range s.readWindowMode(ctx, m, key, from, to, false, nil, false, &Query{countRows: true}) {
			if e != nil {
				return 0, e
			}
			n := int64(1)
			if row.summary != nil {
				n = int64(row.summary.Rows)
			}
			if e = addCount(&total, n); e != nil {
				return 0, e
			}
		}
	}
	return total, nil
}

func (s *Database) countSparseWindows(ctx context.Context, q *Query) (int64, error) {
	per := *q
	per.Fields = slices.Clone(q.Fields)
	// Presence, not sum/avg computation, determines whether a window is emitted.
	for i := range per.Fields {
		per.Fields[i].Aggregate = AggregateCount
	}
	var total int64
	last := int64(-1)
	for input, err := range s.downsampleInputs(ctx, &per) {
		if err != nil {
			return 0, err
		}
		present := false
		if input.summary != nil {
			for _, field := range input.fields {
				for j, id := range input.summary.Fields {
					if id == field.ID && input.summary.Stats[j].Count > 0 {
						present = true
						break
					}
				}
			}
		} else {
			for _, v := range input.row.Fields {
				if v.Kind != point.KindNull {
					present = true
					break
				}
			}
		}
		if !present {
			continue
		}
		index := int64(input.row.Timestamp.Sub(*q.Since) / q.Interval)
		if index == last {
			continue
		}
		last = index
		if err := addCount(&total, 1); err != nil {
			return 0, err
		}
	}
	return total, nil
}

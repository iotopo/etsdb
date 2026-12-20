package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"maps"
	"slices"

	"github.com/iotopo/etsdb/internal/jsonvalue"
	"github.com/iotopo/etsdb/point"
)

// CollectedSeries contains one series, with tags stored once rather than per row.
type CollectedSeries struct {
	Table    string            `json:"table"`
	SeriesID string            `json:"series_id"`
	Tags     map[string]string `json:"tags"`
	Columns  []string          `json:"columns"`
	Values   [][]point.Value   `json:"-"`
}

func (r CollectedSeries) MarshalJSON() ([]byte, error) {
	values := make([][]any, len(r.Values))
	for i, row := range r.Values {
		values[i] = make([]any, len(row))
		for j, v := range row {
			values[i][j] = jsonvalue.Value(v)
		}
	}
	return json.Marshal(struct {
		Table    string            `json:"table"`
		SeriesID string            `json:"series_id"`
		Tags     map[string]string `json:"tags"`
		Columns  []string          `json:"columns"`
		Values   [][]any           `json:"values"`
	}{r.Table, r.SeriesID, r.Tags, r.Columns, values})
}

type CollectedResult struct {
	Series []CollectedSeries `json:"series"`
}

// Series exposes rows for a single series. Consume Rows inside the
// enclosing Series iteration, before advancing to the next series. Both are
// single-pass iterators; break and context cancellation stop further reads.
type Series struct {
	Table    string
	SeriesID string
	Tags     map[string]string
	Columns  []string
	Rows     iter.Seq2[[]point.Value, error]
}

// Result groups results by SeriesID (ascending). Rows within a group
// follow the requested time order. Offset skips rows across series; Limit applies
// across all returned rows. With Interval, pagination counts aggregate rows.
type Result struct {
	Series iter.Seq2[*Series, error]
}

// Query is the public streaming query API. It snapshots query options and
// the table identity and expiration boundary. Series and records are read lazily
// with live traversal semantics rather than a database-wide transaction snapshot.
func (s *Database) query(ctx context.Context, q *Query, counters []*operationCounter) (*Result, error) {
	s = s.queryView()
	if e := s.check(ctx); e != nil {
		return nil, e
	}
	if q == nil {
		return nil, invalidArgumentf("query is required")
	}
	query := *q
	query.Fields = slices.Clone(q.Fields)
	query.Tags = maps.Clone(q.Tags)
	query.Since, query.Until = cloneTime(q.Since), cloneTime(q.Until)
	flat, err := s.queryFlatStream(ctx, &query)
	if err != nil {
		return nil, err
	}
	query.tableID = flat.tableID
	if query.tableID == "" {
		query.tableID = "missing"
	}
	query.fillValue = flat.fillValue
	query.Since = cloneTime(flat.effectiveSince)
	from, to, err := s.timeBounds(query.Since, query.Until)
	if err != nil {
		return nil, err
	}

	view := s
	columns := append([]string{flat.Columns[0]}, flat.Columns[2:]...)
	started := false
	groups := func(yield func(*Series, error) bool) {
		if started {
			yield(nil, fmt.Errorf("query stream is single-pass"))
			return
		}
		started = true
		obs := queryObservation{}
		obs.start(counters)
		defer obs.finish(ctx)
		if from > to {
			return
		}
		if flat.wholeRangeEmpty {
			return
		}
		if !view.state.tableVisible(query.Table, query.tableID) {
			return
		}
		all, err := view.selectSeries(ctx, &query)
		if err != nil {
			obs.failure = err
			yield(nil, err)
			return
		}
		var count int64
		remaining := query.Offset
		for _, m := range all {
			if err := ctx.Err(); err != nil {
				obs.failure = err
				yield(nil, err)
				return
			}
			if query.Limit > 0 && count >= query.Limit {
				return
			}
			per := query
			per.SeriesID = m.Key
			per.Limit = 0
			per.Offset = 0
			var rowStream iter.Seq2[[]point.Value, error]
			hasTransform := false
			for _, field := range per.Fields {
				if field.Transform != nil {
					hasTransform = true
					break
				}
			}
			if per.Interval == 0 && !hasTransform && !hasAggregateFields(per.Fields) {
				rowStream = view.projectedSeries(ctx, m, from, to, per.Reverse, flat.readFields, flat.projection)
			} else {
				rows, err := view.queryFlatStream(ctx, &per)
				if err != nil {
					obs.failure = err
					yield(nil, err)
					return
				}
				rowStream = func(emit func([]point.Value, error) bool) {
					for row, e := range rows.Rows {
						if e != nil {
							emit(nil, e)
							return
						}
						// The flat row is owned by this call. Drop its series_id cell
						// without allocating another output backing array.
						row[1] = row[0]
						if !emit(row[1:], nil) {
							return
						}
					}
				}
			}
			rowStream, stop, available, err := skipQueryRows(ctx, rowStream, &remaining)
			if err != nil {
				obs.failure = err
				yield(nil, err)
				return
			}
			if !available {
				continue
			}
			active, used, failed := true, false, false
			group := &Series{Table: m.Table, SeriesID: m.Key, Tags: maps.Clone(m.Tags), Columns: slices.Clone(columns)}
			group.Rows = func(emit func([]point.Value, error) bool) {
				if !active || used {
					obs.failure = fmt.Errorf("series rows must be consumed once before advancing")
					emit(nil, obs.failure)
					failed = true
					return
				}
				used = true
				for row, err := range rowStream {
					if err != nil {
						obs.failure = err
						emit(nil, err)
						failed = true
						return
					}
					if query.Limit > 0 && count >= query.Limit {
						return
					}
					if query.Limit > 0 {
						count++
					}
					obs.rows++
					view.localizeRow(row)
					more := emit(row, nil)
					if !more && (query.Limit == 0 || count < query.Limit) {
						obs.stopped = true
					}
					if !more || (query.Limit > 0 && count >= query.Limit) {
						return
					}
				}
			}
			obs.series++
			more := func() bool {
				defer stop()
				return yield(group, nil)
			}()
			active = false
			if !used || (!more && (query.Limit == 0 || count < query.Limit)) {
				obs.stopped = true
			}
			if !more || failed {
				return
			}
		}
	}
	return &Result{Series: groups}, nil
}

// Skip before exposing the group so a fully skipped series does not produce an
// empty result solely due to Offset. Pull retains at most one output row and is
// stopped as soon as the enclosing group is advanced or abandoned.
func skipQueryRows(ctx context.Context, rows iter.Seq2[[]point.Value, error], remaining *int64) (iter.Seq2[[]point.Value, error], func(), bool, error) {
	noop := func() {}
	if *remaining == 0 {
		return rows, noop, true, nil
	}
	next, stop := iter.Pull2(rows)
	for *remaining > 0 {
		if err := ctx.Err(); err != nil {
			stop()
			return nil, noop, false, err
		}
		_, err, ok := next()
		if err != nil || !ok {
			stop()
			return nil, noop, false, err
		}
		*remaining -= 1
	}
	first, err, ok := next()
	if err != nil || !ok {
		stop()
		return nil, noop, false, err
	}
	return func(yield func([]point.Value, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if !yield(first, nil) {
			return
		}
		for {
			row, err, ok := next()
			if !ok {
				return
			}
			if !yield(row, err) || err != nil {
				return
			}
		}
	}, stop, true, nil
}

// Collect consumes the stream into memory. Use nested Series/Rows iteration for
// large results. An error returns the groups and rows collected before it.
func (s *Result) Collect() (*CollectedResult, error) {
	result := &CollectedResult{Series: []CollectedSeries{}}
	for group, err := range s.Series {
		if err != nil {
			return result, err
		}
		item := CollectedSeries{Table: group.Table, SeriesID: group.SeriesID, Tags: maps.Clone(group.Tags), Columns: slices.Clone(group.Columns), Values: [][]point.Value{}}
		for row, err := range group.Rows {
			if err != nil {
				result.Series = append(result.Series, item)
				return result, err
			}
			item.Values = append(item.Values, row)
		}
		result.Series = append(result.Series, item)
	}
	return result, nil
}

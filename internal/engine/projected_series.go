package engine

import (
	"context"
	"iter"

	"github.com/iotopo/etsdb/point"
)

// projectedSeries builds each caller-owned row directly from selected columns.
// Projection IDs follow output order; ID zero represents an unknown field.
func (s *Database) projectedSeries(ctx context.Context, m seriesMeta, from, to int64, reverse bool, fields []FieldSchema, projection []uint32) iter.Seq2[[]point.Value, error] {
	return func(yield func([]point.Value, error) bool) {
		after := ""
		for from <= to {
			if e := s.check(ctx); e != nil {
				yield(nil, e)
				return
			}
			if !s.state.tableVisible(m.Table, m.TableID) {
				return
			}
			key, e := s.nextWindow(ctx, m.Key, from, to, reverse, after)
			if e != nil {
				yield(nil, e)
				return
			}
			if key == "" {
				return
			}
			after = key
			for row, e := range s.readWindowMode(ctx, m, key, from, to, reverse, fields, false) {
				if e == nil {
					e = s.check(ctx)
				}
				if e != nil {
					yield(nil, e)
					return
				}
				values, e := projectRow(s.clock, row, projection)
				if !yield(values, e) || e != nil {
					return
				}
			}
		}
	}
}

func projectRow(clock timestampCodec, row diskRow, projection []uint32) ([]point.Value, error) {
	if row.source != nil {
		if e := row.source.prepare(); e != nil {
			return nil, e
		}
	}
	values := make([]point.Value, 1+len(projection))
	values[0] = point.NewTime(clock.decode(row.ts))
	for i, id := range projection {
		value := point.NewNull()
		if row.source != nil {
			if column, ok := row.source.columns[id]; ok {
				if row.sourceIndex < 0 || row.sourceIndex >= len(column) {
					return nil, ErrInvalidDatabase
				}
				value = column[row.sourceIndex]
			}
		} else if v, ok := row.fields[id]; ok {
			value = v
		}
		values[i+1] = value
	}
	return values, nil
}

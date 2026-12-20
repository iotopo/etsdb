package engine

import (
	"context"
	"iter"

	"github.com/iotopo/etsdb/point"
)

type FillMode string

const (
	FillNone     FillMode = "none"
	FillNull     FillMode = "null"
	FillNumber   FillMode = "number"
	FillPrevious FillMode = "previous"
	FillLinear   FillMode = "linear"
)

func normalizedFill(mode FillMode) FillMode {
	if mode == "" {
		return FillNone
	}
	return mode
}

func validateFill(q *Query, schema []FieldSchema) error {
	mode := normalizedFill(q.Fill)
	switch mode {
	case FillNone, FillNull, FillNumber, FillPrevious, FillLinear:
	default:
		return invalidArgumentf("unsupported fill mode %q", q.Fill)
	}
	if q.Interval == 0 && !q.wholeRangeAggregate && (mode != FillNone || q.FillValue != nil) {
		return invalidArgumentf("fill requires Interval")
	}
	if mode == FillNumber {
		if q.FillValue == nil {
			return invalidArgumentf("number fill requires a numeric FillValue")
		}
		// Normalize once at entry. Internal query copies share only this private
		// scalar, never a caller-owned pointer or mutable container.
		if q.fillValue == nil {
			v, err := point.FromValue(q.FillValue)
			if err != nil {
				return invalidArgumentf("invalid FillValue: %w", err)
			}
			if v.Kind != point.KindInt && v.Kind != point.KindFloat {
				return invalidArgumentf("number fill requires a numeric FillValue")
			}
			q.fillValue = &v
		}
	} else if q.FillValue != nil {
		return invalidArgumentf("FillValue requires number fill")
	}
	if mode == FillNumber || mode == FillLinear {
		for _, spec := range q.Fields {
			if spec.Aggregate == AggregateCount {
				continue
			}
			for _, field := range schema {
				if field.Name == spec.Name && field.Kind != point.KindInt && field.Kind != point.KindFloat {
					return invalidArgumentf("%s fill requires numeric output %q", mode, spec.Name)
				}
			}
		}
	}
	return nil
}

// Filling happens before pagination, so skipped rows still provide previous
// anchors. No anchor is read from outside the query range or another series.
func (s *Database) downsampleIter(ctx context.Context, q *Query) iter.Seq2[*aggregateBucket, error] {
	return func(yield func(*aggregateBucket, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if q == nil {
			yield(nil, invalidArgumentf("query is required"))
			return
		}
		query := *q
		query.Fill = normalizedFill(query.Fill)
		manager := s.state

		id := query.tableID
		if id == "" {
			id = manager.resolveTable(query.Table)
		}
		schema, err := manager.schemaID(id)
		if err != nil {
			yield(nil, err)
			return
		}
		if err = validateFill(&query, schema); err != nil {
			yield(nil, err)
			return
		}
		if query.Limit < 0 || query.Offset < 0 {
			yield(nil, invalidArgumentf("negative pagination"))
			return
		}
		base := query
		base.Limit, base.Offset = 0, 0
		if query.Fill != FillNone {
			base.Fill = FillNull
		}
		rows := s.aggregateBuckets(ctx, &base)
		if query.Fill == FillLinear && query.Interval > 0 {
			rows = s.linearBuckets(ctx, &base)
		}
		previous := map[string]point.Value{}
		remaining, returned := query.Offset, int64(0)
		for bucket, err := range rows {
			if err != nil {
				yield(nil, err)
				return
			}
			if query.Fill == FillPrevious || query.Fill == FillNumber {
				for _, field := range query.Fields {
					name, _ := queryFieldOutput(field)
					if value, valid := bucket.Fields[name]; bucket.Counts[name] > 0 && valid {
						previous[name] = value
						continue
					}
					if query.Fill == FillNumber {
						bucket.Fields[name] = *query.fillValue
					} else if value, ok := previous[name]; ok {
						bucket.Fields[name] = value
					} else {
						delete(bucket.Fields, name)
					}
				}
			}
			if remaining > 0 {
				remaining--
				continue
			}
			if query.Limit > 0 {
				returned++
			}
			if !yield(bucket, nil) || (query.Limit > 0 && returned >= query.Limit) {
				return
			}
		}
	}
}

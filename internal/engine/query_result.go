package engine

import (
	"context"
	"encoding/json"
	"iter"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/iotopo/etsdb/internal/jsonvalue"
	"github.com/iotopo/etsdb/point"
)

// flatResult is a table without tags. Columns start with time, series_id;
// subsequent columns follow Query.Fields order. Cells use point.Value; missing
// values use KindNull and the leading time cell uses KindTime.
type flatResult struct {
	Table   string          `json:"table"`
	Columns []string        `json:"columns"`
	Values  [][]point.Value `json:"values"`
}

// flatResultStream shares one schema across lazily produced rows. Rows retains
// per-series merge state and one row/window, and may be stopped with break.
// Callers may retain yielded rows. Do not modify Columns during iteration.
// Without Interval or Fields, raw columns are time, series_id, fields; the last cell
// contains the complete field map, avoiding schema discovery or a second scan.
type flatResultStream struct {
	projection      []uint32
	readFields      []FieldSchema
	tableID         string
	fillValue       *point.Value
	wholeRangeEmpty bool
	effectiveSince  *time.Time
	Table           string
	Columns         []string
	Rows            iter.Seq2[[]point.Value, error]
}

// Query collects a Query into a table. Use Query for large results.
func (s *Database) queryFlat(q *Query) (*flatResult, error) {
	stream, err := s.queryFlatStream(context.Background(), q)
	if err != nil {
		return nil, err
	}
	result := &flatResult{Table: stream.Table, Columns: stream.Columns, Values: make([][]point.Value, 0)}
	for row, err := range stream.Rows {
		if err != nil {
			return nil, err
		}
		result.Values = append(result.Values, row)
	}
	return result, nil
}

// Query prepares an ordered schema. Unbounded whole-range aggregates read up to
// the first contributing point to preserve the result timestamp. Query options
// are copied and row traversal remains live.
func (s *Database) queryFlatStream(ctx context.Context, q *Query) (*flatResultStream, error) {
	s = s.queryView()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := s.check(ctx); err != nil {
		return nil, err
	}
	if q == nil || q.Table == "" || q.Limit < 0 || q.Offset < 0 {
		return nil, invalidArgumentf("query, table and nonnegative limit/offset are required")
	}
	query := *q
	query.Fields = slices.Clone(q.Fields)
	for i := range query.Fields {
		query.Fields[i].Aggregate = Aggregate(strings.ToLower(string(query.Fields[i].Aggregate)))
		if query.Fields[i].Transform != nil {
			option := *query.Fields[i].Transform
			option.Function = Transform(strings.ToLower(string(option.Function)))
			query.Fields[i].Transform = &option
		}
	}
	query.Tags = maps.Clone(q.Tags)
	query.Since = cloneTime(q.Since)
	query.Until = cloneTime(q.Until)
	if query.MaxMedianSamples < 0 {
		return nil, invalidArgumentf("MaxMedianSamples must not be negative")
	}
	if query.MaxMedianSamples == 0 {
		query.MaxMedianSamples = defaultMaxMedianSamples
	}
	query.medianBudget = &medianBudget{limit: query.MaxMedianSamples}
	limit, offset := query.Limit, query.Offset
	query.Limit, query.Offset = 0, 0
	columns := []string{"time", "series_id"}
	var names []string
	manager := s.state

	if query.tableID == "" {
		query.tableID = manager.resolveTable(query.Table)
	}
	schema, err := manager.schemaID(query.tableID)
	if err != nil {
		return nil, err
	}
	wholeRangeAggregate := query.Interval == 0 && hasAggregateFields(query.Fields)
	query.wholeRangeAggregate = wholeRangeAggregate
	if err := validateFill(&query, schema); err != nil {
		return nil, err
	}
	if query.Interval == 0 && len(query.Fields) == 0 {
		for _, f := range schema {
			query.Fields = append(query.Fields, QueryField{Name: f.Name})
		}
	}
	wanted := map[string]bool{}
	for _, f := range query.Fields {
		wanted[f.Name] = true
	}
	query.readFields = make([]FieldSchema, 0)
	for _, f := range schema {
		if wanted[f.Name] {
			query.readFields = append(query.readFields, f)
		}
	}
	if query.Interval != 0 || wholeRangeAggregate {
		if query.Interval < 0 {
			return nil, invalidArgumentf("interval must not be negative")
		}
		if wholeRangeAggregate && query.Reverse {
			return nil, invalidArgumentf("aggregate queries require ascending order")
		}
		since, until := query.Since, query.Until
		if query.Interval > 0 && (since == nil || until == nil || !since.Before(*until) || query.Reverse) {
			return nil, invalidArgumentf("interval queries require finite Since < Until and ascending order")
		}
		if query.Interval > 0 && !since.Add(until.Sub(*since)).Equal(*until) {
			return nil, invalidArgumentf("downsampling range exceeds time.Duration capacity")
		}
		specs, err := prepareAggregates(query.Fields)
		if err != nil {
			return nil, invalidArgument(err)
		}
		for _, spec := range specs {
			for _, f := range schema {
				if f.Name == spec.name && f.Kind != point.KindInt && f.Kind != point.KindFloat && spec.op != AggregateCount && spec.op != AggregateFirst && spec.op != AggregateLast {
					return nil, invalidArgumentf("aggregate %s requires numeric field %q", spec.op, spec.name)
				}
			}
		}
		for _, field := range query.Fields {
			if field.Transform == nil {
				continue
			}
			kind := point.KindInt
			for _, f := range schema {
				if f.Name == field.Name {
					kind = f.Kind
					break
				}
			}
			if field.Aggregate == AggregateCount {
				kind = point.KindInt
			}
			if field.Aggregate == AggregateAvg || field.Aggregate == aggregateMean || field.Aggregate == AggregateSum || field.Aggregate == AggregateStddev || field.Aggregate == AggregateMedian {
				kind = point.KindFloat
			}
			if field.Aggregate == AggregateFirst || field.Aggregate == AggregateLast || field.Aggregate == AggregateMin || field.Aggregate == AggregateMax || field.Aggregate == AggregateSpread {
				for _, f := range schema {
					if f.Name == field.Name {
						kind = f.Kind
						break
					}
				}
			}
			if _, err := validateTransform(field, query.Interval, kind); err != nil {
				return nil, err
			}
		}
		for _, spec := range specs {
			columns = append(columns, spec.output)
		}
	} else {
		if query.Reverse {
			for _, field := range query.Fields {
				if field.Transform != nil {
					return nil, invalidArgumentf("transform queries require ascending order")
				}
			}
		}
		for _, field := range query.Fields {
			if field.Aggregate != "" {
				return nil, invalidArgumentf("aggregate Fields require Interval")
			}
			if field.Name == "" {
				return nil, invalidArgumentf("field name is required")
			}
			name, err := queryFieldOutput(field)
			if err != nil {
				return nil, invalidArgument(err)
			}
			if field.Transform != nil {
				kind := point.KindNull
				for _, f := range schema {
					if f.Name == field.Name {
						kind = f.Kind
						break
					}
				}
				if _, err := validateTransform(field, 0, kind); err != nil {
					return nil, err
				}
			}
			columns = append(columns, name)
			names = append(names, field.Name)
		}
	}
	if wholeRangeAggregate && query.Since == nil {
		first, err := s.firstAggregateTimestamp(ctx, &query)
		if err != nil {
			return nil, err
		}
		query.Since = first
		query.wholeRangeEmpty = first == nil
	}
	seen := make(map[string]bool, len(columns))
	for i, column := range columns {
		// The internal series identifier is removed from public Series.Columns.
		// Only time and user output names share the public column namespace.
		if i == 1 {
			continue
		}
		if seen[column] {
			return nil, invalidArgumentf("duplicate output column %q: set distinct aliases", column)
		}
		seen[column] = true
	}
	from, to, boundsErr := s.timeBounds(query.Since, query.Until)
	if boundsErr != nil {
		return nil, boundsErr
	}
	if query.Interval > 0 && from <= to {
		effective := s.clock.decode(from)
		if query.Since != nil && effective.After(*query.Since) {
			query.Since = &effective
		}
	}
	if _, _, err := s.timeBounds(query.Since, query.Until); err != nil {
		return nil, err
	}

	// The projection schema stays private so modifying exported metadata cannot
	// change value lookup. Raw point scanning does not need the selected fields.
	outputColumns := slices.Clone(columns)
	outputFields := slices.Clone(query.Fields)
	if query.Interval == 0 && !wholeRangeAggregate {
		query.Fields = nil
	}
	baseRows := func(yield func([]point.Value, error) bool) {
		if from > to || query.wholeRangeEmpty {
			return
		}
		for record, err := range s.pointIter(ctx, &query) {
			if err != nil {
				yield(nil, err)
				return
			}
			row := make([]point.Value, len(outputColumns))
			for i := range row {
				row[i] = point.NewNull()
			}
			row[0] = point.NewTime(record.Timestamp)
			row[1] = point.NewString(record.SeriesID)
			switch {
			case query.Interval != 0 || wholeRangeAggregate:
				for i, name := range outputColumns[2:] {
					if value, ok := record.Fields[name]; ok {
						row[i+2] = value
					}
				}
			case len(names) > 0:
				for i, name := range names {
					if value, ok := record.Fields[name]; ok {
						row[i+2] = value
					}
				}
			}
			if !yield(row, nil) {
				return
			}
		}
	}
	transformedRows := transformRows(ctx, outputFields, columns, query.Interval, baseRows)
	rows := func(yield func([]point.Value, error) bool) {
		remaining, returned := offset, int64(0)
		for row, err := range transformedRows {
			if err != nil {
				yield(nil, err)
				return
			}
			if remaining > 0 {
				remaining--
				continue
			}
			returned++
			if !yield(row, nil) || (limit > 0 && returned >= limit) {
				return
			}
		}
	}
	projection := make([]uint32, len(names))
	for i, name := range names {
		for _, f := range query.readFields {
			if f.Name == name {
				projection[i] = f.ID
				break
			}
		}
	}
	return &flatResultStream{effectiveSince: query.Since, Table: query.Table, Columns: columns, Rows: rows, projection: projection, readFields: query.readFields, tableID: query.tableID, fillValue: query.fillValue, wholeRangeEmpty: query.wholeRangeEmpty}, nil
}

func (s *Database) firstAggregateTimestamp(ctx context.Context, query *Query) (*time.Time, error) {
	specs, err := prepareAggregates(query.Fields)
	if err != nil {
		return nil, invalidArgument(err)
	}
	probe := *query
	probe.Interval = 0
	probe.Fields = nil
	probe.wholeRangeAggregate = false
	probe.Limit, probe.Offset, probe.Reverse = 0, 0, false
	for row, err := range s.pointIter(ctx, &probe) {
		if err != nil {
			return nil, err
		}
		for _, spec := range specs {
			value, ok := spec.path.Extract(row.Fields)
			if ok && value.Kind != point.KindNull {
				at := row.Timestamp
				return &at, nil
			}
		}
	}
	return nil, nil
}

func hasAggregateFields(fields []QueryField) bool {
	for _, field := range fields {
		if field.Aggregate != "" {
			return true
		}
	}
	return false
}

// MarshalJSON preserves the native table wire format while Go callers retain
// typed cells. Value's persistence encoding is intentionally unchanged.
func (r flatResult) MarshalJSON() ([]byte, error) {
	values := make([][]json.RawMessage, len(r.Values))
	for i, row := range r.Values {
		values[i] = make([]json.RawMessage, len(row))
		for j, value := range row {
			encoded, err := json.Marshal(jsonvalue.Value(value))
			if err != nil {
				return nil, err
			}
			values[i][j] = encoded
		}
	}
	return json.Marshal(struct {
		Table   string              `json:"table"`
		Columns []string            `json:"columns"`
		Values  [][]json.RawMessage `json:"values"`
	}{r.Table, r.Columns, values})
}

package engine

import (
	"context"
	"iter"
	"math"

	"github.com/iotopo/etsdb/point"
)

type aggregateInput struct {
	row       *point.Point
	summary   *blockHeader
	firstLast map[uint32][2]point.Value
	fields    []FieldSchema
}

func (s *Database) downsampleInputs(ctx context.Context, q *Query) iter.Seq2[aggregateInput, error] {
	return func(yield func(aggregateInput, error) bool) {
		from, to, e := s.timeBounds(q.Since, q.Until)
		if e != nil {
			yield(aggregateInput{}, e)
			return
		}
		manager := s.state

		per := *q
		if per.tableID == "" {
			per.tableID = manager.resolveTable(per.Table)
		}
		series, e := s.selectSeries(ctx, &per)
		if e != nil {
			yield(aggregateInput{}, e)
			return
		}
		if len(series) == 0 {
			return
		}
		m := series[0]
		fields, e := manager.schemaID(m.TableID)
		if e != nil {
			yield(aggregateInput{}, e)
			return
		}
		wanted := map[string]bool{}
		for _, spec := range q.Fields {
			wanted[spec.Name] = true
		}
		selected := fields[:0]
		for _, f := range fields {
			if wanted[f.Name] {
				selected = append(selected, f)
			}
		}
		fields = selected
		// Aggregates that need every sample keep sample order and bypass summaries.
		fast := q.Interval > 0
		for _, spec := range q.Fields {
			for _, f := range fields {
				if spec.Name == f.Name && (spec.Aggregate == AggregateMin || spec.Aggregate == AggregateMax) && f.Kind != point.KindInt && f.Kind != point.KindFloat {
					fast = false
				}
			}
		}
		for _, spec := range q.Fields {
			if spec.Aggregate == AggregateSum || spec.Aggregate == AggregateAvg || spec.Aggregate == aggregateMean || spec.Aggregate == AggregateStddev || spec.Aggregate == AggregateMedian {
				fast = false
			}
		}
		after := ""
		for from <= to {
			if e := s.check(ctx); e != nil {
				yield(aggregateInput{}, e)
				return
			}
			if !manager.tableVisible(m.Table, m.TableID) {
				return
			}
			key, e := s.nextWindow(ctx, m.Key, from, to, false, after)
			if e != nil {
				yield(aggregateInput{}, e)
				return
			}
			if key == "" {
				return
			}
			after = key
			var ag []*Query
			if fast {
				ag = []*Query{q}
			}
			for row, e := range s.readWindow(ctx, m, key, from, to, false, fields, ag...) {
				if e == nil {
					e = s.check(ctx)
				}
				if e != nil {
					yield(aggregateInput{}, e)
					return
				}
				p := &point.Point{Timestamp: s.clock.decode(row.ts), Fields: map[string]point.Value{}}
				for _, f := range fields {
					if v, ok := row.fields[f.ID]; ok {
						p.Fields[f.Name] = v
					}
				}
				if !yield(aggregateInput{p, row.summary, row.summaryValues, fields}, nil) {
					return
				}
			}
		}
	}
}
func mergeSummary(states []aggregateState, specs []aggregateSpec, input aggregateInput) bool {
	hasSamples := false
	h := input.summary
	for i, spec := range specs {
		var fid uint32
		for _, f := range input.fields {
			if f.Name == spec.name {
				fid = f.ID
				break
			}
		}
		if fid == 0 {
			continue
		}
		for j, id := range h.Fields {
			if id != fid {
				continue
			}
			v := h.Stats[j]
			if v.Count == 0 {
				continue
			}
			hasSamples = true
			state := &states[i]
			old := state.count
			state.count += v.Count
			switch spec.op {
			case AggregateMin:
				if old == 0 || lessScalar(v.Min, state.min) {
					state.min = v.Min
				}
			case AggregateMax:
				if old == 0 || lessScalar(state.max, v.Max) {
					state.max = v.Max
				}
			case AggregateSpread:
				if old == 0 || lessScalar(v.Min, state.min) {
					state.min = v.Min
				}
				if old == 0 || lessScalar(state.max, v.Max) {
					state.max = v.Max
				}
			case AggregateFirst:
				if old == 0 {
					state.first = input.firstLast[id][0]
				}
			case AggregateLast:
				state.last = input.firstLast[id][1]
			}
		}
	}
	return hasSamples
}
func lessScalar(a, b point.Value) bool {
	if a.Kind == point.KindInt {
		return a.I < b.I
	}
	return !math.IsNaN(a.F) && a.F < b.F
}

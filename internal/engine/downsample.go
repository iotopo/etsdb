package engine

import (
	"context"
	"fmt"
	"iter"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/iotopo/etsdb/point"
)

// aggregateBucket is a half-open [From, To) window. Fields contains selected
// aggregates keyed by alias (or name_aggregate). Counts contains per-output valid
// sample counts; missing non-count results are omitted, never replaced with zero.
type aggregateBucket struct {
	From, To time.Time
	Fields   map[string]point.Value
	Counts   map[string]int64
}

type aggregateSpec struct {
	path   point.Path
	name   string
	output string
	op     Aggregate
}

type aggregateState struct {
	count                    int64
	avg, sum, m2, stddevMean float64
	intSum                   int64
	first, last, min, max    point.Value
}

type medianValues struct {
	kind   point.ValueKind
	ints   []int64
	floats []float64
}

func (v *medianValues) len() int {
	if v.kind == point.KindInt {
		return len(v.ints)
	}
	return len(v.floats)
}

const defaultMaxMedianSamples int64 = 1_000_000

type medianBudget struct {
	mu          sync.Mutex
	limit, used int64
}

func (b *medianBudget) reserve() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used >= b.limit {
		return false
	}
	b.used++
	return true
}

func (b *medianBudget) release(n int64) {
	if n == 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	b.mu.Unlock()
}

func prepareAggregates(fields []QueryField) ([]aggregateSpec, error) {
	if len(fields) == 0 {
		return nil, fmt.Errorf("downsampling requires at least one field with Aggregate")
	}
	specs := make([]aggregateSpec, 0, len(fields))
	outputs := make(map[string]bool, len(fields))
	for _, f := range fields {
		path, err := point.ParsePath(f.Name)
		if err != nil {
			return nil, err
		}
		op := Aggregate(strings.ToLower(string(f.Aggregate)))
		switch op {
		case AggregateAvg, aggregateMean, AggregateMin, AggregateMax, AggregateFirst, AggregateLast, AggregateSum, AggregateCount, AggregateSpread, AggregateStddev, AggregateMedian:
		default:
			return nil, fmt.Errorf("field %q: unsupported aggregate %q", f.Name, f.Aggregate)
		}
		output, err := queryFieldOutput(QueryField{Name: f.Name, Aggregate: op, Alias: f.Alias, Transform: f.Transform})
		if err != nil {
			return nil, err
		}
		if outputs[output] {
			return nil, fmt.Errorf("duplicate aggregate output %q: set distinct aliases", output)
		}
		outputs[output] = true
		specs = append(specs, aggregateSpec{path: path, name: f.Name, output: output, op: op})
	}
	return specs, nil
}

// downsampleIter aggregates all selected fields in one scan, retaining only the
// current aggregation window and bounded decoded column blocks.
// A single Table, finite [From, To) range, Interval and Fields are required.
// Limit counts output windows; Reverse is unsupported.
// Missing/nonnumeric values are skipped independently per field. Non-finite
// samples and overflowing sums return errors. Tags select series before aggregation.
// Avg is the arithmetic sample mean, not a time-weighted mean. Break and context
// cancellation stop work. Concurrent writes can affect this live traversal.
func (s *Database) aggregateBuckets(ctx context.Context, q *Query) iter.Seq2[*aggregateBucket, error] {
	return func(yield func(*aggregateBucket, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(nil, err)
			return
		}
		if q == nil || q.SeriesID == "" {
			yield(nil, fmt.Errorf("downsampling requires a series Table"))
			return
		}
		query := *q
		interval := query.Interval
		wholeRange := interval == 0 && query.wholeRangeAggregate
		if interval < 0 || (interval == 0 && !wholeRange) {
			yield(nil, fmt.Errorf("downsampling interval must be positive or use aggregate fields for a whole-range query"))
			return
		}
		if query.Limit < 0 || query.Offset < 0 || query.Reverse {
			yield(nil, fmt.Errorf("downsampling requires Since < Until, nonnegative Limit/Offset, and ascending order"))
			return
		}
		var since, until time.Time
		if query.Since != nil {
			since = *query.Since
		}
		if query.Until != nil {
			until = *query.Until
		}
		if !wholeRange && (query.Since == nil || query.Until == nil || !since.Before(until)) {
			yield(nil, fmt.Errorf("downsampling requires a finite time range"))
			return
		}
		if !wholeRange && !since.Add(until.Sub(since)).Equal(until) {
			yield(nil, fmt.Errorf("downsampling range exceeds time.Duration capacity"))
			return
		}
		specs, err := prepareAggregates(query.Fields)
		if err != nil {
			yield(nil, err)
			return
		}
		states := make([]aggregateState, len(specs))
		medianSamples := make(map[string]*medianValues)
		budget := query.medianBudget
		if budget == nil {
			limit := query.MaxMedianSamples
			if limit == 0 {
				limit = defaultMaxMedianSamples
			}
			if limit < 0 {
				yield(nil, invalidArgumentf("MaxMedianSamples must not be negative"))
				return
			}
			budget = &medianBudget{limit: limit}
		}
		defer func() {
			for _, values := range medianSamples {
				budget.release(int64(values.len()))
			}
		}()
		start := since
		startSet := query.Since != nil
		endAt := func(from time.Time) time.Time {
			if wholeRange {
				return from
			}
			end := from.Add(interval)
			if end.After(until) {
				end = until
			}
			return end
		}
		end := endAt(start)
		hasSamples := false
		emit := func() bool {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return false
			}
			if !hasSamples && query.Fill != FillNull {
				return true
			}
			bucket := &aggregateBucket{From: start, To: end, Fields: make(map[string]point.Value, len(specs)), Counts: make(map[string]int64, len(specs))}
			for i, spec := range specs {
				state := states[i]
				bucket.Counts[spec.output] = state.count
				if spec.op == AggregateCount {
					bucket.Fields[spec.output] = point.NewInt(state.count)
					continue
				}
				if state.count == 0 {
					continue
				}
				var result point.Value
				switch spec.op {
				case AggregateAvg, aggregateMean:
					result = point.NewFloat(state.avg)
				case AggregateMin:
					result = state.min
				case AggregateMax:
					result = state.max
				case AggregateFirst:
					result = state.first
				case AggregateLast:
					result = state.last
				case AggregateSum:
					if state.first.Kind == point.KindInt {
						result = point.NewInt(state.intSum)
					} else {
						result = point.NewFloat(state.sum)
					}
				case AggregateSpread:
					if state.min.Kind == point.KindInt {
						spread, overflow := subtractInt64(state.max.I, state.min.I)
						if overflow {
							yield(nil, fmt.Errorf("integer spread overflow for %q", spec.name))
							return false
						}
						result = point.NewInt(spread)
					} else {
						spread := state.max.F - state.min.F
						if math.IsNaN(spread) || math.IsInf(spread, 0) {
							yield(nil, fmt.Errorf("spread overflow for %q", spec.name))
							return false
						}
						result = point.NewFloat(spread)
					}
				case AggregateStddev:
					if state.count < 2 {
						continue
					}
					deviation := math.Sqrt(state.m2 / float64(state.count-1))
					if math.IsNaN(deviation) || math.IsInf(deviation, 0) {
						yield(nil, fmt.Errorf("stddev overflow for %q", spec.name))
						return false
					}
					result = point.NewFloat(deviation)
				case AggregateMedian:
					result = medianValue(medianSamples[spec.name])
				}
				bucket.Fields[spec.output] = result

			}
			return yield(bucket, nil)
		}
		reset := func(from time.Time) {
			start, end = from, endAt(from)
			for _, values := range medianSamples {
				budget.release(int64(values.len()))
			}
			clear(medianSamples)
			clear(states)
			hasSamples = false
		}
		query.Limit = 0
		query.Offset = 0
		inputQuery := query
		inputQuery.Fields = q.Fields
		inputQuery.Interval = interval
		if !wholeRange {
			inputQuery.Since, inputQuery.Until = new(since), new(until)
		}
		query.Interval = 0
		query.Fields = nil
		for input, err := range s.downsampleInputs(ctx, &inputQuery) {
			row := input.row
			if err != nil {
				yield(nil, err)
				return
			}
			if wholeRange {
				selected := false
				for _, spec := range specs {
					value, ok := spec.path.Extract(row.Fields)
					if ok && value.Kind != point.KindNull {
						selected = true
						break
					}
				}
				if selected {
					if !startSet {
						start = row.Timestamp
						startSet = true
					}
					end = row.Timestamp.Add(time.Nanosecond)
				}
			} else if !row.Timestamp.Before(end) && query.Fill != FillNull {
				if !emit() {
					return
				}
				offset := row.Timestamp.Sub(since) / interval * interval
				reset(since.Add(offset))
			}
			for !wholeRange && !row.Timestamp.Before(end) {
				if !emit() {
					return
				}
				reset(end)
			}
			if input.summary != nil {
				hasSamples = mergeSummary(states, specs, input) || hasSamples
				continue
			}
			medianSeen := map[string]bool{}
			for i, spec := range specs {
				value, ok := spec.path.Extract(row.Fields)
				if !ok || value.Kind == point.KindNull {
					continue
				}
				numeric := value.Kind == point.KindInt || value.Kind == point.KindFloat
				if !numeric && spec.op != AggregateCount && spec.op != AggregateFirst && spec.op != AggregateLast {
					yield(nil, fmt.Errorf("aggregate %s requires numeric field %q", spec.op, spec.name))
					return
				}
				state := &states[i]
				state.count++
				if state.count == 1 {
					state.first, state.min, state.max = value, value, value
				}
				state.last = value
				if numeric {
					x := value.F
					if value.Kind == point.KindInt {
						x = float64(value.I)
					}
					if math.IsNaN(x) || math.IsInf(x, 0) {
						yield(nil, fmt.Errorf("non-finite field %q", spec.name))
						return
					}
					if state.count == 1 {
						state.avg = x
					} else {
						n := float64(state.count)
						state.avg = state.avg*((n-1)/n) + x/n
					}
					if spec.op == AggregateStddev {
						delta := x - state.stddevMean
						state.stddevMean += delta / float64(state.count)
						if state.count > 1 {
							state.m2 += delta * (x - state.stddevMean)
						}
						if math.IsNaN(state.m2) || math.IsInf(state.m2, 0) {
							yield(nil, fmt.Errorf("stddev overflow for %q", spec.name))
							return
						}
					}
					if value.Kind == point.KindInt {
						if value.I < state.min.I {
							state.min = value
						}
						if value.I > state.max.I {
							state.max = value
						}
					} else {
						if value.F < state.min.F {
							state.min = value
						}
						if value.F > state.max.F {
							state.max = value
						}
					}
					if spec.op == AggregateSum {
						if value.Kind == point.KindInt {
							if (value.I > 0 && state.intSum > math.MaxInt64-value.I) || (value.I < 0 && state.intSum < math.MinInt64-value.I) {
								yield(nil, fmt.Errorf("integer sum overflow for %q", spec.name))
								return
							}
							state.intSum += value.I
						} else {
							state.sum += x
							if math.IsInf(state.sum, 0) {
								yield(nil, fmt.Errorf("sum overflow for %q", spec.name))
								return
							}
						}
					}
					if spec.op == AggregateMedian {
						if !medianSeen[spec.name] {
							if !budget.reserve() {
								yield(nil, queryLimitExceededf("median sample limit %d exceeded", budget.limit))
								return
							}
							values := medianSamples[spec.name]
							if values == nil {
								values = &medianValues{kind: value.Kind}
								medianSamples[spec.name] = values
							}
							if value.Kind == point.KindInt {
								values.ints = append(values.ints, value.I)
							} else {
								values.floats = append(values.floats, value.F)
							}
							medianSeen[spec.name] = true
						}
					}
				}

				hasSamples = true
			}
		}
		if wholeRange && !hasSamples && !(q.Since != nil && q.Until != nil && normalizedFill(q.Fill) != FillNone) {
			return
		}
		if !emit() {
			return
		}
		if !wholeRange && query.Fill == FillNull {
			for end.Before(until) {
				reset(end)
				if !emit() {
					return
				}
			}
		}
	}
}

func subtractInt64(a, b int64) (int64, bool) {
	if b < 0 && a > math.MaxInt64+b || b > 0 && a < math.MinInt64+b {
		return 0, true
	}
	return a - b, false
}

func medianValue(values *medianValues) point.Value {
	if values == nil || values.len() == 0 {
		return point.NewNull()
	}
	if values.kind == point.KindInt {
		sort.Slice(values.ints, func(i, j int) bool { return values.ints[i] < values.ints[j] })
		middle := len(values.ints) / 2
		if len(values.ints)%2 == 1 {
			return point.NewFloat(float64(values.ints[middle]))
		}
		lo, hi := float64(values.ints[middle-1]), float64(values.ints[middle])
		return point.NewFloat(lo/2 + hi/2)
	}
	sort.Float64s(values.floats)
	middle := len(values.floats) / 2
	if len(values.floats)%2 == 1 {
		return point.NewFloat(values.floats[middle])
	}
	lo, hi := values.floats[middle-1], values.floats[middle]
	return point.NewFloat(lo/2 + hi/2)
}

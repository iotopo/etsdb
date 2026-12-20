package engine

import (
	"context"
	"fmt"
	"iter"
	"math"
	"strings"
	"time"

	"github.com/iotopo/etsdb/point"
)

type transformSpec struct {
	function Transform
	unit     time.Duration
	name     string
}

func normalizeTransform(value Transform) (Transform, bool, bool) {
	name := Transform(strings.ToLower(string(value)))
	switch name {
	case TransformDiff, transformDifference, TransformNonNegativeDiff, transformNonNegativeDifference:
		return name, true, false
	case TransformDerivative, TransformNonNegativeDerivative:
		return name, true, true
	default:
		return "", false, false
	}
}

func queryFieldOutput(f QueryField) (string, error) {
	name := f.Alias
	if name != "" {
		return name, nil
	}
	base := f.Name
	if f.Aggregate != "" {
		op := strings.ToLower(string(f.Aggregate))
		base += "_" + op
	}
	if f.Transform != nil {
		fn, ok, _ := normalizeTransform(f.Transform.Function)
		if !ok {
			return "", fmt.Errorf("field %q: unsupported transform %q", f.Name, f.Transform.Function)
		}
		base += "_" + string(fn)
	}
	return base, nil
}

func validateTransform(f QueryField, interval time.Duration, inputKind point.ValueKind) (transformSpec, error) {
	if f.Transform == nil {
		return transformSpec{}, nil
	}
	fn, ok, derivative := normalizeTransform(f.Transform.Function)
	if !ok {
		return transformSpec{}, invalidArgumentf("field %q: unsupported transform %q", f.Name, f.Transform.Function)
	}
	if f.Transform.Unit < 0 || (!derivative && f.Transform.Unit != 0) {
		return transformSpec{}, invalidArgumentf("field %q: unit is only valid for derivative and must be positive", f.Name)
	}
	if derivative && f.Transform.Unit == 0 {
		if interval > 0 {
			f.Transform.Unit = interval
		} else {
			f.Transform.Unit = time.Second
		}
	}
	if inputKind != point.KindInt && inputKind != point.KindFloat {
		return transformSpec{}, invalidArgumentf("transform %s requires numeric field %q", fn, f.Name)
	}
	name, err := queryFieldOutput(f)
	if err != nil {
		return transformSpec{}, invalidArgument(err)
	}
	return transformSpec{function: fn, unit: f.Transform.Unit, name: name}, nil
}

type transformPrevious struct {
	value point.Value
	at    time.Time
}

func transformRows(ctx context.Context, fields []QueryField, columns []string, interval time.Duration, source iter.Seq2[[]point.Value, error]) iter.Seq2[[]point.Value, error] {
	return func(yield func([]point.Value, error) bool) {
		indices := make([]int, len(fields))
		specs := make([]transformSpec, len(fields))
		active := make([]bool, len(fields))
		hasTransform := false
		for i, field := range fields {
			if field.Transform == nil {
				continue
			}
			name, _ := queryFieldOutput(field)
			for j, column := range columns {
				if column == name {
					indices[i] = j
					break
				}
			}
			fn, _, derivative := normalizeTransform(field.Transform.Function)
			unit := field.Transform.Unit
			if derivative && unit == 0 {
				unit = interval
				if unit == 0 {
					unit = time.Second
				}
			}
			specs[i] = transformSpec{function: fn, unit: unit, name: name}
			active[i] = true
			hasTransform = true
		}
		previous := make(map[string][]transformPrevious)
		for row, err := range source {
			if err != nil {
				yield(nil, err)
				return
			}
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			if len(row) < 2 {
				yield(nil, fmt.Errorf("invalid query row"))
				return
			}
			if row[1].Kind != point.KindString {
				yield(nil, fmt.Errorf("invalid query series identifier"))
				return
			}
			series := row[1].S
			previousForSeries, exists := previous[series]
			if !exists {
				previousForSeries = make([]transformPrevious, len(fields))
				for i := range previousForSeries {
					previousForSeries[i].value = point.NewNull()
				}
				previous[series] = previousForSeries
			}
			for i := range fields {
				if !active[i] {
					continue
				}
				index := indices[i]
				if index < 2 || index >= len(row) {
					yield(nil, invalidArgumentf("transform output %q is not present", specs[i].name))
					return
				}
				current := row[index]
				if current.Kind == point.KindNull {
					continue
				}
				if current.Kind != point.KindInt && current.Kind != point.KindFloat {
					yield(nil, invalidArgumentf("transform %s requires numeric value", specs[i].function))
					return
				}
				at := row[0].T
				if previousForSeries[i].value.Kind != point.KindNull {
					value, keep, err := applyTransform(specs[i], previousForSeries[i], current, at)
					if err != nil {
						yield(nil, err)
						return
					}
					if keep {
						row[index] = value
					} else {
						row[index] = point.NewNull()
					}
				} else {
					row[index] = point.NewNull()
				}
				// Negative values are filtered from output, but still become the next baseline.
				previousForSeries[i] = transformPrevious{value: current, at: at}
			}
			allNull := true
			for _, value := range row[2:] {
				if value.Kind != point.KindNull {
					allNull = false
					break
				}
			}
			if hasTransform && allNull {
				continue
			}
			if !yield(row, nil) {
				return
			}
		}
	}
}

func applyTransform(spec transformSpec, previous transformPrevious, current point.Value, at time.Time) (point.Value, bool, error) {
	negative := spec.function == TransformNonNegativeDiff || spec.function == transformNonNegativeDifference || spec.function == TransformNonNegativeDerivative
	diff, intDiff := 0.0, int64(0)
	isInt := current.Kind == point.KindInt && previous.value.Kind == point.KindInt
	if isInt {
		var overflow bool
		intDiff, overflow = subtractInt64(current.I, previous.value.I)
		if overflow {
			return point.Value{}, false, fmt.Errorf("integer difference overflow for %q", spec.name)
		}
		diff = float64(intDiff)
	} else {
		diff = scalarFloat(current) - scalarFloat(previous.value)
	}
	if math.IsNaN(diff) || math.IsInf(diff, 0) {
		return point.Value{}, false, fmt.Errorf("difference overflow for %q", spec.name)
	}
	if negative && diff < 0 {
		return point.NewNull(), false, nil
	}
	if spec.function == TransformDiff || spec.function == transformDifference || spec.function == TransformNonNegativeDiff || spec.function == transformNonNegativeDifference {
		if isInt {
			return point.NewInt(intDiff), true, nil
		}
		return point.NewFloat(diff), true, nil
	}
	elapsed := at.Sub(previous.at)
	if elapsed <= 0 {
		return point.Value{}, false, invalidArgumentf("derivative requires strictly increasing timestamps")
	}
	value := diff / (float64(elapsed) / float64(spec.unit))
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return point.Value{}, false, fmt.Errorf("derivative overflow for %q", spec.name)
	}
	return point.NewFloat(value), true, nil
}

func scalarFloat(value point.Value) float64 {
	if value.Kind == point.KindInt {
		return float64(value.I)
	}
	return value.F
}

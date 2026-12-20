package engine

import (
	"context"
	"fmt"
	"iter"
	"math"
	"time"

	"github.com/iotopo/etsdb/point"
)

type fillAnchor struct {
	at    time.Time
	value point.Value
	count int64
}

type linearColumn struct {
	name        string
	next        func() (*aggregateBucket, error, bool)
	stop        func()
	left, right *fillAnchor
}

// Each output column uses an independent sparse aggregation cursor. A shared
// lookahead would buffer arbitrarily many other-field rows across a long gap.
// This trades scans for O(selected columns * decoded block size) memory, keeping
// only two anchors per column, regardless of gap length or output window count.
func (s *Database) linearBuckets(ctx context.Context, q *Query) iter.Seq2[*aggregateBucket, error] {
	return func(yield func(*aggregateBucket, error) bool) {
		if q.Since == nil || q.Until == nil || q.Interval <= 0 || !q.Since.Before(*q.Until) || !q.Since.Add(q.Until.Sub(*q.Since)).Equal(*q.Until) {
			yield(nil, fmt.Errorf("linear fill requires a finite aggregation range"))
			return
		}
		specs, err := prepareAggregates(q.Fields)
		if err != nil {
			yield(nil, err)
			return
		}
		columns := make([]linearColumn, len(specs))
		defer func() {
			for i := range columns {
				if columns[i].stop != nil {
					columns[i].stop()
				}
			}
		}()
		for i, spec := range specs {
			per := *q
			per.Fields = []QueryField{q.Fields[i]}
			per.Fill, per.FillValue, per.Limit, per.Offset = FillNone, nil, 0, 0
			next, stop := iter.Pull2(s.aggregateBuckets(ctx, &per))
			columns[i] = linearColumn{name: spec.output, next: next, stop: stop}
		}
		for at := *q.Since; at.Before(*q.Until); {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}
			end := at.Add(q.Interval)
			if end.After(*q.Until) {
				end = *q.Until
			}
			bucket := &aggregateBucket{From: at, To: end, Fields: map[string]point.Value{}, Counts: map[string]int64{}}
			for i := range columns {
				c := &columns[i]
				for c.right == nil || c.right.at.Before(at) {
					if c.right != nil {
						c.left = c.right
					}
					row, err, ok := c.next()
					if err != nil {
						yield(nil, err)
						return
					}
					if !ok {
						c.right = nil
						break
					}
					value, valid := row.Fields[c.name]
					if !valid {
						continue
					}
					c.right = &fillAnchor{at: row.From, value: value, count: row.Counts[c.name]}
				}
				if c.right != nil && c.right.at.Equal(at) {
					bucket.Fields[c.name] = c.right.value
					bucket.Counts[c.name] = c.right.count
				} else if c.left != nil && c.right != nil {
					a, b := numericFillValue(c.left.value), numericFillValue(c.right.value)
					fraction := float64(at.Sub(c.left.at)) / float64(c.right.at.Sub(c.left.at))
					value := a*(1-fraction) + b*fraction
					if math.IsNaN(value) || math.IsInf(value, 0) {
						yield(nil, fmt.Errorf("linear fill overflow for %q", c.name))
						return
					}
					bucket.Fields[c.name] = point.NewFloat(value)
				}
			}
			if !yield(bucket, nil) {
				return
			}
			at = end
		}
	}
}

func numericFillValue(v point.Value) float64 {
	if v.Kind == point.KindInt {
		return float64(v.I)
	}
	return v.F
}

package engine

import (
	"context"
	"iter"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/iotopo/etsdb/point"
)

// ParseInterval parses a positive fixed duration composed of integer components.
// Units: ns, us (also u, µs), ms, s, m, h, d (24h), w (7d).
// Examples: "1s", "2h", "1w", "1h30m". Calendar months/years are unsupported.
func ParseInterval(value string) (time.Duration, error) {
	original := value
	var total int64
	for value != "" {
		i := 0
		for i < len(value) && value[i] >= '0' && value[i] <= '9' {
			i++
		}
		if i == 0 {
			return 0, invalidArgumentf("invalid interval %q: expected an integer and unit", original)
		}
		n, err := strconv.ParseUint(value[:i], 10, 64)
		if err != nil {
			return 0, invalidArgumentf("invalid interval %q: %w", original, err)
		}
		value = value[i:]
		var unit time.Duration
		for _, candidate := range []struct {
			name string
			unit time.Duration
		}{
			{"ns", time.Nanosecond}, {"us", time.Microsecond}, {"µs", time.Microsecond},
			{"ms", time.Millisecond}, {"u", time.Microsecond}, {"s", time.Second},
			{"m", time.Minute}, {"h", time.Hour}, {"d", 24 * time.Hour}, {"w", 7 * 24 * time.Hour},
		} {
			if strings.HasPrefix(value, candidate.name) {
				unit = candidate.unit
				value = value[len(candidate.name):]
				break
			}
		}
		if unit == 0 {
			return 0, invalidArgumentf("invalid interval %q: supported units are ns/us/ms/s/m/h/d/w", original)
		}
		if n > uint64((math.MaxInt64-total)/int64(unit)) {
			return 0, invalidArgumentf("interval %q overflows time.Duration", original)
		}
		total += int64(n) * int64(unit)
	}
	if total == 0 {
		return 0, invalidArgumentf("interval %q must be positive", original)
	}
	return time.Duration(total), nil
}

// queryIntervalIter computes windows independently per selected series. Output
// is ordered by series ID, then time; it never combines unrelated series.
func (s *Database) queryIntervalIter(ctx context.Context, q Query) iter.Seq2[*point.Point, error] {
	return func(yield func(*point.Point, error) bool) {
		if q.wholeRangeEmpty {
			return
		}
		wholeRange := q.Interval == 0 && hasAggregateFields(q.Fields)
		if q.Interval < 0 || (!wholeRange && q.Interval == 0) || q.Reverse || q.Limit < 0 || q.Offset < 0 || (!wholeRange && (q.Since == nil || q.Until == nil || !q.Since.Before(*q.Until))) {
			yield(nil, invalidArgumentf("invalid downsampling query"))
			return
		}
		if _, err := prepareAggregates(q.Fields); err != nil {
			yield(nil, err)
			return
		}
		if wholeRange {
			q.wholeRangeAggregate = true
			if q.Since == nil {
				first, err := s.firstAggregateTimestamp(ctx, &q)
				if err != nil {
					yield(nil, err)
					return
				}
				q.Since = first
				q.wholeRangeEmpty = first == nil
				if q.wholeRangeEmpty {
					return
				}
			}
		}
		all, err := s.selectSeries(ctx, &q)
		if err != nil {
			yield(nil, err)
			return
		}
		var count int64
		remaining := q.Offset
		for _, m := range all {
			per := q
			per.wholeRangeAggregate = wholeRange
			per.SeriesID = m.Key
			per.Limit = 0
			per.Offset = 0
			for bucket, err := range s.downsampleIter(ctx, &per) {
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
				if !yield(&point.Point{Table: m.Table, SeriesID: m.Key, Tags: maps.Clone(m.Tags), Timestamp: bucket.From.UTC(), Fields: bucket.Fields}, nil) || (q.Limit > 0 && count >= q.Limit) {
					return
				}
			}
		}
	}
}

package engine

import (
	"math"
	"time"
)

type timestampCodec struct {
	precision TimestampPrecision
	unit      time.Duration
}

func newTimestampCodec(p TimestampPrecision) (timestampCodec, error) {
	unit, err := p.Duration()
	if p == "" {
		p = PrecisionMillisecond
	}
	return timestampCodec{precision: p, unit: unit}, err
}

func (c timestampCodec) encode(t time.Time) int64 {
	switch c.precision {
	case PrecisionSecond:
		return t.Unix()
	case PrecisionMillisecond:
		return t.UnixMilli()
	case PrecisionMicrosecond:
		return t.UnixMicro()
	default:
		return t.UnixNano()
	}
}

func (c timestampCodec) decode(ts int64) time.Time {
	switch c.precision {
	case PrecisionSecond:
		return time.Unix(ts, 0).UTC()
	case PrecisionMillisecond:
		return time.UnixMilli(ts).UTC()
	case PrecisionMicrosecond:
		return time.UnixMicro(ts).UTC()
	default:
		return time.Unix(0, ts).UTC()
	}
}

func (c timestampCodec) checked(t time.Time) (int64, error) {
	ts := c.encode(t)
	if !c.decode(ts).Equal(t.UTC().Truncate(c.unit)) {
		return 0, invalidArgumentf("time %s is outside the %s timestamp range", t.Format(time.RFC3339Nano), c.precision)
	}
	return ts, nil
}

// timeBounds converts [since, until) to inclusive storage tick bounds.
func (s *Database) rawTimeBounds(since, until *time.Time) (from, to int64, err error) {
	from, to = math.MinInt64, math.MaxInt64
	if since != nil && until != nil && !since.Before(*until) {
		return 0, 0, invalidArgumentf("Since must be before Until")
	}
	if since != nil {
		from, err = s.clock.checked(*since)
		if err != nil {
			return
		}
		if s.clock.decode(from).Before(*since) {
			if from == math.MaxInt64 {
				return 1, 0, nil
			}
			from++
		}
	}
	if until != nil {
		to, err = s.clock.checked(*until)
		if err != nil {
			return
		}
		if s.clock.decode(to).Equal(*until) {
			if to == math.MinInt64 {
				return 1, 0, nil
			}
			to--
		}
	}
	return
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return new(*t)
}

// TimestampPrecision returns this database's immutable storage precision.
func (s *Database) TimestampPrecision() TimestampPrecision { return s.clock.precision }
func (s *Database) TimestampResolution() time.Duration     { return s.clock.unit }

// ValidateTime checks whether t is representable at this database's precision.
// Sub-resolution fractions are accepted and will be truncated by storage operations.
func ValidateTime(db *Database, t time.Time) error {
	_, err := db.clock.checked(t)
	return err
}

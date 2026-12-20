package engine

import (
	"fmt"
	"time"
)

// TimestampPrecision selects the integer timestamp unit used on disk.
type TimestampPrecision string

const (
	PrecisionNanosecond  TimestampPrecision = "ns"
	PrecisionMicrosecond TimestampPrecision = "us"
	PrecisionMillisecond TimestampPrecision = "ms"
	PrecisionSecond      TimestampPrecision = "s"
)

// Duration returns the resolution. The zero value defaults to milliseconds.
func (p TimestampPrecision) Duration() (time.Duration, error) {
	switch p {
	case PrecisionNanosecond:
		return time.Nanosecond, nil
	case PrecisionMicrosecond:
		return time.Microsecond, nil
	case "", PrecisionMillisecond:
		return time.Millisecond, nil
	case PrecisionSecond:
		return time.Second, nil
	default:
		return 0, fmt.Errorf("invalid timestamp precision %q: use ns, us, ms, or s", p)
	}
}

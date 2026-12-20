// Package jsonvalue preserves scalar values at JSON boundaries.
package jsonvalue

import (
	"time"

	"github.com/iotopo/etsdb/point"
)

// RFC3339 only represents whole-minute zone offsets. Historical IANA offsets
// can include seconds, which time.Time.MarshalJSON silently discards. Fall
// back to UTC only at the JSON boundary so the instant survives a round trip
// while native Go query values keep the database location.
func Time(t time.Time) time.Time {
	if _, offset := t.Zone(); offset%60 != 0 {
		return t.UTC()
	}
	return t
}

func Value(value point.Value) any {
	if value.Kind == point.KindTime {
		return Time(value.T)
	}
	return value.ToValue()
}

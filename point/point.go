package point

import "time"

// Point is a timestamped sample in a database, table and tag-defined series.
type Point struct {
	Tags      map[string]string `msgpack:"tags,omitempty"`
	SeriesID  string            `msgpack:"series_id"` // Derived from Table and canonical Tags.
	Table     string            `msgpack:"table"`
	Timestamp time.Time         `msgpack:"ts"` // Sampling time, normalized to database precision.
	Fields    map[string]Value  `msgpack:"f"`
}

// ValueKind discriminates the type of a Value.
type ValueKind uint8

const (
	KindInt ValueKind = iota
	KindFloat
	KindBool
	KindString
	KindNull
	KindTime
)

// Value is a discriminated union covering supported scalar types.
type Value struct {
	Kind ValueKind `msgpack:"k"`
	I    int64     `msgpack:"i,omitempty"`
	F    float64   `msgpack:"f,omitempty"`
	B    bool      `msgpack:"b,omitempty"`
	S    string    `msgpack:"s,omitempty"`
	T    time.Time `msgpack:"t,omitempty" json:",omitzero"`
}

// NewNull represents a missing query cell, distinct from zero, false and "".
func NewNull() Value { return Value{Kind: KindNull} }

// NewTime creates a time value normalized to UTC.
func NewTime(t time.Time) Value { return Value{Kind: KindTime, T: t.UTC()} }

// ToValue converts to a native Go value. Arrays and objects are recursively
// copied; integers retain int64 precision and time values remain time.Time.
func (v Value) ToValue() any {
	switch v.Kind {
	case KindInt:
		return v.I
	case KindFloat:
		return v.F
	case KindBool:
		return v.B
	case KindString:
		return v.S
	case KindTime:
		return v.T
	default:
		return nil
	}
}

// NewInt creates an int64 Value.
func NewInt(i int64) Value {
	return Value{Kind: KindInt, I: i}
}

// NewFloat creates a float64 Value.
func NewFloat(f float64) Value {
	return Value{Kind: KindFloat, F: f}
}

// NewBool creates a bool Value.
func NewBool(b bool) Value {
	return Value{Kind: KindBool, B: b}
}

// NewString creates a string Value.
func NewString(s string) Value {
	return Value{Kind: KindString, S: s}
}

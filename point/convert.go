package point

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// FromValue copies a native Go value into Value. Supported values are booleans,
// strings, integer and floating-point types, time.Time, json.Number and nil.
// Containers, pointers and other structs are rejected.
func FromValue(input any) (Value, error) { return convertValue(reflect.ValueOf(input), "$", 0) }
func convertValue(v reflect.Value, path string, depth int) (Value, error) {
	fail := func(reason string) (Value, error) { return Value{}, fmt.Errorf("%s: %s", path, reason) }
	if depth > 64 {
		return fail("container nesting exceeds 64 levels (possible cycle)")
	}
	if !v.IsValid() {
		return NewNull(), nil
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return NewNull(), nil
		}
		return convertValue(v.Elem(), path, depth)
	}
	if v.CanInterface() {
		switch x := v.Interface().(type) {
		case time.Time:
			return NewTime(x), nil
		case json.Number:
			if !strings.ContainsAny(string(x), ".eE") {
				n, err := strconv.ParseInt(string(x), 10, 64)
				if err != nil {
					return fail("integer exceeds int64 or is invalid")
				}
				return NewInt(n), nil
			}
			n, err := strconv.ParseFloat(string(x), 64)
			if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
				return fail("invalid floating-point number")
			}
			return NewFloat(n), nil
		}
	}
	switch v.Kind() {
	case reflect.Bool:
		return NewBool(v.Bool()), nil
	case reflect.String:
		return NewString(v.String()), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return NewInt(v.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		n := v.Uint()
		if n > math.MaxInt64 {
			return fail("unsigned integer exceeds int64")
		}
		return NewInt(int64(n)), nil
	case reflect.Float32, reflect.Float64:
		n := v.Float()
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return fail("non-finite floating-point number")
		}
		return NewFloat(n), nil
	default:
		return fail(fmt.Sprintf("unsupported type %s", v.Type()))
	}
}

// FieldsFromValues validates and copies native record fields. A nil top-level
// map represents an empty field set; nil field values represent Null.
func FieldsFromValues(fields map[string]any) (map[string]Value, error) {
	out := make(map[string]Value, len(fields))
	for name, input := range fields {
		v, err := convertValue(reflect.ValueOf(input), "fields["+strconv.Quote(name)+"]", 0)
		if err != nil {
			return nil, err
		}
		out[name] = v
	}
	return out, nil
}

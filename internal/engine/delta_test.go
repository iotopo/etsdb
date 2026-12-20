package engine

import (
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestDeltaProjectionAndCorruption(t *testing.T) {
	fields := map[uint32]point.Value{1: point.NewInt(-99), 2: point.NewFloat(2.5), 3: point.NewBool(true), 4: point.NewString(""), 5: point.NewTime(time.Now())}
	var schema []FieldSchema
	for id := range fields {
		schema = append(schema, FieldSchema{ID: id})
	}
	b, e := encodeDelta(fields)
	if e != nil {
		t.Fatal(e)
	}
	got, e := decodeDelta(b, schema)
	if e != nil || !reflect.DeepEqual(got, fields) {
		t.Fatal(got, e)
	}
	got, e = decodeDelta(b, []FieldSchema{{ID: 4}})
	if e != nil || len(got) != 1 || got[4].Kind != point.KindString {
		t.Fatal(got, e)
	}
	for i := 0; i < len(b); i++ {
		if _, e = decodeDelta(b[:i], schema); e == nil {
			t.Fatalf("accepted truncated payload at %d", i)
		}
	}
	if _, e = decodeDelta(append(b, 0), schema); e == nil {
		t.Fatal("accepted trailing byte")
	}
}
func FuzzDecodeDelta(f *testing.F) {
	b, _ := encodeDelta(map[uint32]point.Value{1: point.NewInt(1), 2: point.NewString("test")})
	f.Add(b)
	f.Add([]byte{1, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		want, eagerErr := decodeDelta(b, []FieldSchema{{ID: 1}, {ID: 2}})
		source, lazyErr := decodeDeltaSource(b, map[uint32]bool{1: true, 2: true})
		var got map[uint32]point.Value
		if lazyErr == nil {
			got, lazyErr = source.values(0)
		}
		if (eagerErr == nil) != (lazyErr == nil) || (eagerErr == nil && !reflect.DeepEqual(got, want)) {
			t.Fatalf("eager and lazy decoding disagree: got=%v want=%v lazy=%v eager=%v", got, want, lazyErr, eagerErr)
		}
	})
}

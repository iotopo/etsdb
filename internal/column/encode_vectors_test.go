package column

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

type encodeVector struct {
	name   string
	kind   point.ValueKind
	values []point.Value
}

func encodingVectors() []encodeVector {
	var out []encodeVector
	add := func(name string, kind point.ValueKind, n int, at func(int) point.Value) {
		values := make([]point.Value, n)
		for i := range values {
			values[i] = at(i)
		}
		out = append(out, encodeVector{name, kind, values})
	}
	r := rand.New(rand.NewPCG(101, 202))
	add("int_same", point.KindInt, 512, func(i int) point.Value { return point.NewInt(-71) })
	add("int_delta", point.KindInt, 1024, func(i int) point.Value { return point.NewInt(int64(i)*123 - 10000) })
	add("int_simple", point.KindInt, 1024, func(i int) point.Value { return point.NewInt(int64(i*i + i%7)) })
	add("int_random", point.KindInt, 1024, func(i int) point.Value { return point.NewInt(int64(r.Uint64())) })
	add("float_trend", point.KindFloat, 1024, func(i int) point.Value { return point.NewFloat(20 + float64(i)/64) })
	patterns := []uint64{0, 1 << 63, 0x7ff8000000000001, 0x7ff0000000000000, 0xfff0000000000000, 1, 0x7ff8000000000017}
	add("float_bits", point.KindFloat, 512, func(i int) point.Value { return point.NewFloat(math.Float64frombits(patterns[i%len(patterns)])) })
	add("float_random", point.KindFloat, 512, func(i int) point.Value { return point.NewFloat(math.Float64frombits(r.Uint64())) })
	add("bool_runs", point.KindBool, 1024, func(i int) point.Value { return point.NewBool(i/128%2 == 0) })
	add("string_dictionary", point.KindString, 512, func(i int) point.Value { return point.NewString([]string{"", "normal", "alarm"}[i%3]) })
	add("string_unique", point.KindString, 257, func(i int) point.Value { return point.NewString(fmt.Sprintf("sensor-%08x", r.Uint64())) })
	add("time_sparse", point.KindTime, 513, func(i int) point.Value {
		if i%7 == 0 {
			return point.NewNull()
		}
		return point.NewTime(time.Unix(int64(i)-1000, int64(i)*137).UTC())
	})
	add("max_int", point.KindInt, MaxRows, func(i int) point.Value { return point.NewInt(int64(i)) })
	for _, kind := range []point.ValueKind{point.KindInt, point.KindFloat, point.KindBool, point.KindString, point.KindTime} {
		add(fmt.Sprintf("null_%d", kind), kind, 17, func(i int) point.Value { return point.NewNull() })
		add(fmt.Sprintf("empty_%d", kind), kind, 0, func(i int) point.Value { return point.NewNull() })
	}
	return out
}
func vectorDigest(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
func TestEncodingByteVectors(t *testing.T) {
	digests := map[string]string{}
	for _, v := range encodingVectors() {
		b, e := Encode(v.values, v.kind)
		if e != nil {
			t.Fatal(v.name, e)
		}
		digests[v.name] = vectorDigest(b)
	}
	b, e := os.ReadFile("testdata/encode_vectors.json")
	if e != nil {
		t.Fatal(e)
	}
	var want map[string]string
	if e = json.Unmarshal(b, &want); e != nil {
		t.Fatal(e)
	}
	if len(want) != len(digests) {
		t.Fatal("vector count changed")
	}
	for name, got := range digests {
		if want[name] != got {
			t.Fatalf("%s encoded bytes changed", name)
		}
	}
}

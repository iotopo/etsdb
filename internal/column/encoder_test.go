package column

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/iotopo/etsdb/point"
)

func TestEncoderReuseOwnsResultsAndMatchesByteVectors(t *testing.T) {
	fixture, e := os.ReadFile("testdata/encode_vectors.json")
	if e != nil {
		t.Fatal(e)
	}
	var want map[string]string
	if e = json.Unmarshal(fixture, &want); e != nil {
		t.Fatal(e)
	}
	vectors := encodingVectors()
	encoder := Encoder{}
	var retained [][]byte
	var hashes []string
	for pass := 0; pass < 3; pass++ {
		for n := range vectors {
			i := n
			if pass%2 == 1 {
				i = len(vectors) - 1 - n
			}
			v := vectors[i]
			original := append([]point.Value(nil), v.values...)
			encoded, e := encoder.Encode(v.values, v.kind)
			if e != nil {
				t.Fatal(v.name, e)
			}
			if vectorDigest(encoded) != want[v.name] {
				t.Fatalf("%s encoded bytes changed after reuse", v.name)
			}
			for i := range original {
				if original[i].Kind == point.KindFloat {
					if math.Float64bits(original[i].F) != math.Float64bits(v.values[i].F) {
						t.Fatal("input float mutated")
					}
				} else if !reflect.DeepEqual(original[i], v.values[i]) {
					t.Fatal("input mutated")
				}
			}
			retained = append(retained, encoded)
			hashes = append(hashes, want[v.name])
		}
	}
	if _, e = encoder.Encode([]point.Value{point.NewString("must release"), point.NewInt(1)}, point.KindString); e == nil {
		t.Fatal("accepted mixed types")
	}
	if _, e = encoder.Encode(make([]point.Value, MaxRows+1), point.KindInt); e == nil {
		t.Fatal("accepted oversized column")
	}
	for i, encoded := range retained {
		if vectorDigest(encoded) != hashes[i] {
			t.Fatal("retained result overwritten", i)
		}
	}
	assertEncoderReferencesCleared(t, &encoder)
}

func assertEncoderReferencesCleared(t *testing.T, e *Encoder) {
	t.Helper()
	for _, s := range e.strings[:cap(e.strings)] {
		if s != "" {
			t.Fatal("retained input string")
		}
	}
	for _, s := range e.entries[:cap(e.entries)] {
		if s != "" {
			t.Fatal("retained dictionary string")
		}
	}
	if len(e.dict) != 0 {
		t.Fatal("retained dictionary keys")
	}
}
func TestEncoderDropsOversizedBuffers(t *testing.T) {
	encoder := Encoder{MaxRetainedBytes: 4096}
	large := []point.Value{point.NewString(strings.Repeat("sensor", 1<<16))}
	encoded, e := encoder.Encode(large, point.KindString)
	if e != nil {
		t.Fatal(e)
	}
	snapshot := bytes.Clone(encoded)
	if cap(encoder.raw) > encoder.MaxRetainedBytes {
		t.Fatal("retained large raw buffer")
	}
	assertEncoderReferencesCleared(t, &encoder)
	for _, v := range encodingVectors() {
		if _, e = encoder.Encode(v.values, v.kind); e != nil {
			t.Fatal(e)
		}
	}
	if !bytes.Equal(encoded, snapshot) {
		t.Fatal("large output aliases workspace")
	}
	encoder.MaxRetainedBytes = 128
	if _, e = encoder.Encode([]point.Value{point.NewInt(1)}, point.KindInt); e != nil {
		t.Fatal(e)
	}
	if cap(encoder.raw) > 128 || cap(encoder.bitmap) > 128 || cap(encoder.words)*8 > 128 || cap(encoder.deltas)*8 > 128 || cap(encoder.ids)*8 > 128 || cap(encoder.strings)*int(unsafe.Sizeof("")) > 128 || cap(encoder.entries)*int(unsafe.Sizeof("")) > 128 || encoder.dict != nil {
		t.Fatal("smaller retention limit did not discard old capacities")
	}
	decoded, e := Decode(encoded, 1<<20)
	if e != nil || !reflect.DeepEqual(decoded, large) {
		t.Fatal("large output invalid after reuse", e)
	}
	assertEncoderReferencesCleared(t, &encoder)
}

func BenchmarkEncoderWorkspace(b *testing.B) {
	for _, v := range encodingVectors() {
		switch v.name {
		case "int_delta", "int_random", "float_trend", "string_dictionary", "time_sparse":
		default:
			continue
		}
		b.Run(v.name, func(b *testing.B) {
			for _, reuse := range []bool{false, true} {
				name := "stateless"
				if reuse {
					name = "reuse"
				}
				b.Run(name, func(b *testing.B) {
					encoder := Encoder{}
					b.ReportAllocs()
					for range b.N {
						var e error
						if reuse {
							_, e = encoder.Encode(v.values, v.kind)
						} else {
							_, e = Encode(v.values, v.kind)
						}
						if e != nil {
							b.Fatal(e)
						}
					}
				})
			}
		})
	}
}

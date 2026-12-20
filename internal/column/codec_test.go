package column

import (
	"math"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestColumnRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 11))
	for _, kind := range []point.ValueKind{point.KindInt, point.KindFloat, point.KindBool, point.KindString, point.KindTime} {
		for _, n := range []int{0, 1, 2, 17, 240, 4096} {
			v := make([]point.Value, n)
			for i := range v {
				if i%7 == 0 {
					v[i] = point.NewNull()
					continue
				}
				switch kind {
				case point.KindInt:
					v[i] = point.NewInt(int64(r.Uint64()))
				case point.KindFloat:
					v[i] = point.NewFloat(math.Float64frombits(r.Uint64()))
				case point.KindBool:
					v[i] = point.NewBool(i%3 == 0)
				case point.KindString:
					v[i] = point.NewString([]string{"", "repeat", "state"}[i%3])
				case point.KindTime:
					v[i] = point.NewTime(time.Unix(int64(r.Uint64()), int64(i)))
				}
			}
			b, e := Encode(v, kind)
			if e != nil {
				t.Fatal(e)
			}
			got, e := Decode(b, 1<<24)
			if e != nil {
				t.Fatalf("kind=%d n=%d: %v", kind, n, e)
			}
			if len(got) != len(v) {
				t.Fatal(len(got))
			}
			for i, x := range v {
				if x.Kind == point.KindFloat {
					if math.Float64bits(x.F) != math.Float64bits(got[i].F) {
						t.Fatal("float bits changed")
					}
				} else if !reflect.DeepEqual(x, got[i]) {
					t.Fatalf("%v != %v", x, got[i])
				}
			}
			if len(b) > 20 {
				b[len(b)/2] ^= 1
				if _, e := Decode(b, 1<<24); e == nil {
					t.Fatal("checksum accepted")
				}
			}
		}
	}
}
func TestAdaptiveCodecs(t *testing.T) {
	for _, kind := range []point.ValueKind{point.KindInt, point.KindFloat, point.KindBool, point.KindString} {
		for _, mode := range []string{"same", "rle", "trend"} {
			v := make([]point.Value, 4096)
			for i := range v {
				x := i
				if mode == "same" {
					x = 1
				}
				if mode == "rle" {
					x = i / 1000
				}
				switch kind {
				case point.KindInt:
					v[i] = point.NewInt(int64(x))
				case point.KindFloat:
					v[i] = point.NewFloat(float64(x) * .01)
				case point.KindBool:
					v[i] = point.NewBool(x%2 == 0)
				case point.KindString:
					v[i] = point.NewString([]string{"off", "on"}[x%2])
				}
			}
			b, e := Encode(v, kind)
			if e != nil {
				t.Fatal(e)
			}
			got, e := Decode(b, 1<<24)
			if e != nil || !reflect.DeepEqual(v, got) {
				t.Fatalf("%d %s: %v", kind, mode, e)
			}
			if b[2] == rawCodec {
				t.Fatalf("not compressed: %d %s", kind, mode)
			}
		}
	}
}
func FuzzDecode(f *testing.F) {
	for _, k := range []point.ValueKind{point.KindInt, point.KindFloat, point.KindString} {
		b, _ := Encode([]point.Value{point.NewNull()}, k)
		f.Add(b)
	}
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, b []byte) { _, _ = Decode(b, 1<<20) })
}
func BenchmarkColumn(b *testing.B) {
	v := make([]point.Value, 4096)
	for i := range v {
		v[i] = point.NewFloat(20 + math.Sin(float64(i)/60))
	}
	encoded, _ := Encode(v, point.KindFloat)
	b.ReportMetric(float64(len(encoded))/4096, "bytes/sample")
	b.Run("encode", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, e := Encode(v, point.KindFloat); e != nil {
				b.Fatal(e)
			}
		}
	})
	b.Run("decode", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, e := Decode(encoded, 1<<20); e != nil {
				b.Fatal(e)
			}
		}
	})
}

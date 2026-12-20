package point

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func TestScalarConversion(t *testing.T) {
	for _, x := range []any{nil, true, "abc", int64(math.MinInt64), uint32(1), 1.2, json.Number("123"), time.Now()} {
		if _, e := FromValue(x); e != nil {
			t.Fatalf("%T: %v", x, e)
		}
	}
	for _, x := range []any{[]int{1}, map[string]any{"n": 1}, new(int), math.Inf(1), math.NaN(), uint64(math.MaxUint64)} {
		if _, e := FromValue(x); e == nil {
			t.Fatalf("accepted %T", x)
		}
	}
}

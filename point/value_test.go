package point

import (
	"reflect"
	"testing"
	"time"
)

func TestToValue(t *testing.T) {
	at := time.Now().UTC()
	for _, tc := range []struct {
		v    Value
		want any
	}{{NewInt(1), int64(1)}, {NewFloat(1.2), 1.2}, {NewBool(false), false}, {NewString(""), ""}, {NewNull(), nil}, {NewTime(at), at}} {
		if !reflect.DeepEqual(tc.v.ToValue(), tc.want) {
			t.Fatal(tc)
		}
	}
}

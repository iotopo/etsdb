package engine

import (
	"errors"
	"reflect"
	"testing"

	"github.com/iotopo/etsdb/point"
)

func TestCompactionProjectionTransitions(t *testing.T) {
	fields := []FieldSchema{{ID: 7}, {ID: 2}}
	a := &blockFields{columns: map[uint32][]point.Value{7: {point.NewInt(3), point.NewInt(4)}}}
	b := &blockFields{columns: map[uint32][]point.Value{2: {point.NewString("b")}}}
	var p compactionRowProjector
	values := make([]point.Value, len(fields))
	tests := []struct {
		row  diskRow
		want []point.Value
	}{
		{diskRow{source: a}, []point.Value{point.NewInt(3), point.NewNull()}},
		{diskRow{fields: map[uint32]point.Value{2: point.NewString("delta")}}, []point.Value{point.NewNull(), point.NewString("delta")}},
		{diskRow{source: a, sourceIndex: 1}, []point.Value{point.NewInt(4), point.NewNull()}},
		{diskRow{source: b}, []point.Value{point.NewNull(), point.NewString("b")}},
		{diskRow{source: a}, []point.Value{point.NewInt(3), point.NewNull()}},
		{diskRow{}, []point.Value{point.NewNull(), point.NewNull()}},
	}
	for i, tc := range tests {
		if err := p.values(tc.row, fields, values); err != nil || !reflect.DeepEqual(values, tc.want) {
			t.Fatalf("step %d: values=%v want=%v err=%v", i, values, tc.want, err)
		}
	}
	for _, index := range []int{-1, 2} {
		if err := p.values(diskRow{source: a, sourceIndex: index}, fields, values); !errors.Is(err, ErrInvalidDatabase) {
			t.Fatalf("invalid index %d: %v", index, err)
		}
	}
	for _, col := range [][]point.Value{nil, {}} {
		bad := &blockFields{columns: map[uint32][]point.Value{7: col}}
		if err := p.values(diskRow{source: bad}, fields, values); !errors.Is(err, ErrInvalidDatabase) {
			t.Fatal("empty stored column:", err)
		}
	}
	wantErr := errors.New("load failed")
	bad := &blockFields{selected: fields[:1], present: []uint32{7}, load: func(string) ([]point.Value, error) { return nil, wantErr }}
	if err := p.values(diskRow{source: bad}, fields, values); !errors.Is(err, wantErr) {
		t.Fatal("load error:", err)
	}
}

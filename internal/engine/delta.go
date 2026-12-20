package engine

import (
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/iotopo/etsdb/point"
)

// A delta is one complete row. Length-delimited scalars allow projection without
// decoding other fields while avoiding a separate Badger key per field.
func encodeDelta(fields map[uint32]point.Value) ([]byte, error) {
	ids := make([]uint32, 0, len(fields))
	for id := range fields {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := []byte{1}
	out = binary.AppendUvarint(out, uint64(len(ids)))
	for _, id := range ids {
		v, e := encodeScalar(fields[id])
		if e != nil {
			return nil, e
		}
		out = binary.AppendUvarint(out, uint64(id))
		out = binary.AppendUvarint(out, uint64(len(v)))
		out = append(out, v...)
	}
	return out, nil
}
func decodeDelta(b []byte, fields []FieldSchema) (map[uint32]point.Value, error) {
	selected := make(map[uint32]bool, len(fields))
	for _, f := range fields {
		selected[f.ID] = true
	}
	return decodeSelectedDelta(b, selected)
}
func decodeSelectedDelta(b []byte, selected map[uint32]bool) (map[uint32]point.Value, error) {
	out := map[uint32]point.Value{}
	err := visitDeltaFields(b, func(id uint32, raw []byte) error {
		if !selected[id] {
			return nil
		}
		v, err := decodeScalar(raw)
		if err != nil {
			return err
		}
		if v.Kind == point.KindTime {
			v.T = v.T.UTC()
		}
		out[id] = v
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// decodeDeltaSource only validates field framing. Each value is decoded on
// demand after timestamp/revision/deletion selection, so replaced or unneeded
// values cannot fail a field merge. The caller transfers ownership of b.
func decodeDeltaSource(b []byte, selected map[uint32]bool) (*blockFields, error) {
	source := &blockFields{}
	for id := range selected {
		if selected[id] {
			source.selected = append(source.selected, FieldSchema{ID: id})
		}
	}
	encoded := make(map[string][]byte)
	if err := visitDeltaFields(b, func(id uint32, raw []byte) error {
		source.present = append(source.present, id)
		encoded[fmt.Sprintf("f/%08x", id)] = raw
		return nil
	}); err != nil {
		return nil, err
	}
	source.load = func(key string) ([]point.Value, error) {
		raw, ok := encoded[key]
		if !ok {
			return nil, ErrInvalidDatabase
		}
		v, err := decodeScalar(raw)
		if err != nil {
			return nil, err
		}
		if v.Kind == point.KindTime {
			v.T = v.T.UTC()
		}
		return []point.Value{v}, nil
	}
	return source, nil
}

func visitDeltaFields(b []byte, visit func(uint32, []byte) error) error {
	if len(b) < 2 || b[0] != 1 {
		return ErrInvalidDatabase
	}
	b = b[1:]
	take := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	count, ok := take()
	if !ok || count > uint64(len(b)/3) {
		return ErrInvalidDatabase
	}
	var previous uint64
	for range count {
		id, ok := take()
		if !ok || id == 0 || id > 1<<32-1 || id <= previous {
			return ErrInvalidDatabase
		}
		previous = id
		size, ok := take()
		if !ok || size == 0 || size > uint64(len(b)) {
			return ErrInvalidDatabase
		}
		if err := visit(uint32(id), b[:size]); err != nil {
			return err
		}
		b = b[size:]
	}
	if len(b) != 0 {
		return ErrInvalidDatabase
	}
	return nil
}

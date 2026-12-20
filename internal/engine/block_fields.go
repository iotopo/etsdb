package engine

import (
	"fmt"

	"github.com/iotopo/etsdb/point"
)

// A block's time/revision columns participate in merge selection first. Field
// columns are loaded only when a surviving row actually needs their values.
// Each cursor is private to one iterator; cached decoded slices are immutable.
type blockFields struct {
	load     func(string) ([]point.Value, error)
	prefix   string
	present  []uint32
	selected []FieldSchema
	columns  map[uint32][]point.Value
	metrics  *compactionMetrics
}

func (b *blockFields) prepare() error {
	if b.columns == nil {
		b.columns = make(map[uint32][]point.Value, len(b.selected))
		for _, f := range b.selected {
			exists := false
			for _, id := range b.present {
				if id == f.ID {
					exists = true
					break
				}
			}
			if !exists {
				continue
			}
			values, e := b.load(b.prefix + fmt.Sprintf("f/%08x", f.ID))
			if e != nil {
				return e
			}
			b.columns[f.ID] = values
			if b.metrics != nil {
				b.metrics.materializedBlockColumns++
			}
		}
	}
	return nil
}

func (b *blockFields) values(index int) (map[uint32]point.Value, error) {
	if e := b.prepare(); e != nil {
		return nil, e
	}
	fields := make(map[uint32]point.Value, len(b.columns))
	for id, col := range b.columns {
		if index < 0 || index >= len(col) {
			return nil, ErrInvalidDatabase
		}
		if col[index].Kind != point.KindNull {
			fields[id] = col[index]
		}
	}
	return fields, nil
}

package engine

import (
	"unsafe"

	"github.com/iotopo/etsdb/point"
)

const compactionValueBytes = int64(unsafe.Sizeof(point.Value{}))

// Buffers own scalar copies, never block cursors. Slice capacity is reused
// between output blocks; reset clears strings before retaining backing arrays.
type compactionBuffer struct {
	times, revisions []point.Value
	columns          [][]point.Value
	nonNull          []int
}

func newCompactionBuffer(fields int) compactionBuffer {
	return compactionBuffer{columns: make([][]point.Value, fields), nonNull: make([]int, fields)}
}
func (b *compactionBuffer) append(row diskRow, values []point.Value) {
	b.times = append(b.times, point.NewInt(row.ts))
	b.revisions = append(b.revisions, point.NewInt(int64(row.rev)))
	for i, v := range values {
		b.columns[i] = append(b.columns[i], v)
		if v.Kind != point.KindNull {
			b.nonNull[i]++
		}
	}
}
func (b *compactionBuffer) reset() {
	b.times = b.times[:0]
	b.revisions = b.revisions[:0]
	for i := range b.columns {
		clear(b.columns[i])
		b.columns[i] = b.columns[i][:0]
	}
	clear(b.nonNull)
}

// A projector belongs to one compaction window. It caches only the last block's
// field mapping, so projection needs no map lookup on subsequent block rows and
// does not retain every decoded block in the window.
type compactionRowProjector struct {
	source  *blockFields
	columns [][]point.Value
}

func (p *compactionRowProjector) values(row diskRow, fields []FieldSchema, values []point.Value) error {
	if row.source == nil {
		for i := range fields {
			if v, ok := row.fields[fields[i].ID]; ok {
				values[i] = v
			} else {
				values[i] = point.NewNull()
			}
		}
		return nil
	}
	if p.source != row.source {
		if e := row.source.prepare(); e != nil {
			return e
		}
		if len(p.columns) != len(fields) {
			p.columns = make([][]point.Value, len(fields))
		}
		p.source = nil
		for i := range fields {
			col, ok := row.source.columns[fields[i].ID]
			if ok && len(col) == 0 {
				return ErrInvalidDatabase
			}
			p.columns[i] = col
		}
		p.source = row.source
	}
	for i, col := range p.columns {
		if col == nil {
			values[i] = point.NewNull()
			continue
		}
		if row.sourceIndex < 0 || row.sourceIndex >= len(col) {
			return ErrInvalidDatabase
		}
		values[i] = col[row.sourceIndex]
	}
	return nil
}

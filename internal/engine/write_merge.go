package engine

import (
	"context"
	"fmt"
	"math"

	"github.com/iotopo/etsdb/point"
)

// mergeRunFields reads the committed view while the caller holds both the
// publication lock and the engine write permit. No other commit can change the
// manifest, tombstones or input rows until the merged batch commits atomically.
// Reuse query visibility rules so deleted fields cannot be resurrected. Only
// omitted fields need reading; a write supplying every field needs no old data.
func (s *Database) mergeRunFields(ctx context.Context, tx *namespaceTxn, base string, manifest *windowManifest, visible uint64, run *pendingRun, schema map[string]FieldSchema) error {
	if manifest.LastWrite == 0 {
		return nil
	}
	missing := make(map[uint32]FieldSchema)
	for ts, values := range run.rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(values) == len(schema) {
			continue
		}
		if manifest.BoundsKnown && (ts < manifest.MinTime || ts > manifest.MaxTime) {
			continue
		}
		for _, f := range schema {
			if _, ok := values[f.ID]; !ok {
				missing[f.ID] = f
			}
		}
	}
	if len(missing) == 0 {
		return nil
	}
	if err := loadWindowBounds(ctx, tx, base, manifest); err != nil {
		return err
	}
	// New timestamps outside the committed bounds cannot collide. In particular,
	// normal sparse appends must not enumerate all historical pending runs.
	from, to := int64(math.MaxInt64), int64(math.MinInt64)
	for ts, values := range run.rows {
		if len(values) != len(schema) && ts >= manifest.MinTime && ts <= manifest.MaxTime {
			from, to = min(from, ts), max(to, ts)
		}
	}
	if from > to {
		return nil
	}
	fields := make([]FieldSchema, 0, len(missing))
	for _, f := range missing {
		fields = append(fields, f)
	}

	// Keep only the active source's decoded columns. Some rows supply fields
	// that other rows omit, so choose columns per row rather than eagerly
	// decoding the union (which could touch an overwritten corrupt column).
	var source *blockFields
	var columns map[uint32][]point.Value
	for old, err := range s.mergeWindowMode(ctx, run.meta, base, *manifest, visible, from, to, false, fields, false) {
		if err != nil {
			return err
		}
		values, ok := run.rows[old.ts]
		if !ok {
			continue
		}
		if old.source == nil {
			for id, v := range old.fields {
				if _, ok := values[id]; !ok {
					values[id] = v
				}
			}
			continue
		}
		if source != old.source {
			source = old.source
			columns = make(map[uint32][]point.Value)
		}
		for _, id := range source.present {
			if _, ok := values[id]; ok {
				continue
			}
			col, ok := columns[id]
			if !ok {
				col, err = source.load(source.prefix + fmt.Sprintf("f/%08x", id))
				if err != nil {
					return err
				}
				columns[id] = col
			}
			if old.sourceIndex < 0 || old.sourceIndex >= len(col) {
				return ErrInvalidDatabase
			}
			if v := col[old.sourceIndex]; v.Kind != point.KindNull {
				values[id] = v
			}
		}
	}
	return ctx.Err()
}

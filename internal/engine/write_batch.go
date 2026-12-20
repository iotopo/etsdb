package engine

import (
	"context"
	"errors"
	"maps"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

// ErrWriteBatchTooLarge indicates that one atomic WriteBatch does not fit in
// the configured storage transaction budget. The caller can retry with
// smaller batches; no records from the failed batch are committed.
var ErrWriteBatchTooLarge = errors.New("write batch exceeds transaction capacity")

func wrapWriteBatchTooLarge(err error) error {
	if errors.Is(err, badger.ErrTxnTooBig) {
		return ErrWriteBatchTooLarge
	}
	return err
}

// Record is the native input format for a batch. The caller must not mutate
// records or their maps and slices until WriteBatch returns.
type Record struct {
	Table     string
	Tags      map[string]string
	Timestamp time.Time
	Fields    map[string]any
}

// Write stores a sample after converting native field values. A timestamp
// collision merges fields, with new non-null values taking precedence. Missing
// and null fields preserve existing values. Inputs are copied before submission.
func (s *Database) Write(ctx context.Context, table string, tags map[string]string, ts time.Time, fields map[string]any) error {
	return s.observedWrite(ctx, "write", []Record{{Table: table, Tags: tags, Timestamp: ts, Fields: fields}})
}

// WriteBatch validates and atomically commits the batch. There is no fixed
// record-count limit; the caller chooses a batch size that fits its workload.
// All records must belong to this database and may span tables and windows.
// Timestamps per window are sorted and column-encoded together; a duplicate
// timestamp merges fields in input order, with the last non-null value winning
// for each field. If the batch exceeds transaction capacity, it
// fails atomically with ErrWriteBatchTooLarge.
func (s *Database) WriteBatch(ctx context.Context, records []Record) error {
	return s.observedWrite(ctx, "write_batch", records)
}
func (s *Database) writeRecords(ctx context.Context, records []Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	points := make([]*point.Point, len(records))
	for i, r := range records {
		fields, err := point.FieldsFromValues(r.Fields)
		if err != nil {
			return invalidArgumentf("record %d: %w", i, err)
		}
		points[i] = &point.Point{Table: r.Table, Tags: maps.Clone(r.Tags), Timestamp: r.Timestamp, Fields: fields}
	}
	return wrapWriteBatchTooLarge(s.writePointsContext(ctx, points))
}

func seriesIndexKeys(m seriesMeta) []string {
	keys := []string{seriesPrefix() + m.Key, tablePrefix(m.TableID) + m.Key}
	for k, v := range m.Tags {
		keys = append(keys, tagPrefix(m.TableID+"/"+k, v)+m.Key)
	}
	return keys
}

func (s *Database) writePoints(points []*point.Point) error {
	return s.writePointsContext(context.Background(), points)
}
func (s *Database) writePointsContext(ctx context.Context, points []*point.Point) error {
	leave, e := s.changes.enter(ctx, false)
	if e != nil {
		return e
	}
	defer leave()
	return s.writePointsAdmitted(ctx, points)
}

// writePointsAdmitted performs the write while the caller holds changes
// admission. It is shared with reconciliation, which needs an exclusive
// database barrier around its existence check and conditional insert.
func (s *Database) writePointsAdmitted(ctx context.Context, points []*point.Point) error {
	return s.writePointsAdmittedFinalize(ctx, points, nil)
}

func (s *Database) writePointsAdmittedFinalize(ctx context.Context, points []*point.Point, finalize func(*namespaceTxn) error) error {
	var e error
	if e = s.check(ctx); e != nil {
		return e
	}
	if len(points) == 0 {
		return nil
	}
	names := make([]string, len(points))
	for i, p := range points {
		if p == nil || p.Table == "" {
			return invalidArgumentf("sample %d: table required", i)
		}
		for k := range p.Tags {
			if k == "" {
				return invalidArgumentf("empty tag key")
			}
		}
		if _, e = s.clock.checked(p.Timestamp); e != nil {
			return e
		}
		names[i] = p.Table
	}
	m := s.state
	m.tables.mu.Lock()
	defer m.tables.mu.Unlock()
	s.columns.mu.Lock()
	defer s.columns.mu.Unlock()
	var ids map[string]string
	e = s.backend.update(ctx, func(tx *namespaceTxn) error {
		cutoff := s.currentCutoff()
		for _, p := range points {
			if !cutoff.IsZero() && s.clock.decode(s.clock.encode(p.Timestamp)).Before(cutoff) {
				return ErrExpired
			}
		}
		var e error
		ids, e = registerTablesTx(tx, names)
		if e != nil {
			return e
		}
		schemas, e := registerSchemaTx(tx, points, ids)
		if e != nil {
			return e
		}
		if e = s.writeColumnsTx(ctx, tx, points, ids, schemas); e != nil {
			return e
		}
		if finalize != nil {
			return finalize(tx)
		}
		return nil
	})
	if e != nil {
		return e
	}
	for name, id := range ids {
		m.tables.active[name] = id
	}
	return nil
}

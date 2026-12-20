package engine

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

// RecoverySample is a logical sample used when reconciling a fenced former
// primary. Instance identities prevent data from same-name recreated objects
// from being merged.
type RecoverySample struct {
	Database         string
	DatabaseInstance string
	Table            string
	TableInstance    string
	Tags             map[string]string
	Timestamp        time.Time
	Fields           map[string]point.Value
}

type RecoveryResult struct {
	Outcome string
	Reason  string
}

// RecoveryView describes a stable snapshot of a fenced source.
type RecoveryView struct {
	Version uint64
	Cutoffs map[string]time.Time
}
type RecoveryCursor struct {
	Database  string
	Table     string
	Series    string
	Timestamp time.Time
}

func FreezeRecovery(ctx context.Context, s *Store) (RecoveryView, error) {
	s = s.replicationCurrent()
	if err := ctx.Err(); err != nil {
		return RecoveryView{}, err
	}
	view := RecoveryView{Version: ReplicationPosition(s), Cutoffs: map[string]time.Time{}}
	s.mu.Lock()
	dbs := make([]*Database, 0, len(s.databases))
	for _, d := range s.databases {
		dbs = append(dbs, d)
	}
	s.mu.Unlock()
	for _, d := range dbs {
		view.Cutoffs[d.record.Instance] = d.currentCutoff()
	}
	return view, nil
}

func (s *Store) walkRecovery(ctx context.Context, visit func(RecoverySample) error) error {
	view, err := FreezeRecovery(ctx, s)
	if err != nil {
		return err
	}
	return WalkRecoveryFrom(ctx, s, view, RecoveryCursor{}, func(sample RecoverySample, _ RecoveryCursor) error { return visit(sample) })
}

// WalkRecoveryFrom seeks by database/table/exact series/time. A fenced source
// has no writers or maintenance; the version check rejects a changed source.
// Fixed cutoffs make retries independent of elapsed wall time.
func WalkRecoveryFrom(ctx context.Context, s *Store, view RecoveryView, after RecoveryCursor, visit func(RecoverySample, RecoveryCursor) error) error {
	s = s.replicationCurrent()
	ctx = context.WithValue(ctx, replicationAccessKey{}, true)
	if visit == nil {
		return fmt.Errorf("recovery visitor is required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ReplicationPosition(s) != view.Version {
		return fmt.Errorf("recovery source snapshot changed")
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	dbs := make([]*Database, 0, len(s.databases))
	for _, d := range s.databases {
		if !d.record.System && d.record.State == "active" {
			dbs = append(dbs, d)
		}
	}
	s.mu.Unlock()
	sort.Slice(dbs, func(i, j int) bool { return dbs[i].name < dbs[j].name })
	for _, d := range dbs {
		if d.name < after.Database {
			continue
		}
		cutoff, ok := view.Cutoffs[d.record.Instance]
		if !ok {
			return fmt.Errorf("recovery cutoff missing")
		}
		work := d.viewAt(cutoff)
		d.state.tables.mu.RLock()
		tables := map[string]string{}
		for name, id := range d.state.tables.active {
			tables[name] = id
		}
		d.state.tables.mu.RUnlock()
		names := make([]string, 0, len(tables))
		for name := range tables {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, table := range names {
			if d.name == after.Database && table < after.Table {
				continue
			}
			series, err := work.selectSeries(ctx, &Query{Table: table})
			if err != nil {
				return err
			}
			sort.Slice(series, func(i, j int) bool { return series[i].Key < series[j].Key })
			for _, meta := range series {
				sameTable := d.name == after.Database && table == after.Table
				if sameTable && meta.Key < after.Series {
					continue
				}
				query := &Query{Table: table, SeriesID: meta.Key}
				sameSeries := sameTable && meta.Key == after.Series
				if sameSeries {
					query.Since = &after.Timestamp
				}
				for point, err := range work.pointIter(ctx, query) {
					if err != nil {
						return err
					}
					if sameSeries && !point.Timestamp.After(after.Timestamp) {
						continue
					}
					sample := RecoverySample{Database: d.name, DatabaseInstance: d.record.Instance, Table: table, TableInstance: tables[table], Tags: point.Tags, Timestamp: point.Timestamp, Fields: point.Fields}
					cursor := RecoveryCursor{Database: d.name, Table: table, Series: meta.Key, Timestamp: point.Timestamp}
					if err = visit(sample, cursor); err != nil {
						return err
					}
				}
			}
		}
	}
	return ctx.Err()
}

// RecoverMissingBatch adds durable replay protection. The recovery receipt and
// all accepted samples are committed in the same namespace transaction.
func RecoverMissingBatch(ctx context.Context, d *Database, databaseInstance, batchID, batchHash string, samples []RecoverySample) ([]RecoveryResult, error) {
	if batchID == "" || batchHash == "" {
		return nil, fmt.Errorf("batch identity and hash are required")
	}
	return d.recoverMissing(ctx, databaseInstance, batchID, batchHash, samples)
}

type recoveryReceipt struct {
	DatabaseID uint64
	BatchID    string

	Hash    string
	Results []RecoveryResult
}

// recoverMissing fills gaps under the database's exclusive change gate.
// Existing values and deletion marks on the new primary take precedence.
func (d *Database) recoverMissing(ctx context.Context, databaseInstance, batchID, batchHash string, samples []RecoverySample) ([]RecoveryResult, error) {
	results := make([]RecoveryResult, len(samples))
	leave, err := d.changes.enter(ctx, true)
	if err != nil {
		return nil, err
	}
	defer leave()
	if err = d.checkBase(ctx); err != nil {
		return nil, err
	}
	if batchID != "" {
		var receipt recoveryReceipt
		if err = d.db().View(func(tx *namespaceTxn) error { return getObject(tx, "_recovery_batch/"+part(batchID), &receipt) }); err != nil {
			return nil, err
		}
		if receipt.Hash != "" {
			if receipt.Hash != batchHash {
				return nil, fmt.Errorf("recovery batch ID reused with different contents")
			}
			return receipt.Results, nil
		}
	}
	accepted := make([]*point.Point, 0, len(samples))
	seen := map[string]bool{}
	if d.record.Instance != databaseInstance {
		for i := range results {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "database_instance_mismatch"}
		}
		return results, nil
	}
	for i, sample := range samples {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		if sample.Database != d.name || sample.DatabaseInstance != databaseInstance {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "database_instance_mismatch"}
			continue
		}
		if d.state.resolveTable(sample.Table) != sample.TableInstance || sample.TableInstance == "" {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "table_instance_mismatch"}
			continue
		}
		tick, tickErr := d.clock.checked(sample.Timestamp)
		if tickErr != nil {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "precision_mismatch"}
			continue
		}
		if cutoff := d.currentCutoff(); !cutoff.IsZero() && d.clock.decode(tick).Before(cutoff) {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "expired"}
			continue
		}
		meta := identifyID(sample.Table, sample.TableInstance, sample.Tags)
		query := &Query{Table: sample.Table, SeriesID: meta.Key, Since: &sample.Timestamp, Limit: 1}
		if tick < int64(^uint64(0)>>1) {
			query.Until = new(sample.Timestamp.Add(d.clock.unit))
		}
		var current *point.Point
		for p, qerr := range d.pointIter(ctx, query) {
			if qerr != nil {
				return nil, qerr
			}
			current = p
			break
		}
		if current != nil {
			reason := "new_primary_sample_exists"
			if !maps.Equal(current.Fields, sample.Fields) {
				reason = "new_primary_conflict"
			}
			results[i] = RecoveryResult{Outcome: "kept", Reason: reason}
			continue
		}
		keyBytes, _ := json.Marshal([]any{meta.Key, tick})
		key := string(keyBytes)
		if seen[key] {
			results[i] = RecoveryResult{Outcome: "kept", Reason: "duplicate_in_recovery_batch"}
			continue
		}
		seen[key] = true
		hidden, markErr := d.hasRecoveryDeleteMark(ctx, meta, tick)
		if markErr != nil {
			return nil, markErr
		}
		if hidden {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "new_primary_tombstone"}
			continue
		}
		schema, schemaErr := d.Schema(ctx, sample.Table)
		if schemaErr != nil {
			return nil, schemaErr
		}
		kinds := make(map[string]point.ValueKind, len(schema))
		for _, field := range schema {
			kinds[field.Name] = field.Kind
		}
		conflict := false
		for name, value := range sample.Fields {
			if kind, ok := kinds[name]; ok && value.Kind != point.KindNull && kind != value.Kind {
				conflict = true
				break
			}
		}
		if conflict {
			results[i] = RecoveryResult{Outcome: "skipped", Reason: "field_type_conflict"}
			continue
		}
		p := &point.Point{Table: sample.Table, Tags: sample.Tags, Timestamp: sample.Timestamp, Fields: sample.Fields}
		accepted = append(accepted, p)
		results[i] = RecoveryResult{Outcome: "inserted"}
	}
	if batchID != "" {
		receipt := recoveryReceipt{DatabaseID: d.id, BatchID: batchID, Hash: batchHash, Results: results}
		finalize := func(tx *namespaceTxn) error {
			if err := putObject(tx, "_recovery_batch/"+part(batchID), receipt); err != nil {
				return err
			}
			b, err := json.Marshal(receipt)
			if err != nil {
				return err
			}
			return tx.raw.Set(recoveryGlobalReceiptKey(batchID), b)
		}
		if len(accepted) == 0 {
			if err = d.db().update(ctx, finalize); err != nil {
				return nil, err
			}
		} else if err = d.writePointsAdmittedFinalize(ctx, accepted, finalize); err != nil {
			return nil, err
		}
	} else if len(accepted) > 0 {
		if err = d.writePointsAdmitted(ctx, accepted); err != nil {
			if errors.Is(err, ErrExpired) {
				for i := range results {
					if results[i].Outcome == "inserted" {
						results[i] = RecoveryResult{Outcome: "skipped", Reason: "expired"}
					}
				}
				return results, nil
			}
			return nil, err
		}
	}
	return results, nil
}

func pointTombstoneKey(series string, tick int64) string {
	return fmt.Sprintf("x/%s/%016x", part(series), uint64(tick)^(1<<63))
}
func (d *Database) hasRecoveryDeleteMark(ctx context.Context, meta seriesMeta, tick int64) (bool, error) {
	hidden := false
	err := d.db().view(ctx, func(tx *namespaceTxn) error {
		item, err := tx.Get([]byte(pointTombstoneKey(meta.Key, tick)))
		if err == nil {
			rev, err := pointDeleteRevision(item.Item)
			hidden = rev > 0
			return err
		}
		if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		// Recovery has no comparable write revision from a divergent primary.
		// Conservatively reject missing points covered by either kind of mark.
		deletes, err := loadRangeDeleteIndex(ctx, tx, meta, 0, ^uint64(0), tick, tick)
		hidden = deletes.hidden(tick, 0)
		return err
	})
	return hidden, err
}

func recoveryGlobalReceiptKey(id string) []byte { return append([]byte{7}, []byte(part(id))...) }

// RecoveryBatchReceipt survives namespace deletion/recreation. Its value is
// committed in the same native transaction as the accepted database samples.
func RecoveryBatchReceipt(ctx context.Context, s *Store, id, hash string) ([]RecoveryResult, bool, error) {
	s = s.replicationCurrent()
	var receipt recoveryReceipt
	err := s.engine.view(ctx, func(tx *badger.Txn) error {
		item, e := tx.Get(recoveryGlobalReceiptKey(id))
		if errors.Is(e, badger.ErrKeyNotFound) {
			return nil
		}
		if e != nil {
			return e
		}
		return item.Value(func(b []byte) error { return json.Unmarshal(b, &receipt) })
	})
	if err != nil {
		return nil, false, err
	}
	if receipt.Hash == "" {
		return nil, false, nil
	}
	if receipt.Hash != hash {
		return nil, false, fmt.Errorf("recovery receipt hash mismatch")
	}
	return receipt.Results, true, nil
}

// PruneRecoveryReceipts releases receipts only after the controller has retained
// a terminal recovery summary and expired its replayable detail window.
func PruneRecoveryReceipts(ctx context.Context, s *Store, recoveryID string) error {
	s = s.replicationCurrent()
	if len(recoveryID) != 64 {
		return fmt.Errorf("invalid recovery ID")
	}
	prefix := append([]byte{7}, []byte(part(recoveryID+"-"))...)
	leave, err := s.changes.enter(ctx, false)
	if err != nil {
		return err
	}
	defer leave()
	for {
		count := 0
		err = s.engine.update(ctx, func(tx *badger.Txn) error {
			it := tx.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			for it.Seek(prefix); it.ValidForPrefix(prefix) && count < 128; it.Next() {
				key := it.Item().KeyCopy(nil)
				id, e := hex.DecodeString(string(key[1:]))
				if e != nil {
					return e
				}
				if !strings.HasPrefix(string(id), recoveryID+"-") {
					continue
				}
				var receipt recoveryReceipt
				if e = it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &receipt) }); e != nil {
					return e
				}
				if e = tx.Delete(key); e != nil {
					return e
				}
				if receipt.DatabaseID > 0 && receipt.BatchID != "" {
					if e = tx.Delete(namespaceKey(namespacePrefix(receipt.DatabaseID), []byte("_recovery_batch/"+part(receipt.BatchID)))); e != nil {
						return e
					}
				}
				count++
			}
			return nil
		})
		if err != nil {
			return err
		}
		if count < 128 {
			return nil
		}
	}
}

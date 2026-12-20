package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// TruncateOptions selects tables and an optional half-open time range. Empty
// Tables means all active tables in this database; missing tables are ignored.
// Nil time bounds are unbounded. Both nil selects the whole-table fast path.
type TruncateOptions struct {
	Tables       []string
	Since, Until *time.Time
}

// Truncate clears samples while preserving table names and field schemas.
// Omit options to clear every active table, or supply one TruncateOptions.
//
// With time bounds it atomically commits versioned range tombstones, retaining
// table instance ID and SeriesID. Without bounds it replaces selected table
// instances and copies their schemas; the table instance and series IDs then change.
// Neither path scans samples or writes point tombstones. Later normal writes
// are visible, including within the cleared range. Disk space is not immediately
// reclaimed. Recovery cannot reinsert samples hidden by a range tombstone.
func (s *Database) Truncate(ctx context.Context, options ...TruncateOptions) error {
	if s.name == internalDatabaseName {
		return ErrSystemDatabase
	}
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	if err = s.check(ctx); err != nil {
		return err
	}
	if len(options) > 1 {
		return fmt.Errorf("expected at most one TruncateOptions")
	}
	var opts TruncateOptions
	if len(options) == 1 {
		opts = options[0]
	}
	for _, name := range opts.Tables {
		if name == "" {
			return fmt.Errorf("table required; omit names to truncate all tables")
		}
	}
	from, to, err := s.rawTimeBounds(opts.Since, opts.Until)
	if err != nil {
		return err
	}
	if from > to {
		return nil
	}
	bounded := opts.Since != nil || opts.Until != nil
	m := s.state
	m.tables.mu.Lock()
	defer m.tables.mu.Unlock()
	if bounded && len(opts.Tables) == 0 {
		if len(m.tables.active) == 0 {
			return nil
		}
		// A database-wide marker does not enumerate the catalog. Samples in
		// tables created later necessarily have newer logical revisions.
		return s.truncateRange(ctx, []string{""}, from, to)
	}
	selected := make(map[string]string)
	if len(opts.Tables) == 0 {
		for name, id := range m.tables.active {
			selected[name] = id
		}
	} else {
		for _, name := range opts.Tables {
			if id := m.tables.active[name]; id != "" {
				selected[name] = id
			}
		}
	}
	if len(selected) == 0 {
		return nil
	}
	names := make([]string, 0, len(selected))
	for name := range selected {
		names = append(names, name)
	}
	sort.Strings(names)
	if bounded {
		ids := make([]string, len(names))
		for i, name := range names {
			ids[i] = selected[name]
		}
		return s.truncateRange(ctx, ids, from, to)
	}
	newIDs := make(map[string]string, len(selected))
	err = m.meta.update(ctx, func(tx *namespaceTxn) error {
		for _, name := range names {
			if err := ctx.Err(); err != nil {
				return err
			}
			old := selected[name]
			if err := tx.Set([]byte(dropKey(old)), mustJSON(tableRecord{Name: name, ID: old, State: "deleted"})); err != nil {
				return err
			}
			if err := tx.Delete([]byte(tableKey(name))); err != nil {
				return err
			}
			ids, err := registerTablesTx(tx, []string{name})
			if err != nil {
				return err
			}
			id := ids[name]
			// Copy the encoded schema intact, including stable field IDs. No
			// series metadata, postings, windows or samples need to be touched.
			item, err := tx.Get(schemaKey(old))
			if err == nil {
				b, err := item.ValueCopy(nil)
				if err != nil {
					return err
				}
				if err = tx.Set(schemaKey(id), b); err != nil {
					return err
				}
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			newIDs[name] = id
		}
		return nil
	})
	if err != nil {
		return err
	}
	// Publish the complete catalog under one lock, only after the transaction
	// commits. Failure (including an oversized transaction) changes no table.
	for name, id := range newIDs {
		old := selected[name]
		m.tables.dropped[old] = tableRecord{Name: name, ID: old, State: "deleted"}
		m.tables.active[name] = id
	}
	return nil
}

// truncateRange runs with exclusive change admission and the catalog lock.
// All scopes share one deletion revision and one native transaction.
func (s *Database) truncateRange(ctx context.Context, ids []string, from, to int64) error {
	s.columns.mu.Lock()
	defer s.columns.mu.Unlock()
	err := s.db().update(ctx, func(tx *namespaceTxn) error {
		rev, err := nextRevision(tx)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			mark := deleteMark{TableID: id, From: from, To: to, Revision: rev}
			// Repeating the exact range replaces its watermark instead of
			// growing a marker log. Readers capture their marks with the window.
			if err := putObject(tx, rangeTombstoneKey(id, from, to), mark); err != nil {
				return err
			}
		}
		if err := tx.Set([]byte("_delete_revision"), binary.BigEndian.AppendUint64(nil, rev)); err != nil {
			return err
		}
		return tx.Set([]byte("_delete_dirty"), []byte{1})
	})
	if err == nil {
		s.owner.notify()
	}
	return err
}

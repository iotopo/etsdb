package engine

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

type tableRecord struct {
	Name  string
	ID    string
	State string
}
type tableCatalog struct {
	mu      sync.RWMutex
	active  map[string]string
	dropped map[string]tableRecord
}

func tableKey(name string) string { return "catalog/table/" + part(name) }
func dropKey(id string) string    { return "dropped/" + id }
func mustJSON(v any) []byte       { b, _ := json.Marshal(v); return b }
func (m *databaseState) loadTables() error {
	m.tables.active = map[string]string{}
	m.tables.dropped = map[string]tableRecord{}
	// Recovery also reads databases already marked for deletion.
	ns := *m.meta
	ns.database = nil
	return ns.View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for _, prefix := range []string{"catalog/table/", "dropped/"} {
			for it.Seek([]byte(prefix)); it.ValidForPrefix([]byte(prefix)); it.Next() {
				var r tableRecord
				if e := it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &r) }); e != nil {
					return e
				}
				if r.ID == "" || r.Name == "" {
					return ErrInvalidDatabase
				}
				if prefix == "catalog/table/" {
					if r.State == "active" {
						m.tables.active[r.Name] = r.ID
					} else {
						m.tables.dropped[r.ID] = r
					}
				} else {
					m.tables.dropped[r.ID] = r
				}
			}
		}
		return nil
	})
}
func (m *databaseState) resolveTable(name string) string {
	m.tables.mu.RLock()
	defer m.tables.mu.RUnlock()
	return m.tables.active[name]
}

// ListTables returns the active table names in lexical order. For large
// databases, use ListTablesPage or IterTables to bound memory usage.
func (s *Database) ListTables(ctx context.Context) ([]string, error) {
	names := make([]string, 0)
	for name, err := range s.IterTables(ctx, TableListOptions{}) {
		if err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, nil
}

func (m *databaseState) tableVisible(name, id string) bool {
	return id != "" && m.resolveTable(name) == id
}
func registerTablesTx(tx *namespaceTxn, names []string) (map[string]string, error) {
	out := map[string]string{}
	for _, name := range names {
		if _, ok := out[name]; ok {
			continue
		}
		i, e := tx.Get([]byte(tableKey(name)))
		if e == nil {
			var r tableRecord
			if e = i.Value(func(b []byte) error { return json.Unmarshal(b, &r) }); e != nil {
				return nil, e
			}
			if r.State == "deleted" {
				if e = tx.Delete([]byte(tableKey(name))); e != nil {
					return nil, e
				}
				if e = tx.Set([]byte(dropKey(r.ID)), mustJSON(r)); e != nil {
					return nil, e
				}
				e = badger.ErrKeyNotFound
			} else {
				out[name] = r.ID
				continue
			}
		}
		if !errors.Is(e, badger.ErrKeyNotFound) {
			return nil, e
		}
		var n uint64
		i, e = tx.Get([]byte("_table_id"))
		if e == nil {
			b, e := i.ValueCopy(nil)
			if e != nil {
				return nil, e
			}
			if len(b) != 8 {
				return nil, ErrInvalidDatabase
			}
			n = binary.BigEndian.Uint64(b)
		} else if !errors.Is(e, badger.ErrKeyNotFound) {
			return nil, e
		}
		if n == math.MaxUint64 {
			return nil, fmt.Errorf("table ID exhausted")
		}
		n++
		id := newInstanceID()
		b, _ := json.Marshal(tableRecord{Name: name, ID: id, State: "active"})
		if e = tx.Set([]byte("_table_id"), binary.BigEndian.AppendUint64(nil, n)); e != nil {
			return nil, e
		}
		if e = tx.Set([]byte(tableKey(name)), b); e != nil {
			return nil, e
		}
		out[name] = id
	}
	return out, nil
}
func (s *Database) DropTable(ctx context.Context, name string) error {
	if s.name == internalDatabaseName {
		return ErrSystemDatabase
	}
	leave, e := s.changes.enter(ctx, true)
	if e != nil {
		return e
	}
	defer leave()
	if e = s.check(ctx); e != nil {
		return e
	}
	if name == "" {
		return invalidArgumentf("table required")
	}
	m := s.state
	m.tables.mu.Lock()
	defer m.tables.mu.Unlock()
	id := m.tables.active[name]
	if id == "" {
		return nil
	}
	r := tableRecord{Name: name, ID: id, State: "deleted"}
	b, _ := json.Marshal(r)
	e = m.meta.update(ctx, func(tx *namespaceTxn) error {
		if e := tx.Delete([]byte(tableKey(name))); e != nil {
			return e
		}
		return tx.Set([]byte(dropKey(id)), b)
	})
	if e != nil {
		return e
	}
	delete(m.tables.active, name)
	m.tables.dropped[id] = r
	s.owner.notify()
	return nil
}
func (s *Database) cleanupDropped(ctx context.Context) (failure error) { return ctx.Err() }

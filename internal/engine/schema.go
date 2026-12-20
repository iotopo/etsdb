package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

var ErrFieldTypeConflict = errors.New("field type conflict")

type FieldSchema struct {
	ID   uint32
	Name string
	Kind point.ValueKind
}

func schemaKey(id string) []byte { return []byte("schema/" + id) }
func (s *Database) Schema(ctx context.Context, table string) ([]FieldSchema, error) {
	if e := s.check(ctx); e != nil {
		return nil, e
	}
	if table == "" {
		return nil, invalidArgumentf("table required")
	}
	return s.state.schemaID(s.state.resolveTable(table))
}
func (m *databaseState) schemaID(id string) ([]FieldSchema, error) {
	var f []FieldSchema
	e := m.meta.View(func(tx *namespaceTxn) error { var e error; f, e = readSchema(tx, id); return e })
	sort.Slice(f, func(i, j int) bool { return f[i].Name < f[j].Name })
	return f, e
}
func readSchema(tx *namespaceTxn, id string) ([]FieldSchema, error) {
	var f []FieldSchema
	i, e := tx.Get(schemaKey(id))
	if errors.Is(e, badger.ErrKeyNotFound) {
		return f, nil
	}
	if e != nil {
		return nil, e
	}
	e = i.Value(func(b []byte) error { return json.Unmarshal(b, &f) })
	return f, e
}
func registerSchemaTx(tx *namespaceTxn, points []*point.Point, ids map[string]string) (map[string]map[string]FieldSchema, error) {
	changed := map[string]bool{}
	schemas := map[string]map[string]FieldSchema{}
	fields := map[string][]FieldSchema{}
	next := map[string]uint32{}
	for name, id := range ids {
		f, e := readSchema(tx, id)
		if e != nil {
			return nil, e
		}
		fields[name] = f
		schemas[name] = map[string]FieldSchema{}
		for _, v := range f {
			schemas[name][v.Name] = v
			next[name] = max(next[name], v.ID)
		}
	}
	for _, p := range points {
		names := make([]string, 0, len(p.Fields))
		for name := range p.Fields {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			v := p.Fields[name]
			if name == "" || name == "time" {
				return nil, invalidArgumentf("invalid field name %q", name)
			}
			if v.Kind == point.KindNull {
				continue
			}
			old, ok := schemas[p.Table][name]
			if ok {
				if old.Kind != v.Kind {
					return nil, fmt.Errorf("%w: %s.%s", ErrFieldTypeConflict, p.Table, name)
				}
				continue
			}
			changed[p.Table] = true
			next[p.Table]++
			if next[p.Table] == 0 {
				return nil, fmt.Errorf("field ID exhausted")
			}
			f := FieldSchema{next[p.Table], name, v.Kind}
			schemas[p.Table][name] = f
			fields[p.Table] = append(fields[p.Table], f)
		}
	}
	for name, f := range fields {
		if !changed[name] {
			continue
		}
		b, e := json.Marshal(f)
		if e != nil {
			return nil, e
		}
		if e = tx.Set(schemaKey(ids[name]), b); e != nil {
			return nil, e
		}
	}
	return schemas, nil
}

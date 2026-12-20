package engine

import (
	"context"
	"testing"

	"github.com/iotopo/etsdb/point"
)

func createTestDatabase(path string, o DatabaseOptions, opts Options) (*Database, error) {
	s, e := openStore(path, opts, modeCreate, false)
	if e != nil {
		return nil, e
	}
	d, e := CreateDatabaseWithPrepare(context.Background(), s, "test", o, nil)
	if e != nil {
		_ = s.Close(context.Background())
	}
	return d, e
}
func openOrCreateTestDatabase(path string, o DatabaseOptions, opts Options) (*Database, error) {
	s, e := openStore(path, opts, modeOpenOrCreate, false)
	if e != nil {
		return nil, e
	}
	d, e := s.createDatabase(context.Background(), "test", o, true)
	if e != nil {
		_ = s.Close(context.Background())
	}
	return d, e
}
func openTestDatabase(path string, opts Options) (*Database, error) {
	s, e := openStore(path, opts, modeOpen, false)
	if e != nil {
		return nil, e
	}
	d, e := LookupDatabase(context.Background(), s, "test")
	if e != nil {
		_ = s.Close(context.Background())
	}
	return d, e
}
func (d *Database) Close(ctx context.Context) error     { return d.owner.Close(ctx) }
func (d *Database) testWindowID(_ int64) (int64, error) { return 0, nil }
func (d *Database) testIDs(_, _ int64) []int64          { return []int64{0} }
func (d *Database) testLease(ctx context.Context, _ int64, _ bool) (*Database, func(), error) {
	return d, func() {}, d.check(ctx)
}
func (m *databaseState) pinWriteTables(names []string) (map[string]string, func(), error) {
	var ids map[string]string
	e := m.meta.Update(func(tx *namespaceTxn) error { var e error; ids, e = registerTablesTx(tx, names); return e })
	if e == nil {
		m.tables.mu.Lock()
		for k, v := range ids {
			m.tables.active[k] = v
		}
		m.tables.mu.Unlock()
	}
	return ids, func() {}, e
}
func (m *databaseState) registerSchema(points []*point.Point, ids map[string]string) error {
	return m.meta.Update(func(tx *namespaceTxn) error { _, e := registerSchemaTx(tx, points, ids); return e })
}
func newSingleTestDatabase(t *testing.T) *Database {
	t.Helper()
	d, e := createTestDatabase(t.TempDir(), DatabaseOptions{}, Options{})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = d.Close(context.Background()) })
	return d
}

func stopTestMaintenance(_ *Database, _ context.Context) error { return nil }

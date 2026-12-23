package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestCreateDatabaseWithPrepareAbort(t *testing.T) {
	s := lifecycleStore(t)
	before, err := s.ListDatabases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var lastID uint64
	for _, info := range before {
		lastID = max(lastID, info.ID)
	}
	reject := errors.New("cannot prepare result")
	called := false
	_, err = CreateDatabaseWithPrepare(t.Context(), s, "app", DatabaseOptions{}, func(info DatabaseInfo) error {
		called = true
		if info.Name != "app" || info.Options.Precision != PrecisionMillisecond || info.Options.Timezone != time.UTC {
			t.Errorf("unnormalized metadata: %+v", info)
		}
		return reject
	})
	if !called || !errors.Is(err, reject) {
		t.Fatal(called, err)
	}
	if _, err := s.Database(t.Context(), "app"); !errors.Is(err, ErrNotExist) {
		t.Fatal(err)
	}
	db, err := s.CreateDatabase(t.Context(), "app", DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if db.ID() != lastID+1 {
		t.Fatalf("aborted creation consumed an ID: %d -> %d", lastID, db.ID())
	}
}

func lifecycleStore(t *testing.T) *Store {
	t.Helper()
	s, e := openStore(t.TempDir(), Options{Compaction: CompactionOptions{Disabled: true}}, modeCreate, false)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}
func mustDatabase(t *testing.T, s *Store, name string) *Database {
	t.Helper()
	d, e := CreateDatabaseWithPrepare(t.Context(), s, name, DatabaseOptions{Precision: PrecisionNanosecond}, nil)
	if e != nil {
		t.Fatal(e)
	}
	return d
}
func TestDatabaseCreateIfNotExistAndIsolation(t *testing.T) {
	s := lifecycleStore(t)
	a := mustDatabase(t, s, "factory")
	b := mustDatabase(t, s, "Factory")
	same, e := s.CreateDatabaseIfNotExist(t.Context(), "factory", DatabaseOptions{Precision: "invalid", Retention: -1})
	if e != nil || same != a {
		t.Fatal(same, e)
	}
	if _, e = s.CreateDatabase(t.Context(), "factory", DatabaseOptions{}); !errors.Is(e, ErrAlreadyExists) {
		t.Fatal(e)
	}
	at := time.Now()
	if e = a.Write(t.Context(), "telemetry", nil, at, map[string]any{"v": 1}); e != nil {
		t.Fatal(e)
	}
	if e = b.Write(t.Context(), "telemetry", nil, at, map[string]any{"v": "separate"}); e != nil {
		t.Fatal(e)
	}
	for _, d := range []*Database{a, b} {
		if e = d.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	av, e := a.Get(t.Context(), "telemetry")
	if e != nil || av.Fields["v"].I != 1 {
		t.Fatal(av, e)
	}
	bv, e := b.Get(t.Context(), "telemetry")
	if e != nil || bv.Fields["v"].S != "separate" {
		t.Fatal(bv, e)
	}
	if a.backend.engine != b.backend.engine || a.backend.engine != s.engine {
		t.Fatal("multiple transaction engines")
	}
	manifests := 0
	e = filepath.WalkDir(s.root, func(path string, d os.DirEntry, e error) error {
		if e == nil && d.Name() == "MANIFEST" {
			manifests++
		}
		return e
	})
	if e != nil || manifests != 1 {
		t.Fatal(manifests, e)
	}
	list, e := s.ListDatabases(t.Context())
	if e != nil || len(list) != 3 || list[0].Name != "Factory" {
		t.Fatal(list, e)
	}
}
func TestConcurrentDatabaseCreateIfNotExist(t *testing.T) {
	s := lifecycleStore(t)
	var wg sync.WaitGroup
	results := make(chan DatabaseHandle, 32)
	errs := make(chan error, 32)
	for i := 0; i < 32; i++ {
		wg.Go(func() {
			d, e := s.CreateDatabaseIfNotExist(t.Context(), "shared", DatabaseOptions{})
			results <- d
			errs <- e
		})
	}
	wg.Wait()
	close(results)
	close(errs)
	var id uint64
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	for d := range results {
		if id == 0 {
			id = d.ID()
		}
		if d.ID() != id {
			t.Fatal("duplicate database")
		}
	}
	for _, name := range []string{"", "bad\nname", string([]byte{255})} {
		if _, e := s.CreateDatabaseIfNotExist(t.Context(), name, DatabaseOptions{}); e == nil {
			t.Fatal(name)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, e := s.CreateDatabaseIfNotExist(ctx, "shared", DatabaseOptions{}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
func TestDatabaseDropResumeAndSameName(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "factory")
	at := time.Now()
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); e != nil {
		t.Fatal(e)
	}
	id := d.ID()
	if e := s.DropDatabase(t.Context(), "factory"); e != nil {
		t.Fatal(e)
	}
	if e := d.Write(t.Context(), "t", nil, at, nil); !errors.Is(e, ErrDatabaseDropped) {
		t.Fatal(e)
	}
	fresh, e := s.CreateDatabase(t.Context(), "factory", DatabaseOptions{})
	if e != nil || fresh.ID() <= id {
		t.Fatal(fresh, e)
	}
	if e = s.engine.View(func(tx *badger.Txn) error { _, e := tx.Get(databaseMetaKey(id)); return e }); e != nil {
		t.Fatal("lost deleted catalog", e)
	}
	root := s.root
	if e = s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	reopened, e := openStore(root, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close(context.Background())
	f, e := reopened.Database(t.Context(), "factory")
	if e != nil || f.ID() != fresh.ID() {
		t.Fatal(f, e)
	}
	if _, e = f.Get(t.Context(), "t"); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}
func TestAtomicMetadataAndCrossWindowBatch(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "atomic")
	at := time.Now().Truncate(time.Hour)
	if e := d.WriteBatch(t.Context(), []Record{{Table: "a", Timestamp: at, Fields: map[string]any{"v": 1}}, {Table: "b", Timestamp: at.Add(3 * time.Hour), Fields: map[string]any{"v": 2}}}); e != nil {
		t.Fatal(e)
	}
	before := d.state.resolveTable("bad")
	if e := d.WriteBatch(t.Context(), []Record{{Table: "bad", Timestamp: at, Fields: map[string]any{"x": 1}}, {Table: "bad", Timestamp: at.Add(time.Hour), Fields: map[string]any{"x": "conflict"}}}); !errors.Is(e, ErrFieldTypeConflict) {
		t.Fatal(e)
	}
	if d.state.resolveTable("bad") != before {
		t.Fatal("failed batch registered a table")
	}
	schema, e := d.Schema(t.Context(), "bad")
	if e != nil || len(schema) != 0 {
		t.Fatal(schema, e)
	}
	// An oversized encoded payload also rolls back schema and table allocation.
	large := string(make([]byte, 2<<20))
	if e = d.Write(t.Context(), "large", nil, at, map[string]any{"x": large}); !errors.Is(e, ErrWriteBatchTooLarge) {
		t.Fatal(e)
	}
	if d.state.resolveTable("large") != "" {
		t.Fatal("oversized batch registered metadata")
	}
}
func TestExactRetentionWatermarkAndBoundary(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "retention")
	now := time.Now().UTC()
	old := now.Add(-2 * time.Hour)
	recent := now.Add(-time.Minute)
	if e := d.WriteBatch(t.Context(), []Record{{Table: "t", Timestamp: old, Fields: map[string]any{"v": 1}}, {Table: "t", Timestamp: recent, Fields: map[string]any{"v": 2}}}); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e := d.SetRetention(t.Context(), time.Hour); e != nil {
		t.Fatal(e)
	}
	n, e := d.Count(t.Context(), &Query{Table: "t"})
	if e != nil || n != 1 {
		t.Fatal(n, e)
	}
	if e = d.SetRetention(t.Context(), 0); e != nil {
		t.Fatal(e)
	}
	n, e = d.Count(t.Context(), &Query{Table: "t"})
	if e != nil || n != 1 {
		t.Fatal("expired rows resurrected", n, e)
	}
	if e = d.Write(t.Context(), "t", nil, old, nil); !errors.Is(e, ErrExpired) {
		t.Fatal(e)
	}
	// Fixed query cutoff includes equality and does not drift while a stream is consumed.
	view := d.queryView()
	cutoff := recent
	view.cutoff = &cutoff
	n, e = view.Count(t.Context(), &Query{Table: "t"})
	if e != nil || n != 1 {
		t.Fatal(n, e)
	}
	if e = d.cleanupExpired(t.Context()); e != nil {
		t.Fatal(e)
	}
	root := s.root
	if e = s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	r, e := openStore(root, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	rd, e := r.Database(t.Context(), "retention")
	if e != nil {
		t.Fatal(e)
	}
	n, e = rd.Count(t.Context(), &Query{Table: "t"})
	if e != nil || n != 1 {
		t.Fatal(n, e)
	}
}
func TestStoreCloseWithAbandonedStream(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "test")
	if e := d.Write(t.Context(), "t", nil, time.Now(), nil); e != nil {
		t.Fatal(e)
	}
	r, e := d.Query(t.Context(), &Query{Table: "t"})
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if _, e = r.Collect(); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
	if _, e = s.CreateDatabaseIfNotExist(t.Context(), "test", DatabaseOptions{}); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}

func TestRetentionBoundaryTaskAndFill(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "boundary")
	at := time.Now().Truncate(time.Hour)
	old := at.Add(time.Minute)
	recent := at.Add(59 * time.Minute)
	if e := d.WriteBatch(t.Context(), []Record{{Table: "t", Timestamp: old, Fields: map[string]any{"n": 1}}, {Table: "t", Timestamp: recent, Fields: map[string]any{"n": 2}}}); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	cutoff := at.Add(30 * time.Minute)
	s.mu.Lock()
	d.record.Floor = cutoff
	s.mu.Unlock()
	if e := d.cleanupExpired(t.Context()); e != nil {
		t.Fatal(e)
	}
	if d.retentionPending.Load() {
		t.Fatal("boundary cleanup did not finish")
	}
	m := testIdentify(d, "t", nil)
	from, to, e := d.rawTimeBounds(nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	var count int
	for _, e := range d.columnSeries(t.Context(), m, from, to, false, nil) {
		if e != nil {
			t.Fatal(e)
		}
		count++
	}
	if count != 1 {
		t.Fatal("boundary rows not physically rewritten", count)
	}
	q := &Query{Table: "t", Since: &at, Until: new(at.Add(time.Hour)), Interval: 10 * time.Minute, Fill: FillNull, Fields: []QueryField{{Name: "n", Aggregate: AggregateCount}}}
	n, e := d.Count(t.Context(), q)
	if e != nil || n != 3 {
		t.Fatal(n, e)
	}
	r, e := d.Query(t.Context(), q)
	if e != nil {
		t.Fatal(e)
	}
	collected, e := r.Collect()
	if e != nil || len(collected.Series) != 1 || len(collected.Series[0].Values) != 3 || collected.Series[0].Values[0][0].T.Before(cutoff) {
		t.Fatal(collected, e)
	}
	q.Until = new(at.Add(20 * time.Minute))
	n, e = d.Count(t.Context(), q)
	if e != nil || n != 0 {
		t.Fatal(n, e)
	}
	r, e = d.Query(t.Context(), q)
	if e != nil {
		t.Fatal(e)
	}
	collected, e = r.Collect()
	if e != nil || len(collected.Series) != 0 {
		t.Fatal(collected, e)
	}
}
func TestRetentionPagedResumeAndTimeIndex(t *testing.T) {
	s := lifecycleStore(t)
	s.opts.Retention.MaxKeys = 1
	d := mustDatabase(t, s, "paged")
	at := time.Now().Add(-24 * time.Hour).Truncate(time.Hour)
	if e := d.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e := d.SetRetention(t.Context(), time.Hour); e != nil {
		t.Fatal(e)
	}
	if e := d.cleanupExpired(t.Context()); e != nil {
		t.Fatal(e)
	}
	if !d.retentionPending.Load() {
		t.Fatal("small-budget pass unexpectedly finished")
	}
	meta := testIdentify(d, "t", nil)
	base := windowBase(meta.Key, windowStart(d.clock.encode(at), d.state.windowTicks))
	var manifest windowManifest
	if e := d.db().View(func(tx *namespaceTxn) error { return getObject(tx, "w/"+base, &manifest) }); e != nil {
		t.Fatal(e)
	}
	if !manifest.Deleting {
		t.Fatal("partially cleaned window was not tombstoned")
	}
	fields, e := d.state.schemaID(meta.TableID)
	if e != nil {
		t.Fatal(e)
	}
	rows := 0
	for _, e := range d.readWindow(t.Context(), meta, "w/"+base, d.clock.encode(at), d.clock.encode(at), false, fields) {
		if e != nil {
			t.Fatal(e)
		}
		rows++
	}
	if rows != 0 {
		t.Fatalf("partially cleaned window returned %d rows", rows)
	}
	if e := d.db().Update(func(tx *namespaceTxn) error { return tx.Set([]byte("q/"+base), nil) }); e != nil {
		t.Fatal(e)
	}
	if e := d.Compact(t.Context()); e != nil {
		t.Fatalf("compaction followed tombstoned window: %v", e)
	}
	root := s.root
	if e := s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	r, e := openStore(root, Options{Retention: RetentionOptions{MaxKeys: 1}}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	rd, e := LookupDatabase(t.Context(), r, "paged")
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 30; i++ {
		if e = rd.cleanupExpired(t.Context()); e != nil {
			t.Fatal(e)
		}
		if !rd.retentionPending.Load() {
			break
		}
	}
	if rd.retentionPending.Load() {
		t.Fatal("task did not resume")
	}
	e = rd.backend.View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for _, p := range []string{"time/", "w/", "meta/", "series/"} {
			it.Seek([]byte(p))
			if it.ValidForPrefix([]byte(p)) {
				t.Fatalf("orphaned prefix %s", p)
			}
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
}

func TestNamespaceIteratorBoundsAndBinaryFamilies(t *testing.T) {
	s := lifecycleStore(t)
	a := mustDatabase(t, s, "a")
	b := mustDatabase(t, s, "b")
	for _, d := range []*Database{a, b} {
		if e := d.backend.Update(func(tx *namespaceTxn) error {
			for _, k := range []string{"meta/a", "meta/b", "w/a/8000000000000000", "_revision_test"} {
				if e := tx.Set([]byte(k), []byte(d.Name())); e != nil {
					return e
				}
			}
			return nil
		}); e != nil {
			t.Fatal(e)
		}
	}
	if e := a.backend.View(func(tx *namespaceTxn) error {
		for _, reverse := range []bool{false, true} {
			opts := badger.DefaultIteratorOptions
			opts.Reverse = reverse
			it := tx.NewIterator(opts)
			n := 0
			for it.Rewind(); it.Valid(); it.Next() {
				value, e := it.Item().ValueCopy(nil)
				if e != nil {
					return e
				}
				if string(value) != "a" {
					t.Fatal("namespace escaped")
				}
				n++
			}
			it.Close()
			if n != 4 {
				t.Fatal("rewind count", reverse, n)
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if e := s.engine.View(func(tx *badger.Txn) error {
		key := append(namespacePrefix(a.ID()), byte(6))
		i, e := tx.Get(append(key, []byte("a")...))
		if e != nil {
			return e
		}
		return i.Value(func(b []byte) error {
			if string(b) != "a" {
				t.Fatal(string(b))
			}
			return nil
		})
	}); e != nil {
		t.Fatal(e)
	}
}
func TestDatabaseCommitFailureDoesNotPublishMetadata(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "atomic")
	injected := errors.New("commit failed")
	s.engine.commit = func(*badger.Txn, uint64) error { return injected }
	if e := d.Write(t.Context(), "new", nil, time.Now(), map[string]any{"n": 1}); !errors.Is(e, injected) {
		t.Fatal(e)
	}
	if d.state.resolveTable("new") != "" {
		t.Fatal("failed commit published table")
	}
	root := s.root
	if e := s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	r, e := openStore(root, Options{}, modeOpen, false)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	rd, e := LookupDatabase(t.Context(), r, "atomic")
	if e != nil {
		t.Fatal(e)
	}
	if rd.state.resolveTable("new") != "" {
		t.Fatal("failed transaction persisted metadata")
	}
	if e = rd.Write(t.Context(), "new", nil, time.Now(), map[string]any{"n": "new type"}); e != nil {
		t.Fatal(e)
	}
}
func TestBackgroundDatabaseCleanupAndPolicyConcurrency(t *testing.T) {
	s, e := Create(t.TempDir(), Options{Retention: RetentionOptions{Interval: time.Millisecond}, Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close(context.Background())
	d := mustDatabase(t, s, "automatic")
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	wg.Go(func() {
		for i := 0; i < 20; i++ {
			if e := d.Write(t.Context(), "t", nil, time.Now(), map[string]any{"n": i}); e != nil {
				errs <- e
				return
			}
		}
		errs <- nil
	})
	wg.Go(func() {
		for i := 0; i < 20; i++ {
			if e := d.SetRetention(t.Context(), time.Hour); e != nil {
				errs <- e
				return
			}
		}
		errs <- nil
	})
	wg.Go(func() {
		for i := 0; i < 20; i++ {
			if _, e := s.CreateDatabaseIfNotExist(t.Context(), "automatic", DatabaseOptions{}); e != nil {
				errs <- e
				return
			}
			r, e := d.Query(t.Context(), &Query{Table: "t"})
			if e != nil {
				errs <- e
				return
			}
			if _, e = r.Collect(); e != nil {
				errs <- e
				return
			}
		}
		errs <- nil
	})
	wg.Wait()
	for i := 0; i < 3; i++ {
		if e := <-errs; e != nil {
			t.Fatal(e)
		}
	}
	if e = s.DropDatabase(t.Context(), "automatic"); e != nil {
		t.Fatal(e)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		list, e := s.ListDatabases(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		if len(list) == 1 && list[0].System {
			if s.MaintenanceStats().DatabaseCleanup.DeletedKeys != 0 {
				t.Fatal("soft deletion reclaimed keys")
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("background cleanup did not finish")
}

func TestPublicStoreOpenAndDatabasePersistence(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	if _, e := Open(root, Options{}); !errors.Is(e, ErrNotExist) {
		t.Fatal(e)
	}
	s, e := Create(root, Options{})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = Open(root, Options{}); e == nil {
		t.Fatal("concurrent directory open succeeded")
	}
	d, e := s.CreateDatabaseIfNotExist(t.Context(), "factory", DatabaseOptions{Precision: PrecisionMillisecond, CompressionWindow: time.Minute})
	if e != nil {
		t.Fatal(e)
	}
	id := d.ID()
	if e = s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if _, e = Create(root, Options{}); !errors.Is(e, ErrAlreadyExists) {
		t.Fatal(e)
	}
	r, e := OpenOrCreate(root, Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close(context.Background())
	rd, e := r.CreateDatabaseIfNotExist(t.Context(), "factory", DatabaseOptions{Precision: PrecisionSecond, Retention: -1})
	if e != nil || rd.ID() != id || rd.TimestampResolution() != time.Millisecond || rd.CompressionWindow() != time.Minute {
		t.Fatal(rd, e)
	}
}

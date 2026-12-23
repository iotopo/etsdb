package engine

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

var (
	ErrAlreadyExists    = errors.New("object already exists")
	ErrNotExist         = errors.New("object does not exist")
	ErrInvalidDatabase  = errors.New("invalid database metadata")
	ErrClosed           = errors.New("store is closed")
	ErrDatabaseDeleting = errors.New("database is being deleted")
	ErrDatabaseDropped  = errors.New("database handle is no longer valid")
	ErrExpired          = errors.New("sample is outside retention")
	ErrConfigMismatch   = errors.New("storage format mismatch")
)

const storageVersion = 9

// StorageFormatVersion reports the on-disk format expected by this build.
func StorageFormatVersion() int { return int(storageVersion) }

type openMode int

const (
	modeCreate openMode = iota
	modeOpen
	modeOpenOrCreate
)

type DatabaseInfo struct {
	ID            uint64
	Name          string
	Options       DatabaseOptions
	State         string
	ExpiredBefore time.Time
	System        bool
}
type databaseRecord struct {
	ID       uint64
	Name     string
	Options  DatabaseOptions
	State    string
	Instance string
	System   bool
	Floor    time.Time
}

// Store is a stable handle owning the active Badger generation and logical databases.
type Store struct {
	life *storeLifecycle

	workersRunning bool

	redirect        atomic.Pointer[Store]
	home            string
	businessBlocked atomic.Bool
	roleMu          sync.Mutex

	monitoring    *monitoringState
	engine        *badgerDB
	root          string
	opts          Options
	logger        logger.Logger
	mu            sync.Mutex
	databases     map[string]*Database
	closed        bool
	closedFlag    atomic.Bool
	changes       changeGate
	compactionMu  sync.Mutex
	cache         columnCache
	ctx           context.Context
	cancel        context.CancelFunc
	done          chan struct{}
	wake          chan struct{}
	backup        *backupTask
	restore       *databaseRestoreTask // protected by mu
	closeMu       sync.Mutex
	next          int
	maintenanceMu sync.Mutex
	maintenance   MaintenanceStats
}

// Database is a concurrency-safe handle bound to one immutable namespace ID.
// Its Store owns the engine and must outlive the handle.
type Database struct {
	metrics          *operationMetrics
	owner            *Store
	id               uint64
	name             string
	record           databaseRecord
	backend          *namespaceDB
	state            *databaseState
	columns          *columnState
	clock            timestampCodec
	location         *time.Location
	changes          *changeGate
	maintenanceMu    sync.Mutex
	maintenance      MaintenanceStats
	retentionNanos   atomic.Int64
	observed         atomic.Int64
	retentionPending atomic.Bool
	cutoff           *time.Time
	kv               kvStore
	indexStore       indexStore
}

type databaseState struct {
	deletePending  atomic.Bool
	tables         tableCatalog
	meta           *namespaceDB
	cache          *columnCache
	windowTicks    int64
	compact        CompactionOptions
	compactionHook func(string)
}

func badgerOptions(path string, log logger.Logger) badger.Options {
	return (Options{}).badgerOptions(path, log)
}

// All engine opens, including private replication builds, share these defaults
// and runtime overrides. Callers validate opts before creating an engine.
func (opts Options) badgerOptions(path string, log logger.Logger) badger.Options {
	bo := badger.DefaultOptions(path).WithLogger(log).
		WithMemTableSize(16 << 20).WithNumMemtables(2).
		WithBlockCacheSize(8 << 20).WithIndexCacheSize(4 << 20).
		WithValueLogFileSize(64 << 20).WithValueThreshold(1 << 20)
	if opts.MemTableBytes != 0 {
		bo = bo.WithMemTableSize(opts.MemTableBytes)
	}
	if opts.NumMemtables != 0 {
		bo = bo.WithNumMemtables(opts.NumMemtables)
	}
	if opts.BlockCacheBytes != 0 {
		bo = bo.WithBlockCacheSize(opts.BlockCacheBytes)
	}
	if opts.IndexCacheBytes != 0 {
		bo = bo.WithIndexCacheSize(opts.IndexCacheBytes)
	}
	if opts.ValueLogFileBytes != 0 {
		bo = bo.WithValueLogFileSize(opts.ValueLogFileBytes)
	}
	if opts.ValueThresholdBytes != 0 {
		bo = bo.WithValueThreshold(opts.ValueThresholdBytes)
	}
	return bo
}
func databaseNameKey(name string) []byte {
	b := binary.BigEndian.AppendUint16([]byte{2}, uint16(len(name)))
	return append(b, name...)
}
func databaseMetaKey(id uint64) []byte { return binary.BigEndian.AppendUint64([]byte{3}, id) }
func validDatabaseName(name string) error {
	if len(name) == 0 || len(name) > 255 || !utf8.ValidString(name) {
		return invalidArgumentf("database name must be 1-255 UTF-8 bytes")
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return invalidArgumentf("database name contains control character")
		}
	}
	return nil
}
func normalizeDatabaseOptions(o DatabaseOptions) (DatabaseOptions, error) {
	if o.Timezone == nil {
		o.Timezone = time.UTC
	}
	if o.Precision == "" {
		o.Precision = PrecisionMillisecond
	}
	if o.CompressionWindow == 0 {
		o.CompressionWindow = time.Hour
	}
	return o, invalidArgument(o.Validate())
}
func openStore(path string, opts Options, mode openMode, maintenance bool) (*Store, error) {
	if db, handled, err := openManagedPath(path, opts, mode, maintenance); handled {
		return db, err
	}
	return openStoreContext(context.Background(), path, opts, mode, maintenance)
}

// Backup/restore also cancel startup recovery; an ordinary open has no context.
func openStoreContext(openCtx context.Context, path string, opts Options, mode openMode, maintenance bool) (*Store, error) {
	return openStoreContextMonitoring(openCtx, path, opts, mode, maintenance, true)
}
func openStoreContextMonitoring(openCtx context.Context, path string, opts Options, mode openMode, maintenance, bootstrap bool) (*Store, error) {
	opts = opts.copy()
	if e := openCtx.Err(); e != nil {
		return nil, e
	}
	if e := opts.Validate(); e != nil {
		return nil, e
	}
	if path == "" {
		return nil, fmt.Errorf("store path required")
	}
	root, e := filepath.Abs(path)
	if e != nil {
		return nil, e
	}
	if mode == modeOpen {
		if _, e = os.Stat(filepath.Join(root, "MANIFEST")); os.IsNotExist(e) {
			return nil, ErrNotExist
		} else if e != nil {
			return nil, e
		}
	}
	log := opts.Logger
	if log == nil {
		log = logger.NopLogger{}
	}
	bo := opts.badgerOptions(root, log).WithSyncWrites(opts.SyncWrites == nil || *opts.SyncWrites)
	engine, e := openBadgerDB(bo)
	if e != nil {
		return nil, e
	}
	ok := false
	defer func() {
		if !ok {
			_ = engine.Close()
		}
	}()
	// Restore the durable replication retention pin before any bootstrap write
	// or maintenance worker can advance Badger's discard watermark. This lives
	// beside the engine so it does not become replicated user data.
	if pin, pinErr := os.ReadFile(filepath.Join(root, "replication.floor")); pinErr == nil {
		if len(pin) != 8 {
			return nil, ErrInvalidDatabase
		}
		if e = engine.setReplicationFloor(decodeUint64(pin)); e != nil {
			return nil, e
		}
	} else if !errors.Is(pinErr, os.ErrNotExist) {
		return nil, pinErr
	}
	validateFormat := func(tx *badger.Txn) error {
		i, e := tx.Get([]byte{1})
		if errors.Is(e, badger.ErrKeyNotFound) {
			if mode == modeOpen {
				return fmt.Errorf("storage format marker key=01 is missing: %w", ErrInvalidDatabase)
			}
			it := tx.NewIterator(badger.DefaultIteratorOptions)
			defer it.Close()
			it.Rewind()
			if it.Valid() {
				return fmt.Errorf("storage format marker key=01 is missing from a non-empty store: %w", ErrInvalidDatabase)
			}
			return tx.Set([]byte{1}, []byte{storageVersion})
		}
		if e != nil {
			return e
		}
		b, e := i.ValueCopy(nil)
		if e != nil {
			return e
		}
		if len(b) != 1 || b[0] != storageVersion {
			return ErrConfigMismatch
		}
		if mode == modeCreate {
			return ErrAlreadyExists
		}
		return nil
	}
	if mode == modeOpen {
		e = engine.view(openCtx, validateFormat)
	} else {
		e = engine.update(openCtx, validateFormat)
	}
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Store{life: &storeLifecycle{}, engine: engine, root: root, opts: opts, logger: log, databases: map[string]*Database{}, ctx: ctx, cancel: cancel, done: make(chan struct{}), wake: make(chan struct{}, 1)}
	s.cache.limit = compactionDefaults(opts.Compaction).CacheBytes
	// An interrupted native interval can contain a partial catalog. Keep it
	// completely inaccessible until the verified apply journal is replayed.
	if partial, _ := openCtx.Value(replicationPartialOpenKey{}).(bool); partial {
		s.businessBlocked.Store(true)
		if e = s.initMonitoring(openCtx, false); e != nil {
			return nil, e
		}
		s.engine.replicationApplying.Store(true)
		close(s.monitoring.done)
		close(s.done)
		ok = true
		return s, nil
	}
	e = engine.view(openCtx, func(tx *badger.Txn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek([]byte{3}); it.ValidForPrefix([]byte{3}); it.Next() {
			var r databaseRecord
			if e := it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &r) }); e != nil {
				return e
			}
			if (r.System && r.Name != internalDatabaseName) || r.ID == 0 || validDatabaseName(r.Name) != nil || (r.State != "active" && r.State != "deleted" && r.State != "deleting") || string(it.Item().Key()) != string(databaseMetaKey(r.ID)) {
				return ErrInvalidDatabase
			}
			if r.State != "active" && r.State != "deleting" {
				continue
			}
			if s.databases[r.Name] != nil {
				return ErrInvalidDatabase
			}
			d, e := s.newDatabase(r)
			if e != nil {
				return e
			}
			s.databases[r.Name] = d
		}
		return nil
	})
	if e != nil {
		cancel()
		return nil, e
	}
	if e = s.validateCatalog(); e != nil {
		cancel()
		return nil, e
	}
	for _, d := range s.databases {
		if e = openCtx.Err(); e != nil {
			cancel()
			return nil, e
		}
		if e = d.state.loadTables(); e != nil {
			cancel()
			return nil, e
		}
		var pending sampleDeleteTask
		if e = d.db().View(func(tx *namespaceTxn) error {
			e := getObject(tx, "_sample_delete_task", &pending)
			if errors.Is(e, badger.ErrKeyNotFound) {
				return nil
			}
			return e
		}); e != nil {
			cancel()
			return nil, e
		}
		if pending.TableID != "" {
			d.state.deletePending.Store(true)
			if bootstrap {
				leave, e := d.changes.enter(openCtx, true)
				if e != nil {
					cancel()
					return nil, e
				}
				e = d.resumeSampleDelete(openCtx)
				leave()
				if e != nil {
					cancel()
					return nil, e
				}
			}
		}
		if bootstrap && d.record.State == "active" {
			if e = d.recoverColumnJobs(openCtx); e != nil {
				cancel()
				return nil, e
			}
		}
	}
	if e = s.initMonitoring(openCtx, bootstrap); e != nil {
		cancel()
		return nil, e
	}
	s.workersRunning = maintenance
	if maintenance {
		go s.runMonitoring()
		go s.runMaintenance()
	} else {
		close(s.done)
		close(s.monitoring.done)
	}
	ok = true
	return s, nil
}
func (s *Store) newDatabase(r databaseRecord) (*Database, error) {
	loc := r.Options.Timezone
	if loc == nil {
		loc = time.UTC
	}
	r.Options.Timezone = loc
	clock, e := newTimestampCodec(r.Options.Precision)
	if e != nil {
		return nil, e
	}
	if e = r.Options.Validate(); e != nil {
		return nil, e
	}
	if r.Options.CompressionWindow <= 0 {
		return nil, ErrInvalidDatabase
	}
	d := &Database{owner: s, id: r.ID, name: r.Name, record: r, clock: clock, location: loc, metrics: &operationMetrics{}, columns: &columnState{}, changes: &changeGate{parent: &s.changes}}
	d.retentionNanos.Store(int64(r.Options.Retention))
	d.observed.Store(math.MinInt64)
	d.backend = &namespaceDB{engine: s.engine, prefix: namespacePrefix(r.ID), database: d}
	m := &databaseState{meta: d.backend, cache: &s.cache, windowTicks: int64(r.Options.CompressionWindow / clock.unit), compact: compactionDefaults(s.opts.Compaction)}
	d.state = m
	d.kv = newbadgerKVStore(d.backend)
	d.indexStore = newbadgerIndexStore(d.backend)
	return d, nil
}

// CreateDatabase creates a named logical database; an existing name is an error.
func (s *Store) CreateDatabase(ctx context.Context, name string, o DatabaseOptions) (DatabaseHandle, error) {
	db, err := CreateDatabaseWithPrepare(ctx, s, name, o, nil)
	if err != nil {
		return nil, err
	}
	return db, nil
}

// CreateDatabaseWithPrepare creates a database after prepare accepts its final
// metadata. An error from prepare aborts creation without consuming an ID.
// The callback runs with the creation transaction and Store mutex held; it must
// not call back into the Store or perform blocking work. A nil callback is allowed.
func CreateDatabaseWithPrepare(ctx context.Context, s *Store, name string, o DatabaseOptions, prepare func(DatabaseInfo) error) (*Database, error) {
	s = s.replicationCurrent()
	if name == internalDatabaseName {
		return nil, ErrSystemDatabase
	}
	return s.createDatabasePrepared(ctx, name, o, false, prepare)
}

// CreateDatabaseIfNotExist returns an active database or atomically creates it.
// Options are only validated and used on creation; persisted options otherwise win.
func (s *Store) CreateDatabaseIfNotExist(ctx context.Context, name string, o DatabaseOptions) (DatabaseHandle, error) {
	s = s.replicationCurrent()
	if name == internalDatabaseName {
		return nil, ErrSystemDatabase
	}
	db, err := s.createDatabase(ctx, name, o, true)
	if err != nil {
		return nil, err
	}
	return db, nil
}
func (s *Store) createDatabase(ctx context.Context, name string, o DatabaseOptions, existing bool) (*Database, error) {
	return s.createDatabasePrepared(ctx, name, o, existing, nil)
}

func (s *Store) createDatabasePrepared(ctx context.Context, name string, o DatabaseOptions, existing bool, prepare func(DatabaseInfo) error) (*Database, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if e := validDatabaseName(name); e != nil {
		return nil, e
	}
	leave, e := s.changes.enter(ctx, true)
	if e != nil {
		return nil, e
	}
	defer leave()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.life.closed.Load() {
		return nil, ErrClosed
	}
	if s.businessBlocked.Load() {
		return nil, ErrReplicaAccess
	}
	if s.closed {
		return nil, ErrClosed
	}
	if d := s.databases[name]; d != nil {
		if d.record.State == "deleted" {
			return nil, ErrDatabaseDeleting
		}
		if existing {
			return d, nil
		}
		return nil, ErrAlreadyExists
	}
	if s.restore != nil && s.restore.name == name {
		return nil, ErrAlreadyExists
	}
	o, e = normalizeDatabaseOptions(o)
	if e != nil {
		return nil, e
	}
	r := databaseRecord{Name: name, Options: o, State: "active", Instance: newInstanceID()}
	e = s.engine.update(ctx, func(tx *badger.Txn) error {
		var n uint64
		i, e := tx.Get([]byte{4})
		if e == nil {
			b, e := i.ValueCopy(nil)
			if e != nil {
				return e
			}
			if len(b) != 8 {
				return ErrInvalidDatabase
			}
			n = binary.BigEndian.Uint64(b)
		} else if !errors.Is(e, badger.ErrKeyNotFound) {
			return e
		}
		if n == math.MaxUint64 {
			return fmt.Errorf("database ID exhausted")
		}
		r.ID = n + 1
		s.logger.Infof("catalog create: begin name=%q id=%d previous_sequence=%d", name, r.ID, n)
		if prepare != nil {
			if err := prepare(DatabaseInfo{ID: r.ID, Name: r.Name, Options: r.Options, State: r.State, ExpiredBefore: r.Floor, System: r.System}); err != nil {
				return err
			}
		}
		b, e := json.Marshal(r)
		if e != nil {
			return e
		}
		if e = tx.Set([]byte{4}, binary.BigEndian.AppendUint64(nil, r.ID)); e != nil {
			return fmt.Errorf("catalog create: stage sequence id=%d: %w", r.ID, e)
		}
		if e = tx.Set(databaseNameKey(name), binary.BigEndian.AppendUint64(nil, r.ID)); e != nil {
			return fmt.Errorf("catalog create: stage name index name=%q id=%d: %w", name, r.ID, e)
		}
		if e = tx.Set(databaseMetaKey(r.ID), b); e != nil {
			return fmt.Errorf("catalog create: stage database record name=%q id=%d: %w", name, r.ID, e)
		}
		return nil
	})
	if e != nil {
		s.logger.Errorf("catalog create: transaction failed name=%q id=%d: %v", name, r.ID, e)
		return nil, e
	}
	s.logger.Infof("catalog create: committed name=%q id=%d", name, r.ID)
	d, e := s.newDatabase(r)
	if e != nil {
		return nil, e
	}
	d.state.tables.active = map[string]string{}
	d.state.tables.dropped = map[string]tableRecord{}
	s.databases[name] = d
	s.notify()
	return d, nil
}

// Database returns an existing active namespace without creating it.
func (s *Store) Database(ctx context.Context, name string) (DatabaseHandle, error) {
	db, err := LookupDatabase(ctx, s, name)
	if err != nil {
		return nil, err
	}
	return db, nil
}

// LookupDatabase returns an engine handle for adapters that need internal operations.
func LookupDatabase(ctx context.Context, s *Store, name string) (*Database, error) {
	s = s.replicationCurrent()
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if e := validDatabaseName(name); e != nil {
		return nil, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.life.closed.Load() {
		return nil, ErrClosed
	}
	if s.businessBlocked.Load() {
		return nil, ErrReplicaAccess
	}
	if s.closed {
		return nil, ErrClosed
	}
	d := s.databases[name]
	if d == nil {
		return nil, ErrNotExist
	}
	if d.record.State != "active" {
		return nil, ErrDatabaseDeleting
	}
	return d, nil
}

// ListDatabases lists active and deleting databases in name order.
func (s *Store) ListDatabases(ctx context.Context) ([]DatabaseInfo, error) {
	s = s.replicationCurrent()
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.life.closed.Load() {
		return nil, ErrClosed
	}
	if s.businessBlocked.Load() {
		return nil, ErrReplicaAccess
	}
	if s.closed {
		return nil, ErrClosed
	}
	out := make([]DatabaseInfo, 0, len(s.databases))
	for _, d := range s.databases {
		if d.record.State == "active" {
			r := d.record
			out = append(out, DatabaseInfo{ID: r.ID, Name: r.Name, Options: r.Options, State: r.State, ExpiredBefore: r.Floor, System: r.System})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}
func (d *Database) check(ctx context.Context) error {
	if d.state.deletePending.Load() {
		return ErrDeleteInProgress
	}
	return d.checkBase(ctx)
}
func (d *Database) checkBase(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if d.owner.life.closed.Load() {
		return ErrClosed
	}
	if d.owner.redirect.Load() != nil {
		return ErrStaleGeneration
	}
	if d.owner.businessBlocked.Load() && ctx.Value(replicationAccessKey{}) != true {
		return ErrReplicaAccess
	}
	if d.owner.closedFlag.Load() {
		return ErrClosed
	}
	d.owner.mu.Lock()
	defer d.owner.mu.Unlock()
	live := d.owner.databases[d.name]
	if live == nil || live.record.ID != d.id {
		return ErrDatabaseDropped
	}
	if live.record.State == "deleted" {
		return ErrDatabaseDropped
	}
	if live.record.State != "active" {
		return ErrDatabaseDeleting
	}
	return nil
}
func (d *Database) Name() string { return d.name }
func (d *Database) ID() uint64   { return d.id }

// InstanceID returns the immutable identity of this database incarnation.
func (d *Database) InstanceID() string { return d.record.Instance }
func (d *Database) CompressionWindow() time.Duration {
	return time.Duration(d.state.windowTicks) * d.clock.unit
}
func (s *Store) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// DropDatabase hides a namespace and schedules resumable cleanup.
// Its name remains occupied until cleanup completes.
func (s *Store) DropDatabase(ctx context.Context, name string) error {
	s = s.replicationCurrent()
	if name == internalDatabaseName {
		return ErrSystemDatabase
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	if e := validDatabaseName(name); e != nil {
		return e
	}
	leave, e := s.changes.enter(ctx, true)
	if e != nil {
		return e
	}
	defer leave()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.life.closed.Load() {
		return ErrClosed
	}
	if s.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	if s.closed {
		return ErrClosed
	}
	d := s.databases[name]
	if d == nil || d.record.State == "deleted" {
		return nil
	}
	r := d.record
	r.State = "deleted"
	b, _ := json.Marshal(r)
	if e = s.engine.update(ctx, func(tx *badger.Txn) error {
		if e := tx.Delete(databaseNameKey(name)); e != nil {
			return e
		}
		return tx.Set(databaseMetaKey(r.ID), b)
	}); e != nil {
		return e
	}
	d.record = r
	delete(s.databases, name)
	s.notify()
	return nil
}

// Close rejects new operations, cancels maintenance and backup, and closes Badger.
// A timeout can be retried with another context.
func (s *Store) Close(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := lockLifecycle(ctx, s.life); err != nil {
		return err
	}
	defer s.life.mu.Unlock()
	s.life.closed.Store(true)
	return s.replicationCurrent().closeGeneration(ctx)
}
func (s *Store) closeGeneration(ctx context.Context) error {
	s = s.replicationCurrent()
	s.roleMu.Lock()
	defer s.roleMu.Unlock()
	if e := ctx.Err(); e != nil {
		return e
	}
	for !s.closeMu.TryLock() {
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	defer s.closeMu.Unlock()
	s.mu.Lock()
	s.closed = true
	s.closedFlag.Store(true)
	s.cancel()
	restore := s.restore
	task := s.backup
	if task != nil {
		task.cancel()
	}
	s.mu.Unlock()
	select {
	case <-s.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	if s.monitoring != nil {
		select {
		case <-s.monitoring.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if task != nil {
		select {
		case <-task.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if e := restore.wait(ctx); e != nil {
		return e
	}
	leave, e := s.changes.enter(ctx, true)
	if e != nil {
		return e
	}
	defer leave()
	return s.engine.CloseContext(ctx)
}

func (s *Store) validateCatalog() error {
	return s.engine.View(func(tx *badger.Txn) error {
		var sequence uint64
		sequencePresent := true
		i, e := tx.Get([]byte{4})
		if e == nil {
			b, e := i.ValueCopy(nil)
			if e != nil {
				return e
			}
			if len(b) != 8 {
				s.logger.Errorf("catalog open: invalid database ID sequence key=04 value_length=%d", len(b))
				return ErrInvalidDatabase
			}
			sequence = decodeUint64(b)
		} else if errors.Is(e, badger.ErrKeyNotFound) {
			sequencePresent = false
		} else {
			return e
		}
		ids := map[uint64]bool{}
		activeNames := map[string]bool{}
		itAll := tx.NewIterator(badger.DefaultIteratorOptions)
		defer itAll.Close()
		for itAll.Seek([]byte{3}); itAll.ValidForPrefix([]byte{3}); itAll.Next() {
			var r databaseRecord
			if e := itAll.Item().Value(func(b []byte) error { return json.Unmarshal(b, &r) }); e != nil {
				return e
			}
			if r.ID == 0 || (sequencePresent && r.ID > sequence) || (r.State != "active" && r.State != "deleted" && r.State != "deleting") {
				return ErrInvalidDatabase
			}
			if !sequencePresent {
				s.logger.Errorf("catalog open: database ID sequence key=04 is missing")
				return ErrInvalidDatabase
			}
			if r.State == "active" {
				if activeNames[r.Name] {
					return ErrInvalidDatabase
				}
				activeNames[r.Name] = true
			}
			ids[r.ID] = true
		}
		for name, d := range s.databases {
			if d.ID() > sequence || !ids[d.ID()] {
				return ErrInvalidDatabase
			}
			i, e := tx.Get(databaseNameKey(name))
			if e != nil {
				return ErrInvalidDatabase
			}
			b, e := i.ValueCopy(nil)
			if e != nil {
				return e
			}
			if len(b) != 8 || decodeUint64(b) != d.ID() {
				return ErrInvalidDatabase
			}
		}
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		count := 0
		for it.Seek([]byte{2}); it.ValidForPrefix([]byte{2}); it.Next() {
			count++
		}
		activeCount := 0
		for range activeNames {
			activeCount++
		}
		if count != activeCount {
			return ErrInvalidDatabase
		}
		return nil
	})
}

func newInstanceID() string { return fmt.Sprintf("%x", rand.Text()) }

// Info returns a consistent metadata snapshot for this database incarnation.
// A dropped or superseded handle returns an error instead of another database's metadata.
func (d *Database) Info(ctx context.Context) (DatabaseInfo, error) {
	if err := d.checkBase(ctx); err != nil {
		return DatabaseInfo{}, err
	}
	d.owner.mu.Lock()
	defer d.owner.mu.Unlock()
	if d.owner.databases[d.name] != d || d.record.State != "active" {
		return DatabaseInfo{}, ErrDatabaseDropped
	}
	r := d.record
	return DatabaseInfo{ID: r.ID, Name: r.Name, Options: r.Options, State: r.State, ExpiredBefore: r.Floor, System: r.System}, nil
}

package etsdb

import (
	"context"

	"github.com/iotopo/etsdb/internal/engine"
)

// Store owns the active storage generation and its logical databases.
// Use Create, Open, or OpenOrCreate to obtain a Store.
type Store interface {
	BackupStore(ctx context.Context, dir string) (*BackupInfo, error)
	// A timed-out Close can be retried with a fresh context.
	Close(ctx context.Context) error
	CreateDatabase(ctx context.Context, name string, opts DatabaseOptions) (Database, error)
	// Existing databases keep their persisted options.
	CreateDatabaseIfNotExist(ctx context.Context, name string, opts DatabaseOptions) (Database, error)
	// Database looks up an existing database. Reopen the handle after ErrStaleGeneration.
	Database(ctx context.Context, name string) (Database, error)
	DropDatabase(ctx context.Context, name string) error
	ListDatabases(ctx context.Context) ([]DatabaseInfo, error)
	MaintenanceStats() MaintenanceStats
	MonitoringConfig() MonitoringConfig
	// Restore imports a single-database backup into a new logical database.
	Restore(ctx context.Context, backupPath, database string, opts RestoreOptions) (*BackupInfo, error)
	// RootPath stays stable when replication replaces the active generation.
	RootPath() string
	SetMonitoringConfig(ctx context.Context, cfg MonitoringConfig) error
	Stats() StoreStats
	StorageStats(ctx context.Context) (StorageStats, error)
}

// Verify at compile time that *engine.Store implements Store without creating an instance.
var _ Store = (*engine.Store)(nil)

type (
	Options              = engine.Options
	MonitoringConfig     = engine.MonitoringConfig
	StoreStats           = engine.StoreStats
	DatabaseStats        = engine.DatabaseStats
	StorageStats         = engine.StorageStats
	DatabaseStorageStats = engine.DatabaseStorageStats
	MonitorStats         = engine.MonitorStats
	OperationStats       = engine.OperationStats
	LatencyStats         = engine.LatencyStats
	MaintenanceStats     = engine.MaintenanceStats
	CompactionOptions    = engine.CompactionOptions
	CompactionPhases     = engine.CompactionPhases
	CompactionStats      = engine.CompactionStats
	CacheStats           = engine.CacheStats
	CapacityStats        = engine.CapacityStats
	TableCleanupStats    = engine.TableCleanupStats
	ValueLogGCConfig     = engine.ValueLogGCConfig
	ValueLogGCStats      = engine.ValueLogGCStats
)

// Create initializes a new Store at path.
func Create(path string, opts Options) (Store, error) {
	store, err := engine.Create(path, opts)
	if err != nil {
		return nil, err
	}
	return store, nil
}

// Open opens an existing Store at path.
func Open(path string, opts Options) (Store, error) {
	store, err := engine.Open(path, opts)
	if err != nil {
		return nil, err
	}
	return store, nil
}

// OpenOrCreate opens the Store at path, creating it if needed.
func OpenOrCreate(path string, opts Options) (Store, error) {
	store, err := engine.OpenOrCreate(path, opts)
	if err != nil {
		return nil, err
	}
	return store, nil
}

// StorageFormatVersion reports the on-disk format expected by this build.
func StorageFormatVersion() int { return engine.StorageFormatVersion() }

// DefaultMonitoringConfig returns the default Store monitoring settings.
func DefaultMonitoringConfig() MonitoringConfig { return engine.DefaultMonitoringConfig() }

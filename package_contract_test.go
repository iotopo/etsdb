package etsdb_test

import (
	"context"
	"iter"
	"reflect"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/point"
)

// Compile these signatures using only the public import paths.
var _ func(ctx context.Context, source, path, database string, opts etsdb.BackupOptions) (*etsdb.BackupInfo, error) = etsdb.BackupOffline
var _ func(path string, opts etsdb.Options) (etsdb.Store, error) = etsdb.Create
var _ func() etsdb.MonitoringConfig = etsdb.DefaultMonitoringConfig
var _ func() etsdb.RetentionOptions = etsdb.DefaultRetentionOptions
var _ func(ctx context.Context, path string) (*etsdb.BackupInfo, error) = etsdb.InspectBackup
var _ func(name string) (*time.Location, error) = etsdb.LoadTimezone
var _ func(path string, opts etsdb.Options) (etsdb.Store, error) = etsdb.Open
var _ func(path string, opts etsdb.Options) (etsdb.Store, error) = etsdb.OpenOrCreate
var _ func(value string) (time.Duration, error) = etsdb.ParseInterval
var _ func(ctx context.Context, backupDir, targetDir string) (*etsdb.BackupInfo, error) = etsdb.Restore
var _ func() int = etsdb.StorageFormatVersion
var _ func(ctx context.Context, path string) error = etsdb.VerifyBackup

type publicStore interface {
	BackupStore(ctx context.Context, dir string) (*etsdb.BackupInfo, error)
	Close(ctx context.Context) error
	CreateDatabase(ctx context.Context, name string, opts etsdb.DatabaseOptions) (etsdb.Database, error)
	CreateDatabaseIfNotExist(ctx context.Context, name string, opts etsdb.DatabaseOptions) (etsdb.Database, error)
	Database(ctx context.Context, name string) (etsdb.Database, error)
	DropDatabase(ctx context.Context, name string) error
	ListDatabases(ctx context.Context) ([]etsdb.DatabaseInfo, error)
	MaintenanceStats() etsdb.MaintenanceStats
	MonitoringConfig() etsdb.MonitoringConfig
	Restore(ctx context.Context, backupPath, database string, opts etsdb.RestoreOptions) (*etsdb.BackupInfo, error)
	RootPath() string
	SetMonitoringConfig(ctx context.Context, cfg etsdb.MonitoringConfig) error
	Stats() etsdb.StoreStats
	StorageStats(ctx context.Context) (etsdb.StorageStats, error)
}

var _ publicStore = (etsdb.Store)(nil)

type publicDatabase interface {
	Backup(ctx context.Context, path string, opts etsdb.BackupOptions) (*etsdb.BackupInfo, error)
	Compact(ctx context.Context) error
	CompressionWindow() time.Duration
	Count(ctx context.Context, q *etsdb.Query) (n int64, err error)
	Delete(ctx context.Context, opts etsdb.DeleteOptions) error
	DropTable(ctx context.Context, name string) error
	Get(ctx context.Context, table string, tags ...map[string]string) (*point.Point, error)
	GetAt(ctx context.Context, table string, at time.Time, tags ...map[string]string) (*point.Point, error)
	ID() uint64
	Info(ctx context.Context) (etsdb.DatabaseInfo, error)
	InstanceID() string
	IterTables(ctx context.Context, opts etsdb.TableListOptions) iter.Seq2[string, error]
	ListTables(ctx context.Context) ([]string, error)
	ListTablesPage(ctx context.Context, opts etsdb.TableListOptions) (page etsdb.TableListPage, err error)
	Location() *time.Location
	MaintenanceStats() etsdb.MaintenanceStats
	Name() string
	ParseTime(layout, value string) (time.Time, error)
	Query(ctx context.Context, q *etsdb.Query) (*etsdb.Result, error)
	Retention() time.Duration
	Schema(ctx context.Context, table string) ([]etsdb.FieldSchema, error)
	SetRetention(ctx context.Context, retention time.Duration) error
	Stats() etsdb.DatabaseStats
	TimestampPrecision() etsdb.TimestampPrecision
	TimestampResolution() time.Duration
	Truncate(ctx context.Context, options ...etsdb.TruncateOptions) error
	Write(ctx context.Context, table string, tags map[string]string, ts time.Time, fields map[string]any) error
	WriteBatch(ctx context.Context, records []etsdb.Record) error
}

var _ publicDatabase = (etsdb.Database)(nil)

// The interface assignments check signatures. This test rejects extra methods.
func TestPublicMethodSets(t *testing.T) {
	for _, pair := range [][2]reflect.Type{
		{reflect.TypeFor[etsdb.Store](), reflect.TypeFor[publicStore]()},
		{reflect.TypeFor[etsdb.Database](), reflect.TypeFor[publicDatabase]()},
	} {
		actual, expected := pair[0], pair[1]
		if actual.Kind() != reflect.Interface {
			t.Errorf("%s must be an interface", actual)
		}
		for i := 0; i < actual.NumMethod(); i++ {
			method := actual.Method(i)
			if _, ok := expected.MethodByName(method.Name); !ok {
				t.Errorf("%s unexpectedly exports %s", actual, method.Name)
			}
		}
	}
}

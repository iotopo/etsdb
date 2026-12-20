package engine

import (
	"context"
	"iter"
	"time"

	"github.com/iotopo/etsdb/point"
)

// DatabaseHandle is a concurrency-safe handle bound to one logical database.
// Its Store must outlive the handle.
type DatabaseHandle interface {
	Backup(ctx context.Context, path string, opts BackupOptions) (*BackupInfo, error)
	Compact(ctx context.Context) error
	CompressionWindow() time.Duration
	// Count ignores pagination and reverse order.
	Count(ctx context.Context, q *Query) (n int64, err error)
	Delete(ctx context.Context, opts DeleteOptions) error
	DropTable(ctx context.Context, name string) error
	// Get returns the latest sample matching the optional exact tag set.
	Get(ctx context.Context, table string, tags ...map[string]string) (*point.Point, error)
	// GetAt returns the latest matching sample at or before at.
	GetAt(ctx context.Context, table string, at time.Time, tags ...map[string]string) (*point.Point, error)
	ID() uint64
	// Info returns a consistent snapshot of the database metadata.
	Info(ctx context.Context) (DatabaseInfo, error)
	InstanceID() string
	IterTables(ctx context.Context, opts TableListOptions) iter.Seq2[string, error]
	ListTables(ctx context.Context) ([]string, error)
	ListTablesPage(ctx context.Context, opts TableListOptions) (page TableListPage, err error)
	Location() *time.Location
	MaintenanceStats() MaintenanceStats
	Name() string
	ParseTime(layout, value string) (time.Time, error)
	// Query prepares a result that reads samples as it is consumed.
	Query(ctx context.Context, q *Query) (*Result, error)
	Retention() time.Duration
	Schema(ctx context.Context, table string) ([]FieldSchema, error)
	SetRetention(ctx context.Context, retention time.Duration) error
	Stats() DatabaseStats
	TimestampPrecision() TimestampPrecision
	TimestampResolution() time.Duration
	// Truncate clears samples while preserving table names and schemas.
	Truncate(ctx context.Context, options ...TruncateOptions) error
	Write(ctx context.Context, table string, tags map[string]string, ts time.Time, fields map[string]any) error
	WriteBatch(ctx context.Context, records []Record) error
}

var _ DatabaseHandle = (*Database)(nil)

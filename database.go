package etsdb

import (
	"time"

	"github.com/iotopo/etsdb/internal/engine"
)

// Database is a concurrency-safe handle bound to one logical database.
// Its Store must outlive the handle. Use Store.Database to obtain a new handle
// after ErrStaleGeneration.
type Database = engine.DatabaseHandle

type (
	DatabaseInfo       = engine.DatabaseInfo
	DatabaseOptions    = engine.DatabaseOptions
	DeleteOptions      = engine.DeleteOptions
	FieldSchema        = engine.FieldSchema
	Record             = engine.Record
	RetentionOptions   = engine.RetentionOptions
	RetentionStats     = engine.RetentionStats
	TableListOptions   = engine.TableListOptions
	TableListPage      = engine.TableListPage
	TableOrder         = engine.TableOrder
	TimestampPrecision = engine.TimestampPrecision
	TruncateOptions    = engine.TruncateOptions
)

const (
	PrecisionNanosecond  = engine.PrecisionNanosecond
	PrecisionMicrosecond = engine.PrecisionMicrosecond
	PrecisionMillisecond = engine.PrecisionMillisecond
	PrecisionSecond      = engine.PrecisionSecond
	TableOrderAsc        = engine.TableOrderAsc
	TableOrderDesc       = engine.TableOrderDesc
)

// DefaultRetentionOptions returns the default retention maintenance settings.
func DefaultRetentionOptions() RetentionOptions { return engine.DefaultRetentionOptions() }

// LoadTimezone resolves a database timezone. Local selects the current host's
// local timezone; an empty name selects UTC.
func LoadTimezone(name string) (*time.Location, error) { return engine.LoadTimezone(name) }

// ParseInterval parses a positive fixed duration composed of integer components.
// Units: ns, us (also u, µs), ms, s, m, h, d (24h), w (7d).
// Examples: "1s", "2h", "1w", "1h30m". Calendar months/years are unsupported.
func ParseInterval(value string) (time.Duration, error) { return engine.ParseInterval(value) }

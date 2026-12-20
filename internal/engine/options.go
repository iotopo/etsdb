package engine

import (
	"fmt"
	"math"
	"time"

	"github.com/iotopo/etsdb/logger"
)

// ValueLogGCConfig schedules Badger value-log GC. Disabled by default.
type ValueLogGCConfig struct {
	Enabled        bool
	Interval       time.Duration // Zero defaults to 10 minutes.
	DiscardRatio   float64       // Zero defaults to 0.5; must be between 0 and 1.
	MaxRuns        int           // Maximum successful rewrites per run; zero defaults to 1.
	MaxRunDuration time.Duration // Checked between GC calls; zero defaults to one second.
}

// DatabaseOptions are immutable creation attributes, except Retention which can
// subsequently be changed through Database.SetRetention.
type DatabaseOptions struct {
	Timezone          *time.Location // Nil defaults to UTC; time.Local follows the current host. Persisted at creation.
	Precision         TimestampPrecision
	Retention         time.Duration
	CompressionWindow time.Duration
}

// Options controls only the current open instance. Memory settings are shared by
// all logical databases in a Store, do not persist, and are not an RSS limit.
// See docs/tuning.md for sizing recommendations and configuration examples.
type Options struct {
	Monitoring *MonitoringConfig // Initial configuration only; persisted monitoring settings win on reopen.
	Logger     logger.Logger
	// MemTableBytes sets Badger's target size per memtable. Zero defaults to
	// 16 MiB. Each new on-disk WAL (.mem) starts at twice this size.
	// Smaller tables flush more often and reduce the transaction size
	// limit (approximately 15% of this value); Badger validates that limit.
	MemTableBytes int64
	// NumMemtables bounds Badger's memtable count before writes stall.
	// Zero defaults to 2; explicit values must be at least 2. More tables absorb
	// write bursts at the cost of memory, but cannot fix sustained slow I/O.
	NumMemtables int
	// BlockCacheBytes budgets Badger's SST data block cache. Zero defaults to
	// 8 MiB, rather than disabling the cache (compression requires it).
	BlockCacheBytes int64
	// IndexCacheBytes budgets Badger's SST indices and bloom filters. Zero
	// defaults to 4 MiB, NOT Badger's zero setting that keeps all indices in RAM.
	IndexCacheBytes int64
	// ValueLogFileBytes sets Badger's value-log file rotation size. Zero
	// defaults to 64 MiB; explicit values must be at least 1 MiB and less than
	// 2 GiB. A new active file is preallocated at twice this size. This is not
	// a Store capacity limit and does not shrink existing data files.
	ValueLogFileBytes int64
	// ValueThresholdBytes sets the value size threshold for storing values in
	// the value log instead of the LSM tree. Zero defaults to 1 MiB; explicit
	// values must be positive and at most 1 MiB. Badger also checks that this
	// threshold fits the transaction size limit imposed by MemTableBytes.
	ValueThresholdBytes int64
	Retention           RetentionOptions
	ValueLogGC          ValueLogGCConfig
	Compaction          CompactionOptions
	SyncWrites          *bool // Nil defaults to durable, synchronous commits.
	// RestoreBytesPerSecond limits single-database import. Zero defaults to 64 MiB/s.
	RestoreBytesPerSecond int64
}

// copy takes ownership of the optional configuration values.
func (opts Options) copy() Options {
	if opts.Monitoring != nil {
		opts.Monitoring = new(*opts.Monitoring)
	}
	if opts.SyncWrites != nil {
		opts.SyncWrites = new(*opts.SyncWrites)
	}
	return opts
}

type RetentionOptions struct {
	Paused         bool // Disable automatic expiration, without changing persisted retention.
	Interval       time.Duration
	MaxRunDuration time.Duration
	MaxKeys        int
	MaxBytes       int64
}

func (o Options) Validate() error {
	if o.RestoreBytesPerSecond < 0 {
		return fmt.Errorf("RestoreBytesPerSecond must be nonnegative")
	}
	if o.Monitoring != nil {
		if err := o.Monitoring.Validate(); err != nil {
			return err
		}
	}
	if o.MemTableBytes < 0 {
		return fmt.Errorf("MemTableBytes must be nonnegative (zero selects the default)")
	}
	if o.NumMemtables < 0 || o.NumMemtables == 1 {
		return fmt.Errorf("NumMemtables must be zero (default) or at least 2")
	}
	if o.ValueLogFileBytes != 0 && (o.ValueLogFileBytes < 1<<20 || o.ValueLogFileBytes >= 2<<30) {
		return fmt.Errorf("ValueLogFileBytes must be zero (default) or at least 1 MiB and less than 2 GiB")
	}
	if o.ValueThresholdBytes < 0 || o.ValueThresholdBytes > 1<<20 {
		return fmt.Errorf("ValueThresholdBytes must be zero (default) or positive and at most 1 MiB")
	}
	if o.BlockCacheBytes < 0 || o.IndexCacheBytes < 0 || o.Retention.Interval < 0 || o.Retention.MaxRunDuration < 0 || o.Retention.MaxKeys < 0 || o.Retention.MaxBytes < 0 {
		return fmt.Errorf("invalid runtime options")
	}
	c := o.Compaction
	if c.MinDeltaRatio < 0 || c.MinDeltaRatio > 1 || math.IsNaN(c.MinDeltaRatio) || c.MaxDelay < 0 || c.Interval < 0 || c.Idle < 0 || c.MaxRunDuration < 0 || c.BlockRows < 0 || c.ColumnBytes < 0 || c.MemoryBytes < 0 || c.CacheBytes < 0 || c.DeltaRows < 0 || c.DeltaBytes < 0 {
		return fmt.Errorf("invalid compaction options")
	}
	g := o.ValueLogGC
	if g.Interval < 0 || g.MaxRunDuration < 0 || g.MaxRuns < 0 || g.DiscardRatio < 0 || g.DiscardRatio >= 1 || math.IsNaN(g.DiscardRatio) {
		return fmt.Errorf("invalid value-log GC configuration")
	}
	return nil
}
func (o DatabaseOptions) Validate() error {
	if _, err := persistTimezone(o.Timezone); err != nil {
		return err
	}
	unit, err := o.Precision.Duration()
	if err != nil {
		return err
	}
	if o.CompressionWindow < 0 || (o.CompressionWindow > 0 && o.CompressionWindow%unit != 0) {
		return fmt.Errorf("invalid compression window")
	}
	if o.Retention < 0 {
		return fmt.Errorf("invalid database options")
	}
	return nil
}

// CompactionOptions bounds background work; zero values select defaults.
type CompactionOptions struct {
	MinDeltaRatio  float64       // Minimum pending-write/packed-row ratio for idle rewrites; zero defaults to 0.1.
	MaxDelay       time.Duration // Maximum pending age before scheduling; zero defaults to max(10 minutes, Idle).
	DeltaRows      int           // Compact hot windows at this many pending writes; default 16384.
	DeltaBytes     int64         // Estimated pending scalar/key bytes; default 8 MiB.
	Disabled       bool
	Interval       time.Duration
	Idle           time.Duration
	MaxRunDuration time.Duration
	BlockRows      int
	ColumnBytes    int
	MemoryBytes    int64
	CacheBytes     int64
}

// MonitoringConfig controls persisted internal metric sampling. Replacing it is atomic.
type MonitoringConfig struct {
	Enabled   bool
	Interval  time.Duration
	Retention time.Duration
}

func DefaultMonitoringConfig() MonitoringConfig {
	return MonitoringConfig{Enabled: true, Interval: 10 * time.Second, Retention: 7 * 24 * time.Hour}
}
func (c MonitoringConfig) Validate() error {
	if c.Interval < time.Second || c.Retention < c.Interval {
		return fmt.Errorf("monitoring requires interval >= 1s and retention >= interval")
	}
	return nil
}

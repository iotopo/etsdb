package engine

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
)

const internalDatabaseName = "_internal"

var ErrSystemDatabase = errors.New("system database is read-only and its name is reserved")
var ErrSystemDatabaseConflict = errors.New("existing _internal database is not an ETSDB system database")
var monitoringConfigKey = []byte{5}
var monitoringTimeKey = []byte{6}

type monitoringState struct {
	mu            sync.Mutex
	config        MonitoringConfig
	runID         string
	opened        time.Time
	done, wake    chan struct{}
	operations    operationMetrics
	storage       map[uint64]DatabaseStorageStats
	capacity      CapacityStats
	stats         MonitorStats
	backup        BackupStats
	backupLatency histogram
	sequence      uint64
	lastTimestamp int64
	lastLog       time.Time
}

func (s *Store) initMonitoring(ctx context.Context, bootstrap bool) error {
	cfg := DefaultMonitoringConfig()
	if s.opts.Monitoring != nil {
		cfg = *s.opts.Monitoring
	}
	var run [16]byte
	if _, err := rand.Read(run[:]); err != nil {
		return err
	}
	m := &monitoringState{config: cfg, runID: hex.EncodeToString(run[:]), opened: time.Now().UTC(), done: make(chan struct{}), wake: make(chan struct{}, 1), storage: map[uint64]DatabaseStorageStats{}}
	existing := s.databases[internalDatabaseName]
	if existing != nil && !existing.record.System {
		return ErrSystemDatabaseConflict
	}
	if existing == nil && !bootstrap {
		s.monitoring = m
		return nil
	}
	var record databaseRecord
	transact := s.engine.update
	if existing != nil {
		transact = s.engine.view
	}
	err := transact(ctx, func(tx *badger.Txn) error {
		i, err := tx.Get(monitoringConfigKey)
		if err == nil {
			if err = i.Value(func(b []byte) error { return json.Unmarshal(b, &cfg) }); err != nil {
				return err
			}
			if err = cfg.Validate(); err != nil {
				return err
			}
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		} else if existing != nil {
			return ErrInvalidDatabase
		}
		if existing != nil {
			record = existing.record
			if record.State != "active" || record.Options.Retention != cfg.Retention || record.Options.Precision != PrecisionNanosecond || record.Options.CompressionWindow != time.Hour {
				return ErrInvalidDatabase
			}
		} else {
			var n uint64
			i, err := tx.Get([]byte{4})
			if err == nil {
				b, e := i.ValueCopy(nil)
				if e != nil {
					return e
				}
				if len(b) != 8 {
					return ErrInvalidDatabase
				}
				n = binary.BigEndian.Uint64(b)
			} else if !errors.Is(err, badger.ErrKeyNotFound) {
				return err
			}
			if n == math.MaxUint64 {
				return fmt.Errorf("database ID exhausted")
			}
			record = databaseRecord{ID: n + 1, Name: internalDatabaseName, State: "active", System: true, Options: DatabaseOptions{Timezone: time.UTC, Precision: PrecisionNanosecond, Retention: cfg.Retention, CompressionWindow: time.Hour}}
			b, _ := json.Marshal(record)
			if err = tx.Set(databaseMetaKey(record.ID), b); err != nil {
				return err
			}
			if err = tx.Set(databaseNameKey(record.Name), binary.BigEndian.AppendUint64(nil, record.ID)); err != nil {
				return err
			}
			if err = tx.Set([]byte{4}, binary.BigEndian.AppendUint64(nil, record.ID)); err != nil {
				return err
			}
		}
		if i, err = tx.Get(monitoringTimeKey); err == nil {
			b, e := i.ValueCopy(nil)
			if e != nil {
				return e
			}
			if len(b) != 8 {
				return ErrInvalidDatabase
			}
			m.lastTimestamp = int64(binary.BigEndian.Uint64(b))
		} else if !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if existing != nil {
			return nil
		}
		b, _ := json.Marshal(cfg)
		return tx.Set(monitoringConfigKey, b)
	})
	if err != nil {
		return err
	}
	if existing == nil {
		d, err := s.newDatabase(record)
		if err != nil {
			return err
		}
		if err = d.state.loadTables(); err != nil {
			return err
		}
		s.databases[internalDatabaseName] = d
	}
	m.config = cfg
	s.monitoring = m
	return nil
}
func (s *Store) MonitoringConfig() MonitoringConfig {
	s = s.replicationCurrent()
	m := s.monitoring
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.config
}
func (s *Store) SetMonitoringConfig(ctx context.Context, cfg MonitoringConfig) error {
	s = s.replicationCurrent()
	if s.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	m := s.monitoring
	m.mu.Lock()
	defer m.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	if s.closed {
		return ErrClosed
	}
	d := s.databases[internalDatabaseName]
	r := d.record
	// Preserve both persisted and previously observed expiration floors without taking owner.mu twice.
	floor := r.Floor
	if r.Options.Retention > 0 {
		candidate := time.Now().UTC().Add(-r.Options.Retention)
		if candidate.After(floor) {
			floor = candidate
		}
	}
	observed := d.observed.Load()
	if observed != math.MinInt64 && time.Unix(0, observed).After(floor) {
		floor = time.Unix(0, observed).UTC()
	}
	r.Floor = floor
	r.Options.Retention = cfg.Retention
	b, _ := json.Marshal(r)
	c, _ := json.Marshal(cfg)
	if err = s.engine.update(ctx, func(tx *badger.Txn) error {
		if e := tx.Set(databaseMetaKey(r.ID), b); e != nil {
			return e
		}
		return tx.Set(monitoringConfigKey, c)
	}); err != nil {
		return err
	}
	d.record = r
	d.retentionNanos.Store(int64(cfg.Retention))
	d.retentionPending.Store(true)
	m.config = cfg
	select {
	case m.wake <- struct{}{}:
	default:
	}
	s.notify()
	return nil
}

// classifyStorage accounts each SST exactly once using the same containment test as EstimateSize.
func classifyStorage(tables []badger.TableInfo, ids map[uint64]bool, now time.Time) (map[uint64]DatabaseStorageStats, uint64, uint64) {
	result := make(map[uint64]DatabaseStorageStats, len(ids))
	for id := range ids {
		result[id] = DatabaseStorageStats{Valid: true, ObservedAt: now}
	}
	var unattributed, total uint64
	for _, t := range tables {
		size := uint64(t.OnDiskSize)
		total += size
		if len(t.Left) >= 9 && len(t.Right) >= 9 && t.Left[0] == 0x10 && t.Right[0] == 0x10 {
			a, b := binary.BigEndian.Uint64(t.Left[1:9]), binary.BigEndian.Uint64(t.Right[1:9])
			if a == b && ids[a] {
				v := result[a]
				v.EstimatedStorageBytes += size
				v.MatchedSSTs++
				result[a] = v
				continue
			}
		}
		unattributed += size
	}
	return result, unattributed, total
}
func (s *Store) observeResources(ctx context.Context) {
	if s.closedFlag.Load() {
		return
	}
	ids := map[uint64]bool{}
	s.mu.Lock()
	for _, d := range s.databases {
		ids[d.id] = true
	}
	s.mu.Unlock()
	var tables []badger.TableInfo
	var lsm, vlog int64
	if err := s.engine.view(ctx, func(*badger.Txn) error { tables = s.engine.Tables(); lsm, vlog = s.engine.raw.Size(); return nil }); err != nil {
		return
	}
	now := time.Now().UTC()
	storage, unattributed, total := classifyStorage(tables, ids, now)
	m := s.monitoring
	m.mu.Lock()
	m.storage = storage
	m.capacity = CapacityStats{LSMBytes: lsm, ValueLogBytes: vlog, UnattributedEstimatedBytes: unattributed, TableEstimatedBytes: total, ObservedAt: now, Valid: true}
	m.mu.Unlock()
}

func (s *Store) runMonitoring() {
	m := s.monitoring
	defer close(m.done)
	resources := time.NewTicker(time.Minute)
	defer resources.Stop()
	cfg := s.MonitoringConfig()
	timer := time.NewTimer(cfg.Interval)
	defer timer.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-resources.C:
			s.observeResources(s.ctx)
		case <-m.wake:
			cfg = s.MonitoringConfig()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(cfg.Interval)
		case <-timer.C:
			cfg = s.MonitoringConfig()
			elapsed := time.Duration(0)
			if cfg.Enabled {
				start := time.Now()
				ctx, cancel := context.WithTimeout(s.ctx, time.Second)
				_ = s.sampleMetrics(ctx)
				cancel()
				elapsed = time.Since(start)
				m.mu.Lock()
				m.stats.SkippedTicksTotal += uint64(elapsed / cfg.Interval)
				m.mu.Unlock()
			}
			latest := s.MonitoringConfig()
			next := latest.Interval
			if latest == cfg && elapsed > 0 {
				next -= elapsed % cfg.Interval
			}
			cfg = latest
			timer.Reset(next)
		}
	}
}

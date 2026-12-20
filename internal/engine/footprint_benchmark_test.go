package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/internal/legacyrow/index"
	"github.com/iotopo/etsdb/point"
	"github.com/vmihailenco/msgpack/v5"
)

// These opt-in measurements use identical metadata/partition topology and Badger
// options. They reconstruct a row layout, not a previous release's full API.
// No assertion confuses logical key/value bytes with physical file lengths.
func TestStorageFootprintReport(t *testing.T)   { runFootprintReport(t, false) }
func TestStorageSteadyStateReport(t *testing.T) { runFootprintReport(t, true) }

type footprintFiles struct {
	Total, SST, Vlog, WAL, Discard, Control, Other int64
	Databases                                      int
}
type footprintDB struct {
	LiveKeys, LiveBytes                                                                          int64
	RowPayload, RowIndexes, Blocks, BlockHeaders, Delta, Manifest, Markers, Jobs, Catalog, Other int64
	// Logical sizes of older MVCC entries/tombstones, not compressed SST space.
	RetainedVersions, RetainedVersionBytes       int64
	Tables, TableBytes, StaleEstimate, TableKeys int64
	Levels                                       map[int]int
}
type footprintMeasurement struct {
	Phase      string
	Files      footprintFiles
	Database   footprintDB
	Closed     bool
	CloseNanos int64
}
type footprintRound struct {
	Round                                 int
	WriteNanos, CompactNanos, ActiveNanos int64
	Measurement                           footprintMeasurement
}
type footprintRun struct {
	Compaction                                           CompactionStats
	Layout, Dataset                                      string
	Rows, Rounds, CheckpointRows                         int
	SamplesWritten                                       int64
	WriteNanos, CompactNanos, ActiveNanos, RecoveryNanos int64
	BatchP50Nanos, BatchP99Nanos                         int64
	Measurements                                         []footprintMeasurement
	RoundMeasurements                                    []footprintRound
}
type footprintReport struct {
	Version                                int
	GoVersion, OS, Arch                    string
	CPUs                                   int
	SyncWrites                             bool
	PartitionNanos, CompressionWindowNanos int64
	Mode                                   string
	Runs                                   []footprintRun
}

type footprintHarness struct {
	root, layout string
	store, data  *Database
	release      func()
	pid          int64
	series       seriesMeta
}

func newFootprintHarness(t *testing.T, layout string, records []Record) *footprintHarness {
	t.Helper()
	root := t.TempDir()
	s, e := createTestDatabase(root, DatabaseOptions{CompressionWindow: 8 * time.Second}, Options{Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		t.Fatal(e)
	}
	h := &footprintHarness{root: root, layout: layout, store: s}
	t.Cleanup(func() {
		if h.store != nil {
			if e := h.close(); e != nil {
				t.Error(e)
			}
		}
	})
	h.pid, e = s.testWindowID(s.clock.encode(records[0].Timestamp))
	if e != nil {
		t.Fatal(e)
	}
	endPID, e := s.testWindowID(s.clock.encode(records[len(records)-1].Timestamp))
	if e != nil || endPID != h.pid {
		t.Fatal("benchmark rows must fit in one partition", e)
	}
	ids, unpin, e := s.state.pinWriteTables([]string{"telemetry"})
	if e != nil {
		t.Fatal(e)
	}
	defer unpin()
	schemaPoint := &point.Point{Table: "telemetry", Fields: map[string]point.Value{"temperature": point.NewFloat(20), "counter": point.NewInt(0), "running": point.NewBool(true), "state": point.NewString("normal")}}
	if e = s.state.registerSchema([]*point.Point{schemaPoint}, ids); e != nil {
		t.Fatal(e)
	}
	h.series = identifyID("telemetry", ids["telemetry"], records[0].Tags)
	h.data, h.release, e = s.testLease(t.Context(), h.pid, true)
	if e != nil {
		t.Fatal(e)
	}
	blob, e := json.Marshal(h.series)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.data.db().Update(func(tx *namespaceTxn) error {
		if e := tx.Set([]byte(metadataKey(h.series.Key)), blob); e != nil {
			return e
		}
		for _, key := range seriesIndexKeys(h.series) {
			if e := tx.Set([]byte(key), nil); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	return h
}
func (h *footprintHarness) close() error {
	if h.store == nil {
		return nil
	}
	if h.release != nil {
		h.release()
		h.release = nil
	}
	e := h.store.Close(context.Background())
	if e == nil {
		h.store = nil
		h.data = nil
	}
	return e
}
func (h *footprintHarness) reopen(t *testing.T) {
	t.Helper()
	var e error
	h.store, e = openTestDatabase(h.root, Options{Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		t.Fatal(e)
	}
	h.data, h.release, e = h.store.testLease(t.Context(), h.pid, false)
	if e != nil {
		t.Fatal(e)
	}
}
func (h *footprintHarness) write(records []Record) error {
	if h.layout == "column" {
		return h.store.WriteBatch(context.Background(), records)
	}
	kb := index.NewKeyBuilder()
	return h.data.db().Update(func(tx *namespaceTxn) error {
		for _, r := range records {
			fields, e := point.FieldsFromValues(r.Fields)
			if e != nil {
				return e
			}
			ts := r.Timestamp.UnixNano()
			stored := struct {
				Tags      map[string]string      `msgpack:"tags,omitempty"`
				SeriesID  string                 `msgpack:"series_id"`
				Table     string                 `msgpack:"table"`
				Timestamp int64                  `msgpack:"ts"`
				Fields    map[string]point.Value `msgpack:"f"`
			}{r.Tags, h.series.Key, r.Table, ts, fields}
			value, e := msgpack.Marshal(stored)
			if e != nil {
				return e
			}
			if e = tx.Set([]byte(fmt.Sprintf("point/%s/%s", h.series.Key, orderTick(ts))), value); e != nil {
				return e
			}
			for _, key := range [][]byte{kb.BuildAllKey("samples", ts, h.series.Key), kb.BuildBySeriesKey("samples", h.series.Key, ts)} {
				if e = tx.Set(key, nil); e != nil {
					return e
				}
			}
		}
		return nil
	})
}
func (h *footprintHarness) compact(t *testing.T) time.Duration {
	t.Helper()
	if h.layout != "column" {
		return 0
	}
	start := time.Now()
	var err error
	pprof.Do(t.Context(), pprof.Labels("etsdb_phase", "compact"), func(ctx context.Context) { err = h.store.Compact(ctx) })
	if err != nil {
		t.Fatal(err)
	}
	return time.Since(start)
}
func (h *footprintHarness) capture(t *testing.T, phase string) footprintMeasurement {
	t.Helper()
	var stats footprintDB
	stats.Levels = map[int]int{}
	for _, db := range []*badgerDB{h.store.owner.engine} {
		if e := inspectFootprintDB(t.Context(), db, &stats); e != nil {
			t.Fatal(e)
		}
	}
	files, e := inspectFootprintFiles(h.root)
	if e != nil {
		t.Fatal(e)
	}
	return footprintMeasurement{Phase: phase, Files: files, Database: stats}
}
func (h *footprintHarness) captureClosed(t *testing.T, phase string) footprintMeasurement {
	t.Helper()
	m := h.capture(t, phase)
	started := time.Now()
	if e := h.close(); e != nil {
		t.Fatal(e)
	}
	m.CloseNanos = int64(time.Since(started))
	var e error
	m.Files, e = inspectFootprintFiles(h.root)
	if e != nil {
		t.Fatal(e)
	}
	m.Closed = true
	if m.Files.WAL != 0 {
		t.Fatal("WAL files remain after clean close", m.Files)
	}
	return m
}
func inspectFootprintFiles(root string) (footprintFiles, error) {
	var out footprintFiles
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, e error) error {
		if errors.Is(e, os.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		if d.IsDir() {
			return nil
		}
		info, e := d.Info()
		if errors.Is(e, os.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		n := info.Size()
		out.Total += n
		switch {
		case strings.HasSuffix(d.Name(), ".sst"):
			out.SST += n
		case strings.HasSuffix(d.Name(), ".vlog"):
			out.Vlog += n
		case strings.HasSuffix(d.Name(), ".mem"):
			out.WAL += n
		case d.Name() == "DISCARD":
			out.Discard += n
		case d.Name() == "MANIFEST":
			out.Control += n
			out.Databases++
		case d.Name() == "KEYREGISTRY" || d.Name() == "LOCK":
			out.Control += n
		default:
			out.Other += n
		}
		return nil
	})
	return out, err
}
func inspectFootprintDB(ctx context.Context, db *badgerDB, out *footprintDB) error {
	for _, table := range db.Tables() {
		out.Tables++
		out.TableBytes += int64(table.OnDiskSize)
		out.StaleEstimate += int64(table.StaleDataSize)
		out.TableKeys += int64(table.KeyCount)
		out.Levels[table.Level]++
	}
	return db.View(func(tx *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		opts.AllVersions = true
		it := tx.NewIterator(opts)
		defer it.Close()
		var previous []byte
		for it.Rewind(); it.Valid(); it.Next() {
			if e := ctx.Err(); e != nil {
				return e
			}
			item := it.Item()
			key := item.Key()
			n := int64(len(key)) + item.ValueSize()
			same := bytes.Equal(previous, key)
			if same || item.IsDeletedOrExpired() {
				out.RetainedVersions++
				out.RetainedVersionBytes += n + 8
			} else {
				out.LiveKeys++
				out.LiveBytes += n
				switch {
				case bytes.HasPrefix(key, []byte("samples/")):
					out.RowIndexes += n
				case bytes.HasPrefix(key, []byte("point/")):
					out.RowPayload += n
				case bytes.HasPrefix(key, []byte("b/")):
					out.Blocks += n
					if bytes.HasSuffix(key, []byte("/h")) {
						out.BlockHeaders += n
					}
				case bytes.HasPrefix(key, []byte("d/")) || bytes.HasPrefix(key, []byte("p/")):
					out.Delta += n
				case bytes.HasPrefix(key, []byte("w/")) || bytes.HasPrefix(key, []byte("q/")):
					out.Manifest += n
				case bytes.HasPrefix(key, []byte("x/")):
					out.Markers += n
				case bytes.HasPrefix(key, []byte("j/")):
					out.Jobs += n
				case bytes.HasPrefix(key, []byte("meta/")) || bytes.HasPrefix(key, []byte("tag/")) || bytes.HasPrefix(key, []byte("series/")) || bytes.HasPrefix(key, []byte("table/")):
					out.Catalog += n
				default:
					out.Other += n
				}
			}
			previous = append(previous[:0], key...)
		}
		return nil
	})
}
func footprintInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return fallback
	}
	n, e := strconv.Atoi(v)
	if e != nil || n < 1 {
		t.Fatalf("%s must be positive", name)
	}
	return n
}
func updateFootprintRecords(records []Record, round int, random bool) {
	// The live time range stays fixed across rounds; every row changes, creating
	// overwrite history in both layouts without increasing the live point count.
	rng := rand.New(rand.NewPCG(7, uint64(round+11)))
	for i := range records {
		records[i].Fields["counter"] = int64(round*len(records) + i)
		if i%7 != 0 {
			v := 20 + float64(round)/10 + float64(i%100)/100
			if random {
				v = rng.Float64() * 10000
			}
			records[i].Fields["temperature"] = v
		}
		records[i].Fields["running"] = (i+round)%100 != 0
		if round%2 == 0 {
			records[i].Fields["state"] = "normal"
		} else {
			records[i].Fields["state"] = "running"
		}
	}
}
func runFootprintReport(t *testing.T, sustained bool) {
	if os.Getenv("ETSDB_BENCH_REPORT") == "" {
		t.Skip("set ETSDB_BENCH_REPORT=1")
	}
	defaultRows := 8192
	if sustained {
		defaultRows = 65536
	}
	rows := footprintInt(t, "ETSDB_BENCH_ROWS", defaultRows)
	rounds := 1
	checkpoint := rows
	if sustained {
		rounds = footprintInt(t, "ETSDB_BENCH_ROUNDS", 8)
		checkpoint = footprintInt(t, "ETSDB_BENCH_CHECKPOINT", 16384)
	}
	if rows%64 != 0 || checkpoint%64 != 0 {
		t.Fatal("row and checkpoint counts must be multiples of 64")
	}
	report := footprintReport{Version: 2, GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), SyncWrites: true, PartitionNanos: int64(24 * time.Hour), CompressionWindowNanos: int64(8 * time.Second), Mode: "single"}
	if sustained {
		report.Mode = "sustained_overwrite"
	}
	for _, random := range []bool{false, true} {
		dataset := "smooth"
		if random {
			dataset = "random_temperature"
		}
		for _, layout := range []string{"legacy", "column"} {
			t.Run(dataset+"/"+layout, func(t *testing.T) {
				records := benchmarkRecords(rows, random)
				h := newFootprintHarness(t, layout, records)
				run := footprintRun{Layout: layout, Dataset: dataset, Rows: rows, Rounds: rounds, CheckpointRows: checkpoint}
				run.Measurements = append(run.Measurements, h.captureClosed(t, "initialized_closed"))
				h.reopen(t)
				var latencies []time.Duration
				for round := 0; round < rounds; round++ {
					if sustained {
						updateFootprintRecords(records, round, random)
					}
					var compact time.Duration
					started := time.Now()
					for off := 0; off < rows; off += 64 {
						start := time.Now()
						if e := h.write(records[off : off+64]); e != nil {
							t.Fatal(e)
						}
						latencies = append(latencies, time.Since(start))
						if sustained && ((off+64)%checkpoint == 0 || off+64 == rows) {
							compact += h.compact(t)
						}
					}
					active := time.Since(started)
					if !sustained {
						run.Measurements = append(run.Measurements, h.capture(t, "written_open"))
						compact = h.compact(t)
						active += compact
					}
					// Whole round wall time includes synchronous maintenance and timing overhead,
					// but excludes fixture generation and diagnostic scans.
					run.ActiveNanos += int64(active)
					run.CompactNanos += int64(compact)
					run.WriteNanos += int64(active - compact)
					run.SamplesWritten += int64(rows)
					m := h.capture(t, fmt.Sprintf("round_%d_open", round+1))
					run.RoundMeasurements = append(run.RoundMeasurements, footprintRound{Round: round + 1, WriteNanos: int64(active - compact), CompactNanos: int64(compact), ActiveNanos: int64(active), Measurement: m})
					t.Logf("round=%d directory=%d sst=%d wal=%d blocks=%d delta=%d retained_versions=%d retained_logical=%d table_stale_estimate=%d active=%s compact=%s", round+1, m.Files.Total, m.Files.SST, m.Files.WAL, m.Database.Blocks, m.Database.Delta, m.Database.RetainedVersions, m.Database.RetainedVersionBytes, m.Database.StaleEstimate, active, compact)
				}
				run.Compaction = h.store.MaintenanceStats().Compaction
				run.Measurements = append(run.Measurements, h.captureClosed(t, "closed"))
				start := time.Now()
				h.reopen(t)
				for _, db := range []*badgerDB{h.store.owner.engine} {
					if e := db.Flatten(1); e != nil {
						t.Fatal(e)
					}
					for k := 0; k < 32; k++ {
						e := db.RunValueLogGC(.5)
						if errors.Is(e, badger.ErrNoRewrite) {
							break
						}
						if e != nil {
							t.Fatal(e)
						}
					}
				}
				run.RecoveryNanos = int64(time.Since(start))
				run.Measurements = append(run.Measurements, h.captureClosed(t, "after_flatten_gc_closed"))
				sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
				run.BatchP50Nanos = int64(latencies[len(latencies)/2])
				run.BatchP99Nanos = int64(latencies[(len(latencies)-1)*99/100])
				final := run.Measurements[len(run.Measurements)-1]
				if final.Files.Databases != 2 {
					t.Fatalf("expected metadata + one partition, got %d", final.Files.Databases)
				}
				if layout == "column" && (final.Database.Delta != 0 || final.Database.Jobs != 0) {
					t.Fatalf("unreclaimed delta/jobs: %+v", final.Database)
				}
				verifyFootprint(t, h, records)
				t.Logf("final layout=%s dataset=%s rows=%d rounds=%d disk=%d sst=%d vlog=%d discard=%d control=%d live=%d blocks=%d headers=%d retained_logical=%d write_samples/s=%.0f end_to_end_samples/s=%.0f batch_p99=%s", layout, dataset, rows, rounds, final.Files.Total, final.Files.SST, final.Files.Vlog, final.Files.Discard, final.Files.Control, final.Database.LiveBytes, final.Database.Blocks, final.Database.BlockHeaders, final.Database.RetainedVersionBytes, float64(run.SamplesWritten)/time.Duration(run.WriteNanos).Seconds(), float64(run.SamplesWritten)/time.Duration(run.ActiveNanos).Seconds(), time.Duration(run.BatchP99Nanos))
				report.Runs = append(report.Runs, run)
			})
		}
	}
	if t.Failed() {
		return
	}
	for i := 0; i+1 < len(report.Runs); i += 2 {
		a, b := report.Runs[i], report.Runs[i+1]
		old, new := a.Measurements[len(a.Measurements)-1], b.Measurements[len(b.Measurements)-1]
		t.Logf("comparison dataset=%s rows=%d rounds=%d directory_ratio=%.4f end_to_end_throughput_ratio=%.4f", a.Dataset, rows, rounds, float64(new.Files.Total)/float64(old.Files.Total), float64(a.ActiveNanos)/float64(b.ActiveNanos))
	}
	if dir := os.Getenv("ETSDB_BENCH_OUTPUT_DIR"); dir != "" {
		if e := os.MkdirAll(dir, 0755); e != nil {
			t.Fatal(e)
		}
		b, e := json.MarshalIndent(report, "", "  ")
		if e != nil {
			t.Fatal(e)
		}
		path := filepath.Join(dir, t.Name()+".json")
		if e = os.WriteFile(path, append(b, '\n'), 0644); e != nil {
			t.Fatal(e)
		}
		t.Log("JSON report:", path)
	}
}
func verifyFootprint(t *testing.T, h *footprintHarness, records []Record) {
	t.Helper()
	h.reopen(t)
	defer func() {
		if e := h.close(); e != nil {
			t.Error(e)
		}
	}()
	if h.layout == "column" {
		result, e := h.store.Query(t.Context(), &Query{Table: "telemetry", Fields: []QueryField{{Name: "counter"}, {Name: "running"}, {Name: "state"}, {Name: "temperature"}}})
		if e != nil {
			t.Fatal(e)
		}
		n := 0
		for series, e := range result.Series {
			if e != nil {
				t.Fatal(e)
			}
			for row, e := range series.Rows {
				if e != nil {
					t.Fatal(e)
				}
				if n >= len(records) {
					t.Fatal("too many rows")
				}
				for i, name := range []string{"counter", "running", "state", "temperature"} {
					want, e := point.FromValue(records[n].Fields[name])
					if e != nil {
						t.Fatal(e)
					}
					if row[i+1] != want {
						t.Fatalf("row %d field %s mismatch", n, name)
					}
				}
				n++
			}
		}
		if n != len(records) {
			t.Fatalf("rows=%d want=%d", n, len(records))
		}
		return
	}
	if e := h.data.db().View(func(tx *namespaceTxn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := tx.NewIterator(opts)
		defer it.Close()
		n := 0
		for it.Seek([]byte("point/")); it.ValidForPrefix([]byte("point/")); it.Next() {
			var stored struct {
				Fields map[string]point.Value `msgpack:"f"`
			}
			if e := it.Item().Value(func(b []byte) error { return msgpack.Unmarshal(b, &stored) }); e != nil {
				return e
			}
			if n >= len(records) {
				return fmt.Errorf("too many rows")
			}
			want, e := point.FieldsFromValues(records[n].Fields)
			if e != nil {
				return e
			}
			if !maps.Equal(stored.Fields, want) {
				return fmt.Errorf("row %d: fields mismatch", n)
			}
			n++
		}
		if n != len(records) {
			return fmt.Errorf("rows=%d want=%d", n, len(records))
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}

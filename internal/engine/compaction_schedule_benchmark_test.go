package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

type scheduleCheckpoint struct {
	Round      int
	Scheduling CompactionStats
	Storage    footprintMeasurement
}

type scheduleTiming struct {
	Calls                                            uint64
	WallNanos, InternalNanos                         int64
	Phases                                           CompactionPhases
	PhaseNanos, UnclassifiedNanos, CallOverheadNanos int64
}
type scheduleWorkloadResources struct {
	AllocBytes, GCPauseNanos               uint64
	GCCycles                               uint32
	CacheHits, CacheMisses, DecodedColumns uint64
}

type scheduleReportRun struct {
	InitialTiming, BackgroundTiming, FinalTiming                                                        scheduleTiming
	WorkloadResources                                                                                   scheduleWorkloadResources
	QueriesPerRound                                                                                     int
	Checkpoints                                                                                         []scheduleCheckpoint `json:",omitempty"`
	ClosedFiles                                                                                         footprintFiles
	Workload, Policy                                                                                    string
	Devices, InitialRowsPerDevice, Rounds, Written                                                      int
	WriteNanos, MaintenanceNanos, ConcurrentQueryPhaseNanos, FinalFlushNanos                            int64
	WriteSamples, QuerySamples                                                                          int
	WriteP95, WriteP99, QueryP95, QueryP99                                                              int64
	BackgroundWindows, BackgroundRows, BackgroundOutputBytes, TotalWindows, TotalRows, TotalOutputBytes uint64
	MaxPendingRowsPerWindow, PendingWindowsBeforeFlush, ObservedHeapAlloc                               uint64
	Scheduling                                                                                          CompactionStats
}

func schedulePercentile(v []int64, p float64) int64 {
	if len(v) == 0 {
		return 0
	}
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	return v[min(len(v)-1, int(math.Ceil(float64(len(v))*p))-1)]
}

// Opt-in controlled-clock policy comparison: no sleep is used to simulate idle
// minutes. The same codec/storage is used for both policies; this is not a
// historical binary or a production load generator.
func TestCompactionScheduleReport(t *testing.T) {
	if os.Getenv("ETSDB_SCHEDULE_REPORT") != "1" {
		t.Skip("set ETSDB_SCHEDULE_REPORT=1")
	}
	var runs []scheduleReportRun
	for _, workload := range []string{"cold_sparse", "hot_append"} {
		for _, policy := range []string{"legacy_idle", "adaptive"} {
			t.Run(workload+"/"+policy, func(t *testing.T) { runs = append(runs, runScheduleReport(t, workload, policy)) })
		}
	}
	out := os.Getenv("ETSDB_BENCH_OUTPUT_DIR")
	if out != "" {
		if e := os.MkdirAll(out, 0755); e != nil {
			t.Fatal(e)
		}
		b, e := json.MarshalIndent(struct {
			Version             int
			Label               string
			GoVersion, OS, Arch string
			VirtualPollNanos    int64
			Runs                []scheduleReportRun
		}{Version: 2, Label: os.Getenv("ETSDB_BENCH_LABEL"), GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, VirtualPollNanos: int64(time.Minute), Runs: runs}, "", "  ")
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(filepath.Join(out, "TestCompactionScheduleReport.json"), append(b, '\n'), 0644); e != nil {
			t.Fatal(e)
		}
	}
}
func runScheduleReport(t *testing.T, workload, policy string) scheduleReportRun {
	t.Helper()
	cfg := CompactionOptions{Disabled: true, Idle: time.Minute, MaxDelay: 10 * time.Minute, MinDeltaRatio: 0.1}
	if policy == "legacy_idle" {
		cfg.MinDeltaRatio = math.SmallestNonzeroFloat64
	}
	if workload == "hot_append" {
		cfg.DeltaRows = 512
	}
	root := t.TempDir()
	s, e := createTestDatabase(root, DatabaseOptions{CompressionWindow: 8 * time.Hour}, Options{Compaction: cfg})
	if e != nil {
		t.Fatal(e)
	}
	defer func() { s.Close(context.Background()) }()
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	const devices, initial = 8, 2048
	rounds := footprintInt(t, "ETSDB_SCHEDULE_ROUNDS", 24)
	queriesPerRound := 4
	if raw := os.Getenv("ETSDB_SCHEDULE_QUERIES"); raw != "" {
		n, e := strconv.Atoi(raw)
		if e != nil || n < 0 {
			t.Fatal("invalid ETSDB_SCHEDULE_QUERIES")
		}
		queriesPerRound = n
	}
	diagnostics := os.Getenv("ETSDB_SCHEDULE_DIAGNOSTICS") == "1"
	want := make(map[string]map[int64]int64)
	makeRecord := func(device, offset int, version int64) Record {
		name := fmt.Sprintf("pump-%03d", device)
		ts := at.Add(time.Duration(offset) * time.Second)
		if want[name] == nil {
			want[name] = map[int64]int64{}
		}
		want[name][ts.Unix()] = version
		label := "normal"
		if version%7 == 0 {
			label = "alarm"
		}
		return Record{Table: "telemetry", Tags: map[string]string{"device": name, "line": "A"}, Timestamp: ts, Fields: map[string]any{"counter": version, "temperature": 20 + float64(version%1000)/100, "running": version%2 == 0, "label": label}}
	}
	var initialBatch []Record
	for d := 0; d < devices; d++ {
		for i := 0; i < initial; i++ {
			initialBatch = append(initialBatch, makeRecord(d, i, int64(d*10000+i)))
		}
	}
	for off := 0; off < len(initialBatch); off += 64 {
		if e = s.WriteBatch(t.Context(), initialBatch[off:off+64]); e != nil {
			t.Fatal(e)
		}
	}
	initialBefore := s.MaintenanceStats().Compaction
	initialBegin := time.Now()
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	initialWall := time.Since(initialBegin).Nanoseconds()
	initialAfter := s.MaintenanceStats().Compaction
	initialTiming := scheduleTimingBetween(initialBefore, initialAfter, initialWall)
	initialBatch = nil
	runtime.GC()
	before := s.MaintenanceStats().Compaction
	run := scheduleReportRun{Workload: workload, Policy: policy, Devices: devices, InitialRowsPerDevice: initial, Rounds: rounds, QueriesPerRound: queriesPerRound, InitialTiming: initialTiming}
	var resourceStart, lastMem runtime.MemStats
	runtime.ReadMemStats(&resourceStart)
	var writes, queries []int64
	for round := 0; round < rounds; round++ {
		var batch []Record
		n := 8
		if workload == "hot_append" {
			n = 128
		}
		for d := 0; d < devices; d++ {
			for j := 0; j < n; j++ {
				offset := (round*n + j) % initial
				if workload == "hot_append" {
					offset = initial + round*n + j
				}
				batch = append(batch, makeRecord(d, offset, int64((round+1)*1000000+d*10000+j)))
			}
		}
		for off := 0; off < len(batch); off += 64 {
			started := time.Now()
			if e = s.WriteBatch(t.Context(), batch[off:off+64]); e != nil {
				t.Fatal(e)
			}
			elapsed := time.Since(started).Nanoseconds()
			writes = append(writes, elapsed)
			run.WriteNanos += elapsed
		}
		run.Written += len(batch)
		// Metadata-only clock advancement is excluded from all phase timings.
		pending := ageScheduleReportWindows(t, s, workload == "cold_sparse")
		run.MaxPendingRowsPerWindow = max(run.MaxPendingRowsPerWindow, pending)
		done := make(chan struct {
			duration int64
			err      error
		}, 1)
		started := time.Now()
		go func() {
			begin := time.Now()
			var err error
			pprof.Do(t.Context(), pprof.Labels("etsdb_phase", "compact"), func(ctx context.Context) { err = s.compactColumns(ctx, false) })
			done <- struct {
				duration int64
				err      error
			}{time.Since(begin).Nanoseconds(), err}
		}()
		queryFailure := error(nil)
		for q := 0; q < queriesPerRound; q++ {
			begin := time.Now()
			result, err := s.Query(t.Context(), &Query{Table: "telemetry", Tags: map[string]string{"device": fmt.Sprintf("pump-%03d", q%devices)}, Fields: []QueryField{{Name: "temperature"}}, Reverse: q%2 == 0, Limit: 32})
			if err != nil {
				queryFailure = err
				break
			}
			collected, err := result.Collect()
			if err != nil || len(collected.Series) != 1 || len(collected.Series[0].Values) != 32 {
				queryFailure = fmt.Errorf("query result=%v error=%v", collected, err)
				break
			}
			queries = append(queries, time.Since(begin).Nanoseconds())
		}
		result := <-done
		if queryFailure != nil {
			t.Fatal(queryFailure)
		}
		if result.err != nil {
			t.Fatal(result.err)
		}
		run.MaintenanceNanos += result.duration
		run.ConcurrentQueryPhaseNanos += time.Since(started).Nanoseconds()
		runtime.ReadMemStats(&lastMem)
		run.ObservedHeapAlloc = max(run.ObservedHeapAlloc, lastMem.HeapAlloc)
		if diagnostics && ((round+1)%32 == 0 || round+1 == rounds) {
			run.Checkpoints = append(run.Checkpoints, captureScheduleCheckpoint(t, s, round+1))
		}
	}
	background := s.MaintenanceStats().Compaction
	run.BackgroundTiming = scheduleTimingBetween(before, background, run.MaintenanceNanos)
	run.WorkloadResources = scheduleWorkloadResources{
		AllocBytes: lastMem.TotalAlloc - resourceStart.TotalAlloc, GCPauseNanos: lastMem.PauseTotalNs - resourceStart.PauseTotalNs, GCCycles: lastMem.NumGC - resourceStart.NumGC,
		CacheHits: background.CacheHits - before.CacheHits, CacheMisses: background.CacheMisses - before.CacheMisses, DecodedColumns: background.DecodedColumns - before.DecodedColumns,
	}
	run.BackgroundWindows = background.Windows - before.Windows
	run.BackgroundRows = background.Rows - before.Rows
	run.BackgroundOutputBytes = background.OutputBytes - before.OutputBytes
	run.PendingWindowsBeforeFlush = background.PendingWindows
	begin := time.Now()
	pprof.Do(t.Context(), pprof.Labels("etsdb_phase", "compact"), func(ctx context.Context) { e = s.Compact(ctx) })
	if e != nil {
		t.Fatal(e)
	}
	run.FinalFlushNanos = time.Since(begin).Nanoseconds()
	final := s.MaintenanceStats().Compaction
	run.FinalTiming = scheduleTimingBetween(background, final, run.FinalFlushNanos)
	for _, timing := range []scheduleTiming{run.InitialTiming, run.BackgroundTiming, run.FinalTiming} {
		if timing.UnclassifiedNanos < 0 || timing.CallOverheadNanos < 0 {
			t.Fatalf("overlapping timing scopes: %+v", timing)
		}
	}
	if run.BackgroundTiming.Calls != uint64(rounds) {
		t.Fatal("unexpected compaction calls", run.BackgroundTiming.Calls, rounds)
	}
	run.TotalWindows = final.Windows - before.Windows
	run.TotalRows = final.Rows - before.Rows
	run.TotalOutputBytes = final.OutputBytes - before.OutputBytes
	run.Scheduling = final
	run.WriteSamples = len(writes)
	run.QuerySamples = len(queries)
	run.WriteP95 = schedulePercentile(writes, 0.95)
	run.WriteP99 = schedulePercentile(writes, 0.99)
	run.QueryP95 = schedulePercentile(queries, 0.95)
	run.QueryP99 = schedulePercentile(queries, 0.99)
	if final.PendingWindows != 0 || final.RetiredGenerations != 0 {
		t.Fatal(final)
	}
	if e = s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if diagnostics {
		run.ClosedFiles, e = inspectFootprintFiles(root)
		if e != nil {
			t.Fatal(e)
		}
	}
	s, e = openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		t.Fatal(e)
	}
	result, e := s.Query(t.Context(), &Query{Table: "telemetry", Fields: []QueryField{{Name: "counter"}, {Name: "temperature"}, {Name: "running"}, {Name: "label"}}})
	if e != nil {
		t.Fatal(e)
	}
	groups := 0
	for group, e := range result.Series {
		if e != nil {
			t.Fatal(e)
		}
		expected := want[group.Tags["device"]]
		groups++
		count := 0
		for row, e := range group.Rows {
			if e != nil {
				t.Fatal(e)
			}
			v, ok := expected[row[0].T.Unix()]
			label := "normal"
			if v%7 == 0 {
				label = "alarm"
			}
			if !ok || row[1].I != v || row[2].F != 20+float64(v%1000)/100 || row[3].B != (v%2 == 0) || row[4].S != label {
				t.Fatal("reopen mismatch", group.Tags, row, v)
			}
			count++
		}
		if count != len(expected) {
			t.Fatal(count, len(expected))
		}
	}
	if groups != devices {
		t.Fatal(groups)
	}
	t.Logf("%s/%s background windows=%d rows=%d total rows=%d write=%s maintenance=%s queryP99=%s", workload, policy, run.BackgroundWindows, run.BackgroundRows, run.TotalRows, time.Duration(run.WriteNanos), time.Duration(run.MaintenanceNanos), time.Duration(run.QueryP99))
	return run
}
func ageScheduleReportWindows(t *testing.T, s *Database, idle bool) uint64 {
	t.Helper()
	ids := s.testIDs(math.MinInt64, math.MaxInt64)
	var pending uint64
	for _, id := range ids {
		data, release, e := s.testLease(t.Context(), id, false)
		if e != nil {
			t.Fatal(e)
		}
		e = data.db().Update(func(tx *namespaceTxn) error {
			opts := badger.DefaultIteratorOptions
			opts.PrefetchValues = false
			opts.Prefix = []byte("w/")
			it := tx.NewIterator(opts)
			defer it.Close()
			for it.Seek([]byte("w/")); it.ValidForPrefix([]byte("w/")); it.Next() {
				key := it.Item().KeyCopy(nil)
				var m windowManifest
				if e := getObject(tx, string(key), &m); e != nil {
					return e
				}
				if m.PendingSince != 0 {
					m.PendingSince -= int64(time.Minute)
				}
				m.Updated = time.Now().UnixNano()
				if idle {
					m.Updated -= int64(time.Minute)
				}
				pending = max(pending, m.PendingRows)
				if e := putObject(tx, string(key), m); e != nil {
					return e
				}
			}
			return nil
		})
		release()
		if e != nil {
			t.Fatal(e)
		}
	}
	return pending
}

// Diagnostics run after each measured phase, holding no user iterator. File
// lengths and logical historical entries are kept separate from live backlog.
func captureScheduleCheckpoint(t *testing.T, s *Database, round int) scheduleCheckpoint {
	t.Helper()
	checkpoint := scheduleCheckpoint{Round: round, Scheduling: s.MaintenanceStats().Compaction}
	stats := footprintDB{Levels: map[int]int{}}
	if e := inspectFootprintDB(t.Context(), s.owner.engine, &stats); e != nil {
		t.Fatal(e)
	}
	files, e := inspectFootprintFiles(s.owner.root)
	if e != nil {
		t.Fatal(e)
	}
	checkpoint.Storage = footprintMeasurement{Phase: fmt.Sprintf("poll_%d", round), Files: files, Database: stats}
	return checkpoint
}

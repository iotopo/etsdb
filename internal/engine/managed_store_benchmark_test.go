package engine

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// TestManagedStoreReport is an opt-in, whole-Store comparison workload. Run
// unchanged before and after migrating the storage adapter, without race flags.
func TestManagedStoreReport(t *testing.T) {
	if os.Getenv("ETSDB_MANAGED_STORE_REPORT") != "1" {
		t.Skip("set ETSDB_MANAGED_STORE_REPORT=1")
	}
	for _, c := range []struct {
		name            string
		workers, batch  int
		mixed, maintain bool
	}{
		{"single", 1, 1, false, false}, {"writers8", 8, 1, false, false},
		{"batch64", 1, 64, false, false}, {"mixed8", 8, 1, true, false}, {"overwrite-compact", 1, 64, false, true},
	} {
		for repeat := range 3 {
			t.Run(fmt.Sprintf("%s/%d", c.name, repeat), func(t *testing.T) {
				ctx := context.Background()
				root := filepath.Join(t.TempDir(), "db")
				s, e := createTestDatabase(root, DatabaseOptions{CompressionWindow: time.Hour}, Options{Compaction: CompactionOptions{Disabled: true}})
				if e != nil {
					t.Fatal(e)
				}
				closed := false
				defer func() {
					if !closed {
						_ = s.Close(ctx)
					}
				}()
				base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				const rows = 4096
				makeRecords := func(w, begin, n, round int) []Record {
					out := make([]Record, n)
					for i := range n {
						out[i] = Record{Table: "telemetry", Tags: map[string]string{"device": fmt.Sprint(w)}, Timestamp: base.Add(time.Duration(begin+i) * time.Millisecond), Fields: map[string]any{"counter": int64(round*rows + begin + i), "temperature": 20.0 + float64(i%100)/10, "running": true}}
					}
					return out
				}
				// Warm schema/catalog and one series for each writer before measuring.
				for w := range c.workers {
					if e = s.WriteBatch(t.Context(), makeRecords(w, 0, 1, 0)); e != nil {
						t.Fatal(e)
					}
				}
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				latencies := make([][]int64, c.workers)
				failures := make(chan error, c.workers)
				var wg sync.WaitGroup
				started := time.Now()
				for w := range c.workers {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						rounds := 1
						if c.maintain {
							rounds = 8
						}
						for round := range rounds {
							for begin := 0; begin < rows/c.workers; begin += c.batch {
								records := makeRecords(w, begin, min(c.batch, rows/c.workers-begin), round)
								start := storeProbeNow()
								err := s.WriteBatch(t.Context(), records)
								latencies[w] = append(latencies[w], storeProbeNow()-start)
								if err != nil {
									failures <- err
									return
								}
								if c.mixed {
									result, err := s.Query(ctx, &Query{Table: "telemetry", Tags: map[string]string{"device": fmt.Sprint(w)}, Since: new(records[0].Timestamp), Until: new(records[len(records)-1].Timestamp.Add(time.Millisecond))})
									if err == nil {
										_, err = result.Collect()
									}
									if err != nil {
										failures <- err
										return
									}
								}
							}
							if c.maintain {
								if err := s.Compact(ctx); err != nil {
									failures <- err
									return
								}
							}
						}
					}(w)
				}
				wg.Wait()
				elapsed := time.Since(started)
				runtime.ReadMemStats(&after)
				close(failures)
				for err := range failures {
					t.Fatal(err)
				}
				lat := []int64{}
				for _, part := range latencies {
					lat = append(lat, part...)
				}
				sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
				if e = s.Close(ctx); e != nil {
					t.Fatal(e)
				}
				closed = true
				var disk int64
				if e = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
					if err != nil {
						return err
					}
					if !d.IsDir() {
						i, e := d.Info()
						if e != nil {
							return e
						}
						disk += i.Size()
					}
					return nil
				}); e != nil {
					t.Fatal(e)
				}
				// Check reopened Store, including compression/recovery state, outside timing.
				s, e = openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
				if e != nil {
					t.Fatal(e)
				}
				closed = false
				result, e := s.Query(ctx, &Query{Table: "telemetry"})
				if e != nil {
					t.Fatal(e)
				}
				data, e := result.Collect()
				if e != nil {
					t.Fatal(e)
				}
				count := 0
				for _, series := range data.Series {
					count += len(series.Values)
				}
				if count != rows {
					t.Fatalf("rows=%d want=%d", count, rows)
				}
				rounds := 1
				if c.maintain {
					rounds = 8
				}
				samples := rows * rounds
				t.Logf("STORE_METRIC case=%s repeat=%d samples=%d samples_per_sec=%.0f write_p95_us=%.3f write_p99_us=%.3f heap_delta_bytes=%d alloc_bytes=%d disk_bytes=%d", c.name, repeat, samples, float64(samples)/elapsed.Seconds(), float64(lat[int(float64(len(lat)-1)*.95)])/1000, float64(lat[int(float64(len(lat)-1)*.99)])/1000, int64(after.HeapAlloc)-int64(before.HeapAlloc), after.TotalAlloc-before.TotalAlloc, disk)
			})
		}
	}
}

// TestManagedStoreDiskGrowth reports bounded repeated overwrites and maintenance,
// not an hours-long soak. It checks values across repeated close/reopen cycles.
func TestManagedStoreDiskGrowth(t *testing.T) {
	if os.Getenv("ETSDB_MANAGED_STORE_REPORT") != "1" {
		t.Skip("set ETSDB_MANAGED_STORE_REPORT=1")
	}
	root := filepath.Join(t.TempDir(), "db")
	opts := Options{Compaction: CompactionOptions{Disabled: true}}
	s, e := createTestDatabase(root, DatabaseOptions{CompressionWindow: time.Hour}, opts)
	if e != nil {
		t.Fatal(e)
	}
	closed := false
	defer func() {
		if !closed {
			_ = s.Close(context.Background())
		}
	}()
	const rows = 8192
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	records := make([]Record, rows)
	for i := range rows {
		records[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Millisecond), Fields: map[string]any{"counter": int64(i), "temperature": float64(i % 100)}}
	}
	for round := range 64 {
		for i := range records {
			records[i].Fields["counter"] = int64(round*rows + i)
		}
		for begin := 0; begin < rows; begin += 64 {
			if e = s.WriteBatch(t.Context(), records[begin:begin+64]); e != nil {
				t.Fatal(e)
			}
		}
		if e = s.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
		if (round+1)%8 != 0 {
			continue
		}
		id, e := s.testWindowID(s.clock.encode(at))
		if e != nil {
			t.Fatal(e)
		}
		p, release, e := s.testLease(t.Context(), id, false)
		if e != nil {
			t.Fatal(e)
		}
		if e = p.db().engine.Flatten(1); e != nil {
			release()
			t.Fatal(e)
		}
		rewrites := 0
		for range 32 {
			e = p.db().engine.RunValueLogGC(.5)
			if errors.Is(e, badger.ErrNoRewrite) {
				break
			}
			if e != nil {
				release()
				t.Fatal(e)
			}
			rewrites++
		}
		release()
		if e = s.Close(t.Context()); e != nil {
			t.Fatal(e)
		}
		closed = true
		var disk int64
		if e = filepath.WalkDir(root, func(_ string, d fs.DirEntry, e error) error {
			if e != nil {
				return e
			}
			if !d.IsDir() {
				i, e := d.Info()
				if e != nil {
					return e
				}
				disk += i.Size()
			}
			return nil
		}); e != nil {
			t.Fatal(e)
		}
		runtime.GC()
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		t.Logf("STORE_GROWTH rounds=%d samples=%d disk_bytes=%d heap_bytes=%d gc_rewrites=%d", round+1, (round+1)*rows, disk, mem.HeapAlloc, rewrites)
		s, e = openTestDatabase(root, opts)
		if e != nil {
			t.Fatal(e)
		}
		closed = false
		result, e := s.Query(t.Context(), &Query{Table: "t", Fields: []QueryField{{Name: "counter"}}})
		if e != nil {
			t.Fatal(e)
		}
		collected, e := result.Collect()
		if e != nil {
			t.Fatal(e)
		}
		if len(collected.Series) != 1 || len(collected.Series[0].Values) != rows {
			t.Fatal("reopen row count mismatch")
		}
		for i, row := range collected.Series[0].Values {
			if row[1].I != int64(round*rows+i) {
				t.Fatalf("reopen row %d counter=%d", i, row[1].I)
			}
		}
	}
}

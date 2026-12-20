package managedprobe

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// BenchmarkTransactions uses disjoint worker keys, avoiding application conflicts.
// All cases use disk-backed synchronous commits and identical Badger options.
func BenchmarkTransactions(b *testing.B) {
	for _, work := range []struct {
		name           string
		workers, batch int
		mixed          bool
	}{
		{"single", 1, 1, false}, {"writers8", 8, 1, false}, {"batch16", 1, 16, false}, {"mixed8", 8, 1, true},
	} {
		for _, managed := range []bool{false, true} {
			mode := "normal"
			if managed {
				mode = "managed"
			}
			b.Run(work.name+"/"+mode, func(b *testing.B) {
				path := b.TempDir()
				opts := options(path)
				var update func(func(*badger.Txn) error) error
				var view func(func(*badger.Txn) error) error
				var closeDB func() error
				if managed {
					d, e := Open(opts)
					if e != nil {
						b.Fatal(e)
					}
					update = func(fn func(*badger.Txn) error) error { return d.Update(bg, fn) }
					view = func(fn func(*badger.Txn) error) error { return d.View(bg, fn) }
					closeDB = func() error { return d.Close(bg) }
				} else {
					d, e := badger.Open(opts)
					if e != nil {
						b.Fatal(e)
					}
					update = d.Update
					view = d.View
					closeDB = d.Close
				}
				closed := false
				defer func() {
					if !closed {
						_ = closeDB()
					}
				}()
				keys := make([][][]byte, work.workers)
				for w := range work.workers {
					for j := range work.batch {
						keys[w] = append(keys[w], fmt.Appendf(nil, "worker/%d/%d", w, j))
					}
				}
				payload := make([]byte, 128)
				if e := update(func(tx *badger.Txn) error {
					for _, group := range keys {
						for _, k := range group {
							if e := tx.Set(k, payload); e != nil {
								return e
							}
						}
					}
					return nil
				}); e != nil {
					b.Fatal(e)
				}
				lat := make([]int64, b.N)
				var next atomic.Int64
				var wg sync.WaitGroup
				var failOnce sync.Once
				var failure error
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				b.ReportAllocs()
				b.ResetTimer()
				start := time.Now()
				for w := range work.workers {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						for {
							i := int(next.Add(1) - 1)
							if i >= b.N {
								return
							}
							beg := preciseNow()
							var e error
							if work.mixed && i%5 != 0 {
								e = view(func(tx *badger.Txn) error { _, e := tx.Get(keys[w][0]); return e })
							} else {
								e = update(func(tx *badger.Txn) error {
									for _, k := range keys[w] {
										if e := tx.Set(k, payload); e != nil {
											return e
										}
									}
									return nil
								})
							}
							lat[i] = preciseNow() - beg
							if e != nil {
								failOnce.Do(func() { failure = e })
								return
							}
						}
					}(w)
				}
				wg.Wait()
				elapsed := time.Since(start)
				b.StopTimer()
				runtime.ReadMemStats(&after)
				if failure != nil {
					b.Fatal(failure)
				}
				writeLat := make([]int64, 0, len(lat))
				for i, v := range lat {
					if !work.mixed || i%5 == 0 {
						writeLat = append(writeLat, v)
					}
				}
				sort.Slice(writeLat, func(i, j int) bool { return writeLat[i] < writeLat[j] })
				for _, p := range []struct {
					name string
					q    float64
				}{{"write-p50-us", .50}, {"write-p95-us", .95}, {"write-p99-us", .99}} {
					b.ReportMetric(float64(writeLat[int(float64(len(writeLat)-1)*p.q)])/1000, p.name)
				}
				sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
				for _, p := range []struct {
					name string
					q    float64
				}{{"p50-us", .50}, {"p95-us", .95}, {"p99-us", .99}} {
					b.ReportMetric(float64(lat[int(float64(len(lat)-1)*p.q)])/1000, p.name)
				}
				b.ReportMetric(float64(b.N)/elapsed.Seconds(), "txn/s")
				b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)), "heap-delta-B")
				var liveBytes int64
				_ = filepath.WalkDir(path, func(_ string, d fs.DirEntry, e error) error {
					if e != nil {
						return e
					}
					if !d.IsDir() {
						i, e := d.Info()
						if e != nil {
							return e
						}
						liveBytes += i.Size()
					}
					return nil
				})
				if e := closeDB(); e != nil {
					b.Fatal(e)
				}
				closed = true
				var disk int64
				if e := filepath.WalkDir(path, func(_ string, d fs.DirEntry, e error) error {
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
					b.Fatal(e)
				}
				b.ReportMetric(float64(disk), "closed-disk-B")
				b.ReportMetric(float64(liveBytes), "live-disk-B")
			})
		}
	}
}

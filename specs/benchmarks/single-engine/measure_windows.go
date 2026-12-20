//go:build windows

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"syscall"
	"time"
	"unsafe"

	"github.com/iotopo/etsdb"
)

type memoryCounters struct {
	Cb, Faults                                                                      uint32
	Peak, Working, PagedPeak, Paged, NonPagedPeak, NonPaged, Pagefile, PagefilePeak uintptr
}

func main() {
	n, _ := strconv.Atoi(os.Args[1])
	ctx := context.Background()
	root, _ := os.MkdirTemp("", "etsdb-measure-data-")
	defer os.RemoveAll(root)
	opts := etsdb.Options{Retention: etsdb.RetentionOptions{Paused: true}, Compaction: etsdb.CompactionOptions{Disabled: true}}
	at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	engine, e := etsdb.Create(root, opts)
	if e != nil {
		panic(e)
	}
	defer engine.Close(ctx)
	var db etsdb.Database
	for i := 0; i < n; i++ {
		db, e = engine.CreateDatabase(ctx, fmt.Sprint(i), etsdb.DatabaseOptions{CompressionWindow: time.Hour})
		if e != nil {
			panic(e)
		}
		if e = db.Write(context.Background(), "seed", nil, at, map[string]any{"v": 1}); e != nil {
			panic(e)
		}
	}
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	m := memoryCounters{}
	m.Cb = uint32(unsafe.Sizeof(m))
	h, _ := syscall.GetCurrentProcess()
	syscall.NewLazyDLL("psapi.dll").NewProc("GetProcessMemoryInfo").Call(uintptr(h), uintptr(unsafe.Pointer(&m)), unsafe.Sizeof(m))
	var handles uint32
	syscall.NewLazyDLL("kernel32.dll").NewProc("GetProcessHandleCount").Call(uintptr(h), uintptr(unsafe.Pointer(&handles)))
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	out := map[string]any{"databases": n, "goroutines": runtime.NumGoroutine(), "rss_bytes": m.Working, "heap_bytes": stats.HeapAlloc, "handles": handles, "badger_manifests": 0}
	files := 0
	filepath.WalkDir(root, func(_ string, d os.DirEntry, e error) error {
		if e == nil && d.Name() == "MANIFEST" {
			files++
		}
		return e
	})
	out["badger_manifests"] = files
	if len(os.Args) > 2 && n == 1 {
		writes := []int64{}
		start := qpc()
		for batch := 0; batch < 64; batch++ {
			rs := make([]etsdb.Record, 64)
			for i := range rs {
				j := batch*64 + i
				rs[i] = etsdb.Record{Table: "telemetry", Tags: map[string]string{"device": fmt.Sprint(j % 8)}, Timestamp: at.Add(time.Duration(j) * time.Millisecond), Fields: map[string]any{"v": j, "temperature": float64(j) / 10}}
			}
			t := qpc()
			if e := db.WriteBatch(context.Background(), rs); e != nil {
				panic(e)
			}
			writes = append(writes, elapsed(t).Nanoseconds())
		}
		out["write_rows_per_second"] = 4096 / elapsed(start).Seconds()
		sort.Slice(writes, func(i, j int) bool { return writes[i] < writes[j] })
		out["write_batch_p50_ns"] = writes[len(writes)/2]
		out["write_batch_p95_ns"] = writes[len(writes)*95/100]
		out["write_batch_p99_ns"] = writes[len(writes)*99/100]
		t := qpc()
		if e := db.Compact(ctx); e != nil {
			panic(e)
		}
		out["compact_ns"] = elapsed(t).Nanoseconds()
		latencies := []int64{}
		for i := 0; i < 64; i++ {
			t = qpc()
			r, e := db.Query(ctx, &etsdb.Query{Table: "telemetry", Fields: []etsdb.QueryField{{Name: "v"}}, Limit: 128})
			if e != nil {
				panic(e)
			}
			if _, e = r.Collect(); e != nil {
				panic(e)
			}
			latencies = append(latencies, elapsed(t).Nanoseconds())
		}
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		out["query_p50_ns"] = latencies[32]
		out["query_p95_ns"] = latencies[60]
		out["query_p99_ns"] = latencies[63]
		t = qpc()
		if _, e := engine.BackupStore(ctx, filepath.Join(filepath.Dir(root), filepath.Base(root)+"-backup")); e != nil {
			panic(e)
		}
		out["backup_ns"] = elapsed(t).Nanoseconds()
		defer os.RemoveAll(filepath.Join(filepath.Dir(root), filepath.Base(root)+"-backup"))
	}
	json.NewEncoder(os.Stdout).Encode(out)
}

var qpcProc = syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceCounter")
var frequency = func() int64 {
	var f int64
	syscall.NewLazyDLL("kernel32.dll").NewProc("QueryPerformanceFrequency").Call(uintptr(unsafe.Pointer(&f)))
	return f
}()

func qpc() int64 { var t int64; qpcProc.Call(uintptr(unsafe.Pointer(&t))); return t }
func elapsed(start int64) time.Duration {
	return time.Duration((qpc() - start) * int64(time.Second) / frequency)
}

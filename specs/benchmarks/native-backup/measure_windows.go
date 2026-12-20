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
	if len(os.Args) > 1 && os.Args[1] == "postings" {
		measurePostings()
		return
	}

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
		rows := 4096
		queries := 64
		if v := os.Getenv("ETSDB_MEASURE_ROWS"); v != "" {
			rows, e = strconv.Atoi(v)
			if e != nil || rows < 64 || rows%64 != 0 {
				panic("rows must be a positive multiple of 64")
			}
		}
		if v := os.Getenv("ETSDB_MEASURE_QUERIES"); v != "" {
			queries, e = strconv.Atoi(v)
			if e != nil || queries < 1 {
				panic("queries must be positive")
			}
		}
		out["rows"] = rows
		out["queries"] = queries
		writes := []int64{}
		start := qpc()
		for batch := 0; batch < rows/64; batch++ {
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
		out["write_rows_per_second"] = float64(rows) / elapsed(start).Seconds()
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
		for i := 0; i < queries; i++ {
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
		out["query_p50_ns"] = latencies[len(latencies)/2]
		out["query_p95_ns"] = latencies[len(latencies)*95/100]
		out["query_p99_ns"] = latencies[len(latencies)*99/100]
		t = qpc()
		info, e := engine.BackupStore(ctx, filepath.Join(filepath.Dir(root), filepath.Base(root)+"-backup"))
		if e != nil {
			panic(e)
		}
		out["backup_ns"] = elapsed(t).Nanoseconds()
		out["backup_bytes"] = info.TotalBytes
		if len(os.Args) > 3 {
			restored := filepath.Join(filepath.Dir(root), filepath.Base(root)+"-restored")
			defer os.RemoveAll(restored)
			t = qpc()
			if _, e = etsdb.Restore(ctx, filepath.Join(filepath.Dir(root), filepath.Base(root)+"-backup"), restored); e != nil {
				panic(e)
			}
			out["restore_ns"] = elapsed(t).Nanoseconds()
			r, e := etsdb.Open(restored, opts)
			if e != nil {
				panic(e)
			}
			rd, e := r.Database(ctx, "0")
			if e != nil {
				panic(e)
			}
			count, e := rd.Count(ctx, &etsdb.Query{Table: "telemetry"})
			if e != nil || count != int64(rows) {
				panic(fmt.Sprintf("restored rows=%d expected=%d err=%v", count, rows, e))
			}
			if e = r.Close(ctx); e != nil {
				panic(e)
			}
			out["restored_rows"] = count
		}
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

// measurePostings isolates the last table/tag posting list, with unrelated
// metadata following it in physical family order. Fixture creation is untimed.
func measurePostings() {
	ctx := context.Background()
	root, e := os.MkdirTemp("", "etsdb-postings-bench-")
	if e != nil {
		panic(e)
	}
	defer os.RemoveAll(root)
	opts := etsdb.Options{Retention: etsdb.RetentionOptions{Paused: true}, Compaction: etsdb.CompactionOptions{Disabled: true}}
	engine, e := etsdb.Create(root, opts)
	if e != nil {
		panic(e)
	}
	defer engine.Close(ctx)
	db, e := engine.CreateDatabase(ctx, "0", etsdb.DatabaseOptions{})
	if e != nil {
		panic(e)
	}
	at := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for table := 0; table < 64; table++ {
		rs := make([]etsdb.Record, 128)
		for i := range rs {
			rs[i] = etsdb.Record{Table: fmt.Sprintf("t%03d", table), Tags: map[string]string{"zone": "z", "device": fmt.Sprintf("%03d", i)}, Timestamp: at, Fields: map[string]any{"v": i}}
		}
		for from := 0; from < len(rs); from += 64 {
			if e = db.WriteBatch(context.Background(), rs[from:from+64]); e != nil {
				panic(e)
			}
		}
	}
	result := map[string]any{"tables": 64, "series_per_table": 128, "total_series": 8192, "queries_per_case": 64}
	for _, useTag := range []bool{false, true} {
		q := &etsdb.Query{Table: "t063", Fields: []etsdb.QueryField{{Name: "v"}}, Limit: 1}
		name := "table"
		if useTag {
			q.Tags = map[string]string{"zone": "z"}
			name = "tag"
		}
		query := func() {
			r, e := db.Query(ctx, q)
			if e != nil {
				panic(e)
			}
			v, e := r.Collect()
			if e != nil {
				panic(e)
			}
			rows := 0
			for _, s := range v.Series {
				rows += len(s.Values)
			}
			if rows != 1 {
				panic(fmt.Sprintf("unexpected rows %d", rows))
			}
		}
		for i := 0; i < 3; i++ {
			query()
		}
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		latencies := make([]int64, 64)
		for i := range latencies {
			start := qpc()
			query()
			latencies[i] = elapsed(start).Nanoseconds()
		}
		runtime.ReadMemStats(&after)
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		result[name] = map[string]any{"p50_ns": latencies[32], "p95_ns": latencies[60], "p99_ns": latencies[63], "alloc_bytes_per_query": (after.TotalAlloc - before.TotalAlloc) / 64, "allocs_per_query": (after.Mallocs - before.Mallocs) / 64}
	}
	json.NewEncoder(os.Stdout).Encode(result)
}

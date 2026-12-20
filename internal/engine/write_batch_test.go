package engine

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestWriteBatchValidationAndRollback(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprint(persistent), func(t *testing.T) {
			db := streamTestStore(t, persistent)
			e := &point.Point{Table: "a", Tags: map[string]string{"line": "A"}, Timestamp: time.Now().UTC()}
			if err := writeTestBatch(db, []*point.Point{e, nil}); err == nil {
				t.Fatal("invalid batch succeeded")
			}
			rows, err := db.queryPoints(&Query{Table: "a"})
			if err != nil || len(rows) != 0 {
				t.Fatal("validation wrote partial batch", err)
			}
			id, _ := db.testWindowID(db.clock.encode(e.Timestamp))
			_, release, _ := db.testLease(t.Context(), id, true)
			release()
			last := *e
			last.Fields = map[string]point.Value{"n": point.NewInt(2)}
			if err := writeTestBatch(db, []*point.Point{e, &last}); err != nil {
				t.Fatal(err)
			}
			got, err := db.Get(t.Context(), e.Table, e.Tags)
			if err != nil || got.Fields["n"].I != 2 {
				t.Fatal("last duplicate must win", err)
			}
			if err := deleteTestPoint(db, got); err != nil {
				t.Fatal(err)
			}
			if err := writeTestPoint(db, e); err != nil {
				t.Fatal(err)
			}
			rows, err = db.queryPoints(&Query{Table: "a", Tags: e.Tags})
			if err != nil || len(rows) != 1 {
				t.Fatal("recreated series not indexed", err)
			}
		})
	}
}

func TestConcurrentWriteBatches(t *testing.T) {
	db := streamTestStore(t, true)
	base := time.Now().UTC()
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			batch := make([]*point.Point, 50)
			for i := range batch {
				batch[i] = &point.Point{Table: "a", Tags: map[string]string{"line": "A", "worker": fmt.Sprint(worker % 2)}, Timestamp: base.Add(time.Duration(worker*50+i) * time.Second)}
			}
			errs <- writeTestBatch(db, batch)
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.queryPoints(&Query{Table: "a"})
	if err != nil || len(rows) != 400 {
		t.Fatalf("rows=%d err=%v", len(rows), err)
	}
}

// Run with -bench BenchmarkWrite -benchmem. Each op writes size samples.
func BenchmarkWrite(b *testing.B) {
	for _, size := range []int{1, 100} {
		for _, fresh := range []bool{false, true} {
			b.Run(fmt.Sprintf("batch=%d/new_series=%t", size, fresh), func(b *testing.B) {
				store, err := openConfiguredTestStore(&testConfig{Storage: testStorageConfig{DataDir: b.TempDir()}})
				if err != nil {
					b.Fatal(err)
				}
				defer store.Close(context.Background())
				batch := make([]*point.Point, size)
				base := time.Now().UTC()
				for i := range batch {
					batch[i] = &point.Point{Table: "a", Tags: map[string]string{"line": "A"}, Fields: map[string]point.Value{"n": point.NewFloat(1)}}
				}
				b.ReportAllocs()
				b.ResetTimer()
				for n := 0; n < b.N; n++ {
					for i, e := range batch {
						e.Timestamp = base.Add(time.Duration(n*size + i))
						if fresh {
							e.Table = fmt.Sprint(n*size + i)
						}
					}
					if size == 1 {
						err = writeTestPoint(store, batch[0])
					} else {
						err = writeTestBatch(store, batch)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(b.N*size)/b.Elapsed().Seconds(), "samples/s")
				if fresh {
					b.ReportMetric(float64(b.N*size), "unique_series")
				} else {
					b.ReportMetric(1, "unique_series")
				}
			})
		}
	}
}

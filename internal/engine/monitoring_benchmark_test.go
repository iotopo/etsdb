package engine

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// This benchmark also builds against the pre-monitoring revision. Reflection only
// configures optional startup settings, outside the measured section.
var opsForMixed = [...]string{"write", "batch", "raw", "aggregate"}

func BenchmarkMonitoringWorkload(b *testing.B) {
	ops := []string{"write", "batch", "raw", "aggregate"}
	if os.Getenv("ETSDB_BENCH_MIXED") == "1" {
		ops = []string{"mixed"}
	}
	for _, op := range ops {
		b.Run(op, func(b *testing.B) {
			opts := Options{}
			cfg := reflect.ValueOf(&opts).Elem().FieldByName("Monitoring")
			if cfg.IsValid() {
				v := reflect.New(cfg.Type().Elem())
				v.Elem().FieldByName("Enabled").SetBool(os.Getenv("ETSDB_BENCH_HISTORY") != "off")
				v.Elem().FieldByName("Interval").SetInt(int64(10 * time.Second))
				v.Elem().FieldByName("Retention").SetInt(int64(7 * 24 * time.Hour))
				cfg.Set(v)
			}
			s, err := Create(b.TempDir(), opts)
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close(context.Background())
			d, err := s.CreateDatabase(context.Background(), "bench", DatabaseOptions{})
			if err != nil {
				b.Fatal(err)
			}
			base := time.Now()
			batch := make([]Record, 100)
			for i := range batch {
				batch[i] = Record{Table: "t", Timestamp: base.Add(time.Duration(i) * time.Second), Fields: map[string]any{"v": float64(i)}}
			}
			if err = d.WriteBatch(b.Context(), batch); err != nil {
				b.Fatal(err)
			}
			q := &Query{Table: "t", Since: new(base), Until: new(base.Add(100 * time.Second))}
			aggregate := *q
			aggregate.Interval = 10 * time.Second
			aggregate.Fields = []QueryField{{Name: "v", Aggregate: AggregateAvg}}
			if op == "aggregate" {
				q = &aggregate
			}
			writeTable := "t"
			if op == "mixed" {
				writeTable = "write_t"
				for i := range batch {
					batch[i].Table = writeTable
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				work := op
				if op == "mixed" {
					work = opsForMixed[i%4]
				}
				selected := q
				if work == "aggregate" {
					selected = &aggregate
				}
				switch work {
				case "write":
					err = d.Write(b.Context(), writeTable, nil, base, map[string]any{"v": float64(i)})
				case "batch":
					err = d.WriteBatch(b.Context(), batch)
				default:
					var r *Result
					r, err = d.Query(context.Background(), selected)
					if err == nil {
						for group, e := range r.Series {
							if e != nil {
								err = e
								break
							}
							for _, e := range group.Rows {
								if e != nil {
									err = e
									break
								}
							}
						}
					}
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if op == "mixed" && b.Elapsed() >= 10*time.Second && os.Getenv("ETSDB_BENCH_HISTORY") != "off" {
				method := reflect.ValueOf(s).MethodByName("Stats")
				if method.IsValid() {
					count := method.Call(nil)[0].FieldByName("Monitor").FieldByName("SuccessTotal").Uint()
					if count == 0 {
						b.Fatal("sustained benchmark did not complete a history sample")
					}
					b.ReportMetric(float64(count), "history-samples")
				}
			}
		})
	}
}
func BenchmarkMonitoringStorageClassification(b *testing.B) {
	ids := map[uint64]bool{}
	for id := uint64(1); id <= 1000; id++ {
		ids[id] = true
	}
	tables := make([]badger.TableInfo, 10000)
	for i := range tables {
		id := uint64(i%1000 + 1)
		tables[i] = badger.TableInfo{Left: append(namespacePrefix(id), 1), Right: append(namespacePrefix(id), 2), OnDiskSize: 1 << 20}
	}
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, total := classifyStorage(tables, ids, now)
		if total == 0 {
			b.Fatal(total)
		}
	}
}
func BenchmarkMonitoringResources1000Databases(b *testing.B) {
	cfg := DefaultMonitoringConfig()
	cfg.Enabled = false
	s, err := openStore(b.TempDir(), Options{Monitoring: &cfg}, modeCreate, false)
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close(context.Background())
	for i := 0; i < 1000; i++ {
		if _, err = s.CreateDatabase(context.Background(), fmt.Sprint(i), DatabaseOptions{}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.observeResources(context.Background())
	}
}

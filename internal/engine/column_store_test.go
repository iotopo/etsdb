package engine

import (
	"context"
	"errors"
	"math"
	"os"
	"os/exec"
	"reflect"
	"sync"
	"testing"
	"time"
)

func columnTestStore(t *testing.T) *Database {
	t.Helper()
	s, e := createTestDatabase(t.TempDir(), DatabaseOptions{Precision: PrecisionNanosecond, CompressionWindow: time.Hour}, Options{Compaction: CompactionOptions{Disabled: true, BlockRows: 17, CacheBytes: 1 << 20}})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close(context.Background()) })
	return s
}
func TestColumnCompactionProjectionAndSchema(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := make([]Record, 150)
	for i := range batch {
		f := map[string]any{"n": i, "temperature": 20 + float64(i)/100, "state": i%2 == 0, "label": "repeat", "observed": at.Add(time.Duration(i))}
		if i%3 == 0 {
			delete(f, "temperature")
		}
		batch[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: f}
	}
	if e := s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	before, e := s.Query(t.Context(), &Query{Table: "t"})
	if e != nil {
		t.Fatal(e)
	}
	want, e := before.Collect()
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	for _, reverse := range []bool{false, true} {
		result, e := s.Query(t.Context(), &Query{Table: "t", Reverse: reverse})
		if e != nil {
			t.Fatal(e)
		}
		got, e := result.Collect()
		if e != nil {
			t.Fatal(e)
		}
		if reverse {
			values := got.Series[0].Values
			for i, j := 0, len(values)-1; i < j; i, j = i+1, j-1 {
				values[i], values[j] = values[j], values[i]
			}
		}
		if !reflect.DeepEqual(want, got) {
			for i, row := range got.Series[0].Values {
				if !reflect.DeepEqual(row, want.Series[0].Values[i]) {
					t.Fatalf("reverse=%v row=%d got=%+v want=%+v", reverse, i, row, want.Series[0].Values[i])
				}
			}
			t.Fatalf("compaction changed shape: got=%+v want=%+v", got, want)
		}
	}
	schemas, e := s.Schema(t.Context(), "t")
	if e != nil || len(schemas) != 5 {
		t.Fatal(schemas, e)
	}
	if e = s.Write(t.Context(), "t", nil, at, map[string]any{"n": "bad"}); !errors.Is(e, ErrFieldTypeConflict) {
		t.Fatal(e)
	}
	if e = s.Write(t.Context(), "t", nil, at, map[string]any{"n": 999}); e != nil {
		t.Fatal(e)
	}
	p, e := s.GetAt(t.Context(), "t", at)
	if e != nil || len(p.Fields) != 4 || p.Fields["n"].I != 999 || p.Fields["label"].S != "repeat" || !p.Fields["state"].B || !p.Fields["observed"].T.Equal(at) {
		t.Fatal(p, e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	p, e = s.GetAt(t.Context(), "t", at)
	if e != nil || len(p.Fields) != 4 || p.Fields["n"].I != 999 || p.Fields["label"].S != "repeat" || !p.Fields["state"].B || !p.Fields["observed"].T.Equal(at) {
		t.Fatal(p, e)
	}
	root := s.owner.root
	s.Close(t.Context())
	reopened, e := openTestDatabase(root, Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close(t.Context())
	p, e = reopened.GetAt(t.Context(), "t", at)
	if e != nil || p.Fields["n"].I != 999 {
		t.Fatal(p, e)
	}
}
func TestColumnPinnedReaderPublication(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, packed := range []bool{false, true} {
		for i := 0; i < 40; i++ {
			if e := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); e != nil {
				t.Fatal(e)
			}
		}
		if packed {
			if e := s.Compact(t.Context()); e != nil {
				t.Fatal(e)
			}
		}
		result, e := s.Query(t.Context(), &Query{Table: "t"})
		if e != nil {
			t.Fatal(e)
		}
		count := 0
		for group, e := range result.Series {
			if e != nil {
				t.Fatal(e)
			}
			for row, e := range group.Rows {
				if e != nil {
					t.Fatal(e)
				}
				if count == 0 {
					if e = s.Delete(t.Context(), DeleteOptions{Table: "t"}); e != nil {
						t.Fatal(e)
					}
					if e = s.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"n": 99}); e != nil {
						t.Fatal(e)
					}
					if e = s.Compact(t.Context()); e != nil {
						t.Fatal(e)
					}
				}
				if row[1].I != int64(count) {
					t.Fatalf("snapshot row %d: %v", count, row)
				}
				count++
			}
		}
		if count != 40 {
			t.Fatal(count)
		}
		if e = s.Compact(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
}
func TestColumnSchemaSnapshotAndGeneration(t *testing.T) {
	s := columnTestStore(t)
	at := time.Now()
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"a": 1, "nullable": nil}); e != nil {
		t.Fatal(e)
	}
	r, e := s.Query(t.Context(), &Query{Table: "t"})
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"b": true}); e != nil {
		t.Fatal(e)
	}
	c, e := r.Collect()
	if e != nil || !reflect.DeepEqual(c.Series[0].Columns, []string{"time", "a"}) {
		t.Fatal(c, e)
	}
	if e = s.DropTable(t.Context(), "t"); e != nil {
		t.Fatal(e)
	}
	if e = s.Write(t.Context(), "t", nil, at, map[string]any{"a": "new"}); e != nil {
		t.Fatal(e)
	}
}
func TestColumnConcurrentReadWriteCompact(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	fail := make(chan error, 3)
	for worker := 0; worker < 3; worker++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				var e error
				switch w {
				case 0:
					e = s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i})
				case 1:
					e = s.Compact(context.Background())
				case 2:
					var r *Result
					r, e = s.Query(context.Background(), &Query{Table: "t"})
					if e == nil {
						_, e = r.Collect()
					}
				}
				if e != nil {
					fail <- e
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(fail)
	for e := range fail {
		t.Fatal(e)
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	rows, e := s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 30 {
		t.Fatal(len(rows), e)
	}
}
func TestColumnCrashRecovery(t *testing.T) {
	if root := os.Getenv("ETSDB_CRASH_ROOT"); root != "" {
		s, e := openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
		if e != nil {
			panic(e)
		}
		phase := os.Getenv("ETSDB_CRASH_PHASE")
		s.state.compactionHook = func(p string) {
			if p == phase {
				os.Exit(73)
			}
		}
		if e = s.Compact(context.Background()); e != nil {
			panic(e)
		}
		os.Exit(74)
	}
	for _, phase := range []string{"frozen", "staged", "block", "published", "reclaim", "reclaimed"} {
		t.Run(phase, func(t *testing.T) {
			s := columnTestStore(t)
			at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			for i := 0; i < 30; i++ {
				if e := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); e != nil {
					t.Fatal(e)
				}
			}
			if e := s.Compact(t.Context()); e != nil {
				t.Fatal(e)
			}
			if e := s.Delete(t.Context(), DeleteOptions{Table: "t", Until: new(at.Add(10 * time.Second))}); e != nil {
				t.Fatal(e)
			}
			root := s.owner.root
			if e := s.Close(t.Context()); e != nil {
				t.Fatal(e)
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestColumnCrashRecovery$")
			cmd.Env = append(os.Environ(), "ETSDB_CRASH_ROOT="+root, "ETSDB_CRASH_PHASE="+phase)
			out, e := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(e, &exit) || exit.ExitCode() != 73 {
				t.Fatalf("phase %s: %v %s", phase, e, out)
			}
			reopened, e := openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
			if e != nil {
				t.Fatal(e)
			}
			defer reopened.Close(t.Context())
			for i := 0; i < 2; i++ {
				rows, e := reopened.queryPoints(&Query{Table: "t"})
				if e != nil || len(rows) != 20 {
					t.Fatalf("recovery: %d %v", len(rows), e)
				}
				if e = reopened.Compact(t.Context()); e != nil {
					t.Fatal(e)
				}
			}
		})
	}
}
func TestColumnIntegerAggregatesAndOverflow(t *testing.T) {
	s := columnTestStore(t)
	at := time.Now().UTC()
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": int64(math.MaxInt64), "state": true}); e != nil {
		t.Fatal(e)
	}
	if e := s.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"n": int64(1), "state": false}); e != nil {
		t.Fatal(e)
	}
	r, e := s.Query(t.Context(), &Query{Table: "t", Since: &at, Until: new(at.Add(time.Minute)), Interval: time.Minute, Fields: []QueryField{{Name: "n", Aggregate: AggregateSum}}})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = r.Collect(); e == nil {
		t.Fatal("overflow accepted")
	}
	r, e = s.Query(t.Context(), &Query{Table: "t", Since: &at, Until: new(at.Add(time.Minute)), Interval: time.Minute, Fields: []QueryField{{Name: "state", Aggregate: AggregateFirst}, {Name: "state", Aggregate: AggregateLast}, {Name: "state", Aggregate: AggregateCount}}})
	if e != nil {
		t.Fatal(e)
	}
	v, e := r.Collect()
	if e != nil || !v.Series[0].Values[0][1].B || v.Series[0].Values[0][2].B || v.Series[0].Values[0][3].I != 2 {
		t.Fatal(v, e)
	}
}

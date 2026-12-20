package engine

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
	"github.com/iotopo/etsdb/point"
)

func TestPinQueryTableSurvivesRecreation(t *testing.T) {
	s := lifecycleStore(t)
	db, err := CreateDatabaseWithPrepare(t.Context(), s, "app", DatabaseOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	if err := db.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); err != nil {
		t.Fatal(err)
	}
	original := &Query{Table: "t"}
	pinned, _ := PinQueryTable(db, original)
	absent, _ := PinQueryTable(db, &Query{Table: "new-table"})
	if err := db.DropTable(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if err := db.Write(t.Context(), "t", nil, at, map[string]any{"n": 2}); err != nil {
		t.Fatal(err)
	}
	if err := db.Write(t.Context(), "new-table", nil, at, map[string]any{"n": 3}); err != nil {
		t.Fatal(err)
	}
	fresh, _ := PinQueryTable(db, original)
	for _, tc := range []struct {
		query *Query
		want  int
	}{{pinned, 0}, {original, 1}, {fresh, 1}, {absent, 0}} {
		result, err := db.Query(t.Context(), tc.query)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for series, err := range result.Series {
			if err != nil {
				t.Fatal(err)
			}
			for _, err := range series.Rows {
				if err != nil {
					t.Fatal(err)
				}
				count++
			}
		}
		if count != tc.want {
			t.Fatalf("rows = %d, want %d", count, tc.want)
		}
	}
}

func newDiskTestStore(t *testing.T, cfg *testConfig) (*Database, error) {
	t.Helper()
	cfg.Storage.DataDir = t.TempDir()
	return openConfiguredTestStore(cfg)
}
func streamTestStore(t *testing.T, persistent bool) *Database {
	t.Helper()
	db, err := newDiskTestStore(t, &testConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	return db
}
func dataForTest(t *testing.T, s *Database, at time.Time) *Database { t.Helper(); return s }
func putStreamSample(t *testing.T, db *Database, id string, at time.Time, n int64) {
	t.Helper()
	err := writeTestPoint(db, &point.Point{Table: id, Timestamp: at, Fields: map[string]point.Value{
		"n":        point.NewInt(n),
		"tags":     point.NewString("production," + fmt.Sprint(n%2)),
		"metadata": point.NewString("A"),
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestQueryIterPagesAndOrdering(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprint("badger=", persistent), func(t *testing.T) {
			db := streamTestStore(t, persistent)
			base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
			for i := 0; i < 300; i++ {
				putStreamSample(t, db, "a", base.Add(time.Duration(i)*time.Second), int64(i))
				putStreamSample(t, db, "b", base.Add(time.Duration(i)*time.Second), int64(i))
			}
			for _, id := range []string{"a", "b"} {
				for _, reverse := range []bool{false, true} {
					q := &Query{Table: id, Reverse: reverse}
					var rows []*point.Point
					for row, err := range db.pointIter(context.Background(), q) {
						if err != nil {
							t.Fatal(err)
						}
						rows = append(rows, row)
					}
					want := 300
					if len(rows) != want {
						t.Fatalf("id=%s reverse=%v count=%d want=%d", id, reverse, len(rows), want)
					}
					for i := 1; i < len(rows); i++ {
						prev, cur := rows[i-1], rows[i]
						less := prev.Timestamp.Before(cur.Timestamp) || prev.Timestamp.Equal(cur.Timestamp) && prev.SeriesID < cur.SeriesID
						if less == reverse {
							t.Fatalf("invalid ordering at %d", i)
						}
					}
					collected, err := db.queryPoints(q)
					if err != nil || !reflect.DeepEqual(collected, rows) {
						t.Fatalf("Query differs from QueryIter: %v", err)
					}
				}
			}
		})
	}
}

type countingKV struct {
	kvStore
	gets int
	fail error
}

func (s *countingKV) Get(key string) ([]byte, error) {
	s.gets++
	if s.fail != nil {
		return nil, s.fail
	}
	return s.kvStore.Get(key)
}

func TestQueryIterReleasesLocksBeforeYield(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprint("badger=", persistent), func(t *testing.T) {
			db := streamTestStore(t, persistent)
			base := time.Now().UTC()
			putStreamSample(t, db, "a", base, 1)
			for _, err := range db.pointIter(context.Background(), &Query{Table: "a"}) {
				if err != nil {
					t.Fatal(err)
				}
				finished := make(chan error, 1)
				go func() { finished <- writeTestPoint(db, &point.Point{Table: "b", Timestamp: base}) }()
				select {
				case err := <-finished:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("write blocked by suspended iterator")
				}
				break
			}
		})
	}
}

func TestQueryIterCorruptData(t *testing.T) {
	db := streamTestStore(t, false)
	at := time.Now()
	putStreamSample(t, db, "a", at, 1)
	backend := dataForTest(t, db, at)
	var key []byte
	_ = backend.db().View(func(tx *namespaceTxn) error {
		it := tx.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		it.Seek([]byte("d/"))
		key = it.Item().KeyCopy(nil)
		return nil
	})
	if err := backend.kv.Set(string(key), []byte("not msgpack")); err != nil {
		t.Fatal(err)
	}

	_, err := db.queryPoints(&Query{Table: "a"})
	if err == nil {
		t.Fatalf("error=%v", err)
	}
}

func openConfiguredTestStore(cfg *testConfig) (*Database, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	precision := cfg.Precision
	if precision == "" {
		// Most legacy storage tests exercise nanosecond edge cases. Production
		// DatabaseOptions{} defaults to milliseconds and has dedicated coverage.
		precision = PrecisionNanosecond
	}
	return openOrCreateTestDatabase(cfg.Storage.DataDir, DatabaseOptions{Precision: precision, Retention: cfg.Retention.Duration}, Options{Logger: cfg.Logger, Retention: RetentionOptions{Interval: cfg.Retention.Interval, MaxRunDuration: cfg.Retention.MaxRunDuration}, ValueLogGC: cfg.ValueLogGC})
}

type testStorageConfig struct{ DataDir string }
type testPartitionConfig struct {
	Duration time.Duration
	MaxOpen  int
}
type testRetentionConfig struct {
	Duration            time.Duration
	Interval            time.Duration
	MaxRunDuration      time.Duration
	MaxPartitionDeletes int
}
type testConfig struct {
	Storage    testStorageConfig
	Precision  TimestampPrecision
	Partition  testPartitionConfig
	Retention  testRetentionConfig
	Logger     logger.Logger
	ValueLogGC ValueLogGCConfig
}

func (c *testConfig) Validate() error {
	if err := (DatabaseOptions{Precision: c.Precision, Retention: c.Retention.Duration}).Validate(); err != nil {
		return err
	}
	return (Options{Retention: RetentionOptions{Interval: c.Retention.Interval, MaxRunDuration: c.Retention.MaxRunDuration}, ValueLogGC: c.ValueLogGC}).Validate()
}

func writeTestPoint(s *Database, p *point.Point) error {
	if p == nil {
		return s.Write(context.Background(), "", nil, time.Time{}, nil)
	}
	f := make(map[string]any, len(p.Fields))
	for k, v := range p.Fields {
		f[k] = v.ToValue()
	}
	return s.Write(context.Background(), p.Table, p.Tags, p.Timestamp, f)
}
func writeTestBatch(s *Database, points []*point.Point) error {
	records := make([]Record, len(points))
	for i, p := range points {
		if p == nil {
			continue
		}
		f := make(map[string]any, len(p.Fields))
		for k, v := range p.Fields {
			f[k] = v.ToValue()
		}
		records[i] = Record{Table: p.Table, Tags: p.Tags, Timestamp: p.Timestamp, Fields: f}
	}
	return s.WriteBatch(context.Background(), records)
}

func deleteTestPoint(s *Database, p *point.Point) error {
	err := s.Delete(context.Background(), DeleteOptions{Table: p.Table, Tags: p.Tags, Since: new(p.Timestamp), Until: new(p.Timestamp.Add(s.TimestampResolution()))})
	return err
}
func deleteTestSeries(s *Database, table string, tags map[string]string) error {
	points, err := s.queryPoints(&Query{Table: table, SeriesID: testIdentify(s, table, tags).Key})
	if err != nil {
		return err
	}
	for _, p := range points {
		if err = deleteTestPoint(s, p); err != nil {
			return err
		}
	}
	return nil
}

func testIdentify(s *Database, table string, tags map[string]string) seriesMeta {
	return identifyID(table, s.state.resolveTable(table), tags)
}

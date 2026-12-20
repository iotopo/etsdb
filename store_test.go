package etsdb_test

import (
	"context"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/point"
)

func mustParsePath(s string) point.Path {
	path, err := point.ParsePath(s)
	if err != nil {
		panic(err)
	}
	return path
}

func TestWriteAndGet(t *testing.T) {
	s := setupTestStore(t)
	defer s.Close(t.Context())

	e := &point.Point{
		Table:     "readings",
		Timestamp: time.Unix(0, time.Now().UnixNano()),
		Fields: map[string]point.Value{
			"temp":   point.NewFloat(72.5),
			"active": point.NewBool(true),
			"tags":   point.NewString("A,B"),
		},
	}

	if err := writeTestPoint(s, e); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	got, err := s.Get(t.Context(), "readings")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if got.Table != e.Table {
		t.Errorf("Table mismatch: got %s, want %s", got.Table, e.Table)
	}
	if got.Fields["temp"].F != 72.5 {
		t.Errorf("temp mismatch: got %v, want 72.5", got.Fields["temp"].F)
	}
}

func TestQueryTimeRange(t *testing.T) {
	s := setupTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	points := []*point.Point{
		{
			Table:     "readings",
			Timestamp: time.Unix(0, baseTime),
			Fields: map[string]point.Value{
				"temp": point.NewFloat(70.0),
			},
		},
		{
			Table:     "readings",
			Timestamp: time.Unix(0, baseTime+int64(time.Hour)),
			Fields: map[string]point.Value{
				"temp": point.NewFloat(72.0),
			},
		},
		{
			Table:     "readings",
			Timestamp: time.Unix(0, baseTime+int64(2*time.Hour)),
			Fields: map[string]point.Value{
				"temp": point.NewFloat(74.0),
			},
		},
	}

	for _, e := range points {
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	// Query with time range (first 90 minutes)
	results, err := queryPoints(s, &etsdb.Query{
		Table: "readings",
		Since: new(time.Unix(0, baseTime)), Until: new(time.Unix(0, baseTime+int64(90*time.Minute))),
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}

	if len(results) != 2 {
		t.Errorf("Expected 2 results in time range, got %d", len(results))
	}
}

func newDiskTestStore(t *testing.T, cfg *testConfig) (*externalDatabase, error) {
	t.Helper()
	cfg.Storage.DataDir = t.TempDir()
	precision := cfg.Precision
	if precision == "" {
		precision = etsdb.PrecisionNanosecond
	}
	return openExternalDatabase(cfg.Storage.DataDir, etsdb.DatabaseOptions{Precision: precision, Retention: cfg.Retention.Duration}, etsdb.Options{})
}
func setupTestStore(t *testing.T) *externalDatabase {
	t.Helper()
	db, err := newDiskTestStore(t, &testConfig{})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

type testStorageConfig struct{ DataDir string }
type testPartitionConfig struct {
	Duration time.Duration
	MaxOpen  int
}
type testRetentionConfig struct{ Duration time.Duration }
type testConfig struct {
	Storage   testStorageConfig
	Precision etsdb.TimestampPrecision
	Partition testPartitionConfig
	Retention testRetentionConfig
}

func writeTestPoint(s *externalDatabase, p *point.Point) error {
	if p == nil {
		return s.Write(context.Background(), "", nil, time.Time{}, nil)
	}
	f := make(map[string]any, len(p.Fields))
	for k, v := range p.Fields {
		f[k] = v.ToValue()
	}
	return s.Write(context.Background(), p.Table, p.Tags, p.Timestamp, f)
}
func writeTestBatch(s *externalDatabase, points []*point.Point) error {
	records := make([]etsdb.Record, len(points))
	for i, p := range points {
		if p == nil {
			continue
		}
		f := make(map[string]any, len(p.Fields))
		for k, v := range p.Fields {
			f[k] = v.ToValue()
		}
		records[i] = etsdb.Record{Table: p.Table, Tags: p.Tags, Timestamp: p.Timestamp, Fields: f}
	}
	return s.WriteBatch(context.Background(), records)
}

func queryPoints(s *externalDatabase, q *etsdb.Query) ([]*point.Point, error) {
	stream, err := s.Query(context.Background(), q)
	if err != nil {
		return nil, err
	}
	var points []*point.Point
	for g, err := range stream.Series {
		if err != nil {
			return nil, err
		}
		for row, err := range g.Rows {
			if err != nil {
				return nil, err
			}
			points = append(points, &point.Point{Table: g.Table, Tags: g.Tags, SeriesID: g.SeriesID, Timestamp: row[0].T, Fields: testRowFields(g.Columns, row)})
		}
	}
	return points, nil
}

func deleteTestPoint(s *externalDatabase, p *point.Point) error {
	err := s.Delete(context.Background(), etsdb.DeleteOptions{Table: p.Table, Tags: p.Tags, Since: new(p.Timestamp), Until: new(p.Timestamp.Add(s.TimestampResolution()))})
	return err
}

func testRowFields(columns []string, row []point.Value) map[string]point.Value {
	m := map[string]point.Value{}
	for i, name := range columns[1:] {
		if row[i+1].Kind != point.KindNull {
			m[name] = row[i+1]
		}
	}
	return m
}

package etsdb_test

import (
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/point"
)

func TestVersionedWrite(t *testing.T) {
	s := setupVersioningTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Write multiple versions of the same point
	for i := 0; i < 3; i++ {
		e := &point.Point{
			Table:     "game-1",
			Timestamp: time.Unix(0, baseTime+int64(i*1000)),
			Fields: map[string]point.Value{
				"score": point.NewInt(int64((i + 1) * 100)),
			},
		}
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write version %d failed: %v", i, err)
		}
	}

	// Verify all versions were stored by checking history
	history, err := queryPoints(s, &etsdb.Query{Table: "game-1"})
	if err != nil {
		t.Fatalf("QueryHistory failed: %v", err)
	}

	if len(history) != 3 {
		t.Errorf("Expected 3 versions, got %d", len(history))
	}
}

func TestGetLatestVersion(t *testing.T) {
	s := setupVersioningTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Write multiple versions
	for i := 0; i < 3; i++ {
		e := &point.Point{
			Table:     "game-1",
			Timestamp: time.Unix(0, baseTime+int64(i*1000)),
			Fields: map[string]point.Value{
				"score": point.NewInt(int64((i + 1) * 100)),
			},
		}
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	// Get should return the latest version
	latest, err := s.Get(t.Context(), "game-1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if latest.Fields["score"].I != 300 {
		t.Errorf("Expected score=300 (latest), got %d", latest.Fields["score"].I)
	}

	if !latest.Timestamp.Equal(time.Unix(0, baseTime+2000)) {
		t.Errorf("Expected timestamp=%v, got %v", baseTime+2000, latest.Timestamp)
	}
}

func TestQueryExactTimestamp(t *testing.T) {
	s := setupVersioningTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Write multiple versions
	for i := 0; i < 3; i++ {
		e := &point.Point{
			Table:     "game-1",
			Timestamp: time.Unix(0, baseTime+int64(i*1000)),
			Fields: map[string]point.Value{
				"score": point.NewInt(int64((i + 1) * 100)),
			},
		}
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	// Get specific version (the middle one)
	versions, err := queryPoints(s, &etsdb.Query{Table: "game-1", Since: new(time.Unix(0, baseTime+1000)), Until: new(time.Unix(0, baseTime+1001))})
	if err != nil || len(versions) != 1 {
		t.Fatalf("exact query: %v, %v", versions, err)
	}
	version := versions[0]

	if version.Fields["score"].I != 200 {
		t.Errorf("Expected score=200 for middle version, got %d", version.Fields["score"].I)
	}

	// Try to get non-existent version
	missing, err := queryPoints(s, &etsdb.Query{Table: "game-1", Since: new(time.Unix(0, baseTime+5000)), Until: new(time.Unix(0, baseTime+5001))})
	if err != nil || len(missing) != 0 {
		t.Fatalf("missing timestamp: %v %v", missing, err)
	}
}

func TestQueryHistory(t *testing.T) {
	s := setupVersioningTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Write 5 versions
	for i := 0; i < 5; i++ {
		e := &point.Point{
			Table:     "game-1",
			Timestamp: time.Unix(0, baseTime+int64(i*1000)),
			Fields: map[string]point.Value{
				"score": point.NewInt(int64((i + 1) * 100)),
			},
		}
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	// Get all history (default: chronological order)
	history, err := queryPoints(s, &etsdb.Query{Table: "game-1"})
	if err != nil {
		t.Fatalf("QueryHistory failed: %v", err)
	}

	if len(history) != 5 {
		t.Fatalf("Expected 5 versions, got %d", len(history))
	}

	// Verify chronological order
	for i, e := range history {
		expectedScore := int64((i + 1) * 100)
		if e.Fields["score"].I != expectedScore {
			t.Errorf("Version %d: expected score=%d, got %d", i, expectedScore, e.Fields["score"].I)
		}
	}

	// Get history in reverse order (newest first)
	historyReverse, err := queryPoints(s, &etsdb.Query{Table: "game-1", Reverse: true})
	if err != nil {
		t.Fatalf("QueryHistory reverse failed: %v", err)
	}

	if len(historyReverse) != 5 {
		t.Fatalf("Expected 5 versions in reverse, got %d", len(historyReverse))
	}

	// Verify reverse order
	if historyReverse[0].Fields["score"].I != 500 {
		t.Errorf("First in reverse should be score=500, got %d", historyReverse[0].Fields["score"].I)
	}
	if historyReverse[4].Fields["score"].I != 100 {
		t.Errorf("Last in reverse should be score=100, got %d", historyReverse[4].Fields["score"].I)
	}

	// Get history with limit
	historyLimited, err := queryPoints(s, &etsdb.Query{Table: "game-1", Limit: 2})
	if err != nil {
		t.Fatalf("QueryHistory limited failed: %v", err)
	}

	if len(historyLimited) != 2 {
		t.Errorf("Expected 2 versions with limit, got %d", len(historyLimited))
	}

	// Get history with time range
	historyRange, err := queryPoints(s, &etsdb.Query{Table: "game-1", Since: new(time.Unix(0, baseTime+1000)),
		Until: new(time.Unix(0, baseTime+4000)),
	})
	if err != nil {
		t.Fatalf("QueryHistory with range failed: %v", err)
	}

	if len(historyRange) != 3 {
		t.Errorf("Expected 3 versions in range, got %d", len(historyRange))
	}
}

func TestDeleteVersion(t *testing.T) {
	s := setupVersioningTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Write 3 versions
	for i := 0; i < 3; i++ {
		e := &point.Point{
			Table:     "game-1",
			Timestamp: time.Unix(0, baseTime+int64(i*1000)),
			Fields: map[string]point.Value{
				"score": point.NewInt(int64((i + 1) * 100)),
			},
		}
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	// Delete the middle version
	middle, err := queryPoints(s, &etsdb.Query{Table: "game-1", Since: new(time.Unix(0, baseTime+1000)), Until: new(time.Unix(0, baseTime+1001))})
	if err != nil || len(middle) != 1 {
		t.Fatalf("middle timestamp: %v %v", middle, err)
	}
	middleVersion := middle[0]

	if err := deleteTestPoint(s, middleVersion); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	// Verify only 2 versions remain
	history, err := queryPoints(s, &etsdb.Query{Table: "game-1"})
	if err != nil {
		t.Fatalf("QueryHistory failed: %v", err)
	}

	if len(history) != 2 {
		t.Errorf("Expected 2 versions after delete, got %d", len(history))
	}

	// Verify deleted version is gone
	missing, err := queryPoints(s, &etsdb.Query{Table: "game-1", Since: new(time.Unix(0, baseTime+1000)), Until: new(time.Unix(0, baseTime+1001))})
	if err != nil || len(missing) != 0 {
		t.Fatalf("deleted timestamp: %v %v", missing, err)
	}

	// Get() should still return the latest version
	latest, err := s.Get(t.Context(), "game-1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}

	if latest.Fields["score"].I != 300 {
		t.Errorf("Expected latest score=300, got %d", latest.Fields["score"].I)
	}
}

func TestDeleteTable(t *testing.T) {
	s := setupVersioningTestStore(t)
	defer s.Close(t.Context())

	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()

	// Write 3 versions
	for i := 0; i < 3; i++ {
		e := &point.Point{
			Table:     "game-1",
			Timestamp: time.Unix(0, baseTime+int64(i*1000)),
			Fields: map[string]point.Value{
				"score": point.NewInt(int64((i + 1) * 100)),
			},
		}
		if err := writeTestPoint(s, e); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
	}

	// Delete all versions
	if err := s.DropTable(t.Context(), "game-1"); err != nil {
		t.Fatalf("DeleteTable failed: %v", err)
	}

	// Verify all versions are gone
	_, err := s.Get(t.Context(), "game-1")
	if err != etsdb.ErrNotFound {
		t.Errorf("Expected ErrNotFound after DeleteTable, got %v", err)
	}

	history, err := queryPoints(s, &etsdb.Query{Table: "game-1"})
	if err != nil {
		t.Fatalf("QueryHistory failed: %v", err)
	}

	if len(history) != 0 {
		t.Errorf("Expected 0 versions after DeleteTable, got %d", len(history))
	}
}

func setupVersioningTestStore(t *testing.T) *externalDatabase {
	t.Helper()
	db, err := newDiskTestStore(t, &testConfig{})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

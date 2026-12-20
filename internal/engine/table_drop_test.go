package engine

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDropTableGenerationAndRecovery(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	// Stop asynchronous maintenance so persisted jobs can be inspected deterministically.
	if err := stopTestMaintenance(s, t.Context()); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); err != nil {
		t.Fatal(err)
	}
	old, err := s.Get(t.Context(), "t")
	if err != nil {
		t.Fatal(err)
	}
	stream, err := s.Query(t.Context(), &Query{Table: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.DropTable(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if len(s.state.tables.dropped) != 1 {
		t.Fatal("missing table tombstone")
	}
	if _, err = s.Get(t.Context(), "t"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err = s.Write(t.Context(), "t", nil, at, map[string]any{"n": 2}); err != nil {
		t.Fatal(err)
	}
	current, err := s.Get(t.Context(), "t")
	if err != nil || current.SeriesID == old.SeriesID || current.Fields["n"].I != 2 {
		t.Fatal(current, err)
	}
	result, err := stream.Collect()
	if err != nil || len(result.Series) != 0 {
		t.Fatal("old stream rebound to new generation", result, err)
	}
	root := s.owner.root
	if err = s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := openTestDatabase(root, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	if e := reopened.cleanupDropped(t.Context()); e != nil {
		t.Fatal(e)
	}
	if len(reopened.state.tables.dropped) != 1 {
		t.Fatal("lost table tombstone")
	}
	current, err = reopened.Get(t.Context(), "t")
	if err != nil || current.Fields["n"].I != 2 {
		t.Fatal("cleanup removed new generation", current, err)
	}
}
func TestDropCleanupPages(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	stopTestMaintenance(s, t.Context())
	at := time.Now().Truncate(time.Hour)
	rows := make([]Record, 300)
	for i := range rows {
		rows[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second)}
	}
	if err := s.WriteBatch(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	old := s.state.resolveTable("t")
	if err := s.DropTable(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if err := s.Write(t.Context(), "t", nil, at, map[string]any{"new": true}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 5; i++ {
		if e := s.cleanupDropped(t.Context()); e != nil {
			t.Fatal(e)
		}
	}
	if len(s.state.tables.dropped) != 1 {
		t.Fatal("lost retained tombstone")
	}
	id, _ := s.testWindowID(s.clock.encode(at))
	data, release, err := s.testLease(t.Context(), id, false)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	found, err := data.selectSeries(t.Context(), &Query{Table: "t", tableID: old})
	if err != nil || len(found) != 1 {
		t.Fatal("old recovery evidence lost", err)
	}
	if p, err := s.Get(t.Context(), "t"); err != nil || !p.Fields["new"].B {
		t.Fatal(p, err)
	}
}
func TestConcurrentDropAndWrite(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	stopTestMaintenance(s, t.Context())
	at := time.Now()
	done := make(chan error, 2)
	go func() {
		for i := 0; i < 30; i++ {
			if err := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)), nil); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	go func() {
		for i := 0; i < 30; i++ {
			if err := s.DropTable(context.Background(), "t"); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("deadlock")
		}
	}
	if err := s.DropTable(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(t.Context(), "t"); !errors.Is(err, ErrNotFound) {
		t.Fatal("old write resurrected table", err)
	}
}
func BenchmarkDropTableMetadataOnly(b *testing.B) {
	s, err := createTestDatabase(b.TempDir(), DatabaseOptions{}, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close(context.Background())
	stopTestMaintenance(s, context.Background())
	b.ReportMetric(1, "unique_series")
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		if err = s.Write(b.Context(), "t", nil, time.Now(), nil); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if err = s.DropTable(context.Background(), "t"); err != nil {
			b.Fatal(err)
		}
	}
}

package engine

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestStoreMaintenanceTotalsIncludeDurationsAndSurviveDatabaseRemoval(t *testing.T) {
	s := lifecycleStore(t)
	ctx := t.Context()
	a := mustDatabase(t, s, "a")
	b := mustDatabase(t, s, "b")
	for _, d := range []*Database{a, b} {
		if err := d.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": 1}); err != nil {
			t.Fatal(err)
		}
		if err := d.Compact(ctx); err != nil {
			t.Fatal(err)
		}
		if err := d.cleanupExpired(ctx); err != nil {
			t.Fatal(err)
		}
		if err := d.DropTable(ctx, "t"); err != nil {
			t.Fatal(err)
		}
		if err := d.cleanupDropped(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Seed distinct duration/phase values so the test is independent of the
	// platform clock resolution for sub-millisecond maintenance work.
	publish := a.lockMaintenance()
	a.maintenance.Compaction.TotalDuration += time.Millisecond
	a.maintenance.Compaction.Phases.add(CompactionPhases{Freeze: time.Nanosecond, ScanAndBuffer: 2 * time.Nanosecond, Encode: 3 * time.Nanosecond, Stage: 4 * time.Nanosecond, Publish: 5 * time.Nanosecond, Reclaim: 6 * time.Nanosecond})
	a.maintenance.Retention.TotalDuration += time.Millisecond
	a.maintenance.TableCleanup.TotalDuration += time.Millisecond
	publish()
	av, bv := a.Stats().Maintenance, b.Stats().Maintenance
	before := s.Stats().Maintenance
	if before.Compaction.Runs != 2 || before.Compaction.TotalDuration <= 0 || before.Compaction.TotalDuration != av.Compaction.TotalDuration+bv.Compaction.TotalDuration {
		t.Fatalf("incorrect compaction totals: %+v", before.Compaction)
	}
	phases := av.Compaction.Phases
	phases.add(bv.Compaction.Phases)
	if before.Compaction.Phases != phases || phases.Encode <= 0 || before.Compaction.InputBytes != av.Compaction.InputBytes+bv.Compaction.InputBytes || before.Compaction.OutputBytes != av.Compaction.OutputBytes+bv.Compaction.OutputBytes {
		t.Fatalf("missing phase or byte totals: %+v", before.Compaction)
	}
	if before.Retention.Runs != 2 || before.Retention.TotalDuration <= 0 || before.Retention.TotalDuration != av.Retention.TotalDuration+bv.Retention.TotalDuration {
		t.Fatalf("incorrect retention totals: %+v", before.Retention)
	}
	if before.TableCleanup.Completed != 0 || before.TableCleanup.DeletedKeys != 0 || before.TableCleanup.TotalDuration != av.TableCleanup.TotalDuration+bv.TableCleanup.TotalDuration {
		t.Fatalf("incorrect table cleanup totals: %+v", before.TableCleanup)
	}
	if before.Compaction.LastFinished != bv.Compaction.LastFinished || before.Retention.LastFinished != bv.Retention.LastFinished || before.Retention.LastDuration != bv.Retention.LastDuration || before.TableCleanup.LastFinished != bv.TableCleanup.LastFinished {
		t.Fatal("latest task state not aggregated")
	}
	for _, d := range []*Database{a, b} {
		if err := s.DropDatabase(ctx, d.name); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 100; i++ {
			if err := s.cleanupDatabase(ctx, d); err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			removed := s.databases[d.name] == nil
			s.mu.Unlock()
			if removed {
				break
			}
		}
		if _, err := s.Database(ctx, d.name); err == nil {
			t.Fatal("cleanup did not finish")
		}
	}
	after := s.Stats().Maintenance
	// Gauges reflect live databases, while every cumulative field and latest
	// completed task remain available after the database handles are removed.
	before.Compaction.PendingWindows = 0
	before.Compaction.DeleteMarkers = 0
	before.Compaction.RetiredGenerations = 0
	before.Retention.Pending = false
	before.TableCleanup.Pending = 0
	if !reflect.DeepEqual(before.Compaction, after.Compaction) || !reflect.DeepEqual(before.Retention, after.Retention) || !reflect.DeepEqual(before.TableCleanup, after.TableCleanup) {
		t.Fatalf("totals changed after removal: before=%+v after=%+v", before, after)
	}
	replacement := mustDatabase(t, s, "a")
	if replacement.id == a.id || replacement.Stats().Maintenance.Compaction.Runs != 0 {
		t.Fatal("new database inherited old counters")
	}
	if s.Stats().Maintenance.Compaction.Runs != 2 {
		t.Fatal("replacement reset store totals")
	}
	root := s.root
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(root, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	if v := reopened.Stats().Maintenance; v.Compaction.Runs != 0 || v.Retention.Runs != 0 || v.TableCleanup.Runs != 0 {
		t.Fatal("totals did not reset on reopen")
	}
}

func TestStoreMaintenanceRunningGaugesAndFailedCompaction(t *testing.T) {
	s := lifecycleStore(t)
	d := mustDatabase(t, s, "running")
	ctx := t.Context()
	if err := d.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	publish := d.lockMaintenance()
	d.maintenance.Compaction.Running = true
	d.maintenance.Retention.Running = true
	d.maintenance.Retention.Pending = true
	d.maintenance.TableCleanup.Running = true
	publish()
	if v := s.Stats().Maintenance; !v.Compaction.Running || !v.Retention.Running || !v.Retention.Pending || !v.TableCleanup.Running {
		t.Fatal("missing active maintenance gauges")
	}
	publish = d.lockMaintenance()
	d.maintenance.Compaction.Running = false
	d.maintenance.Retention.Running = false
	d.maintenance.Retention.Pending = false
	d.maintenance.TableCleanup.Running = false
	publish()
	if err := s.DropDatabase(ctx, d.name); err != nil {
		t.Fatal(err)
	}
	if err := d.Compact(ctx); err == nil {
		t.Fatal("compaction on deleting database succeeded")
	}
	db := d.Stats().Maintenance.Compaction
	total := s.Stats().Maintenance.Compaction
	if total.Runs != db.Runs || total.Errors != 1 || total.TotalDuration != db.TotalDuration || total.LastError != db.LastError || total.LastError == "" || total.Running {
		t.Fatalf("failed task not aggregated: %+v", total)
	}
}

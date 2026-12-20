package engine

import (
	"testing"
	"time"
)

// Both endpoints are taken outside the same measured calls. Initial and final
// forced compactions are reported separately from the background call group.
func scheduleTimingBetween(before, after CompactionStats, wall int64) scheduleTiming {
	p := CompactionPhases{
		Freeze:        after.Phases.Freeze - before.Phases.Freeze,
		ScanAndBuffer: after.Phases.ScanAndBuffer - before.Phases.ScanAndBuffer,
		Encode:        after.Phases.Encode - before.Phases.Encode,
		Stage:         after.Phases.Stage - before.Phases.Stage,
		Publish:       after.Phases.Publish - before.Phases.Publish,
		Reclaim:       after.Phases.Reclaim - before.Phases.Reclaim,
	}
	phases := int64(p.Freeze + p.ScanAndBuffer + p.Encode + p.Stage + p.Publish + p.Reclaim)
	internal := int64(after.TotalDuration - before.TotalDuration)
	return scheduleTiming{Calls: after.Runs - before.Runs, WallNanos: wall, InternalNanos: internal, Phases: p, PhaseNanos: phases, UnclassifiedNanos: internal - phases, CallOverheadNanos: wall - internal}
}

func TestCompactionTimingScopesExcludeInitialAndFinal(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 32; i++ {
		if e := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); e != nil {
			t.Fatal(e)
		}
	}
	measure := func(force bool) (scheduleTiming, CompactionStats, CompactionStats) {
		t.Helper()
		before := s.MaintenanceStats().Compaction
		start := time.Now()
		e := s.compactColumns(t.Context(), force)
		wall := time.Since(start).Nanoseconds()
		if e != nil {
			t.Fatal(e)
		}
		after := s.MaintenanceStats().Compaction
		timing := scheduleTimingBetween(before, after, wall)
		if timing.Calls != 1 || timing.UnclassifiedNanos < 0 || timing.CallOverheadNanos < 0 || timing.PhaseNanos+timing.UnclassifiedNanos+timing.CallOverheadNanos != wall {
			t.Fatal(timing)
		}
		return timing, before, after
	}
	initial, _, initialStats := measure(true)
	if initialStats.Rows != 32 {
		t.Fatal(initialStats)
	}
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 99}); e != nil {
		t.Fatal(e)
	}
	background, before, after := measure(false)
	if background.Phases.Encode != 0 || after.Windows != before.Windows || after.Rows != initialStats.Rows {
		t.Fatal("initial work leaked into background scope", background, after)
	}
	final, before, after := measure(true)
	if after.Windows-before.Windows != 1 || after.Rows-before.Rows != 32 || after.PendingWindows != 0 {
		t.Fatal("final work not isolated", final, after)
	}
	if initial.Calls+background.Calls+final.Calls != after.Runs {
		t.Fatal("call scope mismatch")
	}
}

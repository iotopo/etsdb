package engine

import (
	"context"
	"math"
	"testing"
	"time"
)

func scheduleManifest(t *testing.T, s *Database, at time.Time, change func(*windowManifest)) windowManifest {
	t.Helper()
	id, e := s.testWindowID(s.clock.encode(at))
	if e != nil {
		t.Fatal(e)
	}
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	m := identifyID("t", s.state.resolveTable("t"), nil)
	base := windowBase(m.Key, max(id, windowStart(s.clock.encode(at), s.state.windowTicks)))
	var manifest windowManifest
	e = data.db().Update(func(tx *namespaceTxn) error {
		if e := getObject(tx, "w/"+base, &manifest); e != nil {
			return e
		}
		if change != nil {
			change(&manifest)
			return putObject(tx, "w/"+base, manifest)
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	return manifest
}
func packedScheduleStore(t *testing.T) (*Database, time.Time) {
	t.Helper()
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	batch := make([]Record, 128)
	for i := range batch {
		batch[i] = Record{Table: "t", Timestamp: at.Add(time.Duration(i) * time.Second), Fields: map[string]any{"n": i}}
	}
	if e := s.WriteBatch(t.Context(), batch); e != nil {
		t.Fatal(e)
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	m := scheduleManifest(t, s, at, nil)
	if m.PackedRows != 128 || m.PendingSince != 0 {
		t.Fatal(m)
	}
	return s, at
}

func TestCompactionScheduleSmallPatchesAndManual(t *testing.T) {
	s, at := packedScheduleStore(t)
	before := scheduleManifest(t, s, at, nil)
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 999}); e != nil {
		t.Fatal(e)
	}
	scheduleManifest(t, s, at, func(m *windowManifest) {
		m.Updated = time.Now().Add(-2 * time.Minute).UnixNano()
		m.PendingSince = m.Updated
	})
	if e := s.compactColumns(t.Context(), false); e != nil {
		t.Fatal(e)
	}
	after := scheduleManifest(t, s, at, nil)
	if after.Gen != before.Gen || !after.Dirty || after.PendingRows != 1 || s.MaintenanceStats().Compaction.DeferredWindows == 0 {
		t.Fatal(before, after)
	}
	rows, e := s.Query(t.Context(), &Query{Table: "t", Limit: 1})
	if e != nil {
		t.Fatal(e)
	}
	got, e := rows.Collect()
	if e != nil || got.Series[0].Values[0][1].I != 999 {
		t.Fatal(got, e)
	}
	if e = s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	after = scheduleManifest(t, s, at, nil)
	if after.Gen == before.Gen || after.Dirty || after.PendingSince != 0 || after.PendingRows != 0 || after.PackedRows != 128 {
		t.Fatal(after)
	}
}

func TestCompactionScheduleRatioAndDelete(t *testing.T) {
	s, at := packedScheduleStore(t)
	before := scheduleManifest(t, s, at, nil)
	for i := 0; i < 16; i++ {
		if e := s.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"n": 1000 + i}); e != nil {
			t.Fatal(e)
		}
	}
	scheduleManifest(t, s, at, func(m *windowManifest) { m.Updated = time.Now().Add(-2 * time.Minute).UnixNano() })
	if e := s.compactColumns(t.Context(), false); e != nil {
		t.Fatal(e)
	}
	after := scheduleManifest(t, s, at, nil)
	if before.Gen == after.Gen || after.Dirty {
		t.Fatal(after)
	}
	if e := s.Delete(t.Context(), DeleteOptions{Table: "t"}); e != nil {
		t.Fatal(e)
	}
	if e := s.compactColumns(t.Context(), false); e != nil {
		t.Fatal(e)
	}
	after = scheduleManifest(t, s, at, nil)
	if after.PackedRows != 0 || after.Blocks != 0 {
		t.Fatal(after)
	}
	rows, e := s.queryPoints(&Query{Table: "t"})
	if e != nil || len(rows) != 0 {
		t.Fatal(len(rows), e)
	}
}

func TestCompactionScheduleMaxDelayPersistsAcrossWritesAndReopen(t *testing.T) {
	s, at := packedScheduleStore(t)
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 1000}); e != nil {
		t.Fatal(e)
	}
	since := time.Now().Add(-11 * time.Minute).UnixNano()
	scheduleManifest(t, s, at, func(m *windowManifest) { m.PendingSince = since })
	if e := s.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"n": 1001}); e != nil {
		t.Fatal(e)
	}
	if m := scheduleManifest(t, s, at, nil); m.PendingSince != since {
		t.Fatal("write reset pending age", m)
	}
	root := s.owner.root
	if e := s.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	reopened, e := openTestDatabase(root, Options{Compaction: CompactionOptions{Disabled: true}})
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close(context.Background())
	if e = reopened.compactColumns(t.Context(), false); e != nil {
		t.Fatal(e)
	}
	m := scheduleManifest(t, reopened, at, nil)
	if m.Dirty || m.PendingSince != 0 || reopened.MaintenanceStats().Compaction.MaxDelayWindows == 0 {
		t.Fatal(m)
	}
}

func TestCompactionScheduleConcurrentTailKeepsOldestAge(t *testing.T) {
	s, at := packedScheduleStore(t)
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 1000}); e != nil {
		t.Fatal(e)
	}
	since := time.Now().Add(-11 * time.Minute).UnixNano()
	scheduleManifest(t, s, at, func(m *windowManifest) { m.PendingSince = since })
	s.state.compactionHook = func(phase string) {
		if phase == "frozen" {
			if e := s.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"n": 1001}); e != nil {
				t.Fatal(e)
			}
		}
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	s.state.compactionHook = nil
	m := scheduleManifest(t, s, at, nil)
	if !m.Dirty || m.PendingSince != since || m.PackedRows != 128 {
		t.Fatal(m)
	}
	if e := s.compactColumns(t.Context(), false); e != nil {
		t.Fatal(e)
	}
	if m = scheduleManifest(t, s, at, nil); m.Dirty || m.PendingSince != 0 {
		t.Fatal(m)
	}
}

func TestCompactionSchedulingBoundaries(t *testing.T) {
	now := time.Now()
	c := compactionDefaults(CompactionOptions{})
	base := windowManifest{Blocks: 1, PackedRows: 100, PendingRows: 1, PendingBytes: 100, PendingSince: now.Add(-2 * time.Minute).UnixNano(), Updated: now.Add(-2 * time.Minute).UnixNano()}
	cases := []struct {
		name   string
		change func(*windowManifest)
		want   scheduleReason
	}{
		{"tiny idle", func(m *windowManifest) {}, scheduleDefer},
		{"ratio boundary", func(m *windowManifest) { m.PendingRows = 10 }, scheduleIdle},
		{"ratio hot", func(m *windowManifest) { m.PendingRows = 10; m.Updated = now.UnixNano() }, scheduleDefer},
		{"first idle", func(m *windowManifest) { m.Blocks = 0; m.PackedRows = 0 }, scheduleIdle},
		{"rows pressure hot", func(m *windowManifest) { m.PendingRows = uint64(c.DeltaRows); m.Updated = now.UnixNano() }, schedulePressure},
		{"bytes pressure hot", func(m *windowManifest) { m.PendingBytes = uint64(c.DeltaBytes); m.Updated = now.UnixNano() }, schedulePressure},
		{"max delay hot", func(m *windowManifest) { m.PendingSince = now.Add(-c.MaxDelay).UnixNano(); m.Updated = now.UnixNano() }, scheduleMaxDelay},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			m := base
			tt.change(&m)
			if got := scheduleWindow(m, c, now); got != tt.want {
				t.Fatal(got, tt.want)
			}
		})
	}
	for _, ratio := range []float64{-0.1, 1.1, math.NaN(), math.Inf(1)} {
		if (Options{Compaction: CompactionOptions{MinDeltaRatio: ratio}}).Validate() == nil {
			t.Fatal("accepted invalid ratio", ratio)
		}
	}
	if (Options{Compaction: CompactionOptions{MaxDelay: -time.Second}}).Validate() == nil {
		t.Fatal("accepted negative MaxDelay")
	}
}

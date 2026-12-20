package engine

import (
	"time"
)

type scheduleReason uint8

const (
	scheduleDefer scheduleReason = iota
	scheduleIdle
	schedulePressure
	scheduleMaxDelay
)

// Pressure limits bound estimated pending work even for hot windows. Small
// patches to packed windows accumulate until worthwhile or the age cap is met.
// Counts include overwritten writes, deliberately avoiding a per-write dedup index.
func scheduleWindow(m windowManifest, c CompactionOptions, now time.Time) scheduleReason {
	if m.PendingRows >= uint64(c.DeltaRows) || m.PendingBytes >= uint64(c.DeltaBytes) {
		return schedulePressure
	}
	since := m.PendingSince
	if since == 0 {
		since = m.Updated
	}
	if now.Sub(time.Unix(0, since)) >= c.MaxDelay {
		return scheduleMaxDelay
	}
	if now.Sub(time.Unix(0, m.Updated)) < c.Idle {
		return scheduleDefer
	}
	if m.Blocks == 0 || m.PackedRows == 0 || float64(m.PendingRows) >= float64(m.PackedRows)*c.MinDeltaRatio {
		return scheduleIdle
	}
	return scheduleDefer
}

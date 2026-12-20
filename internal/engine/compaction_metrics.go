package engine

import (
	"context"
	"time"
)

// CompactionPhases reports cumulative wall time, including lock and I/O waits.
// ScanAndBuffer includes merge/filter/decode and block-buffer preparation.
// It excludes Encode and Stage; phase times do not include scheduling or stats scans.
type CompactionPhases struct {
	Freeze, ScanAndBuffer, Encode, Stage, Publish, Reclaim time.Duration
}

func (p *CompactionPhases) add(v CompactionPhases) {
	p.Freeze += v.Freeze
	p.ScanAndBuffer += v.ScanAndBuffer
	p.Encode += v.Encode
	p.Stage += v.Stage
	p.Publish += v.Publish
	p.Reclaim += v.Reclaim
}

type compactionMetrics struct {
	deferredWindows, pressureWindows, maxDelayWindows        uint64
	skippedBlockRows, materializedBlockColumns               uint64
	reclaimScannedKeys, reclaimScannedBytes                  uint64
	phases                                                   CompactionPhases
	stagedTransactions, reclaimedTransactions, reclaimedKeys uint64
}
type compactionMetricsKey struct{}

func metricsFor(ctx context.Context) *compactionMetrics {
	v, _ := ctx.Value(compactionMetricsKey{}).(*compactionMetrics)
	return v
}
func timeReclaim(ctx context.Context) func() {
	if m := metricsFor(ctx); m != nil {
		start := time.Now()
		return func() { m.phases.Reclaim += time.Since(start) }
	}
	return func() {}
}

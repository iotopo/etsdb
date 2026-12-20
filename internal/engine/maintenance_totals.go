package engine

// lockMaintenance locks database maintenance state. The returned function
// publishes cumulative deltas to the Store before releasing the database lock.
// Callers must not modify cumulative fields outside this lock, or reset them.
// Lock order is database maintenance -> Store maintenance; snapshot readers
// release the Store lock before reading individual database gauges.
func (d *Database) lockMaintenance() func() {
	d.maintenanceMu.Lock()
	before := d.maintenance
	return func() {
		after := d.maintenance
		d.owner.maintenanceMu.Lock()
		dst := &d.owner.maintenance
		dst.Compaction.DeferredWindows += after.Compaction.DeferredWindows - before.Compaction.DeferredWindows
		dst.Compaction.PressureWindows += after.Compaction.PressureWindows - before.Compaction.PressureWindows
		dst.Compaction.MaxDelayWindows += after.Compaction.MaxDelayWindows - before.Compaction.MaxDelayWindows
		dst.Compaction.SkippedBlockRows += after.Compaction.SkippedBlockRows - before.Compaction.SkippedBlockRows
		dst.Compaction.MaterializedBlockColumns += after.Compaction.MaterializedBlockColumns - before.Compaction.MaterializedBlockColumns
		dst.Compaction.ReclaimScannedKeys += after.Compaction.ReclaimScannedKeys - before.Compaction.ReclaimScannedKeys
		dst.Compaction.ReclaimScannedBytes += after.Compaction.ReclaimScannedBytes - before.Compaction.ReclaimScannedBytes
		dst.Compaction.TotalDuration += after.Compaction.TotalDuration - before.Compaction.TotalDuration
		dst.Compaction.StagedTransactions += after.Compaction.StagedTransactions - before.Compaction.StagedTransactions
		dst.Compaction.ReclaimTransactions += after.Compaction.ReclaimTransactions - before.Compaction.ReclaimTransactions
		dst.Compaction.ReclaimedKeys += after.Compaction.ReclaimedKeys - before.Compaction.ReclaimedKeys
		dst.Compaction.Runs += after.Compaction.Runs - before.Compaction.Runs
		dst.Compaction.Windows += after.Compaction.Windows - before.Compaction.Windows
		dst.Compaction.Rows += after.Compaction.Rows - before.Compaction.Rows
		dst.Compaction.InputBytes += after.Compaction.InputBytes - before.Compaction.InputBytes
		dst.Compaction.OutputBytes += after.Compaction.OutputBytes - before.Compaction.OutputBytes
		dst.Compaction.Errors += after.Compaction.Errors - before.Compaction.Errors
		dst.Compaction.BudgetExhaustions += after.Compaction.BudgetExhaustions - before.Compaction.BudgetExhaustions
		dst.Compaction.Phases.Freeze += after.Compaction.Phases.Freeze - before.Compaction.Phases.Freeze
		dst.Compaction.Phases.ScanAndBuffer += after.Compaction.Phases.ScanAndBuffer - before.Compaction.Phases.ScanAndBuffer
		dst.Compaction.Phases.Encode += after.Compaction.Phases.Encode - before.Compaction.Phases.Encode
		dst.Compaction.Phases.Stage += after.Compaction.Phases.Stage - before.Compaction.Phases.Stage
		dst.Compaction.Phases.Publish += after.Compaction.Phases.Publish - before.Compaction.Phases.Publish
		dst.Compaction.Phases.Reclaim += after.Compaction.Phases.Reclaim - before.Compaction.Phases.Reclaim
		if after.Compaction.Runs != before.Compaction.Runs {
			dst.Compaction.LastStarted = after.Compaction.LastStarted
		}
		if before.Compaction.Running && !after.Compaction.Running {
			dst.Compaction.LastFinished = after.Compaction.LastFinished
			dst.Compaction.LastError = after.Compaction.LastError
		}
		dst.Retention.TotalDuration += after.Retention.TotalDuration - before.Retention.TotalDuration
		dst.Retention.Runs += after.Retention.Runs - before.Retention.Runs
		dst.Retention.DeletedWindows += after.Retention.DeletedWindows - before.Retention.DeletedWindows
		dst.Retention.Errors += after.Retention.Errors - before.Retention.Errors
		dst.Retention.BudgetExhaustions += after.Retention.BudgetExhaustions - before.Retention.BudgetExhaustions
		if after.Retention.Runs != before.Retention.Runs {
			dst.Retention.LastStarted = after.Retention.LastStarted
		}
		if before.Retention.Running && !after.Retention.Running {
			dst.Retention.LastFinished = after.Retention.LastFinished
			dst.Retention.LastError = after.Retention.LastError
			dst.Retention.LastDuration = after.Retention.LastDuration
		}
		dst.TableCleanup.Runs += after.TableCleanup.Runs - before.TableCleanup.Runs
		dst.TableCleanup.Errors += after.TableCleanup.Errors - before.TableCleanup.Errors
		dst.TableCleanup.TotalDuration += after.TableCleanup.TotalDuration - before.TableCleanup.TotalDuration
		dst.TableCleanup.DeletedKeys += after.TableCleanup.DeletedKeys - before.TableCleanup.DeletedKeys
		dst.TableCleanup.Completed += after.TableCleanup.Completed - before.TableCleanup.Completed
		if after.TableCleanup.Runs != before.TableCleanup.Runs {
			dst.TableCleanup.LastStarted = after.TableCleanup.LastStarted
		}
		if before.TableCleanup.Running && !after.TableCleanup.Running {
			dst.TableCleanup.LastFinished = after.TableCleanup.LastFinished
			dst.TableCleanup.LastError = after.TableCleanup.LastError
		}
		d.owner.maintenanceMu.Unlock()
		d.maintenanceMu.Unlock()
	}
}

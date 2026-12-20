# Production design review and remediation baseline for replication

English | [简体中文](replication-production-review.zh-CN.md)

Date: December 14, 2026. Scope: the replication implementation in the current workspace, including uncommitted Store integration and segmented full-transfer changes, not only committed code.

Sections 1–5 preserve pre-remediation evidence and acceptance criteria. Section 6 records implementation and validation from this round, so historical defects are not mistaken for the current state. Conclusions concern mechanisms and specific failure paths. The small reproductions near the end verify deterministic behavior, not capacity, throughput, or production performance.

## 1. Overall conclusion

Asynchronous replication, manual switching, replicas without business queries, and low normal-primary write overhead are compatible goals. Using native Badger versions and protected snapshots is reasonable. There is not yet sufficient reason to replace it with synchronous replication, automatic elections, or a second per-write logical log merely to fix these issues.

The implementation remains a functional prototype. Passing tests and exposing APIs do not establish a complete production design. Earlier ownership-transfer, dual-path, and whole-package issues reveal the wrong design order: implement the happy path first, then patch failures through APIs, rather than first defining host usage, authoritative state, durable commit points, resource limits, and recovery paths.

Recent changes improve direction without removing fundamental issues: Store and Manager still have separate state, replication tasks lack complete lifecycles, full/incremental transfer mechanisms diverge, switching completion is coupled to old-node repair, and reconciliation has deterministic incorrect-skip risks.

Production delivery requires remediation and acceptance below. “Should” describes target design, not functionality already implemented.

## 2. Verified issues

### R01: Recovery uses incomplete series identity and can discard recoverable samples [release blocker]

Location: the branch constructing `Query{Tags: sample.Tags, ...}` in recoverMissing, recovery.go.

Query Tags are filters, not equality of complete tag sets. If the new primary has {host:a, region:b} and the old primary has {host:a} at the same timestamp, they are different series. The query finds the former and incorrectly skips the latter as a conflict. Rebuilding the source afterward turns this into actual data loss.

Define sample identity as database instance, table instance, complete normalized Tags, and precision-normalized timestamp. Use exact SeriesID lookup internally. New-primary precedence applies only to the same sample, not any partial tag match.

Acceptance: cover empty tags, subsets, reordered tags, different series at one timestamp, live samples, and tombstones.

### R02: Recovery treats runtime failures as business skips and can finish incorrectly [release blocker]

Location: applyRecoveryBatchInOrder, replication/recovery.go.

All Database errors become database_missing. Demotion, Store closure, and request cancellation during recovery can therefore become final skips, allowing the source to finish recovery and replace its old copy.

Only definite absence, deletion, or instance mismatch should count as business skips. Cancellation, role changes, storage errors, and indeterminate read failures must abort or retry. Target-history checks and conditional insertion need one role/history lease; checking role once and then accessing m.state without protection is insufficient.

Acceptance: demotion or I/O failure during database lookup, tombstone checking, writes, receipt writes, or batch response must never produce false “recovery complete.”

### R03: Recovery lacks a fixed replayable source snapshot and logical expiry bounds [release blocker]

Locations: WalkRecovery in recovery.go, currentCutoff/queryView in retention.go, and Rejoin rescanning/batch-ID generation.

Even after fencing stops business writes, queries calculate Retention from current time. Retries rescan from the beginning, changing batch boundaries as time passes. Content-hash batch IDs then change instead of detecting inconsistent content for the same range. A nonwriting source and request IDs alone do not provide deterministic resumption.

Persist recovery snapshot identity, read version, fixed logical cutoffs for each database, and canonical scan order. Snapshot identity and stable logical range should determine batches. Hashes should validate content, not conceal changed content behind new IDs. Cursors must seek directly rather than resend everything acknowledged.

Schema, precision, expiry, and tombstone decisions still follow the current new-primary state. Freeze the source view without bypassing target expiry rules.

### R04: Only one historical generation is retained, preventing recovery across multiple switches

Locations: Status.PreviousHistoryID, Rejoin, and receiver common-history checks.

Only the new primary's direct parent history is accepted. A node offline at H0 cannot recover normally after H0→H1→H2. Refusing uncertain merges is correct, but one-generation history is inadequate for long-term operation.

Persist a chain recording each history's parent, fork position, creator, switch operation, and handoff evidence. Validate provable common ancestry and authorization. If evidence is absent, retain the source copy and report why rather than automatically overwriting it.

### R05: Full rebuild can rebind an existing replica to another cluster [release blocker]

Location: syncFullChunks, replication/chunks.go.

Initial manifest checks validate format/fields, but ordinary rebuilding does not require Cluster to match the replica's bound cluster before replacing local Cluster/History. Incremental history mismatch also triggers full sync. A misconfigured upstream can therefore be interpreted as a rebuild request and replace the replica with another dataset.

Separate first join, same-cluster rebuild, legitimate history transitions, and cross-cluster reinitialization. First join binds cluster and peer identities; later rebuilds cannot silently change the cluster. A Store with business data must not enter destructive initialization solely from RoleReplica. Cross-cluster rebuilding needs a separate explicit management operation.

### R06: A single request timeout permanently stops automatic synchronization

Location: RunReplicaSync, replication/runner.go.

Any context.DeadlineExceeded or context.Canceled exits the loop, without distinguishing the task's parent context from an individual HTTP timeout. A typical production http.Client.Timeout can thus stop replication while the parent task remains alive and no supervisor restarts it.

Exit only when the task context is canceled. Individual timeouts should retry with jitter. Authentication, unsupported format, identity mismatch, and insufficient space should have observable paused/blocked states. Bound HTTP connection, response-header, and idle-data waits; infinite waits are not automatic retry.

### R07: Hosts still have to reconstruct task lifecycles after every role change

Locations: the pre-remediation single-entry example, RunReplicaSync, Manager.Close, and switch completion. Examples are now separate node1/node2 programs with shared code in examples/replication/internal/demo/demo.go; this records the earlier issue.

The example started sync only according to the startup role. Promotion exited the loop, and demoted/rebuilt primaries performed only one SyncOnce. Unless the host restarted a goroutine, a node could report replica while no longer syncing. Manager.Close lacked a unified cancel-and-wait contract.

A single Manager supervision loop should schedule sync, recovery, retries, and reclamation from persisted role/upstream/operation state. The host calls Start/Close once and owns listeners, TLS, authorization, and routing, without reassembling replication after transitions. Close stops and waits for tasks without closing the caller's Store.

### R08: Planned switching couples service restoration to old-node repair

Locations: Switchover immediately calls Rejoin after promotion; the operations manual waits for the old primary's full rebuild before routing traffic.

For large databases, a short write pause becomes a wait for full logical scanning and copying. If old-primary repair runs out of space or fails, the new primary may be writable while the operation reports failure and gives no clear service-ready milestone.

Separate takeover, business-routing readiness, recovery completion, and restored protection. Service can switch after B fully applies final F, A is durably fenced, and its grant is consumed. Old-node repair continues independently; failure does not undo completed takeover.

Pre-catch up while A still writes, then briefly drain and catch up final F. A provably divergence-free planned switch should not unconditionally scan every old sample. Incremental rejoin from common F requires proof of matching directories and absence of later old-primary versions; do not add it as an unverified optimization.

### R09: Durable operation records do not form a recoverable state machine [release blocker]

Locations: startOperation, PromoteOperation, Switchover, Rejoin, and HTTP management handlers.

Operations execute synchronously on request contexts without workers resuming them. Exiting after recording running but before side effects can leave retries permanently “already running.” Some paths infer a request succeeded from the current primary role. Switching and recovery do not consistently validate complete request fingerprints. HTTP disconnection stops further stages; persistent records alone do not provide automatic continuation.

Atomically store operation ID and parameter digest at submission and immediately return a queryable task. Workers resume persisted phases, each with preconditions, commit records, and idempotency keys. Retries locate the same operation and cannot change parameters. Distinguish retryable errors, external-action waits, irreversible commits, and final completion; a generic failed state must not erase phase information.

After publishing a handoff grant, cancellation/timeouts must not restore old-primary writes. Allowed actions are waiting, checking takeover, continuing cleanup, or explicit recovery.

### R10: Segmented full transfer still must finish within one hour and restart after source restart

Locations: in-memory sessions in chunks.go, fixed time.AfterFunc(historyProtectionTTL, ...), and HTTP 410 handling in syncFullChunks.

Segmentation reduces staging/retry units, but a fixed one-hour absolute expiry restarts large slow-link transfers. Even ideal transmission of 1 TB over 100 Mbit/s exceeds 20 hours before scanning/import/sync. This follows from the mechanism, without a local benchmark. Source sessions live only in memory, so source restart invalidates durable receiver cursors.

Use progress-renewable sessions, distinguishing idle timeout, absolute job limit, history budget, and emergency free-space threshold. Persist session, T, format, peer, and protection watermark. Restore protection before cleanup/export at startup; invalidate sessions only when retained history cannot be proven complete.

Bind cursors to node, cluster, history, snapshot identity, and format, not URL alone. Permit managed address changes when peer identity remains the same.

### R11: Whole-package increments fall back to full sync and may never catch up

Locations: manager.go:handleExport and sync.go:syncOnce.

The primary first writes the entire incremental package to spool, then returns its length. If the replica rejects its size and requests full sync, source scan/write cost was already incurred. If increments accumulated during full sync also exceed the limit, full-sync cycles may repeat indefinitely.

Unify transfer, verification, retry, and admission mechanisms for full and incremental data, advancing large backlogs through bounded units. Do not discard useful history solely because an increment is large. Modes cannot simply share a “latest values only” enumerator: full sync restores state at T, whereas increments must carry version changes and physical deletion semantics.

Segment cursors describe staging progress. Advance complete position only after an entire defined replication interval or atomic commit set is imported, verified, and durable, not at arbitrary physical key prefixes.

### R12: Partial incremental import forces full sync and weakens recovery availability

Locations: ApplyReplicationStream, failApply, deferred deletion of downloaded increments, and startup Applying handling.

After verification, non-atomic Load modifies the current replica. A mid-Load process/storage failure means the directory no longer corresponds to its previous complete position. Blocking promotion preserves basic safety, but deleting verified replay input forces a new full sync. The sole replica may be unavailable precisely when failover is needed.

Retain verified identity-bound input and an apply journal for idempotent restart replay to the target interval. Define the maximum nonpromotable period. Promotion from the old complete position during partial import requires proof that native import preserves its visibility, accounting for Badger deletion markers, DiscardEarlierVersions, and version cleanup. Keeping an old Position number is insufficient.

### R13: History retention and disk budgets have incomplete lifecycles

Locations: expireHistoryProtection, MaxPackageBytes, cleanupOldGenerations, spool, segment, and recovery-record writes.

MaxPackageBytes limits one receive only. There are no source-history budgets, rebuild admission, free-space reserves, or total-task bounds. History expiry is checked only at the next incremental request; an offline replica may leave protection indefinitely. Old generations clean only on later publication, so stable sync may never reclaim seven-day-old copies. The initial Badger is at root and later copies under generations; the initial old copy is outside unified reclamation. Spool, reports, and progress lack complete lifecycles.

Use independent maintenance and one resource registry. Current complete copies, builds, old primaries awaiting recovery, active snapshots, staging, and audits need references and deletion conditions. Check free space/reserves before rebuilding. Pause and retry at thresholds without deleting the sole complete or unreconciled copy. Persist session invalidation before releasing protected history to storage cleanup.

Budgets are admission/stop conditions, not exact live LSM/Value Log quotas. Expose the extra source-space and cleanup cost of retained history.

### R14: Single-Store authority and lifecycle remain unresolved

Locations: NewManager/OpenManager/OpenManagerFromRoot, SetReplicationRole, AdoptReplicationGeneration, and Store.redirect.

Caller-owned and ownership-taking constructors coexist with dual paths. Two Managers can attach to one Store, with separate in-memory roles, sessions, and operation locks. Store.businessBlocked and Manager's persisted role change separately; public setters bypass durable role state.

A stable Store pointer is the right goal, but closing one Store and forwarding every method to another indefinitely conflates responsibilities. Separate public Store lifetime from internal generations: caller Close permanently closes the logical Store; retiring a generation does not. Close, role changes, and full publication need one authority.

Keep one integration model: callers create/close Stores; a Store permits one controller; Managers own tasks without closing the Store. Store owns role/history/generation state and access barriers, while internal generations own engines, caches, and directories. Old handles must return an explicit stale-generation error, distinguishable from database deletion.

These APIs have not established a stable release contract. Do not preserve contradictory constructor models simply because they were recently added.

### R15: Directories, missing manifests, and power-loss recovery are unsafe for managed startup [release blocker]

Locations: openManagedPath, persistLocked, writeAtomicJSON, publishGeneration, and Windows publication helpers.

Missing control files cause standalone opening even when the root retains early Badger data. Losing the manifest can thus open old data with maintenance/writes rather than refuse startup. Absolute DataPath values also complicate safe root moves, disk changes, and cross-machine copies.

Temporary-file Sync plus Rename covers only part of durability. Directory-entry sync and commit recovery are not unified; Windows helpers explicitly do not promise publication durability under power loss. Clean restart tests do not prove grants cannot roll back after power loss.

Persist a separate managed-identity marker. Missing/corrupt manifests on managed nodes must fail closed rather than fall back to standalone. Use constrained relative paths and a unified generation layout. Separate prepare, durable publish, runtime install, and cleanup. Errors after side effects must not be treated as precommit rollback. State each supported platform/filesystem guarantee and validate recovery against it.

### R16: Recovery may block the new primary and reports do not scale long term

Locations: newDatabase points every Database.changes to Store.changes; recoverMissing holds the exclusive mutation barrier; hasRecoveryDeleteMark scans all x/ markers; refreshRecoveryReport/RecoveryItems load all batch reports.

Each recovery batch blocks mutations across the Store rather than its database. Per-item queries, schema fetches, and tombstone scans prolong locks. Rescanning every report after each batch causes quadratic cumulative work. Full Fields in reports can duplicate almost a logical dataset at both ends without retention policies.

Coordinate conditional writes at the target database or finer scope; hold locks only for required checks/commit. Tombstones need exact-identity lookup. Maintain counts and ordered indexes incrementally; pagination must not load all batches/Fields. Default audits should retain identity, outcome, and digest, with full Fields only as explicitly budgeted/retained diagnostics. Implement the promised recovery throttling and business-work yielding in scheduling.

Split cross-database batches into explicit transactional units so data, idempotency receipts, and audit outcomes are consistent. Define handling for valid individual samples above HTTP limits instead of stalling forever.

### R17: Position, time, and promotability can mislead operators

Locations: PositionTime is set to current local time on promotion, ACK, application, and publication; Generation increases both on role change and physical publication.

Promotion does not make old data fresh. Updating PositionTime on takeover can be mistaken for recent synchronization. Version differences do not directly mean sample counts or seconds lost. Mixing physical generation with history generation obscures recovery and directory ownership.

Expose source checkpoint time, receive time, durable application time, last ACK, and promotion time separately. Use history-qualified complete checkpoints. Report canPromote, blocking reasons, partial application, candidate copy, and expected recovery volume. Unknown tail loss must stay unknown, not become zero from a freshly written local timestamp.

### R18: Protocol compatibility, verification, and operational acceptance are insufficient

Locations: native Stream manifests check only StorageVersion; tests mostly cover short flows, clean restarts, and a few injection points.

Native KV transfer requires explicit protocol, ETSDB storage, Badger import format/version constraints, and capability negotiation. Equal storage versions do not prove arbitrary rolling-upgrade compatibility. Initially support one explicit tuple and reject others early. No legacy-disk compatibility does not remove protocol checks.

Production acceptance should cover long disconnections, slow links longer than leases, continuing after HTTP timeouts, full data/metadata disks, process termination at every durable boundary, old primaries across multiple switches, concurrent business activity during switching, deletes/expiry during recovery, duplicate IDs with different parameters, root moves, report growth, and platform publication boundaries. Scale tests bound resources/latency but do not replace consistency proofs.


## 3. Recommended product structure

### 3.1 Public usage contract

The caller specifies one Store root and retains one stable Store. Business code keeps using the existing Store/Database APIs. A controller attaches once to manage upstream binding, tasks, and manual operations; the host supplies listeners, TLS, authorization, and business routing.

The public API converges on one startup entry, `replication.Start`, and one role-change entry, `Manager.ChangeRole`. Status, Operation, and RecoveryReport are observation APIs; Handler integrates with the host network; Close manages lifecycle. Do not expose additional equivalent constructors, starters, or role setters.

Manager.Close stops and waits for its tasks; the user calls Store.Close. Role changes do not reopen the active engine. Safe full rebuilding may internally use a current engine and a private build engine, without exposing a second business Store or requiring a second path.

The following is a target API draft, not an assertion of existing implementation. It supersedes earlier suggestions to keep multiple Submit methods.

```go
// Both roles share one entry point; the caller opens, owns, and closes db.
primary, err := replication.Start(ctx, dbA, replication.Options{
    InitialRole: replication.RolePrimary,
    AdvertiseURL: "https://node-a:9443",
})
// Check err.

replica, err := replication.Start(ctx, dbB, replication.Options{
    InitialRole: replication.RoleReplica,
    InitialPrimaryURL: "https://node-a:9443",
    AdvertiseURL: "https://node-b:9443",
})
// Check err.
```

InitialRole and InitialPrimaryURL explicitly apply only to first initialization. Restart uses the same Start and root, first restoring persisted role/upstream/unfinished operations. Startup parameters cannot undo fencing or force promotion. Logs and Status must show the actual role. ChangeRole, not modified startup options, changes an existing role.

Start returns after safe local recovery and successful attachment. Internal supervision then handles sync/recovery without waiting for a full network sync. The host can mount Handler immediately, avoiding circular startup dependencies where each peer waits for the other's management service. Explicit state indicates whether a primary can serve or a replica can promote.

```go
// Submit planned promotion on B, the next primary.
op, err := replica.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RolePrimary,
    Mode: replication.Planned,
    RequestID: "switch-001",
    ExpectedHistory: replica.Status().HistoryID,
})
// This returns a durable operation, not a completed switch; inspect Operation(op.ID).
```

Submit all role changes locally on the node whose role will change. Internal protocol coordinates peers; hosts should not manually sequence interdependent handshake steps.

| Scenario | Node calling ChangeRole | Target and mode | Internal workflow |
| --- | --- | --- | --- |
| Planned A→B switch | B, the next primary | Primary + Planned | Coordinate A, pre-catch-up, drain, targeted handoff, promote B, repair A in background |
| B takes over after A fails | B | Primary + Failover | Validate complete copy and two administrator acknowledgements, create new history, take over |
| Recovered A joins B | A, the next replica | Replica + Rejoin, bound to B | Fence durably, check common history, reconcile, report, rebuild/catch up, keep syncing |

Failover still requires explicit OldPrimaryIsolated and AcceptDataLoss acknowledgements. Rejoin still requires a new primary binding. Simplifying entry points must not turn the distinct promises of Planned, Failover, and Rejoin into guesses. Reject mismatched target/mode combinations before submission.

ChangeRole should atomically submit an idempotent durable operation and return its ID. Background execution must not use the short-lived HTTP request context. Identical RequestID and normalized parameters return the same operation; changed parameters fail. Planned never silently becomes Failover if a peer is unreachable, and errors after handoff authorization must not re-enable old-primary writes.

HTTP likewise exposes one role-change entry, such as POST /etsdb/replication/v1/role-changes, sharing Go semantics, validation, and state machine. Inter-node grant acceptance/application acknowledgements are internal protocol, not user-operated steps.

OpenManager, OpenManagerFromRoot, NewManager, RunReplicaSync, Promote, Demote, Switchover, and Rejoin should not remain parallel official integration paths. Necessary implementations can become internal methods. Any retained sync diagnostics should be explicitly diagnostic and not compromise the single normal integration model.

### 3.2 Authoritative state and markers

| Object | Required meaning |
| --- | --- |
| Role | Durable, single-authority primary, standby, or fenced state |
| CompleteCheckpoint | Cluster, history, position, and source checkpoint time; only complete copies |
| HistoryRecord | Parent history, fork position, operation, and grant evidence supporting multi-generation ancestry |
| DataGeneration | Current physical-copy identity and relative path, separate from role generations |
| TransferSession | Peer, format, source snapshot T, cursor, segments, verification, and protection lease |
| ApplyJournal | Validated input, apply stage, replayable range, and commit result |
| Operation | Request fingerprint, stage, irreversible actions, and recoverable task state |
| RecoverySession | Fixed source snapshot/expiry bounds, deterministic logical ranges, and item receipts |

“Gradually appending the timeline” should mean separate recoverable-import progress and complete-checkpoint records. Partial data without a complete consistency boundary cannot become a failover guarantee.

### 3.3 Complete replication lifecycle

Bind peer → negotiate compatibility → fix snapshot/incremental interval → register/persist protection → generate bounded frames within budgets → download/verify → private build or recoverable import → persist data/progress → validate completeness → publish complete checkpoint → send session/peer/history-bound ACK → release protection.

At every transition specify who resumes after exit, how prior completion is detected, whether input can replay, whether a complete copy remains, and whether errors retry. Control state, data application, and cleanup must not independently guess outcomes.

Normal primary writes retain ordinary ETSDB commits without waiting for replicas. MVCC history, export CPU/I/O, checkpoint coordination, and background reclamation costs nevertheless require bounds and observability.

### 3.4 Switching and old-node repair

Planned switch: precheck/pre-catch-up → drain old-primary mutations → fix F → replica fully applies F → old primary durably issues targeted grant → replica consumes grant and creates history → new primary ready → host routes traffic → background restoration of old-node protection.

Failover: acknowledge external isolation → validate complete checkpoint/recoverable apply state → persist new history/takeover → new primary ready → host routes traffic. Unknown tail loss remains unknown.

Old-primary recovery: remain isolated → fix recovery snapshot/expiry bounds → prove common ancestry → conditionally insert by exact identity → persist complete results/receipts → rebuild/catch up as replica → release old copies according to references/retention.

Business readiness, restored protection, and retention of old data are separate milestones and must be represented separately in APIs and operations views.

## 4. Remediation order and delivery boundaries

| Order | Deliverable | Claims not allowed before acceptance |
| --- | --- | --- |
| A | Exact sample identity, runtime-error classification, cluster binding, unified state, single controller | Recovery never wrongly discards samples; managed identity is safe |
| B | Durable operation state machine, supervision, request-timeout retries, commit/restart recovery | Unattended continuous sync and automatically resumed manual operations |
| C | Unified segmented full/incremental transfers, recoverable imports, leases, history/disk budgets | Large databases keep catching up with controlled resource use |
| D | Service-ready milestones, multi-generation history, fixed recovery snapshots, optimized target conditional writes | Short-downtime planned switching and recovery after long offline periods |
| E | Platform durability, protocol matrix, reclamation, paged audit, and fault matrix | Production acceptance, rolling upgrades, and long-term operational support |

These are not separate fragments to label “complete” while dropping the original requirements. Final acceptance must cover the full lifecycle. Staging implementation makes each step reviewable and testable; replication cannot be delivered as production-ready before closure.

## 5. Deterministic reproductions

Independent Go programs in a temporary directory used the current public API without changing existing replication business code and produced:

```text
distinct_series_recovery result=[{Outcome:kept Reason:new_primary_conflict}] error=<nil>
distinct_series_count got=1 expected=2 error=<nil>
duplicate_manager accepted=true error=<nil>
single_request_timeout exits=true attempts=1 parent_context_alive=true
```

They verify R01's false series conflict, R14's duplicate attachment, and R06's sync exit on request timeout. Other findings name code paths and triggers. Static review is not presented as completed long-duration, power-loss, or production stress testing.

These reproductions predate remediation; results follow.

## 6. Remediation implemented in this round

- Integration now converges on Start and ChangeRole: one controller, caller-owned Store, durable roles, cancel-and-wait task shutdown, HTTP 202 operations, complete parameter fingerprints, and restart continuation.
- Recovery uses exact series identity, fixed source versions/expiry bounds, direct logical cursors, deterministic batch IDs, runtime-error interruption, per-database coordination, and atomic receipts. A global receipt index avoids misclassifying committed batches after database recreation. Target-history changes trigger revalidation; an old target's completed report cannot authorize rebuilding for a new target.
- Source history chains, cluster binding, first join into an empty user namespace, targeted fencing grants, and business-ready switch milestones are integrated. Old-node repair is independent of routing.
- Full and incremental transfers share segmented sessions; increments retain native deletion/discard barriers. Source sessions/protection recover, and progress renews leases. Receivers retain validated input before importing. Partial increments reopen through a restricted native engine after restart and continue; complete position publishes only after the full interval.
- Explicit staging/rebuild/history budgets, free-space reserves, independent lease/history cleanup, retirement registration and seven-day retention, audit budgets/detail expiry, paged indexes, and recovery throttling are integrated. Budgets are conservative admission thresholds that include preallocation or business growth, not exact live Badger-space caps.
- Control records use durable intents, relative paths, managed-identity markers, and unified platform publication helpers. Windows metadata sharing conflicts receive bounded retries. Source checkpoint, application, ACK, and promotion times are separate; physical generations no longer advance on role-only changes.
- Examples and Chinese/English documentation use unified entry points. The operations manual pairs Go and HTTP examples by scenario.

Mechanism regressions cover false series conflicts, cross-cluster rejection, duplicate attachment, continued retry after request timeout, cancellation/restart after operation submission, fixed-snapshot resumption after source restart, replica restart during segmented incremental import, tombstones, no premature complete-position advancement, and planned switching without waiting for old-copy repair. Storage and replication layers run normal and race tests.

These tests do not replace deployment acceptance for real power loss, specific filesystem durability, sustained large-database slow-link operation, physical disk failures, or production capacity bounds. Process-restart simulation is not power-loss certification, and temporary datasets do not establish production performance. Prototype old disks, backups, and control formats are incompatible.

# Asynchronous stream replication

English | [简体中文](replication.zh-CN.md)

Replication targets asynchronous disaster recovery, manual role changes, and replicas that do not serve business queries. Business writes do not wait for network acknowledgements or append a separate per-sample replication log. Primary costs include MVCC history retention, checkpoint coordination, background scans, and network I/O.

The runnable [two-process example](../examples/replication/README.md) provides separate node1/node2 programs with continuous writes, primary–replica synchronization, and a planned switch 30 seconds after first full sync followed by reverse replication.

## Single integration model

```go
db, err := etsdb.OpenOrCreate("./node-data", etsdb.Options{})
if err != nil { return err }
defer db.Close(context.Background())
m, err := replication.Start(ctx, db, replication.Options{
    InitialRole: replication.RoleReplica,
    InitialPrimaryURL: "https://node-a:9443",
    AdvertiseURL: "https://node-b:9443",
    MaxPackageBytes: 8 << 20,
    StagingBudgetBytes: 256 << 20,
    RebuildBudgetBytes: 64 << 30,
    HistoryBudgetBytes: 8 << 30,
    HistoryIdleTimeout: 2 * time.Hour,
})
if err != nil { return err }
defer m.Close()
mux.Handle(replication.HTTPPathPrefix, m.Handler())
```

`replication.HTTPPathPrefix` is fixed at `/etsdb/replication/v1/`, including the trailing slash. InitialPrimaryURL and AdvertiseURL are HTTP(S) node base URLs without the prefix. On startup, a nonempty AdvertiseURL replaces the saved address; an empty value preserves it. Retried planned-handoff requests use the address recorded before contacting the old primary.

Initialize the primary with RolePrimary. The caller retains one Store and root directory. Only one Manager may attach to a Store. It schedules synchronization, retries, manual operations, reconciliation, and reclamation. Start does not wait for network sync; Close cancels/waits for tasks without closing the caller's Store.

Use ChangeRole for every role change, corresponding to POST /etsdb/replication/v1/role-changes. Submit Planned on the candidate primary, Failover on the takeover node, and Rejoin on the old primary that should become a replica. The [operations manual](replication-operations.md) groups Go and HTTP examples by scenario. Earlier alternative constructors, promotion/demotion methods, and manually managed sync loops are no longer public entry points.

## Replication and complete positions

The source fixes snapshot T, or incremental interval (S,T], and registers durable protection. Both modes use segmented exports/snapshot sessions. Full sync reads valid KVs at T; increments carry relevant versions, physical deletions, and DiscardEarlierVersions barriers. A latest-value-only full scan cannot replace incremental export.

Each frame is SHA-256 verified. The receiver persists input before exclusive Load, Sync, and cursor recording. Cursors represent build progress, not complete-timeline acknowledgements. Full sync builds and validates a private generation before atomic publication. Incremental sync retains an apply journal and validated input for replay; partial imports prohibit failover. Only completion of the entire interval publishes T and sends ACK. Empty increments also acknowledge T.

Source sessions, T, peer, history, format, and protection watermarks persist. The default one-hour lease is an idle timeout renewable by progress, without limiting total transfer duration. After restart, the primary resumes only snapshots with provably complete retained history. Invalid history, first join, or unrecoverable history triggers full sync. Bound nodes reject other clusters. The supported replication tuple remains protocol 1, storage format 9, and badger-v4.9.6-etsdb1. Built-in identity metadata replicates with the Store without changing the storage format. Arbitrary-version rolling interoperability is unsupported; old disk/backup formats are rejected.

## State and manual operations

Submission returns a durable operation ID. Background execution uses the Manager context, independent of HTTP connection lifetime. Full request fingerprints ensure idempotency, and restarts resume unfinished work. Planned switching catches up, drains the old primary, fixes F, and durably issues a targeted grant. The new primary applies F and creates history before becoming serving; old-primary repair continues in the background. Once a fencing grant is issued, timeouts cannot restore old-primary writes.

Failover requires explicit acknowledgement of external isolation and possible data loss. Recovery of the old primary makes a best-effort attempt to restore surviving samples, with new-primary precedence. Conflicts and uncertain items are skipped and reported. Durable history chains prove ancestry across multiple generations.

Whether promoting replica B requires another ChangeRole call on old primary A depends on the mode:

| Mode | Does A automatically become a replica? | Caller action |
| --- | --- | --- |
| `Planned` | Yes. Fencing is coordinated, then A reconciles, rebuilds, and keeps synchronizing in the background. This need not finish when B promotes. | Submit planned promotion on B only. Management endpoints must be mutually reachable, including B's AdvertiseURL from A. |
| `Failover` | No. B does not automatically contact A or change its durable role. | Externally isolate A first. After A recovers, call ChangeRole on A with Target: RoleReplica, Mode: Rejoin, and B's PrimaryURL. |

After planned promotion, route traffic to B when ready. A's repair retries without undoing takeover. After failover, B's promotion does not prove A stopped writing; keep external isolation in place. See the [operations manual](replication-operations.md) for complete Go/HTTP requests.

PositionTime, AppliedAt, LastAckAt, and PromotedAt distinguish source checkpoint time, complete local application, source ACK, and promotion. Generation identifies physical-copy publication; HistoryID identifies logical history. CanPromote, PromotionBlocked, Partial, Applying, and Serving expose current availability. Unknown tail loss must not be inferred as zero.

## Transfer and history budget configuration

Configure both nodes for eventual role reversal. MaxPackageBytes zero defaults to 8 MiB. StagingBudgetBytes, HistoryBudgetBytes, and RebuildBudgetBytes must be explicitly positive.

| Parameter | Purpose and limit behavior | Choosing an initial value |
| --- | --- | --- |
| `MaxPackageBytes` | Receiver-requested native frame limit, shared by full/incremental sync. An internal KV plus metadata and required discard barrier must fit in one frame; exceeding it pauses replication and reports an error. | Start with 8 MiB. Size for the largest internal KV, potentially a packed block rather than one sample's Fields. Increase for confirmed oversized KVs. |
| `StagingBudgetBytes` | Admission budget for the receiver transfer directory, including staged input and progress records awaiting cleanup. Exceeding it pauses staging/import while retries continue. | For one serial relationship with 8 MiB frames, begin with 128–512 MiB. Allow several frames of headroom plus accumulated progress records. |
| `HistoryBudgetBytes` | Current-primary engine-space growth threshold relative to a recorded baseline. Exceeding it invalidates resumable sessions and releases version protection; a replica may rebuild fully. | Estimate growth over the intended outage, including live data, engine preallocation, and write amplification. |

Frame limits measure native serialized data; HTTP JSON/base64 and runtime memory add overhead. Small frames increase HTTP/import/sync operations; large frames increase memory, staging, and retransmission cost. Normal frame targets currently cap at 8 MiB even with a larger limit; increases mainly accommodate one large KV. Limits are fixed at session creation and do not change for existing sessions.

Staging admission checks existing transfer-directory bytes plus twice the incoming native frame size. Consumed data files are removed after progress is durable. Completed progress records remain for at least one hour, requiring additional headroom along with atomic publication. Full database size belongs in rebuild budgets; bounded staging need not hold a whole downloaded database.

History growth uses LSMBytes + ValueLogBytes relative to its baseline. Business growth and compaction also affect it. A starting estimate is:

```text
History budget ≈ intended disconnection duration × engine-space growth during protection × headroom factor
```

At about 1 MiB/s growth, one hour with twofold headroom requires about 7 GiB; 8 GiB is an initial setting. Refine it from deployment growth, not network throughput. The integration example assumes this and 256 MiB staging; its 64 GiB rebuild budget is illustrative and must be sized separately.

HistoryIdleTimeout defaults to one hour. Size time and space protection for the outage plus reconnection/catch-up headroom. The example uses two-hour idle protection for a one-hour outage goal. Either expiry can force a full rebuild. History budgets are checked periodically; physical reclamation follows later in the engine. Total disk planning also includes builds, retained old copies, compaction headroom, and MinFreeBytes. Apply changed options by closing the Manager and calling Start on the same caller-owned Store, restoring saved roles and tasks.

## Reconciliation, space, and maintenance

Recovery fixes the source version, each database's logical expiry bound, and database/table/exact-series/time cursors. Defaults are 256 items, 512 KiB per batch, and 1 MiB/s. Target-database coordination protects conditional checks and inserts; samples and receipts commit together. Global receipt indexes remain locatable after database recreation. Default audits store identity, outcome, and content digest without copying full Fields. Pagination binary-searches numbered batches.

Budgets govern admission, pauses, and history release rather than exact Badger quotas. Directory lengths include preallocation; size settings for real data and write amplification. MinFreeBytes reserves free space. See the preceding budget section for the three transfer/history parameters.

Rebuild accounting includes all incomplete generations, including unregistered leftover directories. The published engine and registered complete recovery copies are excluded. Expired transfers durably record abandonment before clearing their apply pointer. Closed incomplete builds and staging can then be reclaimed immediately or after restart; the seven-day retention for complete recovery copies does not apply. Expired partial increments retain the active engine and keep it fenced until a full rebuild publishes.

Independent maintenance checks leases, history growth, retired copies, and audits without waiting for a new sync request. Complete copies and unreconciled sources are retained. Old generations remain for at least seven days from retirement publication. Audit details default to 30 days; AuditBudgetBytes defaults to 512 MiB and pauses new records when exhausted. Operation idempotency summaries and recovery summaries remain. Completed transfer-progress records remain at least one hour. Managed-identity markers prevent standalone fallback after manifest loss; control state uses relative paths and durable intent recovery.

Validation includes mechanism regressions and race detection. Process-restart tests do not certify hardware power-loss safety. Deployment acceptance must cover filesystem/platform publication guarantees; small tests do not establish production throughput or capacity.

Default HTTP transport bounds connection, TLS, response-header, and one-minute data-idle waits without imposing a fixed total duration on progressing transfers. An individual native KV above MaxPackageBytes pauses with an error; increase frame/staging budgets. Falling back to full sync cannot bypass this per-frame limit, which is not a total interval limit.

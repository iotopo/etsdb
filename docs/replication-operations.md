# Manual primary–replica operations

English | [简体中文](replication-operations.zh-CN.md)

## Startup

Primary and replica share one startup entry point, Start. The caller owns and closes one Store and configures one root directory. Start returns after local recovery; mount the Handler immediately afterward without waiting for network synchronization.

```go
db, err := etsdb.OpenOrCreate("./node-data", etsdb.Options{})
if err != nil { return err }
defer db.Close(context.Background())
manager, err := replication.Start(ctx, db, replication.Options{
    NodeID: "b", InitialRole: replication.RoleReplica,
    InitialPrimaryURL: "https://node-a:9443",
    AdvertiseURL: "https://node-b:9443",
    MaxPackageBytes: 8 << 20,       // Native frame size limit; also the default of 8 MiB.
    StagingBudgetBytes: 256 << 20,  // Receiver staging and progress-record budget.
    RebuildBudgetBytes: 64 << 30,   // Incomplete-build budget, sized for the whole database and engine overhead.
    HistoryBudgetBytes: 8 << 30,    // Primary space-growth threshold while history is protected.
    HistoryIdleTimeout: 2 * time.Hour, // Allow time to reconnect and catch up after disconnection.
    MinFreeBytes: 512 << 20,
})
if err != nil { return err }
defer manager.Close() // Stop tasks before closing the caller-owned Store.
mux.Handle(replication.HTTPPathPrefix, manager.Handler())
```

`replication.HTTPPathPrefix` is fixed at `/etsdb/replication/v1/`, including the trailing slash. InitialPrimaryURL and AdvertiseURL are node base URLs without this prefix.

Initialize the first primary with RolePrimary and no InitialPrimaryURL. Initial role/address apply only to first initialization. Restarts restore persisted role, upstream, and unfinished operations; changed options cannot bypass fencing or promote a node. AdvertiseURL must be reachable by the peer so the old primary can automatically rejoin after planned switchover. First replica join requires an empty user namespace; a bound replica rejects other clusters.

Budgets shown are examples. Plan frame, staging, protected-history, and rebuild budgets separately; rebuild space must cover the full database, engine preallocation, and write amplification. The host provides TLS, authentication, scenario-specific authorization, listeners, and business routing. See the [two-process example](../examples/replication/README.md) for separate node1/node2 programs, continuous writes, scheduled switchover, TLS, and budget configuration.

## Frame, staging, and history budgets

Configure both nodes so settings remain appropriate after role changes. Starting values below assume a single serial relationship. See [transfer and history budgets](replication.md#transfer-and-history-budget-configuration) for mechanics.

| Parameter | Guidance | At the limit |
| --- | --- | --- |
| `MaxPackageBytes` | Default 8 MiB; limits one frame, not the entire full/incremental transfer. Plan for the largest internal KV, including packed blocks. Normal frame targets currently cap at 8 MiB. | Oversized individual KVs fail and retry. Increase the receiver limit and staging budget and ensure a new session uses the limit. Existing sessions retain their original limit. |
| `StagingBudgetBytes` | Required explicitly; start with 128–512 MiB. Admission includes existing transfer-directory usage plus twice the incoming native frame size. Reserve headroom for progress records, encoding, and atomic publication. | Staging/import pauses while background retries continue. Check transfer-directory usage, free space, or increase the budget. Full database rebuild space is separately controlled by RebuildBudgetBytes. |
| `HistoryBudgetBytes` | Required explicitly. Estimate disconnection duration × engine-space growth rate during protection × headroom factor, including live data, preallocation, and compaction effects. | The primary invalidates old snapshot sessions and releases version pins; replicas may rebuild fully. Releasing protection does not immediately shrink disk use. |

At 1 MiB/s growth, covering one hour with twofold headroom needs about 7 GiB; the example uses 8 GiB. Refine this using actual deployment growth. HistoryIdleTimeout defaults to one hour; the example uses two hours for reconnection/catch-up headroom. Expiry of either time or space protection can force a full rebuild. Plan both to extend resumability.

Options are read at Start. Apply changes by closing the Manager and restarting it on the same caller-owned Store. Persisted roles/jobs resume, and closing the Manager does not close the Store. Overall disk planning must also include retained old copies, compaction overhead, and MinFreeBytes. Budgets are not exact engine disk caps.

## Submitting and observing operations

Submit ChangeRole on the node whose role should change. The sole external HTTP entry point is POST /etsdb/replication/v1/role-changes. Success returns a durable operation, HTTP 202, rather than confirming a completed switch. HTTP disconnection does not cancel a submitted task. The same RequestID and complete parameters identify the same operation; different parameters are rejected.

```go
op, err := manager.Operation(operationID)
if err != nil { return err }
// queued / running / retrying / completed; Phase is the persisted stage.
// Switch traffic only when completed, Phase=serving, and manager.Status().Serving.
fmt.Printf("%s %s %s\n", op.State, op.Phase, op.Error)
```

```sh
curl https://node-b:9443/etsdb/replication/v1/operations/OPERATION_ID
curl https://node-b:9443/etsdb/replication/v1/status
```

After a request timeout, inspect the operation or resend the original request; do not infer rollback. Hosts need not restart synchronization goroutines after role changes.

## Does promotion require another ChangeRole call on the old primary?

Planned switchover does not; failover requires one after the old primary recovers. Both promote candidate B, but treat old primary A differently. Go and HTTP follow identical rules.

| Promotion mode | Old primary A | Does the caller invoke ChangeRole on A again? |
| --- | --- | --- |
| `Mode: Planned` | Managers coordinate fencing. After B takes over, A automatically reconciles, rebuilds, and continuously synchronizes as a replica in the background. | No. Submit once on B and change business routing after B is ready. |
| `Mode: Failover` | B does not automatically contact A or change its persisted role. Infrastructure must keep A isolated. | Yes. After A recovers, submit Target: RoleReplica, Mode: Rejoin on A, with PrimaryURL pointing to B. See “Recovering A and joining B” below. |

Planned switchover requires mutually reachable management endpoints and B's AdvertiseURL to be reachable from A. When B starts serving, A may still be fenced, reconciling, or rebuilding. Becoming a replica is not simultaneous with B's promotion. Failed repair retries in the background without undoing B's takeover. Disaster-recovery protection is restored only after A finishes rebuilding and continues synchronizing.

Externally isolate A before failover. B's promotion does not prove A stopped writing. Keep A isolated after recovery, submit Rejoin, and let it reconcile/rebuild before operating as a replica.

## Planned switchover A → B

Submit on B. Internally it catches up, asks A to drain mutations and durably fence itself with a targeted grant, then fully applies final F and establishes new history before serving. Unreachable peers never trigger automatic fallback to failover.

```go
op, err := managerB.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RolePrimary, Mode: replication.Planned,
    RequestID: "planned-001", ExpectedHistory: managerB.Status().HistoryID,
})
if err != nil { return err }
```

```sh
curl -X POST https://node-b:9443/etsdb/replication/v1/role-changes -H 'Content-Type: application/json' -d '{"target":"primary","mode":"planned","request_id":"planned-001","expected_history":"HISTORY"}'
```

Route business traffic to B when the operation is completed / serving. A reconciles and rebuilds in the background; full repair need not finish before routing changes. Repair failures do not undo takeover. After issuing its grant, A cannot resume old-primary writes because of a timeout or restart. Protection is restored when A becomes a complete, caught-up replica.

## Failover

Isolate A through infrastructure first, then submit on B. Both explicit acknowledgements are required. Only a complete replica without a partial import can promote.

```go
op, err := managerB.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RolePrimary, Mode: replication.Failover,
    RequestID: "failover-001", ExpectedHistory: managerB.Status().HistoryID,
    OldPrimaryIsolated: true, AcceptDataLoss: true,
})
if err != nil { return err }
```

```sh
curl -X POST https://node-b:9443/etsdb/replication/v1/role-changes -H 'Content-Type: application/json' -d '{"target":"primary","mode":"failover","request_id":"failover-001","expected_history":"HISTORY","old_primary_isolated":true,"accept_data_loss":true}'
```

Switch business routing after completion. PositionTime is the source checkpoint time; AppliedAt is local complete-application time; PromotedAt is promotion time. Internal version differences are neither sample counts nor seconds of loss. Unknown tail loss remains unknown. Use CanPromote, PromotionBlocked, Applying, and Partial together to assess the candidate.

## Recovering A and joining B

Submit on A. It durably fences itself, fixes its source version and logical expiry bounds, proves common ancestry, then conditionally reconciles into B. Only after the final report is durable does it automatically rebuild as a replica. Runtime failures retain the old copy and retry.

```go
op, err := managerA.ChangeRole(ctx, replication.RoleChange{
    Target: replication.RoleReplica, Mode: replication.Rejoin,
    RequestID: "rejoin-001", ExpectedHistory: managerA.Status().HistoryID,
    PrimaryURL: "https://node-b:9443",
})
if err != nil { return err }
```

```sh
curl -X POST https://node-a:9443/etsdb/replication/v1/role-changes -H 'Content-Type: application/json' -d '{"target":"replica","mode":"rejoin","request_id":"rejoin-001","expected_history":"OLD_HISTORY","primary_url":"https://node-b:9443"}'
```

New-primary complete samples, point tombstones, deleted/recreated database/table identities, and expiry watermarks take precedence. A sample absent at deletion time and without a point tombstone may be recovered. Old-primary tombstones do not overwrite the new primary. History chains can prove common ancestry across multiple switches.

```go
op, err := managerA.Operation(operationID)
if err != nil { return err }
report, err := managerA.RecoveryReport(op.Recovery)
if err != nil { return err }
items, total, err := managerA.RecoveryItems(op.Recovery, 0, 256)
_ = report; _ = items; _ = total
return err
```

```sh
curl https://node-a:9443/etsdb/replication/v1/recoveries/RECOVERY_ID
curl 'https://node-a:9443/etsdb/replication/v1/recoveries/RECOVERY_ID/items?offset=0&limit=256'
```

Recovery batches default to at most 256 items and 512 KiB. Each database transaction durably commits writes and receipts; the default rate is 1 MiB/s. Oversized items are sent separately; logical encoding above 16 MiB pauses and retains the source instead of silently skipping. Audits retain identities, outcomes, and digests rather than duplicate full Fields. Old recovery copies remain for at least seven days after the new replica publishes, then background maintenance reclaims them.

## Disconnections, restarts, and space

Full and incremental transfers download, verify, persist, and journal bounded frames. Full sync does not first download one whole-database package. Large total increments do not fall back to full sync merely for exceeding a frame limit. Partial increments block takeover and retain validated input for replay; only completion of the whole interval advances the complete position and sends ACK.

Source sessions and protection are durable. The default one-hour protection is an idle timeout, renewable by progress, not a total transfer deadline. Restarts resume only sessions with provably intact history; invalid history triggers a full rebuild. Budgets are admission/pause thresholds, not exact live Badger disk quotas. Low space does not delete the sole complete or unreconciled copy. Freeing space or adjusting budgets allows internal retries to continue.

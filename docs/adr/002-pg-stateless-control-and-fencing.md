# ADR-002: PostgreSQL-Backed Stateless Control Plane, 12-State Reconciler, and Fencing

## Status
Accepted (verified on PostgreSQL 16.16 + dual-node Alibaba Cloud KVM).

## Context
A long-running agent control plane must survive crashes (`SIGKILL`) without rebuilding live sandboxes, prevent split-brain when a partitioned worker resumes, serialize concurrent `Promote` / `Suspend` / `Restore` transitions, and guarantee atomic manifest visibility across S3 and local disk.

## Decision
1. **Stateless Control backed by PostgreSQL 16**: Keep zero authoritative state in Control process memory. Every lifecycle transition (`CREATING`, `HOT_ACTIVE`, `SUSPENDING`, `WARM_LOCAL`, `COLD_REMOTE`, `WAKING`, `RESTORING`, `HALTED_AMBIGUOUS`, `DELETING`, `DELETED`, `FAILED`, `ORPHANED`) is persisted in `actor_instances` with monotonic `epoch` and append-only `events` (carrying W3C `trace_id`).
2. **Per-actor advisory locking with bounded foreground retry**:
   - Background 2s Reconciler uses non-blocking `pg_try_advisory_xact_lock(actor_uid)` so slow transitions never stall cluster-wide sweeps.
   - Foreground HTTP handlers use `withActorLock` (`25 ms` retry up to `2 s`) to absorb benign ~10ms Reconciler tick overlaps without surfacing spurious `409` errors (see Postmortem 002).
3. **`FOR NO KEY UPDATE` instead of `FOR KEY SHARE`**: Row-level parent/child lineage locking during `Promote` uses `SELECT ... FOR NO KEY UPDATE` to serialize concurrent branch promotions without deadlocking foreign-key checks.
4. **Lease + Epoch Fencing**: Workers heartbeating into `worker_leases` (`15 s` TTL) hold ownership of `HOT_ACTIVE` sandboxes. Upon worker death or network partition (`iptables DROP`), Reconciler expires the lease, bumps `actor.epoch` (`1 -> 2`), and recovers from S3 onto a healthy peer. Stale workers and stale egress proxies fail closed on `epoch` mismatch (`409`).
5. **Two-phase manifest commit & dual-media GC**: Checkpoint manifests transition `PREPARING -> READY -> GC_PENDING -> GC_DONE`. Only `READY` manifests can update `active_manifest_id`; expired `PREPARING` orphans and superseded manifests are swept from both S3 and local disk before marking `GC_DONE`.

## Alternatives Considered
- **etcd + custom Raft leader election**: Adds operational complexity and still requires a relational/transactional store for multi-table lineage (`actors`, `manifests`, `egress_ledger`, `events`).
- **In-memory Control with periodic snapshotting**: Cannot guarantee zero-duplicate `OPAQUE` side-effect fencing or exact `epoch` ordering across `SIGKILL`.

## Measured Trade-offs & Honest Limitations
- `C1` (`artifacts/chaos/c1_control_sigkill.jsonl`): `10/10` Control `SIGKILL` cycles adopted live `runsc` sandbox (`host_pid` unchanged, guest PID `10` + RAM nonce intact) with zero rebuild (`790 ms`–`2590 ms` restart + adoption).
- `C3` (`artifacts/chaos/c3_cross_node_cold_restore.jsonl`): Physical `worker-1` `SIGKILL` + `iptables DROP` recovered onto `worker-2` in `19.12 s` (dominated by the `15 s` lease TTL), `epoch 1 -> 2`, zero split-brain on rejoin.
- `TestPromoteConcurrent32` (`artifacts/chaos/linux_pg16_race_tests.log`): 32 concurrent promotions serialized cleanly with `-race` on PG 16.16.
- **Honest limitation**: Currently deployed as single-instance stateless Control (fast restart adoption) rather than active-active multi-replica Control; because all state and locks live in PostgreSQL, active-active horizontal scaling only requires leader-leasing the background Reconciler loop (not yet implemented).

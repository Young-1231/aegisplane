# Postmortem 007: Long-Horizon `btrfs` Workspace & Unreferenced Manifest GC Leak

- **Discovered**: Alibaba Cloud `ecs.g9i.2xlarge` (Linux `6.8.0-151-generic`, NVMe `btrfs`, PostgreSQL 16.16, VersityGW S3), during the 90-second multi-tenant soak preflight (`smoke3.jsonl`) ahead of the 4-hour soak test (`C8`).
- **Severity**: High for long-lived multi-tenant deployments (unbounded disk, `btrfs` subvolume, and S3 object growth).

## Symptom

During a 90-second multi-tenant churn run (`44` Personal suspend/restore cycles + `40` Coding Best-of-4 fork/promote/delete cycles, `errors=0`), the telemetry sampler recorded monotonic storage growth with `pg_gc_pending=0`:

- `t=5s`: `btrfs_subvols=22`, `s3_files=24`, `pg_actors=14`
- `t=35s`: `btrfs_subvols=116`, `s3_files=102`, `pg_actors=83`
- `t=65s`: `btrfs_subvols=207`, `s3_files=186`, `pg_actors=145`
- `t=90s` (and after teardown): `btrfs_subvols=288` (`204 workspaces/*` + `84 snapshots/*`), `s3_files=252`, `manifests(COMMITTED)=84`, `pg_gc_pending=0`.

Left unfixed, a 4-hour soak at this churn rate would leak ~45,000 subvolumes and exhaust the 100 GiB NVMe volume.

## Root Cause (Two Independent Leaks)

1. **Workspace subvolumes not deleted on `Destroy()`**: `internal/worker/driver_linux.go:Destroy()` removed the `runsc` container, UDS socket, and OCI bundle directory, but left `h.WorkspacePath` (`/var/lib/aegis/workspaces/<uid>`) on disk. Because `Suspend()` already snapshots the workspace into an independent read-only `btrfs` subvolume (`snapshots/<manifest_id>`) before calling `Destroy()`, and `Restore()` recreates `workspaces/<uid>` from that snapshot, retaining the live workspace subvolume after `Destroy()` leaked 1 `btrfs` subvolume per terminated or suspended actor (`204` leaked in 90s).
2. **Superseded and terminated-actor `COMMITTED` manifests never entered `GC_PENDING`**:
   - `UpdateActorState` transitioned deleted actors to `TERMINATED` while leaving `actors.active_manifest_id` populated (`42` terminated actors still holding manifest references).
   - `GCWorker.RunOnce` swept expired `PREPARING` manifests (`SweepExpiredPreparing`) but never swept `COMMITTED` manifests that were superseded by newer commits or unreferenced after actor termination (`84` committed manifests + `252` S3 objects leaked in 90s).

## Fix

1. `internal/worker/driver_linux.go`: delete `h.WorkspacePath` via idempotent `DeleteSubvolume` inside `RunscDriver.Destroy()`.
2. `internal/store/queries.go`: clear `active_manifest_id = NULL` when `updateActorState` transitions an actor to `TERMINATED`, and add `sweepUnreferencedCommitted` (transitions unreferenced `COMMITTED` manifests whose `restore_lease_until` is clear/expired to `GC_PENDING`).
3. `internal/store/store.go` & `internal/control/gc.go`: expose `SweepUnreferencedCommitted` and invoke it in `GCWorker.RunOnce` before `ClaimGCPendingLeaves`.

## Verification

Re-ran the same multi-tenant churn smoke (`smoke4.jsonl`, `30` Personal cycles + `20` Coding Best-of-4 forks + `2` Control leader failovers, `errors=0`):

- During active churn: `btrfs_subvols` stayed bounded at **`8–14`** (vs `288` before) and `s3_files` stayed bounded at **`18–36`** (vs `252` before).
- After final 15s GC pass: **`btrfs_subvols=0`**, **`s3_files=0`**, **`pg_gc_pending=0`**, **`errors=0`**.
- Subsequently validated over the full 4-hour multi-tenant soak (`C8`, `artifacts/chaos/soak_multitenant_4h.jsonl`, `7,009` cumulative actors): `s3_files=0`, `pg_gc_pending=0`, `btrfs_subvols=1` (single transient egress startup failure), flat RSS (`21/24/66 MiB`) and open FDs (`11/17/13`).

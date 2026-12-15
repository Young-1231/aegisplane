# Postmortem 006: gVisor `cgroupV2.Uninstall()` `EBUSY` on Shared Parent Slice Under Concurrent Sandboxes

## Incident Summary
During the first multi-tenant noisy-neighbor and 16-sandbox concurrency runs on Linux `6.8.0-151-generic` (`cgroups v2` unified hierarchy), deleting any sandbox while sibling sandboxes were running caused `runsc delete` to fail with `EBUSY`, leaving zombie container metadata in `runsc`.

## Symptom
- `runsc delete <cid>` returned:
  `uninstalling cgroup: rmdir /sys/fs/cgroup/aegis.slice: device or resource busy`
- Triggered deterministically whenever sandbox A and sandbox B shared `cgroupsPath: "/aegis.slice/<cid>"` and sandbox A was deleted while sandbox B was still running.

## Root Cause
In gVisor's cgroup v2 implementation (`runsc/cgroup/cgroup_v2.go:220-245`), when `runsc` creates a container whose parent slice (`/sys/fs/cgroup/aegis.slice`) does not yet exist on the host, the first container creates that parent directory itself and appends the parent path to its `c.Own` ownership list. When that first container is later deleted, `cgroupV2.Uninstall()` attempts `os.Remove()` on every path in `c.Own` — including `/sys/fs/cgroup/aegis.slice` — which fails with `EBUSY` because sibling sandboxes are still active beneath it.

## Fix
- Added `ensureCgroupSlice()` in `internal/worker/driver_linux.go`, invoked once before container creation, to pre-create `/sys/fs/cgroup/aegis.slice` on the host and enable `+cpu +memory +pids` in `/sys/fs/cgroup/cgroup.subtree_control` and `/sys/fs/cgroup/aegis.slice/cgroup.subtree_control`.
- Because the parent slice already exists prior to `runsc` invocation, `runsc` only records the leaf `/sys/fs/cgroup/aegis.slice/<cid>` in `c.Own`, making concurrent creation and deletion completely independent.

## Verification
- Multi-tenant noisy-neighbor isolation (`artifacts/chaos/multitenant_noisy_neighbor.jsonl`): attacker fork-bomb hit `pids.max` at 99 processes (`Cannot allocate memory`), memory-bomb hit `memory.max` (`exit 137` OOMKill), while victim Exec latency stayed P50 `17.7 ms` (baseline `18.1 ms`) and cleanup succeeded cleanly.
- 16-sandbox concurrency (`artifacts/chaos/density_16_sandboxes.jsonl`): 4 tenants × 4 sandboxes created, executed, suspended, restored, and deleted with zero `EBUSY` errors.

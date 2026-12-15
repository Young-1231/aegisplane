# ADR-001: gVisor (`runsc`) + `btrfs` Depth-1 CoW + Tiered `WARM_LOCAL` / `COLD_REMOTE` Storage

## Status
Accepted (verified on Alibaba Cloud `ecs.g9i.2xlarge`, Linux `6.8.0-151-generic`, NVMe ESSD PL1).

## Context
Long-lived stateful agents (Personal Agents running for days/weeks and Coding Agents running Best-of-N parallel branches) need:
1. Strong untrusted-code isolation without requiring bare-metal nested virtualization (standard cloud KVM VMs do not expose `/dev/kvm`).
2. Sub-second suspend/restore that preserves live guest memory, open FDs, background processes, and uncommitted `/workspace` edits.
3. Millisecond branching (`Fork`) for parallel code exploration without cloning multi-hundred-MB workspaces.
4. Cross-node recovery when a worker host fails or scales in.

## Decision
1. **Sandbox runtime**: Use **gVisor (`runsc`, `systrap` platform)** with `cgroups v2` leaf slices (`/sys/fs/cgroup/aegis.slice/<cid>`) and host-side `PR_SET_PDEATHSIG` lifecycle supervision.
2. **Filesystem branching**: Use native **`btrfs` read-write snapshots** with a strict **depth-1 fork policy** (`fork` creates flat siblings from the parent checkpoint subvolume; `promote` re-anchors the winning branch and marks losers for async `btrfs subvolume delete` + `sync`).
3. **Two-tier durability (`WARM_LOCAL` + `COLD_REMOTE`)**:
   - On `Suspend`, the worker takes a local `runsc checkpoint` + `btrfs` read-only snapshot, then packs and uploads `checkpoint.tar.zst` + `rootfs.tar.zst` with SHA-256 verification to S3 (`PREPARING -> READY -> active_manifest_id` commit).
   - On `Restore`, Control prefers `OwnerWorkerID` for **`WARM_LOCAL`** (skipping S3 download) and automatically falls back to **`COLD_REMOTE`** on any other healthy worker when the original worker is dead, partitioned, or purged.

## Alternatives Considered
- **Firecracker microVMs**: Stronger hardware isolation and `userfaultfd` lazy page restore, but requires `/dev/kvm` (unavailable on standard cloud KVM guests without bare-metal instances) and heavier snapshot plumbing.
- **Plain `runc` + CRIU**: Native Linux performance, but weak kernel attack-surface isolation for arbitrary untrusted agent code and fragile CRIU socket/namespace state.
- **Unbounded nested `btrfs` fork trees**: Simpler API, but deep snapshot chains degrade extent-tree lookup and block asynchronous extent reclamation (`btrfs subvolume sync` measured at `29.0 s` after 8-way delete burst on ESSD PL1).

## Measured Trade-offs & Scaling Boundary
Measured on NVMe ESSD PL1 (`artifacts/chaos/heavy_load_tiered_breakdown.jsonl`, `artifacts/chaos/density_16_sandboxes.jsonl`):
- **Density**: `13.8 MB` RAM per idle sandbox (`220.2 MB` for 16 live sandboxes; `146.6 MB` reclaimed on suspend).
- **8-way `btrfs` depth-1 fork**: `24.79 ms` total (`3.10 ms/branch`).
- **Tiered restore speedup**:
  - `16 MB` RAM / `1 MB` workspace (`23.4 MiB` ckpt): `89.6 ms` `WARM_LOCAL` vs `117.6 ms` `COLD_REMOTE` (`1.31×`).
  - `128 MB` RAM / `32 MB` workspace (`135.8 MiB` ckpt): `126.4 ms` vs `281.0 ms` (`2.22×`).
  - `512 MB` RAM / `100 MB` workspace (`521.3 MiB` ckpt): `232.0 ms` vs `981.4 ms` (`4.23×`).
- **Honest scaling boundary (>1–2 GiB working sets)**: Full-tarball `COLD_REMOTE` scales linearly with memory + workspace size (`~1.9 s` suspend / `~1.0 s` cold restore at `512 MB` + `100 MB`). For multi-GB sandboxes, the next architectural step is `btrfs send -p` incremental parent deltas plus `userfaultfd` / content-addressed chunked page-on-demand restore. Additionally, disk-space quota isolation requires enabling `btrfs qgroup` (currently CPU/RAM/PIDs are cgroup-enforced, disk quota is not).

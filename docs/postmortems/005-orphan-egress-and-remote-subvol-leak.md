# Postmortem 005: `kill -9 worker` Orphaned Egress UDS Lock & S3 `remote-*` Subvolume Leak

## Incident Summary
During `C3` (physical `worker-1` crash and rejoin) and subsequent tiered restore profiling, three coupled lifecycle bugs surfaced:
1. Killing `worker-1` with `SIGKILL` left per-sandbox `aegis-egress` child processes alive and reparented to PID 1, holding open UDS sockets and blocking re-bind (`address already in use`) when `worker-1` restarted.
2. Killing an `aegis-egress` child independently left the sandbox's `/run/aegis/egress.sock` permanently dead until full sandbox restart.
3. Cross-node S3 restores unpacked into `snapshots/remote-*` and `checkpoints/remote-*` directories without cleaning them up, and `restore` always downloaded from S3 even when the original worker still had the warm local `btrfs` subvolume and checkpoint intact.

## Symptom
- Post-crash `worker-1` rejoin: `egress: listen unix .../egress.sock: bind: address already in use`.
- After repeated `COLD_REMOTE` restores: `btrfs subvolume list` showed accumulating `snapshots/remote-*` subvolumes.
- Same-node restore latency matched cross-node S3 latency (~280ms–980ms) instead of hitting local NVMe (~90ms–232ms).

## Root Cause
1. `internal/worker/driver_linux.go` spawned `aegis-egress` without `SysProcAttr{Pdeathsig: syscall.SIGKILL}`, so parent `SIGKILL` orphaned the child.
2. `internal/worker/server.go` tracked spawned egress processes in a one-shot map with no death watcher or auto-respawn loop.
3. `internal/control/server.go` did not prefer `OwnerWorkerID` for same-node warm restores, and `worker/server.go` lacked `defer` cleanup of temporary S3 staging directories after `btrfs` snapshot creation and `runsc restore`.

## Fix
- Set `Pdeathsig: syscall.SIGKILL` on Linux egress subprocesses (`setEgressProcAttr` in `internal/worker/driver_linux.go`) and unconditionally unlink stale UDS paths (`os.Remove(udsPath)`) before binding.
- Added a `desiredEgress` supervisor goroutine in `internal/worker/server.go` that detects unexpected `egress` child exits and automatically respawns the proxy for live sandboxes (with `epoch` and DB state preserved).
- Added `WARM_LOCAL` fast-path routing in `internal/control/server.go` (preferring `OwnerWorkerID` unless `?force_remote=true` or local artifacts are missing) and immediate `defer` deletion of temporary `remote-*` subvolumes/checkpoints in `internal/worker/server.go`.

## Verification
- `C5` self-healing (`artifacts/chaos/c5_selfheal_redaction_isolation.jsonl`): killing `egress` (`PID 16951`) mid-flight triggered automatic worker respawn (`PID 17099`) in `125.3 ms`, immediately serving `409 aegis: opaque side effect ambiguous; halted` on retry with zero duplicate side effects.
- Heavy-load tiered verification (`artifacts/chaos/heavy_load_tiered_breakdown.jsonl`): at `512 MB` RAM / `100 MB` workspace, `WARM_LOCAL` restored in `232.0 ms` vs `COLD_REMOTE` `981.4 ms` (`4.23×` speedup), with `leaked_remote_subvols: 0` and `leaked_remote_checkpoints: 0` across all profiles.

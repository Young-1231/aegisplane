# Postmortem 004: gVisor `OriginExec` SIGKILL Terminated Background Processes on Restore

## Incident Summary
During `C2` (checkpoint/restore fidelity) and `C3` (cross-node recovery), background processes launched via `POST /v1/actors/{id}/exec` (such as long-running test servers or Python daemons holding in-memory state) disappeared immediately upon `runsc restore`, even though PID 1 and container memory restored cleanly.

## Symptom
- Before suspend: background daemon (`bg.py`) alive at guest PID 10, serving in-memory nonce.
- After `runsc restore`: `kill -0 10` failed (`No such process`); memory nonce lost.
- Inspection of gVisor restore source (`runsc/boot/restore.go:661-671`) showed explicit termination of all thread groups tagged `OriginExec`.

## Root Cause
By design in gVisor (`runsc/boot/restore.go:661-671`), processes started via `runsc exec` are marked with `OriginExec` because their controlling stdio/RPC channels belong to the ephemeral `runsc exec` invocation that no longer exists after restore. On `runsc restore`, the sentry unconditionally sends `SIGKILL` to every `OriginExec` thread group. Processes spawned by the container's initial PID 1 tree (`OriginUnknown`), however, are preserved with full memory, open FDs, and PIDs intact.

## Fix
- Upgraded `/sbin/aegis-init` in `scripts/build_rootfs.sh` (running under `tini -g` as container PID 1) to watch `/tmp/aegis-jobs/*.sh`.
- Any long-lived background job dropped into `/tmp/aegis-jobs/` is spawned as a direct child of PID 1 (`OriginUnknown`) instead of as a child of an ephemeral `runsc exec` call.

## Verification
- `C1` (`artifacts/chaos/c1_control_sigkill.jsonl`): guest `bg.py` PID `10` + in-memory nonce survived `10/10` Control `SIGKILL` cycles.
- `C2` (`artifacts/chaos/c2_gvisor_20cycles.jsonl`): `bg_pid_alive: true` and `nonce_ok: true` across `20/20` real gVisor checkpoint/restore cycles.
- `C3` (`artifacts/chaos/c3_cross_node_cold_restore.jsonl`): guest `PID 18` + in-memory nonce survived physical `worker-1` `SIGKILL` + cross-node S3 restore onto `worker-2`.

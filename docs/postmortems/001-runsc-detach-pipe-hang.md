# Postmortem 001: `runsc run --detach` Hang via Inherited Go Stdout/Stderr Pipes (FD 254/255)

## Incident Summary
During the first real-kernel end-to-end sandbox creation on Alibaba Cloud Ubuntu 24.04 (`kernel 6.8.0-151-generic`, `gVisor runsc release-20261207.4`), `worker` RPC `POST /v1/sandboxes` hung indefinitely until the 30s HTTP context deadline expired, even though `runsc list` showed the container was already `running`.

## Symptom
- Control plane error: `worker RPC failed: context deadline exceeded`
- `runsc --root /var/lib/aegis/runsc list` reported the sandbox `running` within ~40ms, while `exec.CommandContext(ctx, "runsc", ..., "run", "--detach", ...).CombinedOutput()` never returned.
- Inspecting `/proc/<runsc-sandbox-pid>/fd` revealed file descriptors `254` and `255` pointing to the anonymous pipe created by Go's `os/exec.Cmd.CombinedOutput()`.

## Root Cause
Go's `Cmd.CombinedOutput()` creates an OS pipe and waits for EOF on the read end after `wait4()` reaps the direct child (`runsc` CLI). When `runsc run --detach` forks the long-lived `runsc-sandbox` and `runsc-gofer` daemons, those background processes inherit open pipe descriptors (remapped internally to high FDs such as `254`/`255`). Because the daemon keeps those write ends open for the lifetime of the sandbox, Go's pipe-copying goroutine blocks until `ctx` cancels.

## Fix
- Replaced `CombinedOutput()` for detached lifecycle commands (`run --detach`, `restore --detach`, `checkpoint`) with `commandDetached` in `internal/worker/driver_linux.go`.
- `commandDetached` binds `Stdin` to `/dev/null` and redirects `Stdout`/`Stderr` to a temporary regular file (`os.CreateTemp`), reading error output back only after `cmd.Wait()` exits. Regular file descriptors do not block `Wait()` when inherited by detached child daemons.

## Verification
- Verified across 16 concurrent sandboxes (`artifacts/chaos/density_16_sandboxes.jsonl`: 16 creates completed in `279.3 ms` wall clock, P50 `132.1 ms`) and 20 consecutive suspend/restore cycles (`artifacts/chaos/c2_gvisor_20cycles.jsonl`: P50 suspend `72.3 ms`, P50 restore `100.2 ms`).

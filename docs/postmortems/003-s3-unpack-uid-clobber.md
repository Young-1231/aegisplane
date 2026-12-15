# Postmortem 003: S3 Tarball Unpack Clobbered Non-Root `/workspace` Ownership

## Incident Summary
After a cross-node `COLD_REMOTE` restore (`C3`), the restored non-root guest workload (`uid=1000, gid=1000`) failed to write new files into `/workspace` with `EACCES: permission denied`, even though the pre-checkpoint files were readable.

## Symptom
- Post-restore `POST /v1/actors/{id}/exec` attempting `touch /workspace/post_restore.txt` as `uid=1000` failed with `Permission denied`.
- `ls -ld /workspace` inside the restored sandbox showed `drwxr-xr-x root root` instead of `1000:1000`.

## Root Cause
`internal/objstore/bundle.go`'s `UnpackTarZst` extracted directory and file entries as the host `worker` process (`root`) and restored file permission bits (`os.Chmod`), but did not call `os.Chown(target, hdr.Uid, hdr.Gid)`. Consequently, every unpacked `/workspace` directory and file on the target node was owned by `0:0`, locking out the unprivileged sandbox UID (`1000`).

## Fix
- Updated `UnpackTarZst` in `internal/objstore/bundle.go` to preserve tar header `hdr.Uid` and `hdr.Gid` via `os.Chown(target, hdr.Uid, hdr.Gid)` when running as `os.Geteuid() == 0` (preserving compatibility with unprivileged local unit tests).

## Verification
- Verified in cross-node `COLD_REMOTE` migration (`artifacts/chaos/c3_cross_node_cold_restore.jsonl`: `worker-1` → `worker-2` uncommitted `git diff` preserved and writable by `uid=1000`) and all three tiered heavy-load profiles (`artifacts/chaos/heavy_load_tiered_breakdown.jsonl`: `16MB/128MB/512MB`, `dirty_ram_verified: true`).

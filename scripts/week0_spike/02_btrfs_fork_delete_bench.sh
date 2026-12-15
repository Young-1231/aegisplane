#!/usr/bin/env bash
# Run as root with btrfs-progs, util-linux, Python 3 and GNU coreutils.
set -euo pipefail
[[ $(uname -s) == Linux && $EUID == 0 ]] || { echo "requires Linux and root" >&2; exit 1; }
tmp=$(mktemp -d)
mnt=$tmp/mnt
loop=
cleanup() {
    if mountpoint -q "$mnt"; then umount "$mnt" || return 1; fi
    if [[ -n $loop ]]; then losetup -d "$loop" || return 1; fi
    rm -rf -- "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
mkdir "$mnt"
truncate -s "${BTRFS_IMG_SIZE:-10G}" "$tmp/image"
loop=$(losetup --find --show "$tmp/image")
mkfs.btrfs -q "$loop"
mount "$loop" "$mnt"
parent=$mnt/parent
btrfs subvolume create "$parent"
python3 - "$parent" <<'PY'
import os, sys
from pathlib import Path
root = Path(sys.argv[1])
for pkg in range(32):
    src = root / "src" / f"package_{pkg}"
    src.mkdir(parents=True)
    for i in range(64):
        (src / f"module_{i}.py").write_text(f"PACKAGE = {pkg}\n" * 80)
with (root / "build.cache").open("wb") as f:
    for _ in range(128):
        f.write(os.urandom(1024**2))
PY
ns() { date +%s%N; }
start=$(ns)
sync -f "$parent"
synced=$(ns)
for i in {1..8}; do
    btrfs subvolume snapshot "$parent" "$mnt/branch-$i" >/dev/null
done
forked=$(ns)
for i in {1..8}; do
    dd if=/dev/urandom of="$mnt/branch-$i/build.cache" bs=1M count=16 seek="$i" conv=notrunc status=none
    echo "BRANCH = $i" >> "$mnt/branch-$i/src/package_0/module_0.py"
done
sync -f "$mnt"
deleting=$(ns)
for i in {1..8}; do
    btrfs subvolume delete "$mnt/branch-$i" >/dev/null
done
children=$(ns)
btrfs subvolume delete "$parent" >/dev/null
queued=$(ns)
btrfs subvolume sync "$mnt"
done_at=$(ns)
awk -v sync_ns="$((synced-start))" -v fork_ns="$((forked-synced))" \
    -v leaf_ns="$((children-deleting))" -v parent_ns="$((queued-children))" \
    -v gc_ns="$((done_at-deleting))" 'BEGIN {
        printf "%-30s %10s %10s %12s\n", "operation", "total ms", "ms/op", "ops/s"
        row("parent syncfs", sync_ns, 1)
        row("depth-1 fork", fork_ns, 8)
        row("syncfs + 8 forks", sync_ns + fork_ns, 1)
        row("leaf delete submission", leaf_ns, 8)
        row("parent delete submission", parent_ns, 1)
        row("delete through reclaim", gc_ns, 9)
    }
    function row(label, n, k) {printf "%-30s %10.2f %10.2f %12.2f\n",label,n/1e6,n/k/1e6,k*1e9/n}'

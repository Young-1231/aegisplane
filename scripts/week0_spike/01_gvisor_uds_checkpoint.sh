#!/usr/bin/env bash
# Run as root on x86_64 Linux with runsc, static libc/cc and GNU coreutils.
set -euo pipefail
[[ $(uname -sm) == 'Linux x86_64' && $EUID == 0 ]] || { echo "requires x86_64 Linux and root" >&2; exit 1; }
runsc --version
tmp=$(mktemp -d)
id=week0
server_pid=
rt=(runsc --root="$tmp/state" --network=none --host-uds=open --checkpointable=directio)
cleanup() {
    if [[ -n $server_pid ]]; then kill "$server_pid" 2>/dev/null || true; fi
    "${rt[@]}" delete --force "$id"
    rm -rf -- "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
cd "$tmp"
mkdir -p rootfs/{workspace,egress} workspace image
mkdir -m 0700 egress
cat > guest.c <<'C'
#include <arpa/inet.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

static void probe(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in dst = {.sin_family = AF_INET, .sin_port = htons(443)};
    inet_pton(AF_INET, "192.0.2.1", &dst.sin_addr);
    alarm(5);
    if (connect(fd, (void *)&dst, sizeof dst) == 0 || errno != ENETUNREACH) {
        perror("expected ENETUNREACH"); exit(1);
    }
    close(fd);
    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    struct sockaddr_un uds = {.sun_family = AF_UNIX, .sun_path = "/egress/request"};
    char reply[4];
    if (connect(fd, (void *)&uds, sizeof uds) || write(fd, "ping", 4) != 4 ||
        recv(fd, reply, 4, MSG_WAITALL) != 4 || memcmp(reply, "pong", 4)) {
        perror("UDS ping"); exit(1);
    }
    close(fd);
}

int main(int argc, char **argv) {
    if (argc == 2 && !strcmp(argv[1], "probe")) { probe(); return 0; }
    FILE *random = fopen("/dev/urandom", "rb");
    unsigned long nonce;
    if (!random || fread(&nonce, sizeof nonce, 1, random) != 1) return 1;
    fclose(random);
    const char *paths[] = {"/workspace/before", "/workspace/after"};
    for (int i = 0; i < 2; i++) {
        FILE *f = fopen(paths[i], "w");
        if (!f || fprintf(f, "%lu\n", nonce) < 0 || fclose(f)) return 1;
        while (access("/workspace/resumed", F_OK)) usleep(10000);
    }
    for (;;) pause();
}
C
cc -O2 -static -o rootfs/guest guest.c
runsc spec
python3 - <<'PY'
import json, os
with open("config.json") as f:
    spec = json.load(f)
spec["process"].update(args=["/guest"], cwd="/", terminal=False)
for name in ("workspace", "egress"):
    spec["mounts"].append(dict(destination="/" + name, type="bind", source=os.path.abspath(name),
                               options=["bind", "ro" if name == "egress" else "rw"]))
with open("config.json", "w") as f:
    json.dump(spec, f)
PY
python3 - <<'PY' &
import socket
with socket.socket(socket.AF_UNIX) as server:
    server.bind("egress/request")
    server.listen(1)
    server.settimeout(60)
    conn, _ = server.accept()
    with conn:
        conn.settimeout(5)
        if conn.recv(4, socket.MSG_WAITALL) != b"ping":
            raise RuntimeError("invalid ping")
        conn.sendall(b"pong")
PY
server_pid=$!
wait_file() { timeout 10 bash -c 'until test -s "$1"; do sleep 0.02; done' _ "$1"; }
"${rt[@]}" run --detach "$id"
wait_file workspace/before
timeout 10 bash -c 'until test -S egress/request; do sleep 0.02; done'
"${rt[@]}" exec "$id" /guest probe
# The only producer has exited; joining the one-shot listener proves its connection closed.
wait "$server_pid"
server_pid=
"${rt[@]}" pause "$id"
sync -f workspace
digest() { (cd workspace && find . -type f -print0 | sort -z | xargs -0 sha256sum --zero | sha256sum); }
workspace_sha=$(digest)
start=$(date +%s%N)
"${rt[@]}" checkpoint --direct --compression=none --image-path="$tmp/image" "$id"
checkpoint_ms=$(( ($(date +%s%N) - start) / 1000000 ))
"${rt[@]}" delete --force "$id"
[[ $(digest) == "$workspace_sha" ]]
start=$(date +%s%N)
"${rt[@]}" restore --detach --background=false --image-path="$tmp/image" "$id"
touch workspace/resumed
wait_file workspace/after
restore_ms=$(( ($(date +%s%N) - start) / 1000000 ))
cmp workspace/{before,after}
printf 'TCP blocked, UDS drained, restored nonce verified\nworkspace_sha256 %s\ncheckpoint %d ms\nrestore to ready %d ms\n' "${workspace_sha%% *}" "$checkpoint_ms" "$restore_ms"

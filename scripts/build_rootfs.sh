#!/usr/bin/env bash
set -euo pipefail

target=${1:-/var/lib/aegis/rootfs}
engine=${CONTAINER_ENGINE:-}
if [[ -z "$engine" ]]; then
  if command -v docker >/dev/null 2>&1; then engine=docker; else engine=podman; fi
fi
if [[ -d "$target" && -n "$(find "$target" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
  printf 'Target must be empty: %s\n' "$target" >&2
  exit 1
fi
context=$(mktemp -d)
container=
image="aegis-rootfs:build-$$"
cleanup() {
  if [[ -n "$container" ]]; then "$engine" rm "$container" >/dev/null; fi
  "$engine" image rm "$image" >/dev/null 2>&1 || true
  rm -rf "$context"
}
trap cleanup EXIT
cat > "$context/Dockerfile" <<'DOCKERFILE'
FROM python:3.11-slim
RUN apt-get update && apt-get install -y --no-install-recommends git tini \
    && pip install --no-cache-dir pytest \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 1000 --create-home aegis \
    && mkdir -p /workspace /run/aegis && chown 1000:1000 /workspace /run/aegis
COPY aegis-init /usr/local/bin/aegis-init
RUN chmod 0755 /usr/local/bin/aegis-init
USER 1000:1000
WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/aegis-init"]
DOCKERFILE
cat > "$context/aegis-init" <<'INIT'
#!/bin/sh
# Tini reaps orphaned children and forwards termination signals to the process group.
# Durable background jobs dropped into /tmp/aegis-jobs/*.sh are spawned from the
# container init tree (OriginUnknown) so gVisor restore does not SIGKILL them as OriginExec.
if [ "$#" -gt 0 ]; then exec /usr/bin/tini -g -- "$@"; fi
exec /usr/bin/tini -g -- /bin/sh -c '
mkdir -p /tmp/aegis-jobs
while true; do
  for f in /tmp/aegis-jobs/*.sh; do
    [ -f "$f" ] || continue
    mv "$f" "$f.running" && /bin/sh "$f.running" >/dev/null 2>&1 </dev/null &
  done
  sleep 0.05
done
'
INIT
"$engine" build -t "$image" "$context"
container=$("$engine" create "$image")
mkdir -p "$target"
"$engine" export "$container" | tar -xpf - -C "$target"
printf 'Rootfs ready at %s (uid 1000)\n' "$target"

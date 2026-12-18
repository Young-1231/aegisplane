#!/bin/sh
set -eu

: "${AEGIS_ECS_HOST:?set AEGIS_ECS_HOST to the restricted SSH account and host}"
: "${AEGIS_SSH_KEY:?set AEGIS_SSH_KEY to the dedicated tunnel key path}"
delay=1

while :; do
	ssh -NT \
		-i "$AEGIS_SSH_KEY" \
		-o BatchMode=yes \
		-o IdentitiesOnly=yes \
		-o StrictHostKeyChecking=yes \
		-o ExitOnForwardFailure=yes \
		-o ServerAliveInterval=15 \
		-o ServerAliveCountMax=3 \
		-R 127.0.0.1:18000:127.0.0.1:8000 \
		"$AEGIS_ECS_HOST" &
	child=$!
	trap 'kill -TERM "$child" 2>/dev/null || true; wait "$child" 2>/dev/null || true; exit 0' INT TERM
	set +e
	wait "$child"
	status=$?
	set -e
	trap - INT TERM
	printf 'reverse SSH tunnel exited with status %s, restarting in %s seconds\n' "$status" "$delay" >&2
	sleep "$delay" &
	sleeper=$!
	trap 'kill -TERM "$sleeper" 2>/dev/null || true; wait "$sleeper" 2>/dev/null || true; exit 0' INT TERM
	wait "$sleeper" || true
	trap - INT TERM
	if [ "$delay" -lt 30 ]; then delay=$((delay * 2)); fi
	if [ "$delay" -gt 30 ]; then delay=30; fi
done

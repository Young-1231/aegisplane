# Postmortem 002: Foreground HTTP vs 2s Reconciler Advisory-Lock Contention

## Incident Summary
During the 20-cycle suspend/restore soak test (`C2`) on dual-node Alibaba Cloud KVM with PostgreSQL 16.16, cycle 7 intermittently failed with HTTP `409 Conflict` (`aegis: suspend raced with state transition`) despite single-client sequential requests.

## Symptom
- `POST /v1/actors/{id}/suspend` returned `409 Conflict` on cycle 7/20 of `C2`.
- Earlier in bring-up, foreground `create`/`restore` calls without advisory locks raced with the background 2s Reconciler tick, causing premature `WAKING -> RESTORING` conflicts.

## Root Cause
1. Initial foreground HTTP handlers mutated `actor_instances` directly without acquiring the per-actor PostgreSQL advisory transaction lock (`pg_try_advisory_xact_lock(actor_uid)`), overlapping with the Reconciler's periodic scan.
2. Adding non-blocking `pg_try_advisory_xact_lock` eliminated corruption, but whenever a foreground HTTP request landed inside the ~10ms window where the 2s Reconciler tick held the actor lock, the immediate non-blocking `false` return surfaced a spurious `409 ErrSuspendRaced` to the client.

## Fix
- Added `withActorLock` in `internal/control/server.go` for foreground `create`, `suspend`, `restore`, `fork`, `promote`, and `delete` handlers.
- `withActorLock` retries non-blocking `TryLockActor` every `25 ms` up to a `2 s` bounded budget while honoring `ctx.Done()`, keeping background Reconciler ticks non-blocking (never piling up worker goroutines) while absorbing benign ~10ms tick overlaps cleanly.

## Verification
- Re-ran full `C2` 20-cycle suspend/restore soak (`artifacts/chaos/c2_gvisor_20cycles.jsonl`): `20/20` cycles succeeded with zero lock races.
- Verified under 32-way concurrent promotion race test on Linux 6.8 + PG 16.16 (`artifacts/chaos/linux_pg16_race_tests.log`: `TestPromoteConcurrent32` PASS with `-race`).

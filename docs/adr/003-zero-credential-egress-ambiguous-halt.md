# ADR-003: Zero-Credential UDS Egress Proxy and `OPAQUE -> 409 AMBIGUOUS_HALT`

## Status
Accepted (verified inside live gVisor sandboxes on Alibaba Cloud KVM).

## Context
Long-lived Personal and Coding Agents must call external APIs (GitHub, Slack, payment/deploy webhooks, package registries) while executing untrusted code. Placing raw API tokens inside sandbox environment variables or files allows prompt injection or malicious dependencies to exfiltrate credentials. Furthermore, when a network proxy or host crashes mid-flight during a non-idempotent write (`POST /deploy`, `POST /transfer`), blind retries risk double execution.

## Decision
1. **Zero credentials inside the sandbox**: Sandboxes have no outbound internet route and zero raw secrets in env/filesystem. All external calls traverse a bind-mounted Unix Domain Socket (`/run/aegis/egress.sock`) to a host-side `aegis-egress` subprocess.
2. **Kernel-verified caller identity + 5-tuple HMAC capability**:
   - The proxy extracts caller credentials via Linux `SO_PEERCRED` (`uid`/`gid`/`pid`) and enforces a signed 5-tuple capability (`tenant_id`, `actor_uid`, `epoch`, `phase`, `exp`). Cross-tenant spoofing is rejected with `403 actor or tenant denied`.
   - Enforces a 4-phase policy (`READ`, `PLAN`, `WRITE_IDEMPOTENT`, `WRITE_OPAQUE`) and blocks private/link-local SSRF targets (e.g., `169.254.169.254` → `403`) before connecting upstream.
3. **Host-side Vault injection + response redaction**: `aegis-egress` injects the secret header on the host side only after policy validation, and scrubs any echoed secret value from upstream responses (`[REDACTED]`) before returning bytes to the sandbox.
4. **`OPAQUE` crash-safety (`409 AMBIGUOUS_HALT`)**:
   - Before dispatching an `OPAQUE` request upstream, the proxy writes a durable `IN_FLIGHT` ledger row in PostgreSQL (`egress_ledger`) keyed by `(actor_uid, idempotency_key)` and verifies current `actor.epoch`.
   - If the proxy crashes mid-flight, the worker's `desiredEgress` supervisor auto-respawns `aegis-egress` (`~125 ms`), and any retry of that `idempotency_key` observes `IN_FLIGHT` without a committed response, transitions the actor to `HALTED_AMBIGUOUS`, and returns **`409 aegis: opaque side effect ambiguous; halted`** instead of re-executing upstream.

## Alternatives Considered
- **In-sandbox secrets + iptables egress allowlist**: Fails against prompt injection or compromised dependencies reading `/proc/self/environ`, and cannot inspect HTTP paths/methods or redact echoed tokens.
- **Blind automatic retry on transport EOF**: Safe only for `READ` and `IDEMPOTENT` calls; causes duplicate external side effects on `OPAQUE` mutations.

## Measured Trade-offs & Honest Limitations
Verified in `artifacts/chaos/c5_egress_ambiguous_halt.jsonl` and `artifacts/chaos/c5_selfheal_redaction_isolation.jsonl`:
- `169.254.169.254` SSRF: `403`; `OPAQUE` in `READ` phase: `403`; cross-tenant cap: `403`; echoed Vault secret: `"[REDACTED]"`.
- Physical `kill -9` on `egress` (`PID 16951`) mid-flight during `OPAQUE`: worker auto-respawned `PID 17099` in `125.3 ms`; retry returned `409 aegis: opaque side effect ambiguous; halted` with `side_effects_executed == 1`; stale `epoch` rejected with `409`.
- **Honest limitation**: Vault secret storage is currently an in-process/config-backed key map rather than an external KMS/HashiCorp Vault integration, and response redaction uses exact-secret substring scrubbing (does not attempt to detect base64/hex-transformed exfiltration of an echoed secret by a malicious upstream).

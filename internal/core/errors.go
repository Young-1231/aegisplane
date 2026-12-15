package core

import "errors"

var (
	ErrFingerprintMismatch = errors.New("aegis: runtime fingerprint mismatch")
	ErrAlreadyPromoted     = errors.New("aegis: fork group already promoted")
	ErrPromotedExpired     = errors.New("aegis: fork group deadline expired")
	ErrSuspendRaced        = errors.New("aegis: winner or epoch changed during suspend")
	ErrEpochStale          = errors.New("aegis: capability epoch stale")
	ErrWorkerStale         = errors.New("aegis: worker incarnation stale")
	ErrOperationReuse      = errors.New("aegis: operation ID reused with mismatched request")
	ErrStaleBranch         = errors.New("aegis: branch lost fork promotion")
	ErrPhaseDenied         = errors.New("aegis: egress phase denied")
	ErrCapInvalid          = errors.New("aegis: capability token invalid")
	ErrHostDenied          = errors.New("aegis: egress host or header denied")
	ErrAmbiguousHalt       = errors.New("aegis: opaque side effect ambiguous; halted")
	ErrIdemKeyReuse        = errors.New("aegis: idempotency key reused with mismatched digest")
	ErrDrainTimeout        = errors.New("aegis: drain barrier timeout")
	ErrLeakSuspected       = errors.New("aegis: vllm abort timeout; blocks retained")
	ErrBackendDown         = errors.New("aegis: inference backend unavailable")
	ErrNotSupported        = errors.New("aegis: linux-only driver operation")
)

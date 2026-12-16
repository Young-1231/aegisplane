package control

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/store"
)

func TestBuildActorCapability(t *testing.T) {
	secret := []byte("control-cap-secret")
	actorID := core.NewActorUID()
	gid := core.NewForkGroupID()
	now := time.Unix(1_700_000_000, 0)
	actor := store.ActorRow{
		TenantID:    "tenant-code",
		ActorUID:    actorID,
		ForkGroupID: &gid,
		Epoch:       3,
		State:       core.StateHotActive,
	}

	body := []byte(`{"title":"fix"}`)
	bodySum := sha256.Sum256(body)
	token, phase, exp, err := buildActorCapability(secret, actor, capMintRequest{
		Method:     "post",
		Host:       "api.github.com",
		PathPrefix: "/repos/acme/app/pulls",
		BodySHA256: hex.EncodeToString(bodySum[:]),
		Phase:      "commit",
		TTLS:       45,
	}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if phase != core.PhaseCommit || exp != now.Add(45*time.Second).Unix() {
		t.Fatalf("unexpected phase=%v exp=%d", phase, exp)
	}
	parsed, err := core.ParseCap(secret, token, now.Unix())
	if err != nil {
		t.Fatalf("ParseCap failed: %v", err)
	}
	if parsed.Tenant != actor.TenantID || parsed.Actor != actorID || parsed.Group != gid || parsed.Epoch != 3 {
		t.Fatalf("parsed identity mismatch: %+v", parsed)
	}
	if err := parsed.VerifyRequest("POST", "api.github.com", "/repos/acme/app/pulls", body, core.PhaseCommit); err != nil {
		t.Fatalf("VerifyRequest failed: %v", err)
	}
	if err := parsed.VerifyRequest("POST", "api.github.com", "/repos/acme/app/pulls", body, core.PhaseRead); !errors.Is(err, core.ErrPhaseDenied) {
		t.Fatalf("expected ErrPhaseDenied on wrong phase, got %v", err)
	}

	// Default TTL and empty body hash for GET/READ.
	readToken, readPhase, readExp, err := buildActorCapability(secret, actor, capMintRequest{
		Method:     "GET",
		Host:       "api.calendar.local",
		PathPrefix: "/v1/events",
		Phase:      "READ",
	}, now)
	if err != nil {
		t.Fatalf("read cap failed: %v", err)
	}
	if readPhase != core.PhaseRead || readExp != now.Add(60*time.Second).Unix() {
		t.Fatalf("unexpected default read cap phase=%v exp=%d", readPhase, readExp)
	}
	parsedRead, err := core.ParseCap(secret, readToken, now.Unix())
	if err != nil {
		t.Fatalf("ParseCap(read) failed: %v", err)
	}
	if err := parsedRead.VerifyRequest("GET", "api.calendar.local", "/v1/events/today", nil, core.PhaseRead); err != nil {
		t.Fatalf("VerifyRequest(read) failed: %v", err)
	}

	// Error cases.
	if _, _, _, err := buildActorCapability(nil, actor, capMintRequest{Method: "GET", Host: "a.com", PathPrefix: "/", Phase: "READ"}, now); !errors.Is(err, core.ErrNotSupported) {
		t.Fatalf("expected ErrNotSupported without secret, got %v", err)
	}
	suspended := actor
	suspended.State = core.StateWarmLocal
	if _, _, _, err := buildActorCapability(secret, suspended, capMintRequest{Method: "GET", Host: "a.com", PathPrefix: "/", Phase: "READ"}, now); !errors.Is(err, core.ErrSuspendRaced) {
		t.Fatalf("expected ErrSuspendRaced for warm actor, got %v", err)
	}
	terminated := actor
	terminated.State = core.StateTerminated
	if _, _, _, err := buildActorCapability(secret, terminated, capMintRequest{Method: "GET", Host: "a.com", PathPrefix: "/", Phase: "READ"}, now); !errors.Is(err, core.ErrStaleBranch) {
		t.Fatalf("expected ErrStaleBranch for terminated actor, got %v", err)
	}
	if _, _, _, err := buildActorCapability(secret, actor, capMintRequest{Method: "GET", Host: "a.com", PathPrefix: "/", Phase: "READ", TTLS: 600}, now); !errors.Is(err, core.ErrCapInvalid) {
		t.Fatalf("expected ErrCapInvalid for oversized ttl, got %v", err)
	}
	if _, _, _, err := buildActorCapability(secret, actor, capMintRequest{Method: "GET", Host: "a.com", PathPrefix: "/", Phase: "INVALID"}, now); !errors.Is(err, core.ErrPhaseDenied) {
		t.Fatalf("expected ErrPhaseDenied for invalid phase, got %v", err)
	}
	if _, _, _, err := buildActorCapability(secret, actor, capMintRequest{Method: "GET", Host: "a.com", PathPrefix: "/", Phase: "READ", BodySHA256: "not-hex"}, now); !errors.Is(err, core.ErrCapInvalid) {
		t.Fatalf("expected ErrCapInvalid for bad hex, got %v", err)
	}
}

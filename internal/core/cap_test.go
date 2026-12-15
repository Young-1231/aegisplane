package core

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCapFiveTupleTamperAndPathTraversal(t *testing.T) {
	secret := []byte("tenant signing key")
	body := []byte(`{"invoice":42}`)
	const host = "billing.example"
	const prefix = "/v1/invoices"
	const endpoint = prefix + "/42"
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Unix()
	actor := NewActorUID()
	c := Cap{Method: "post", Host: "BILLING.EXAMPLE:443", PathPrefix: "/v1/./invoices",
		BodySHA256: sha256.Sum256(body), Phase: PhaseCommit, Tenant: "billing", Actor: actor, Branch: actor,
		Group: NewForkGroupID(), Epoch: 7, ExpUnix: now + 60}
	token, err := MintCap(secret, c)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseCap(secret, token, now)
	if err != nil {
		t.Fatal(err)
	}
	c.Version, c.Method, c.Host, c.PathPrefix = 1, "POST", host, prefix
	if parsed != c {
		t.Fatalf("round trip got %+v, want %+v", parsed, c)
	}
	for _, authority := range []string{host, "BILLING.EXAMPLE:443", host + ":80"} {
		if err := parsed.VerifyRequest("POST", authority, endpoint, body, PhaseCommit); err != nil {
			t.Fatal(authority, err)
		}
	}
	for _, tc := range []struct {
		name, method, host, path string
		body                     []byte
		phase                    Phase
		want                     error
	}{
		{"method", "GET", host, endpoint, body, PhaseCommit, ErrCapInvalid},
		{"host", "POST", "other.example", endpoint, body, PhaseCommit, ErrCapInvalid},
		{"prefix boundary", "POST", host, prefix + "-admin", body, PhaseCommit, ErrCapInvalid},
		{"body", "POST", host, endpoint, []byte("{}"), PhaseCommit, ErrCapInvalid},
		{"phase", "POST", host, endpoint, body, PhaseRead, ErrPhaseDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := parsed.VerifyRequest(tc.method, tc.host, tc.path, tc.body, tc.phase); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	for _, suffix := range []string{"/%2e%2e/admin", "//42", "/a\\b", "/../admin", "/a\x00", "/é"} {
		if err := parsed.VerifyRequest("POST", host, prefix+suffix, body, PhaseCommit); !errors.Is(err, ErrCapInvalid) {
			t.Errorf("path %q: %v", suffix, err)
		}
	}
	if _, err := ParseCap(secret, token, c.ExpUnix); !errors.Is(err, ErrCapInvalid) {
		t.Fatalf("expired: %v", err)
	}
	parts := strings.Split(token, ".")
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	payload[len(payload)-9] ^= 1
	parts[1] = base64.RawURLEncoding.EncodeToString(payload)
	if _, err := ParseCap(secret, strings.Join(parts, "."), now); !errors.Is(err, ErrCapInvalid) {
		t.Fatalf("modified signed epoch: %v", err)
	}
}

package egress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/obs"
	"aegisplane/internal/store"
)

func TestEgressZeroCredentialAndAmbiguousHalt(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/drop" {
			panic(http.ErrAbortHandler)
		}
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("X-Token") != "Bearer secret" {
			t.Error("upstream received incorrect credentials")
		}
		for k := range r.Header {
			if strings.HasPrefix(k, "X-Aegis-") {
				t.Errorf("forwarded internal header %s", k)
			}
		}
		w.WriteHeader(201)
		io.WriteString(w, "created")
	}))
	defer upstream.Close()
	host := strings.TrimPrefix(upstream.URL, "http://")
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer other.Close()
	otherHost := strings.TrimPrefix(other.URL, "http://")
	hosts := map[string]bool{host: true, otherHost: true}
	allow := &Allowlist{PhaseHosts: map[core.Phase]map[string]bool{core.PhaseRead: hosts, core.PhaseCommit: hosts}, VaultHeaders: map[string]map[string]bool{host: {"X-Token": true}}}
	secret := []byte("cap signing key")
	p := NewProxy(nil, allow, NewVault(map[string]string{"api_token": "secret"}), secret, obs.NewMetrics())
	p.SetAllowLoopbackUpstream(true)
	halted := map[string]bool{}
	completed := map[string]store.FenceIntentResult{}
	p.fence = func(_ context.Context, r store.FenceIntentReq) (store.FenceIntentResult, error) {
		if r.Epoch != 2 {
			return store.FenceIntentResult{}, core.ErrEpochStale
		}
		if halted[r.IdemKey] {
			return store.FenceIntentResult{}, core.ErrAmbiguousHalt
		}
		return completed[r.IdemKey], nil
	}
	p.complete = func(_ context.Context, _ core.TenantID, key string, status int, _ string, body []byte) error {
		completed[key] = store.FenceIntentResult{Cached: true, ResponseStatus: status, ResponseBody: body}
		return nil
	}
	p.markAmbig = func(_ context.Context, _ core.TenantID, key string) error { halted[key] = true; return nil }
	proxy := httptest.NewServer(p)
	defer proxy.Close()
	actor := core.NewActorUID()
	for _, tc := range []struct {
		name, key, host, path, header, token string
		phase                                core.Phase
		class                                core.SideEffectClass
		epoch                                core.Epoch
		status                               int
		newCalls                             int32
	}{
		{"inject", "ok", host, "/ok", "X-Token", "api_token", core.PhaseRead, core.ClassPure, 2, 201, 1},
		{"dedup", "ok", host, "/ok", "X-Token", "api_token", core.PhaseRead, core.ClassPure, 2, 201, 0},
		{"denied header", "header", host, "/ok", "X-Other", "api_token", core.PhaseRead, core.ClassPure, 2, 403, 0},
		{"denied vault host", "host", otherHost, "/ok", "X-Token", "api_token", core.PhaseRead, core.ClassPure, 2, 403, 0},
		{"missing secret", "missing", host, "/ok", "X-Token", "missing", core.PhaseRead, core.ClassPure, 2, 403, 0},
		{"opaque read", "phase", host, "/ok", "X-Token", "api_token", core.PhaseRead, core.ClassOpaque, 2, 403, 0},
		{"stale epoch", "epoch", host, "/ok", "X-Token", "api_token", core.PhaseRead, core.ClassPure, 1, 409, 0},
		{"opaque disconnect", "opaque", host, "/drop", "X-Token", "api_token", core.PhaseCommit, core.ClassOpaque, 2, 409, 1},
		{"opaque retry", "opaque", host, "/drop", "X-Token", "api_token", core.PhaseCommit, core.ClassOpaque, 2, 409, 0},
		{"oversize", "large", host, "/ok", "X-Token", "api_token", core.PhaseRead, core.ClassPure, 2, 413, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := calls.Load()
			body := "payload"
			if tc.status == 413 {
				body = strings.Repeat("a", 1<<20+1)
			}
			cap, err := core.MintCap(secret, core.Cap{Method: "POST", Host: tc.host, PathPrefix: tc.path, BodySHA256: sha256.Sum256([]byte(body)), Phase: tc.phase, Tenant: "tenant", Actor: actor, Branch: actor, Epoch: tc.epoch, ExpUnix: time.Now().Add(time.Minute).Unix()})
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequest("POST", proxy.URL, strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.status == 413 {
				req.ContentLength = -1
			}
			req.Header.Set("X-Aegis-Target-URL", "http://"+tc.host+tc.path)
			req.Header.Set("X-Aegis-Cap", cap)
			req.Header.Set("X-Aegis-Phase", tc.phase.String())
			req.Header.Set("X-Aegis-Side-Effect-Class", string(tc.class))
			req.Header.Set("X-Aegis-Idem-Key", tc.key)
			req.Header.Set("Authorization", "sandbox bearer")
			req.Header.Set("Cookie", "session=sandbox")
			req.Header.Set(tc.header, "Bearer {{VAULT:"+tc.token+"}}")
			res, err := proxy.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			response, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tc.status || calls.Load()-before != tc.newCalls {
				t.Fatalf("status %d, upstream calls %d, body %q", res.StatusCode, calls.Load()-before, response)
			}
			if tc.status == 201 && string(response) != "created" {
				t.Errorf("response %q", response)
			}
			if tc.key == "opaque" && strings.TrimSpace(string(response)) != core.ErrAmbiguousHalt.Error() {
				t.Errorf("response %q", response)
			}
		})
	}
}

func TestEgressSSRFPolicyVaultAndDrain(t *testing.T) {
	// 1. SSRF blocks metadata, RFC1918, loopback when disabled, and raw public IP literals.
	dial := SafeDialContext(false)
	for _, addr := range []string{"169.254.169.254:80", "10.0.0.1:443", "127.0.0.1:8080", "8.8.8.8:443", "[fe80::1]:80", "[fc00::1]:80"} {
		if _, err := dial(context.Background(), "tcp", addr); err == nil {
			t.Fatalf("expected SSRF block for %s", addr)
		}
	}

	// 2. LoadPolicyFile 4-phase isolation + LoadVault perm check + Redact.
	tmp := t.TempDir()
	polPath := tmp + "/policy.json"
	if err := os.WriteFile(polPath, []byte(`{"phase_hosts":{"SETUP":["pypi.org"],"COMMIT":["api.example.com"]},"vault_headers":{"api.example.com":["X-Api-Key"]}}`), 0600); err != nil {
		t.Fatal(err)
	}
	allow, err := LoadPolicyFile(polPath)
	if err != nil {
		t.Fatal(err)
	}
	if !allow.AllowHost(core.PhaseSetup, "pypi.org") || allow.AllowHost(core.PhaseCommit, "pypi.org") || !allow.AllowHost(core.PhaseCommit, "api.example.com") {
		t.Fatalf("unexpected 4-phase policy: %+v", allow)
	}
	vaultPath := tmp + "/vault.json"
	if err := os.WriteFile(vaultPath, []byte(`{"TOKEN":"super-secret-val"}`), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadVault(vaultPath, ""); err == nil {
		t.Fatal("expected world-readable vault file to be rejected")
	}
	if err := os.Chmod(vaultPath, 0600); err != nil {
		t.Fatal(err)
	}
	v, err := LoadVault(vaultPath, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := string(v.Redact([]byte("echo super-secret-val ok"))); got != "echo [REDACTED] ok" {
		t.Fatalf("redaction failed: %q", got)
	}

	// 3. /admin/drain Dekker barrier waits for in-flight and rejects new requests with 503.
	started := make(chan struct{})
	release := make(chan struct{})
	slowUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(200)
		io.WriteString(w, "super-secret-val")
	}))
	defer slowUpstream.Close()
	host := strings.TrimPrefix(slowUpstream.URL, "http://")
	al := &Allowlist{PhaseHosts: map[core.Phase]map[string]bool{core.PhaseRead: {host: true}}, VaultHeaders: map[string]map[string]bool{}}
	sec := []byte("drain-secret")
	p := NewProxy(nil, al, v, sec, obs.NewMetrics())
	p.SetAllowLoopbackUpstream(true)
	p.fence = func(context.Context, store.FenceIntentReq) (store.FenceIntentResult, error) {
		return store.FenceIntentResult{}, nil
	}
	p.complete = func(context.Context, core.TenantID, string, int, string, []byte) error { return nil }
	proxySrv := httptest.NewServer(p)
	defer proxySrv.Close()
	adminSrv := httptest.NewServer(p.AdminHandler())
	defer adminSrv.Close()

	actor := core.NewActorUID()
	mkReq := func(key string) *http.Request {
		capTok, _ := core.MintCap(sec, core.Cap{Method: "POST", Host: host, PathPrefix: "/slow", BodySHA256: sha256.Sum256([]byte("x")), Phase: core.PhaseRead, Tenant: "t", Actor: actor, Branch: actor, Epoch: 1, ExpUnix: time.Now().Add(time.Minute).Unix()})
		req, _ := http.NewRequest("POST", proxySrv.URL, strings.NewReader("x"))
		req.Header.Set("X-Aegis-Target-URL", "http://"+host+"/slow")
		req.Header.Set("X-Aegis-Cap", capTok)
		req.Header.Set("X-Aegis-Phase", "READ")
		req.Header.Set("X-Aegis-Side-Effect-Class", "PURE")
		req.Header.Set("X-Aegis-Idem-Key", key)
		return req
	}
	resCh := make(chan string, 1)
	go func() {
		res, err := proxySrv.Client().Do(mkReq("k1"))
		if err != nil {
			resCh <- "err:" + err.Error()
			return
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		resCh <- string(b)
	}()
	<-started
	drainDone := make(chan int, 1)
	go func() {
		res, err := adminSrv.Client().Post(adminSrv.URL+"/admin/drain?timeout_ms=2000", "", nil)
		if err != nil {
			drainDone <- 0
			return
		}
		res.Body.Close()
		drainDone <- res.StatusCode
	}()
	deadline := time.Now().Add(time.Second)
	for !p.Draining() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	// New request during drain must be rejected with 503.
	res2, err := proxySrv.Client().Do(mkReq("k2"))
	if err != nil {
		t.Fatal(err)
	}
	res2.Body.Close()
	if res2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while draining, got %d", res2.StatusCode)
	}
	close(release)
	if body := <-resCh; body != "[REDACTED]" {
		t.Fatalf("expected redacted upstream body, got %q", body)
	}
	if code := <-drainDone; code != 200 {
		t.Fatalf("expected 200 from /admin/drain, got %d", code)
	}
	if p.InFlight() != 0 {
		t.Fatalf("expected inFlight 0 after drain, got %d", p.InFlight())
	}

	// 4. Denied Vault header on OPAQUE COMMIT must return 403 WITHOUT calling fence.
	p.Undrain()
	var fenceCalls atomic.Int32
	p.fence = func(context.Context, store.FenceIntentReq) (store.FenceIntentResult, error) {
		fenceCalls.Add(1)
		return store.FenceIntentResult{}, nil
	}
	al.PhaseHosts[core.PhaseCommit] = map[string]bool{host: true}
	capTok, _ := core.MintCap(sec, core.Cap{Method: "POST", Host: host, PathPrefix: "/commit", BodySHA256: sha256.Sum256([]byte("x")), Phase: core.PhaseCommit, Tenant: "t", Actor: actor, Branch: actor, Epoch: 1, ExpUnix: time.Now().Add(time.Minute).Unix()})
	badVaultReq, _ := http.NewRequest("POST", proxySrv.URL, strings.NewReader("x"))
	badVaultReq.Header.Set("X-Aegis-Target-URL", "http://"+host+"/commit")
	badVaultReq.Header.Set("X-Aegis-Cap", capTok)
	badVaultReq.Header.Set("X-Aegis-Phase", "COMMIT")
	badVaultReq.Header.Set("X-Aegis-Side-Effect-Class", "OPAQUE")
	badVaultReq.Header.Set("X-Aegis-Idem-Key", "opaque-bad-vault")
	badVaultReq.Header.Set("X-Denied-Header", "{{VAULT:TOKEN}}")
	badRes, err := proxySrv.Client().Do(badVaultReq)
	if err != nil {
		t.Fatal(err)
	}
	badRes.Body.Close()
	if badRes.StatusCode != 403 || fenceCalls.Load() != 0 {
		t.Fatalf("expected 403 with 0 fence calls, got status=%d fenceCalls=%d", badRes.StatusCode, fenceCalls.Load())
	}
}

func TestVaultRedactionVariantsHeadersAndStreaming(t *testing.T) {
	const secret = "sk-live/aegis+secret=42&z"
	v := NewVault(map[string]string{"API_KEY": secret})
	variants := []string{
		secret,
		base64.StdEncoding.EncodeToString([]byte(secret)),
		base64.RawStdEncoding.EncodeToString([]byte(secret)),
		base64.URLEncoding.EncodeToString([]byte(secret)),
		base64.RawURLEncoding.EncodeToString([]byte(secret)),
		url.QueryEscape(secret),
		url.PathEscape(secret),
	}

	payload := "prefix " + strings.Join(variants, " | ") + " suffix"
	got := string(v.Redact([]byte(payload)))
	for _, variant := range variants {
		if strings.Contains(got, variant) {
			t.Fatalf("variant %q leaked in %q", variant, got)
		}
	}
	if !strings.HasPrefix(got, "prefix ") || !strings.HasSuffix(got, " suffix") {
		t.Fatalf("surrounding payload corrupted: %q", got)
	}

	// Verify chunk-boundary streaming redaction across 1-, 3-, and 7-byte writes.
	for _, chunkSize := range []int{1, 3, 7, 19} {
		var out bytes.Buffer
		rw := NewRedactingWriter(&out, v)
		for i := 0; i < len(payload); i += chunkSize {
			end := min(i+chunkSize, len(payload))
			if _, err := rw.Write([]byte(payload[i:end])); err != nil {
				t.Fatalf("chunk=%d write: %v", chunkSize, err)
			}
		}
		if err := rw.Flush(); err != nil {
			t.Fatalf("chunk=%d flush: %v", chunkSize, err)
		}
		streamed := out.String()
		for _, variant := range variants {
			if strings.Contains(streamed, variant) {
				t.Fatalf("chunk=%d leaked variant %q in %q", chunkSize, variant, streamed)
			}
		}
		if !strings.HasPrefix(streamed, "prefix ") || !strings.HasSuffix(streamed, " suffix") {
			t.Fatalf("chunk=%d corrupted framing: %q", chunkSize, streamed)
		}
	}

	// End-to-end Proxy test: reflected response headers and encoded body variants are scrubbed.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Debug-Echo", "tok="+base64.StdEncoding.EncodeToString([]byte(secret)))
		w.WriteHeader(200)
		io.WriteString(w, "raw="+secret+" url="+url.QueryEscape(secret))
	}))
	defer upstream.Close()
	host := strings.TrimPrefix(upstream.URL, "http://")
	allow := &Allowlist{
		PhaseHosts:   map[core.Phase]map[string]bool{core.PhaseRead: {host: true}},
		VaultHeaders: map[string]map[string]bool{host: {"X-Api-Key": true}},
	}
	capKey := []byte("redact-cap-key")
	p := NewProxy(nil, allow, v, capKey, obs.NewMetrics())
	p.SetAllowLoopbackUpstream(true)
	p.fence = func(context.Context, store.FenceIntentReq) (store.FenceIntentResult, error) {
		return store.FenceIntentResult{}, nil
	}
	p.complete = func(context.Context, core.TenantID, string, int, string, []byte) error { return nil }
	srv := httptest.NewServer(p)
	defer srv.Close()

	actor := core.NewActorUID()
	capTok, err := core.MintCap(capKey, core.Cap{Method: "POST", Host: host, PathPrefix: "/echo", BodySHA256: sha256.Sum256([]byte("hi")), Phase: core.PhaseRead, Tenant: "t", Actor: actor, Branch: actor, Epoch: 1, ExpUnix: time.Now().Add(time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest("POST", srv.URL, strings.NewReader("hi"))
	req.Header.Set("X-Aegis-Target-URL", "http://"+host+"/echo")
	req.Header.Set("X-Aegis-Cap", capTok)
	req.Header.Set("X-Aegis-Phase", "READ")
	req.Header.Set("X-Aegis-Side-Effect-Class", "PURE")
	req.Header.Set("X-Aegis-Idem-Key", "redact-e2e")
	req.Header.Set("X-Api-Key", "{{VAULT:API_KEY}}")
	res, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	respBody, _ := io.ReadAll(res.Body)
	if gotHdr := res.Header.Get("X-Debug-Echo"); gotHdr != "tok=[REDACTED]" {
		t.Fatalf("response header leaked secret: %q", gotHdr)
	}
	if string(respBody) != "raw=[REDACTED] url=[REDACTED]" {
		t.Fatalf("response body leaked secret: %q", string(respBody))
	}
}

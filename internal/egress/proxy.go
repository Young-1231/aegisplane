package egress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/obs"
	"aegisplane/internal/store"
	"github.com/jackc/pgx/v5"
)

type Proxy struct {
	inFlight    atomic.Int64
	draining    atomic.Bool
	allow       *Allowlist
	vault       *Vault
	capSecret   []byte
	maxBodySize int64
	client      *http.Client
	fence       func(context.Context, store.FenceIntentReq) (store.FenceIntentResult, error)
	complete    func(context.Context, core.TenantID, string, int, string, []byte) error
	markAmbig   func(context.Context, core.TenantID, string) error
	metrics     *obs.Metrics
}

func NewProxy(st *store.Store, allow *Allowlist, v *Vault, capSecret []byte, m *obs.Metrics) *Proxy {
	p := &Proxy{
		allow: allow, vault: v, capSecret: capSecret, maxBodySize: 1 << 20,
		client: &http.Client{
			// A fresh HTTP/1 connection precludes transport replay on a stale pooled connection.
			Transport:     &http.Transport{DisableKeepAlives: true, DialContext: SafeDialContext(false)},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		metrics: m,
	}
	if st != nil {
		p.fence, p.complete, p.markAmbig = st.FenceAndBeginIntent, st.CompleteIntent, st.MarkIntentAmbiguous
	}
	return p
}

func (p *Proxy) SetAllowLoopbackUpstream(allow bool) {
	p.client.Transport = &http.Transport{DisableKeepAlives: true, DialContext: SafeDialContext(allow)}
}

func stripHopHeaders(h http.Header) {
	for _, value := range h.Values("Connection") {
		for token := range strings.SplitSeq(value, ",") {
			h.Del(strings.TrimSpace(token))
		}
	}
	for _, key := range []string{"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade"} {
		h.Del(key)
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.inFlight.Add(1)
	defer p.inFlight.Add(-1)
	if p.draining.Load() {
		http.Error(w, "egress draining", http.StatusServiceUnavailable)
		return
	}
	if r.ContentLength > p.maxBodySize {
		http.Error(w, "body too large", 413)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, p.maxBodySize+1))
	if int64(len(body)) > p.maxBodySize {
		http.Error(w, "body too large", 413)
		return
	}
	if err != nil {
		http.Error(w, "invalid body", 400)
		return
	}
	r.Header.Del("Authorization")
	r.Header.Del("Cookie")

	cap, err := core.ParseCap(p.capSecret, r.Header.Get("X-Aegis-Cap"), time.Now().Unix())
	if err != nil {
		http.Error(w, err.Error(), 403)
		return
	}
	phase, err := core.ParsePhase(r.Header.Get("X-Aegis-Phase"))
	if err != nil {
		http.Error(w, err.Error(), 403)
		return
	}
	class := core.SideEffectClass(r.Header.Get("X-Aegis-Side-Effect-Class"))
	switch class {
	case core.ClassPure, core.ClassIdempotent, core.ClassOpaque:
	default:
		http.Error(w, "invalid side-effect class", 403)
		return
	}
	target := r.URL
	if raw := r.Header.Get("X-Aegis-Target-URL"); raw != "" {
		target, err = url.Parse(raw)
	}
	if err != nil || (target.Scheme != "http" && target.Scheme != "https") || target.User != nil || target.Fragment != "" {
		http.Error(w, core.ErrCapInvalid.Error(), 403)
		return
	}
	path := target.EscapedPath()
	if path == "" {
		path = "/"
	}
	if err := cap.VerifyRequest(r.Method, target.Host, path, body, phase); err != nil {
		http.Error(w, err.Error(), 403)
		return
	}
	host, cleanPath, err := core.NormalizeHostPath(target.Host, path)
	if err != nil {
		http.Error(w, err.Error(), 403)
		return
	}
	if !p.allow.AllowHost(cap.Phase, host) {
		http.Error(w, core.ErrHostDenied.Error(), 403)
		return
	}
	if class == core.ClassOpaque && phase != core.PhaseCommit {
		http.Error(w, core.ErrPhaseDenied.Error(), 403)
		return
	}

	var step int64
	if raw := r.Header.Get("X-Aegis-Logical-Step-Seq"); raw != "" {
		step, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || step < 0 {
			http.Error(w, "invalid logical step", 400)
			return
		}
	}
	key := r.Header.Get("X-Aegis-Idem-Key")
	if key == "" {
		toolCall := r.Header.Get("X-Aegis-Tool-Call-ID")
		if toolCall == "" {
			http.Error(w, "missing tool call ID", 400)
			return
		}
		key = core.DeriveIdemKey(p.capSecret, cap.Tenant, cap.Actor, core.Seq(step), toolCall)
	}
	outHeader := r.Header.Clone()
	stripHopHeaders(outHeader)
	for k := range outHeader {
		if strings.HasPrefix(strings.ToLower(k), "x-aegis-") {
			delete(outHeader, k)
		}
	}
	// Validate and inject Vault headers before persisting any PG intent row.
	if err := p.allow.InjectVaultHeaders(host, outHeader, p.vault); err != nil {
		http.Error(w, err.Error(), 403)
		return
	}

	ctx := r.Context()
	upstreamURL := *target
	upstreamURL.Host, upstreamURL.Path, upstreamURL.RawPath = host, cleanPath, ""
	req := store.FenceIntentReq{TenantID: cap.Tenant, ActorUID: cap.Actor, BranchID: cap.Branch, Epoch: cap.Epoch, LogicalStepSeq: core.Seq(step), IdemKey: key, SideEffectClass: class, Phase: phase, Method: cap.Method, Host: host, PathPrefix: upstreamURL.RequestURI(), BodySHA256: hex.EncodeToString(cap.BodySHA256[:])}
	result, err := p.fence(ctx, req)
	label := strings.ToLower(string(class))
	if err != nil {
		switch {
		case errors.Is(err, core.ErrEpochStale), errors.Is(err, core.ErrStaleBranch):
			if p.metrics != nil {
				p.metrics.IncFenceRejection("egress")
			}
			if p.metrics != nil {
				p.metrics.IncEgress(label, "fenced")
			}
		case errors.Is(err, core.ErrAmbiguousHalt):
			if p.metrics != nil {
				p.metrics.IncEgress(label, "ambiguous_halt")
			}
		case errors.Is(err, core.ErrIdemKeyReuse):
		case errors.Is(err, pgx.ErrNoRows):
			http.Error(w, "actor or tenant denied", 403)
			return
		default:
			http.Error(w, "intent fence failed", 500)
			return
		}
		http.Error(w, err.Error(), 409)
		return
	}
	if result.Cached {
		if p.metrics != nil {
			p.metrics.IncEgress(label, "dedup")
		}
		w.WriteHeader(result.ResponseStatus)
		w.Write(result.ResponseBody)
		return
	}

	out, err := http.NewRequestWithContext(ctx, cap.Method, upstreamURL.String(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, core.ErrCapInvalid.Error(), 403)
		return
	}
	out.Header = outHeader

	if class == core.ClassIdempotent {
		out.Header.Set("Idempotency-Key", key)
	}

	var connected atomic.Bool
	if class == core.ClassOpaque {
		trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
		out = out.WithContext(httptrace.WithClientTrace(ctx, trace))
	}
	resp, err := p.client.Do(out)
	var responseBody []byte
	if err == nil {
		defer resp.Body.Close()
		var buf bytes.Buffer
		rw := NewRedactingWriter(&buf, p.vault)
		if _, err = io.Copy(rw, resp.Body); err == nil {
			err = rw.Flush()
		}
		responseBody = buf.Bytes()
	}
	// Once connected, a transport failure cannot prove the upstream saw no bytes.
	if err != nil {
		if class == core.ClassOpaque && connected.Load() {
			if err := p.markAmbig(context.WithoutCancel(ctx), cap.Tenant, key); err != nil {
				http.Error(w, "failed to persist ambiguous halt", 500)
				return
			}
			if p.metrics != nil {
				p.metrics.IncEgress(label, "ambiguous_halt")
			}
			http.Error(w, core.ErrAmbiguousHalt.Error(), 409)
			return
		}
		http.Error(w, "upstream request failed", 502)
		return
	}
	digest := sha256.Sum256(responseBody)
	if err := p.complete(context.WithoutCancel(ctx), cap.Tenant, key, resp.StatusCode, hex.EncodeToString(digest[:]), responseBody); err != nil {
		http.Error(w, "failed to complete intent", 500)
		return
	}
	if p.metrics != nil {
		p.metrics.IncEgress(label, "ok")
	}
	stripHopHeaders(resp.Header)
	p.vault.RedactHeaders(resp.Header)
	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(responseBody)
}

package egress

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"

	"aegisplane/internal/core"
)

type Allowlist struct {
	PhaseHosts   map[core.Phase]map[string]bool
	VaultHeaders map[string]map[string]bool
}

type Vault struct {
	secrets  map[string]string
	patterns [][]byte
	maxPat   int
}

func NewVault(secrets map[string]string) *Vault {
	pats, maxLen := buildRedactPatterns(secrets)
	return &Vault{secrets: secrets, patterns: pats, maxPat: maxLen}
}

func buildRedactPatterns(secrets map[string]string) ([][]byte, int) {
	seen := map[string]struct{}{}
	add := func(p string) {
		if p != "" {
			seen[p] = struct{}{}
		}
	}
	for _, s := range secrets {
		if s == "" {
			continue
		}
		add(s)
		if len(s) >= 4 {
			raw := []byte(s)
			add(base64.StdEncoding.EncodeToString(raw))
			add(base64.RawStdEncoding.EncodeToString(raw))
			add(base64.URLEncoding.EncodeToString(raw))
			add(base64.RawURLEncoding.EncodeToString(raw))
			add(url.QueryEscape(s))
			add(url.PathEscape(s))
		}
	}
	pats := make([][]byte, 0, len(seen))
	for p := range seen {
		pats = append(pats, []byte(p))
	}
	// Redact longest patterns first so encoded/longer secrets never leave partial tails.
	sort.Slice(pats, func(i, j int) bool {
		if len(pats[i]) != len(pats[j]) {
			return len(pats[i]) > len(pats[j])
		}
		return bytes.Compare(pats[i], pats[j]) < 0
	})
	maxLen := 0
	if len(pats) > 0 {
		maxLen = len(pats[0])
	}
	return pats, maxLen
}

func LoadPolicyFile(path string) (*Allowlist, error) {
	var raw struct {
		PhaseHosts   map[string][]string `json:"phase_hosts"`
		VaultHeaders map[string][]string `json:"vault_headers"`
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	a := &Allowlist{PhaseHosts: map[core.Phase]map[string]bool{}, VaultHeaders: map[string]map[string]bool{}}
	for name, hosts := range raw.PhaseHosts {
		ph, err := core.ParsePhase(name)
		if err != nil {
			return nil, err
		}
		a.PhaseHosts[ph] = map[string]bool{}
		for _, h := range hosts {
			host, _, err := core.NormalizeHostPath(h, "/")
			if err != nil {
				return nil, err
			}
			a.PhaseHosts[ph][host] = true
		}
	}
	for rawHost, hs := range raw.VaultHeaders {
		host, _, err := core.NormalizeHostPath(rawHost, "/")
		if err != nil {
			return nil, err
		}
		a.VaultHeaders[host] = map[string]bool{}
		for _, h := range hs {
			a.VaultHeaders[host][http.CanonicalHeaderKey(h)] = true
		}
	}
	return a, nil
}

func LoadVault(filePath, envPrefix string) (*Vault, error) {
	secrets := map[string]string{}
	if filePath != "" {
		st, err := os.Stat(filePath)
		if err != nil {
			return nil, err
		}
		if st.Mode().Perm()&0o077 != 0 {
			return nil, os.ErrPermission
		}
		b, err := os.ReadFile(filePath)
		if err != nil {
			return nil, err
		}
		if err = json.Unmarshal(b, &secrets); err != nil {
			return nil, err
		}
	}
	if envPrefix != "" {
		for _, e := range os.Environ() {
			if strings.HasPrefix(e, envPrefix) {
				if k, v, ok := strings.Cut(strings.TrimPrefix(e, envPrefix), "="); ok && k != "" {
					secrets[k] = v
				}
			}
		}
	}
	if filePath != "" && len(secrets) == 0 {
		return nil, errors.New("vault file contained no secrets")
	}
	return NewVault(secrets), nil
}

var redactedTag = []byte("[REDACTED]")

func (v *Vault) Redact(body []byte) []byte {
	if v == nil || len(v.patterns) == 0 || len(body) == 0 {
		return body
	}
	out := body
	for _, pat := range v.patterns {
		out = bytes.ReplaceAll(out, pat, redactedTag)
	}
	return out
}

func (v *Vault) RedactHeaders(hdr http.Header) {
	if v == nil || len(v.patterns) == 0 || len(hdr) == 0 {
		return
	}
	for k, vals := range hdr {
		for i, val := range vals {
			vals[i] = string(v.Redact([]byte(val)))
		}
		hdr[k] = vals
	}
}

// RedactingWriter wraps an io.Writer and retains a sliding overlap window of
// maxPat-1 bytes so secrets split across arbitrary chunk boundaries cannot leak.
type RedactingWriter struct {
	dst   io.Writer
	vault *Vault
	buf   []byte
}

func NewRedactingWriter(dst io.Writer, v *Vault) *RedactingWriter {
	return &RedactingWriter{dst: dst, vault: v}
}

func (w *RedactingWriter) Write(p []byte) (int, error) {
	if w.vault == nil || w.vault.maxPat == 0 {
		return w.dst.Write(p)
	}
	w.buf = append(w.buf, p...)
	w.buf = w.vault.Redact(w.buf)
	keep := w.vault.maxPat - 1
	if len(w.buf) <= keep {
		return len(p), nil
	}
	emit := len(w.buf) - keep
	if _, err := w.dst.Write(w.buf[:emit]); err != nil {
		return 0, err
	}
	w.buf = append(w.buf[:0], w.buf[emit:]...)
	return len(p), nil
}

func (w *RedactingWriter) Flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	out := w.vault.Redact(w.buf)
	w.buf = w.buf[:0]
	_, err := w.dst.Write(out)
	return err
}

func (a *Allowlist) AllowHost(phase core.Phase, host string) bool {
	return a.PhaseHosts[phase][host]
}

var placeholder = regexp.MustCompile(`\{\{VAULT:([^{}]*)\}\}`)

func (a *Allowlist) InjectVaultHeaders(host string, hdr http.Header, v *Vault) error {
	for key, values := range hdr {
		for i, value := range values {
			var denied bool
			replaced := placeholder.ReplaceAllStringFunc(value, func(token string) string {
				if v == nil {
					denied = true
					return token
				}
				secret, ok := v.secrets[token[len("{{VAULT:"):len(token)-2]]
				if !ok || !a.VaultHeaders[host][http.CanonicalHeaderKey(key)] {
					denied = true
					return token
				}
				return secret
			})
			if denied {
				return core.ErrHostDenied
			}
			values[i] = replaced
		}
	}
	return nil
}

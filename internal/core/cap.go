package core

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
)

type Phase uint8

const (
	PhaseSetup   Phase = 1
	PhaseRead    Phase = 2
	PhaseExecute Phase = 3
	PhaseCommit  Phase = 4
)

var phaseNames = [...]string{"", "SETUP", "READ", "EXECUTE", "COMMIT"}

func (p Phase) String() string {
	if int(p) >= len(phaseNames) {
		return ""
	}
	return phaseNames[p]
}

func ParsePhase(s string) (Phase, error) {
	for p := PhaseSetup; p <= PhaseCommit; p++ {
		if p.String() == s {
			return p, nil
		}
	}
	return 0, ErrPhaseDenied
}

type SideEffectClass string

const (
	ClassPure       SideEffectClass = "PURE"
	ClassIdempotent SideEffectClass = "IDEMPOTENT"
	ClassOpaque     SideEffectClass = "OPAQUE"
)

type Cap struct {
	Version    uint8
	Method     string
	Host       string
	PathPrefix string
	BodySHA256 [32]byte
	Phase      Phase
	Tenant     TenantID
	Actor      ActorUID
	Branch     ActorUID
	Group      ForkGroupID
	Epoch      Epoch
	ExpUnix    int64
}

func ascii(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func NormalizeHostPath(rawHost, rawPath string) (string, string, error) {
	if !ascii(rawHost) || strings.ContainsAny(rawHost, " /@?#%\\") {
		return "", "", ErrCapInvalid
	}
	u, err := url.Parse("//" + rawHost)
	if err != nil || u.Hostname() == "" || strings.HasSuffix(rawHost, ":") {
		return "", "", ErrCapInvalid
	}
	host := strings.ToLower(u.Hostname())
	if strings.HasPrefix(rawHost, "[") {
		ip, err := netip.ParseAddr(host)
		if err != nil || !ip.Is6() {
			return "", "", ErrCapInvalid
		}
		host = "[" + ip.String() + "]"
	} else if strings.ContainsAny(host, ":[]") {
		return "", "", ErrCapInvalid
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return "", "", ErrCapInvalid
		}
		if n != 80 && n != 443 {
			host += ":" + strconv.FormatUint(n, 10)
		}
	}
	if !strings.HasPrefix(rawPath, "/") || strings.Contains(rawPath, "//") || strings.ContainsAny(rawPath, "?#\\") || !ascii(rawPath) {
		return "", "", ErrCapInvalid
	}
	segments := strings.Split(rawPath, "/")
	for i, segment := range segments {
		decoded, err := url.PathUnescape(segment)
		if err != nil || !ascii(decoded) || strings.ContainsAny(decoded, "/\\%?#") || strings.Contains(strings.ToLower(segment), "%2e%2e") || (decoded == ".." && decoded != segment) {
			return "", "", ErrCapInvalid
		}
		segments[i] = decoded
	}
	return host, path.Clean(strings.Join(segments, "/")), nil
}

func normalizeMethod(method string) (string, error) {
	if len(method) == 0 || len(method) > 8 || !ascii(method) {
		return "", ErrCapInvalid
	}
	method = strings.ToUpper(method)
	for _, ch := range method {
		if !(ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.ContainsRune("!#$%&'*+-.^_\x60|~", ch)) {
			return "", ErrCapInvalid
		}
	}
	return method, nil
}

func capMAC(secret, payload []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write(payload)
	return mac.Sum(nil)
}

func MintCap(secret []byte, c Cap) (string, error) {
	host, prefix, err := NormalizeHostPath(c.Host, c.PathPrefix)
	if err != nil {
		return "", err
	}
	method, err := normalizeMethod(c.Method)
	if err != nil {
		return "", err
	}
	if c.Version > 1 || c.Phase.String() == "" || len(host) > 255 || len(prefix) > 65535 || len(c.Tenant) == 0 || len(c.Tenant) > 255 {
		return "", ErrCapInvalid
	}
	b := make([]byte, 9)
	b[0] = 1
	copy(b[1:], method)
	b = append(b, byte(len(host)))
	b = append(b, host...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(prefix)))
	b = append(b, prefix...)
	b = append(b, c.BodySHA256[:]...)
	b = append(b, byte(c.Phase), byte(len(c.Tenant)))
	b = append(b, c.Tenant...)
	b = append(b, c.Actor[:]...)
	b = append(b, c.Branch[:]...)
	b = append(b, c.Group[:]...)
	b = binary.BigEndian.AppendUint64(b, uint64(c.Epoch))
	b = binary.BigEndian.AppendUint64(b, uint64(c.ExpUnix))
	enc := base64.RawURLEncoding
	return "v1." + enc.EncodeToString(b) + "." + enc.EncodeToString(capMAC(secret, b)), nil
}

func ParseCap(secret []byte, headerVal string, nowUnix int64) (Cap, error) {
	parts := strings.SplitN(headerVal, ".", 3)
	if len(parts) != 3 || parts[0] != "v1" {
		return Cap{}, ErrCapInvalid
	}
	enc := base64.RawURLEncoding.Strict()
	b, err := enc.DecodeString(parts[1])
	if err != nil || len(b) < 10 || b[0] != 1 {
		return Cap{}, ErrCapInvalid
	}
	hostEnd := 10 + int(b[9])
	if len(b) < hostEnd+2 {
		return Cap{}, ErrCapInvalid
	}
	pathEnd := hostEnd + 2 + int(binary.BigEndian.Uint16(b[hostEnd:]))
	if len(b) < pathEnd+34 {
		return Cap{}, ErrCapInvalid
	}
	tenantEnd := pathEnd + 34 + int(b[pathEnd+33])
	if len(b) != tenantEnd+64 {
		return Cap{}, ErrCapInvalid
	}
	expiry := int64(binary.BigEndian.Uint64(b[tenantEnd+56:]))
	if expiry <= nowUnix {
		return Cap{}, ErrCapInvalid
	}
	sig, err := enc.DecodeString(parts[2])
	if err != nil || !hmac.Equal(sig, capMAC(secret, b)) {
		return Cap{}, ErrCapInvalid
	}
	c := Cap{
		Version:    1,
		Method:     string(bytes.TrimRight(b[1:9], "\x00")),
		Host:       string(b[10:hostEnd]),
		PathPrefix: string(b[hostEnd+2 : pathEnd]),
		BodySHA256: [32]byte(b[pathEnd:]),
		Phase:      Phase(b[pathEnd+32]),
		Tenant:     TenantID(b[pathEnd+34 : tenantEnd]),
		Actor:      ActorUID(b[tenantEnd:]),
		Branch:     ActorUID(b[tenantEnd+16:]),
		Group:      ForkGroupID(b[tenantEnd+32:]),
		Epoch:      Epoch(binary.BigEndian.Uint64(b[tenantEnd+48:])),
		ExpUnix:    expiry,
	}
	host, prefix, err := NormalizeHostPath(c.Host, c.PathPrefix)
	method, methodErr := normalizeMethod(c.Method)
	if err != nil || host != c.Host || prefix != c.PathPrefix || methodErr != nil || method != c.Method || c.Phase.String() == "" || c.Tenant == "" {
		return Cap{}, ErrCapInvalid
	}
	return c, nil
}

func (c Cap) VerifyRequest(method, rawHost, rawPath string, body []byte, requiredPhase Phase) error {
	host, clean, err := NormalizeHostPath(rawHost, rawPath)
	if err != nil {
		return err
	}
	method, err = normalizeMethod(method)
	if err != nil {
		return err
	}
	if requiredPhase != c.Phase || c.Phase.String() == "" {
		return ErrPhaseDenied
	}
	if host != c.Host || method != c.Method || sha256.Sum256(body) != c.BodySHA256 {
		return ErrCapInvalid
	}
	if c.PathPrefix != "/" && clean != c.PathPrefix && !strings.HasPrefix(clean, c.PathPrefix+"/") {
		return ErrCapInvalid
	}
	return nil
}

package router

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"aegisplane/internal/core"
)

type VLLMBackend struct {
	Backend core.BackendID
	BaseURL string
	Client  *http.Client
	// vLLM deployments exposing only a utilization gauge need their configured block count.
	TotalBlocks int
}

func (b *VLLMBackend) ID() core.BackendID { return b.Backend }

type upstreamError struct{ status int }

func (e upstreamError) Error() string { return fmt.Sprintf("upstream HTTP %d", e.status) }

func request(ctx context.Context, c *http.Client, method, url string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode/100 != 2 {
		res.Body.Close()
		return nil, upstreamError{res.StatusCode}
	}
	return res, nil
}

func (b *VLLMBackend) Health(ctx context.Context) error {
	res, err := request(ctx, b.Client, "GET", b.BaseURL+"/health", nil)
	if err != nil {
		return err
	}
	return res.Body.Close()
}

func (b *VLLMBackend) FreeBlocks(ctx context.Context) (int, int, error) {
	res, err := request(ctx, b.Client, "GET", b.BaseURL+"/metrics", nil)
	if err != nil {
		return 0, 0, err
	}
	defer res.Body.Close()
	total, free, usage := b.TotalBlocks, -1, -1.0
	scan := bufio.NewScanner(res.Body)
	for scan.Scan() {
		line := scan.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, _, _ := strings.Cut(line, "{")
		if name == line {
			name, _, _ = strings.Cut(line, " ")
		}
		switch name {
		case "vllm:num_gpu_blocks", "vllm:num_free_gpu_blocks", "vllm:gpu_cache_usage_perc", "vllm:kv_cache_usage_perc":
			fields := strings.Fields(line)
			v, e := strconv.ParseFloat(fields[len(fields)-1], 64)
			if e != nil {
				return 0, 0, e
			}
			switch name {
			case "vllm:num_gpu_blocks":
				total = int(v)
			case "vllm:num_free_gpu_blocks":
				free = int(v)
			default:
				usage = v
			}
		}
	}
	if err := scan.Err(); err != nil {
		return 0, 0, err
	}
	if free < 0 && usage >= 0 && usage <= 1 {
		free = total - int(math.Ceil(usage*float64(total)))
	}
	if total <= 0 || free < 0 || free > total {
		return 0, 0, errors.New("invalid or missing vLLM block metrics")
	}
	return free, total, nil
}

func (b *VLLMBackend) ChatStream(ctx context.Context, req core.ChatRequest) (*core.Stream, error) {
	payload := make(map[string]any, len(req.ExtraBody)+6)
	for k, v := range req.ExtraBody {
		payload[k] = v
	}
	payload["model"] = req.Model
	payload["prompt"] = req.PromptTokenIDs
	payload["stream"] = true
	payload["cache_salt"] = req.CacheSalt
	payload["temperature"] = req.Temperature
	if req.MaxTokens > 0 {
		payload["max_tokens"] = req.MaxTokens
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	res, err := request(ctx, b.Client, "POST", b.BaseURL+"/v1/completions", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return &core.Stream{Body: res.Body, PromptTokens: len(req.PromptTokenIDs)}, nil
}

type Proxy struct {
	Scheduler       *Scheduler
	TenantSecrets   map[core.TenantID][]byte
	ControlURL      string
	client          http.Client
	mu              sync.Mutex
	epochs          map[core.ActorUID]core.Epoch
	transportErrors [2]int
	telemetry       [2]QueueTelemetry
	chatAdmission   chan struct{}
	chatRequests    map[uint64]chatRequest
	chatRequestID   uint64
}

type chatRequest struct {
	backend core.BackendID
	cancel  context.CancelFunc
}

func NewProxy(s *Scheduler, secrets map[core.TenantID][]byte, controlURL string) *Proxy {
	return &Proxy{Scheduler: s, TenantSecrets: secrets, ControlURL: controlURL, epochs: make(map[core.ActorUID]core.Epoch), client: http.Client{Timeout: 5 * time.Second}, chatAdmission: make(chan struct{}, 1), chatRequests: make(map[uint64]chatRequest)}
}

type completion struct {
	Tenant      core.TenantID      `json:"tenant_id"`
	Actor       core.ActorUID      `json:"actor_uid"`
	Lineage     core.LineageRootID `json:"lineage_root_id"`
	Group       core.ForkGroupID   `json:"fork_group_id"`
	Epoch       core.Epoch         `json:"epoch"`
	RoutingID   string             `json:"routing_id"`
	Branches    int                `json:"branch_count"`
	Priority    float64            `json:"priority"`
	Model       string             `json:"model"`
	Prompt      []int32            `json:"prompt"`
	MaxTokens   int                `json:"max_tokens"`
	Temperature float64            `json:"temperature"`
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.Method + " " + r.URL.Path {
	case "GET /sicp/queue-telemetry":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(p.queueTelemetry())
	case "POST /sicp/register-lineage":
		p.registerLineage(w, r)
	case "GET /healthz":
		w.WriteHeader(http.StatusOK)
	case "GET /readyz":
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		ready := false
		for _, b := range p.Scheduler.backends {
			if b != nil && !p.Scheduler.room.Snapshot(b.ID()).Down && b.Health(ctx) == nil {
				ready = true
			}
		}
		if !ready {
			http.Error(w, core.ErrBackendDown.Error(), 503)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /v1/completions":
		p.completions(w, r)
	case "POST /v1/chat/completions":
		p.chatCompletions(w, r)
	case "POST /sicp/lease-rotated", "POST /sicp/sandbox-state":
		p.state(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (p *Proxy) chatCompletions(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err != nil {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return
	}
	var input struct {
		Model    string          `json:"model"`
		Messages json.RawMessage `json:"messages"`
		Stream   *bool           `json:"stream"`
		N        *int            `json:"n"`
	}
	if json.Unmarshal(body, &input) != nil || input.Model == "" || len(input.Messages) == 0 || string(input.Messages) == "null" || (input.Stream != nil && *input.Stream) || (input.N != nil && *input.N != 1) {
		http.Error(w, "only stream=false and n=1 chat completions are supported", http.StatusBadRequest)
		return
	}
	var backend core.InferenceBackend
	for _, candidate := range p.Scheduler.backends {
		if candidate != nil && !p.Scheduler.room.Snapshot(candidate.ID()).Down {
			backend = candidate
			break
		}
	}
	if backend == nil {
		backendUnavailable(w)
		return
	}
	select {
	case p.chatAdmission <- struct{}{}:
		defer func() { <-p.chatAdmission }()
	default:
		w.Header().Set("Retry-After", "1")
		http.Error(w, "chat completion already in progress", http.StatusServiceUnavailable)
		return
	}
	vllm, ok := backend.(*VLLMBackend)
	if !ok {
		http.Error(w, "chat completions are unsupported by this backend", http.StatusNotImplemented)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	p.mu.Lock()
	p.chatRequestID++
	requestID := p.chatRequestID
	p.chatRequests[requestID] = chatRequest{backend: backend.ID(), cancel: cancel}
	if p.Scheduler.room.Snapshot(backend.ID()).Down {
		delete(p.chatRequests, requestID)
		p.mu.Unlock()
		backendUnavailable(w)
		return
	}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.chatRequests, requestID)
		p.mu.Unlock()
	}()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, vllm.BaseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	request.Header.Set("Content-Type", "application/json")
	client := vllm.Client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		p.transport(backend.ID(), false, errors.Is(err, syscall.ECONNREFUSED))
		backendUnavailable(w)
		return
	}
	defer response.Body.Close()
	if response.StatusCode/100 != 2 {
		p.transport(backend.ID(), false, false)
		if response.StatusCode >= 500 {
			backendUnavailable(w)
			return
		}
		http.Error(w, "chat backend request failed", http.StatusBadGateway)
		return
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, (16<<20)+1))
	if err != nil {
		if r.Context().Err() == nil {
			p.transport(backend.ID(), false, false)
			backendUnavailable(w)
		}
		return
	}
	if len(data) > 16<<20 {
		http.Error(w, "chat backend response exceeds 16 MiB", http.StatusBadGateway)
		return
	}
	p.transport(backend.ID(), true, false)
	for key, values := range response.Header {
		if key == "Content-Length" || key == "Connection" {
			continue
		}
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.WriteHeader(response.StatusCode)
	_, _ = w.Write(data)
}

func backendUnavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "2")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = io.WriteString(w, `{"error":{"message":"backend unavailable","type":"backend_unavailable","code":"backend_unavailable"}}`)
}

func (p *Proxy) state(w http.ResponseWriter, r *http.Request) {
	var event struct {
		Actor  core.ActorUID    `json:"actor_uid"`
		Epoch  core.Epoch       `json:"epoch"`
		State  core.ActorState  `json:"state"`
		Group  core.ForkGroupID `json:"fork_group_id"`
		Winner core.ActorUID    `json:"winner_branch_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil || (event.Actor.IsZero() && (event.Winner.IsZero() || event.Group.IsZero())) {
		http.Error(w, "invalid actor event", 400)
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.Scheduler
	if event.Actor.IsZero() {
		s.OnPromote(event.Group, event.Winner, time.Now())
		w.WriteHeader(http.StatusOK)
		return
	}
	if event.Epoch < p.epochs[event.Actor] {
		http.Error(w, core.ErrEpochStale.Error(), 409)
		return
	}
	if !event.Winner.IsZero() {
		s.OnPromote(event.Group, event.Winner, time.Now())
	}
	rotated := event.Epoch > p.epochs[event.Actor]
	p.epochs[event.Actor] = event.Epoch
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.actors[event.Actor]; a != nil {
		switch event.State {
		case core.StateDraining, core.StateTerminated:
			s.drain(event.Actor, a)
		case core.StateWarmLocal, core.StateColdRemote:
			a.suspended = true
			a.offline = true
			a.reserved = false
			s.trie.SetActive(event.Actor, false)
		}
		if rotated && a.abort != nil && !a.draining {
			a.abort(core.ErrEpochStale)
		}
		s.refreshRoom()
	}
	w.WriteHeader(http.StatusOK)
}

func (p *Proxy) post(ctx context.Context, url string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	res, err := request(ctx, &p.client, "POST", url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	return res.Body.Close()
}

func (p *Proxy) completions(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	var in completion
	if err = json.Unmarshal(body, &in); err != nil || in.Actor.IsZero() || in.Lineage.IsZero() || in.Prompt == nil || in.Branches < 0 || in.Branches > p.Scheduler.cfg.MaxBranches || in.Priority < 0 {
		http.Error(w, "invalid routing metadata or token prompt", 400)
		return
	}
	secret := p.TenantSecrets[in.Tenant]
	if len(secret) == 0 {
		http.Error(w, "unknown tenant", 403)
		return
	}
	var raw map[string]json.RawMessage
	if err = json.Unmarshal(body, &raw); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	for _, k := range strings.Fields("tenant_id actor_uid lineage_root_id fork_group_id epoch routing_id branch_count priority model prompt max_tokens temperature cache_salt stream") {
		delete(raw, k)
	}
	extra := make(map[string]any, len(raw))
	for k, v := range raw {
		extra[k] = v
	}
	if in.RoutingID == "" {
		in.RoutingID = in.Actor.String()
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	var once sync.Once
	finish := func(leaked bool) {
		once.Do(func() {
			stale := errors.Is(context.Cause(ctx), core.ErrStaleBranch)
			p.Scheduler.OnStreamClosed(in.Actor, stale || leaked, leaked)
			if leaked {
				slog.Error("LEAK_SUSPECTED", "actor", in.Actor, "error", core.ErrLeakSuspected)
			}
		})
	}
	var abortOnce sync.Once
	abort := func(cause error) {
		abortOnce.Do(func() {
			cancel(cause)
			time.AfterFunc(p.Scheduler.cfg.AbortDrainTimeout, func() { finish(true) })
		})
	}
	p.mu.Lock()
	if in.Epoch < p.epochs[in.Actor] {
		p.mu.Unlock()
		http.Error(w, core.ErrEpochStale.Error(), 409)
		return
	}
	d, err := p.Scheduler.admit(AdmitRequest{Tenant: in.Tenant, Lineage: in.Lineage, Group: in.Group, Actor: in.Actor, Tokens: in.Prompt, Priority: in.Priority, BranchCount: in.Branches}, time.Now(), abort)
	if err == nil && !d.Queued {
		p.epochs[in.Actor] = in.Epoch
	}
	p.mu.Unlock()
	if err != nil {
		status := 409
		if errors.Is(err, core.ErrBackendDown) {
			status = 503
		}
		if errors.Is(err, core.ErrLeakSuspected) {
			status = 500
		}
		http.Error(w, err.Error(), status)
		return
	}
	if d.Queued {
		http.Error(w, "waiting for backend capacity", 429)
		return
	}
	defer finish(false)
	salt := core.DeriveCacheSalt(secret, in.Lineage)
	req := core.ChatRequest{RoutingID: in.RoutingID, CacheSalt: salt, Model: in.Model, PromptTokenIDs: in.Prompt, MaxTokens: in.MaxTokens, Temperature: in.Temperature, ExtraBody: extra}
	for attempt := 0; attempt < 2; attempt++ {
		sent, err := p.forward(w, ctx, in, req, d)
		if err == nil {
			return
		}
		if errors.Is(err, core.ErrLeakSuspected) {
			finish(true)
		}
		if sent {
			panic(http.ErrAbortHandler)
		}
		if ctx.Err() == nil && attempt == 0 && p.Scheduler.canRebuild(in.Actor, 1-d.Backend) {
			d.Backend = 1 - d.Backend
			d.NeedsPrefetch = true
			continue
		}
		status := http.StatusBadGateway
		var upstream upstreamError
		switch {
		case errors.Is(err, core.ErrLeakSuspected):
			status = 500
		case errors.As(err, &upstream):
			status = upstream.status
		case errors.Is(err, core.ErrBackendDown) || p.Scheduler.room.Snapshot(d.Backend).Down:
			status = 503
		case errors.Is(err, core.ErrStaleBranch), errors.Is(err, core.ErrEpochStale):
			status = 409
		}
		http.Error(w, err.Error(), status)
		return
	}
}

func (p *Proxy) forward(w http.ResponseWriter, parent context.Context, in completion, req core.ChatRequest, d AdmitDecision) (sent bool, err error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	if err = p.Scheduler.startAttempt(in.Actor, d.Backend, cancel); err != nil {
		return false, err
	}
	stream, err := p.Scheduler.backends[d.Backend].ChatStream(ctx, req)
	if err != nil {
		var upstream upstreamError
		if cause := context.Cause(ctx); cause != nil {
			return false, cause
		}
		if !errors.As(err, &upstream) {
			p.transport(d.Backend, false, errors.Is(err, syscall.ECONNREFUSED))
		}
		return false, err
	}
	defer func() {
		if closeErr := stream.Close(); closeErr != nil {
			if errors.Is(context.Cause(parent), core.ErrStaleBranch) || errors.Is(context.Cause(parent), core.ErrEpochStale) {
				closeErr = errors.Join(core.ErrLeakSuspected, closeErr)
			}
			err = errors.Join(err, closeErr)
		}
	}()
	w.Header().Set("Content-Type", "text/event-stream")
	notified, resident := false, false
	for {
		frame, ok, err := stream.Next()
		if cause := context.Cause(ctx); cause != nil {
			return sent, cause
		}
		if err != nil {
			p.transport(d.Backend, false, false)
			return sent, err
		}
		if !ok {
			p.transport(d.Backend, true, false)
			return sent, nil
		}
		if !resident {
			p.Scheduler.resident(in.Actor, d.Backend)
			resident = true
		}
		if stream.ToolImminent && !notified && p.ControlURL != "" {
			notified = true
			go func() {
				if err := p.post(context.Background(), p.ControlURL+"/sicp/tool-imminent", map[string]any{"tenant_id": in.Tenant, "actor_uid": in.Actor, "routing_id": in.RoutingID, "epoch": in.Epoch}); err != nil {
					slog.Error("tool-imminent notification failed", "error", err)
				}
			}()
		}
		sent = true
		if _, err = w.Write(frame); err != nil {
			return sent, err
		}
		if err = http.NewResponseController(w).Flush(); err != nil {
			return sent, err
		}
	}
}

func (p *Proxy) transport(be core.BackendID, success, immediate bool) {
	p.mu.Lock()
	if success {
		p.transportErrors[be] = 0
		p.mu.Unlock()
		return
	}
	p.transportErrors[be]++
	down := immediate || p.transportErrors[be] == 3
	p.mu.Unlock()
	if down {
		p.backendFailure(be, time.Now())
	}
}

func (p *Proxy) backendFailure(be core.BackendID, now time.Time) {
	p.Scheduler.OnBackendFailure(be, now)
	p.mu.Lock()
	for _, request := range p.chatRequests {
		if request.backend == be {
			request.cancel()
		}
	}
	p.mu.Unlock()
}

// Run samples both workers independently so a stalled GPU cannot delay its peer.
func (p *Proxy) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, b := range p.Scheduler.backends {
		if b == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			tick := time.NewTicker(500 * time.Millisecond)
			defer tick.Stop()
			failures := 0
			for ctx.Err() == nil {
				sample, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				err := b.Health(sample)
				if err == nil {
					failures = 0
					p.mu.Lock()
					p.transportErrors[b.ID()] = 0
					p.mu.Unlock()
					free, total, e := b.FreeBlocks(sample)
					if e == nil {
						p.Scheduler.OnBackendSample(b.ID(), free, total, time.Now())
					} else if ctx.Err() == nil {
						slog.Error("backend capacity sample failed", "backend", b.ID(), "error", e)
					}
				} else if ctx.Err() == nil {
					failures++
					if failures == 2 {
						p.backendFailure(b.ID(), time.Now())
					}
				}
				if v, ok := b.(*VLLMBackend); ok {
					p.pollQueue(sample, v)
				}
				cancel()
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	}
	wg.Wait()
}

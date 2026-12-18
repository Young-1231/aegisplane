package router

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"aegisplane/internal/core"
)

func TestChatCompletionsReturnsUnavailableWhenBackendDown(t *testing.T) {
	backend := &VLLMBackend{Backend: 0, BaseURL: "http://backend", Client: http.DefaultClient, TotalBlocks: 100}
	policy := DefaultPolicy()
	scheduler := NewScheduler(NewPrefixTrie(), NewRoomCache(policy.HeadroomFrac), [2]core.InferenceBackend{backend, nil}, policy)
	scheduler.OnBackendFailure(0, time.Now())
	proxy := NewProxy(scheduler, nil, "")
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"aegis-coder","messages":[{"role":"user","content":"hi"}],"stream":false,"n":1}`))
	response := httptest.NewRecorder()
	proxy.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable || response.Header().Get("Retry-After") == "" || !strings.Contains(response.Body.String(), `"code":"backend_unavailable"`) {
		t.Fatalf("status=%d headers=%v body=%s", response.Code, response.Header(), response.Body.String())
	}
}

func TestChatCompletionsForwardsSingleNonStreamingRequest(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("path=%s", r.URL.Path)
		}
		var input map[string]any
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
		}
		if input["stream"] != false || input["n"] != float64(1) {
			t.Errorf("request=%v", input)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"choices":[{"message":{"content":"done"}}]}`))}, nil
	})
	backend := &VLLMBackend{Backend: 0, BaseURL: "http://backend", Client: &http.Client{Transport: transport}, TotalBlocks: 100}
	policy := DefaultPolicy()
	scheduler := NewScheduler(NewPrefixTrie(), NewRoomCache(policy.HeadroomFrac), [2]core.InferenceBackend{backend, nil}, policy)
	scheduler.OnBackendSample(0, 90, 100, time.Now())
	proxy := NewProxy(scheduler, nil, "")
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"aegis-coder","messages":[{"role":"user","content":"hi"}],"stream":false,"n":1}`))
	response := httptest.NewRecorder()
	proxy.ServeHTTP(response, request)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"content":"done"`) {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestBackendFailureCancelsInFlightChatRequest(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	backend := &VLLMBackend{Backend: 0, BaseURL: "http://backend", Client: &http.Client{Transport: transport}, TotalBlocks: 100}
	policy := DefaultPolicy()
	scheduler := NewScheduler(NewPrefixTrie(), NewRoomCache(policy.HeadroomFrac), [2]core.InferenceBackend{backend, nil}, policy)
	scheduler.OnBackendSample(0, 90, 100, time.Now())
	proxy := NewProxy(scheduler, nil, "")
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"aegis-coder","messages":[{"role":"user","content":"hi"}]}`))
	done := make(chan struct{})
	go func() {
		proxy.ServeHTTP(response, request)
		close(done)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		proxy.mu.Lock()
		active := len(proxy.chatRequests)
		proxy.mu.Unlock()
		if active != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("chat request did not enter backend")
		}
		time.Sleep(time.Millisecond)
	}
	proxy.backendFailure(0, time.Now())
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("backend failure did not cancel inference")
	}
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

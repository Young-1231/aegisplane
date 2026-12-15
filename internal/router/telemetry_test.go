package router

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const queueSample = `# HELP vllm:num_requests_waiting requests
vllm:num_requests_waiting{model_name="test"} 3
vllm:num_requests_running{model_name="test"} 2
vllm:kv_cache_usage_perc{model_name="test"} 0.75
vllm:request_queue_time_seconds_sum{model_name="test"} 12
vllm:request_queue_time_seconds_count{model_name="test"} 4
`

func TestParseVLLMQueueMetrics(t *testing.T) {
	for _, name := range []string{"kv_cache_usage_perc", "gpu_cache_usage_perc"} {
		w, r, k, ok := ParseVLLMQueueMetrics(strings.NewReader(strings.ReplaceAll(queueSample, "kv_cache_usage_perc", name)))
		if !ok || w != 3 || r != 2 || k != 0.75 {
			t.Fatalf("%s: %d %d %v %v", name, w, r, k, ok)
		}
	}
	for _, sample := range []string{"", "vllm:num_requests_waiting 1\n", strings.ReplaceAll(queueSample, "0.75", "NaN")} {
		if _, _, _, ok := ParseVLLMQueueMetrics(strings.NewReader(sample)); ok {
			t.Fatal("invalid metrics accepted")
		}
	}
}
func TestQueueTelemetry(t *testing.T) {
	p := NewProxy(nil, nil, "")
	get := func() QueueTelemetry {
		w := httptest.NewRecorder()
		p.ServeHTTP(w, httptest.NewRequest("GET", "/sicp/queue-telemetry", nil))
		var q QueueTelemetry
		if err := json.Unmarshal(w.Body.Bytes(), &q); err != nil {
			t.Fatal(err)
		}
		return q
	}
	if get().TelemetryAvailable {
		t.Fatal("unpolled telemetry available")
	}
	transport := &metricsTransport{body: queueSample}
	b := &VLLMBackend{BaseURL: "http://backend", Client: &http.Client{Transport: transport}}
	p.pollQueue(context.Background(), b)
	q := get()
	if !q.TelemetryAvailable || q.QueueWaitSec != 3 || q.Waiting != 3 || q.Running != 2 || q.KVCacheUsage != 0.75 {
		t.Fatalf("bad queue estimate: %+v", q)
	}
	transport.err = errors.New("backend offline")
	p.pollQueue(context.Background(), b)
	if get().TelemetryAvailable {
		t.Fatal("failed backend kept stale telemetry")
	}
	transport.err = nil
	transport.body = "vllm:num_requests_waiting 2\nvllm:num_requests_running 1\nvllm:gpu_cache_usage_perc 0.3\n"
	p.pollQueue(context.Background(), b)
	if get().TelemetryAvailable {
		t.Fatal("queue length fabricated a duration")
	}
	p.telemetry[0] = QueueTelemetry{TelemetryAvailable: true, UpdatedAt: time.Now().Add(-2 * time.Second)}
	if get().TelemetryAvailable {
		t.Fatal("stale sample available")
	}
}

type metricsTransport struct {
	body string
	err  error
}

func (m *metricsTransport) RoundTrip(*http.Request) (*http.Response, error) {
	if m.err != nil {
		return nil, m.err
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(m.body))}, nil
}

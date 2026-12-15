package router

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type QueueTelemetry struct {
	TelemetryAvailable bool      `json:"telemetry_available"`
	QueueWaitSec       float64   `json:"queue_wait_sec"`
	Waiting            int       `json:"waiting"`
	Running            int       `json:"running"`
	KVCacheUsage       float64   `json:"kv_cache_usage"`
	UpdatedAt          time.Time `json:"updated_at"`
}

func queueMetrics(r io.Reader) map[string]float64 {
	values := map[string]float64{}
	scan := bufio.NewScanner(r)
	for scan.Scan() {
		fields := strings.Fields(scan.Text())
		if len(fields) < 2 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		name, _, _ := strings.Cut(fields[0], "{")
		v, err := strconv.ParseFloat(fields[1], 64)
		if err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 {
			values[name] += v
		}
	}
	if scan.Err() != nil {
		return nil
	}
	return values
}
func parseQueue(v map[string]float64) (waiting, running int, usage float64, ok bool) {
	w, wok := v["vllm:num_requests_waiting"]
	r, rok := v["vllm:num_requests_running"]
	usage, kok := v["vllm:kv_cache_usage_perc"]
	if !kok {
		usage, kok = v["vllm:gpu_cache_usage_perc"]
	}
	return int(w), int(r), usage, wok && rok && kok && usage <= 1
}
func ParseVLLMQueueMetrics(r io.Reader) (waiting, running int, kvUsage float64, ok bool) {
	return parseQueue(queueMetrics(r))
}
func (p *Proxy) pollQueue(ctx context.Context, b *VLLMBackend) {
	q := QueueTelemetry{UpdatedAt: time.Now()}
	res, err := request(ctx, b.Client, "GET", b.BaseURL+"/metrics", nil)
	if err == nil {
		values := queueMetrics(res.Body)
		res.Body.Close()
		q.Waiting, q.Running, q.KVCacheUsage, q.TelemetryAvailable = parseQueue(values)
		// Queue length has no time unit. Only measured queue durations establish W_q.
		count := values["vllm:request_queue_time_seconds_count"]
		sum, hasSum := values["vllm:request_queue_time_seconds_sum"]
		if count > 0 && hasSum {
			q.QueueWaitSec = sum / count
		} else if q.Waiting > 0 {
			q.TelemetryAvailable = false
		}
	}
	p.mu.Lock()
	p.telemetry[b.ID()] = q
	p.mu.Unlock()
}
func (p *Proxy) queueTelemetry() QueueTelemetry {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out QueueTelemetry
	available := 0
	for _, q := range p.telemetry {
		if !q.TelemetryAvailable || time.Since(q.UpdatedAt) > time.Second {
			continue
		}
		available++
		out.TelemetryAvailable = true
		out.Waiting += q.Waiting
		out.Running += q.Running
		out.QueueWaitSec = math.Max(out.QueueWaitSec, q.QueueWaitSec)
		out.KVCacheUsage += q.KVCacheUsage
		if q.UpdatedAt.After(out.UpdatedAt) {
			out.UpdatedAt = q.UpdatedAt
		}
	}
	if available > 0 {
		out.KVCacheUsage /= float64(available)
	}
	return out
}
func (p *Proxy) registerLineage(w http.ResponseWriter, r *http.Request) {
	var in completion
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Tenant == "" || in.Lineage.IsZero() || in.Branches < 1 || in.Branches > p.Scheduler.cfg.MaxBranches {
		http.Error(w, "invalid lineage", 400)
		return
	}
	be := p.Scheduler.RegisterLineage(in.Tenant, in.Lineage, in.Group, in.Branches)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"backend": be})
}

package egress

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"
)

func (p *Proxy) InFlight() int64 { return p.inFlight.Load() }
func (p *Proxy) Draining() bool  { return p.draining.Load() }
func (p *Proxy) Undrain()        { p.draining.Store(false) }
func (p *Proxy) Drain(ctx context.Context, timeout time.Duration) error {
	p.draining.Store(true)
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for p.InFlight() != 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
	return nil
}
func (p *Proxy) AdminHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write := func(v any) { w.Header().Set("Content-Type", "application/json"); _ = json.NewEncoder(w).Encode(v) }
		switch r.Method + " " + r.URL.Path {
		case "GET /admin/healthz":
			write(map[string]bool{"ok": true})
		case "GET /admin/status":
			write(map[string]any{"draining": p.Draining(), "in_flight": p.InFlight()})
		case "POST /admin/drain":
			ms, _ := strconv.Atoi(r.URL.Query().Get("timeout_ms"))
			if ms == 0 {
				ms = 2000
			}
			if err := p.Drain(r.Context(), time.Duration(ms)*time.Millisecond); err != nil {
				http.Error(w, "drain timed out", http.StatusGatewayTimeout)
				return
			}
			write(map[string]any{"draining": true, "in_flight": p.InFlight()})
		case "POST /admin/undrain":
			p.Undrain()
			write(map[string]any{"draining": false, "in_flight": p.InFlight()})
		default:
			http.NotFound(w, r)
		}
	})
}

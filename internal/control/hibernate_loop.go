package control

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/router"
	"aegisplane/internal/store"
	"github.com/jackc/pgx/v5"
)

type HibernateLoop struct {
	server             *Server
	interval           time.Duration
	minDwell, cooldown time.Duration
	lastTransition     map[core.ActorUID]time.Time
}

func NewHibernateLoop(s *Server, minDwell, cooldown time.Duration) *HibernateLoop {
	if minDwell <= 0 {
		minDwell = 60 * time.Second
	}
	if cooldown <= 0 {
		cooldown = 120 * time.Second
	}
	return &HibernateLoop{s, 5 * time.Second, minDwell, cooldown, map[core.ActorUID]time.Time{}}
}
func (h *HibernateLoop) Run(ctx context.Context) error {
	tick := time.NewTicker(h.interval)
	defer tick.Stop()
	for {
		if err := h.RunOnce(ctx); err != nil && ctx.Err() == nil {
			slog.Error("hibernate loop", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
func (h *HibernateLoop) eligible(a store.ActorRow, q router.QueueTelemetry, now time.Time) bool {
	return q.TelemetryAvailable && a.State == core.StateHotActive && now.Sub(a.LastActiveAt) >= h.minDwell && now.Sub(h.lastTransition[a.ActorUID]) >= h.cooldown
}
func (h *HibernateLoop) RunOnce(ctx context.Context) error {
	s := h.server
	if s.RouterURL == "" || s.Hibernate == nil {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, "GET", s.RouterURL+"/sicp/queue-telemetry", nil)
	if err != nil {
		return err
	}
	res, err := s.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return fmt.Errorf("queue telemetry: %s", res.Status)
	}
	var q router.QueueTelemetry
	if err = json.NewDecoder(res.Body).Decode(&q); err != nil {
		return err
	}
	if !q.TelemetryAvailable {
		return nil
	}
	actors, err := s.Store.ListActorsForReconcile(ctx, 1<<31-1)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, a := range actors {
		if !h.eligible(a, q, now) {
			continue
		}
		decision := s.Hibernate.Decide(core.HibernateInput{CurrentState: a.State, MemGB: float64(max(a.DirtyMemMB, 1024)) / 1024, RestoreSec: 1, QueueWaitSec: q.QueueWaitSec, ExpectedIdleSec: now.Sub(a.LastActiveAt).Seconds(), PoolUtil: q.KVCacheUsage})
		if decision.Action != "DEMOTE_WARM" && decision.Action != "DEMOTE_COLD" {
			continue
		}
		_, err = s.Store.WithActorAdvisoryLock(ctx, a.TenantID, a.ActorUID, func(_ pgx.Tx) error {
			fresh, e := s.Store.GetActor(ctx, a.TenantID, a.ActorUID)
			if e != nil {
				return e
			}
			if !h.eligible(fresh, q, time.Now()) {
				return nil
			}
			_, e = s.suspendActor(ctx, fresh)
			if e == nil {
				h.lastTransition[a.ActorUID] = time.Now()
			}
			return e
		})
		if err != nil {
			slog.Error("hibernate actor", "actor", a.ActorUID, "error", err)
		}
	}
	return nil
}

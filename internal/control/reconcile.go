package control

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/store"
	"aegisplane/internal/worker"
	"github.com/jackc/pgx/v5"
)

type Reconciler struct {
	server      *Server
	interval    time.Duration
	concurrency int
}

func NewReconciler(s *Server) *Reconciler { return &Reconciler{s, 2 * time.Second, 32} }
func DecideReconcile(a store.ActorRow, h *store.SandboxHandleRow, m *store.ManifestRow, obsState string, workerLive, epochMatch, incMatch bool) string {
	if !epochMatch || !incMatch {
		return "DESTROY_STALE"
	}
	committed := m != nil && m.State == "COMMITTED"
	preparing := m != nil && m.State == "PREPARING"
	switch {
	case (a.State == core.StateDraining || a.State == core.StateTerminated) && obsState == "RUNNING":
		return "DESTROY_ORPHAN"
	case a.State == core.StateWaking && m == nil && obsState == "ABSENT":
		return "RETRY_START"
	case a.State == core.StateWaking && obsState == "RUNNING":
		return "PROMOTE_ACTIVE"
	case a.State == core.StateHotActive && obsState == "RUNNING" && workerLive:
		return "ADOPT"
	case a.State == core.StateHotActive && committed && (obsState == "ABSENT" || !workerLive):
		return "FENCE_AND_RECOVER"
	case a.State == core.StateSnapPreparing && preparing && obsState == "RUNNING":
		return "ROLLBACK_OR_RETRY_SNAP"
	case a.State == core.StateSnapPreparing && preparing && (obsState == "CHECKPOINTED" || obsState == "ABSENT"):
		return "RESUME_COMMIT_SNAP"
	case (a.State == core.StateWarmLocal || a.State == core.StateColdRemote) && committed && obsState == "ABSENT":
		return "NOOP"
	case a.State == core.StateWaking && committed && obsState == "RESTORING":
		return "WAIT_RESTORE"
	case a.State == core.StateRecovering && committed && obsState == "ABSENT":
		return "REMOTE_RESTORE"
	}
	// Commit succeeded before control crashed during container teardown.
	if (a.State == core.StateWarmLocal || a.State == core.StateColdRemote) && committed && h != nil && workerLive {
		return "DESTROY_ORPHAN"
	}
	if a.State == core.StateWaking && committed && obsState == "ABSENT" {
		return "REMOTE_RESTORE"
	}
	return "NOOP"
}
func (r *Reconciler) Run(ctx context.Context) error {
	tick := time.NewTicker(r.interval)
	defer tick.Stop()
	for {
		if err := r.ReconcileOnce(ctx); err != nil && ctx.Err() == nil {
			slog.Error("reconcile", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
func (r *Reconciler) ReconcileOnce(ctx context.Context) error {
	if _, err := r.server.Store.MarkExpiredWorkersLost(ctx); err != nil {
		return err
	}
	actors, err := r.server.Store.ListActorsForReconcile(ctx, 1<<31-1)
	if err != nil {
		return err
	}
	slots := make(chan struct{}, r.concurrency)
	var wg sync.WaitGroup
	for _, a := range actors {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			work, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			_, err := r.server.Store.WithActorAdvisoryLock(work, a.TenantID, a.ActorUID, func(pgx.Tx) error {
				fresh, e := r.server.Store.GetActor(work, a.TenantID, a.ActorUID)
				if e != nil {
					return e
				}
				return r.actor(work, fresh)
			})
			if err != nil && ctx.Err() == nil {
				slog.Error("reconcile actor", "actor", a.ActorUID, "error", err)
			}
		}()
	}
	wg.Wait()
	return nil
}
func (r *Reconciler) actor(ctx context.Context, a store.ActorRow) error {
	s := r.server
	var h *store.SandboxHandleRow
	var m *store.ManifestRow
	var wr store.WorkerRow
	hr, err := s.Store.GetSandboxHandle(ctx, a.TenantID, a.ActorUID)
	if err == nil {
		h = &hr
		wr, err = s.Store.GetWorker(ctx, hr.WorkerID)
	}
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var mr store.ManifestRow
	if a.ActiveManifestID != nil && a.State != core.StateSnapPreparing {
		mr, err = s.Store.GetManifest(ctx, a.TenantID, *a.ActiveManifestID)
	} else {
		mr, err = s.Store.LatestActorManifest(ctx, a.TenantID, a.ActorUID)
	}
	if err == nil {
		m = &mr
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if h == nil && (a.State == core.StateWaking || a.State == core.StateHotActive) {
		workers, e := s.Store.ListLiveWorkers(ctx)
		if e != nil {
			return e
		}
		for _, w := range workers {
			if w.RuntimeFingerprint != a.RuntimeFingerprint {
				continue
			}
			list, e := s.workerClient(w.Endpoint).List(ctx)
			if e != nil {
				continue
			}
			for _, o := range list {
				if o.ActorUID == a.ActorUID.String() {
					spec := s.spec(a)
					inc, e := core.ParseUUID(o.WorkerIncarnation)
					if e != nil {
						return e
					}
					h = &store.SandboxHandleRow{TenantID: a.TenantID, ActorUID: a.ActorUID, WorkerID: w.WorkerID, WorkerIncarnation: inc, Epoch: core.Epoch(o.Epoch), OperationID: [16]byte(core.NewActorUID()), ContainerID: o.ContainerID, InitPID: o.PID, WorkspacePath: spec.WorkspacePath, UDSPath: spec.UDSPath, EgressAdminURL: o.EgressAdminURL, ObservedState: o.State}
					wr = w
					break
				}
			}
			if h != nil {
				break
			}
		}
	}
	live := h != nil && wr.State != "LOST" && wr.LeaseExpiresAt.After(time.Now())
	obs := "ABSENT"
	if live {
		list, e := s.workerClient(wr.Endpoint).List(ctx)
		if e != nil {
			return e
		}
		for _, o := range list {
			if o.ActorUID == a.ActorUID.String() {
				obs = o.State
				if h != nil && (o.Epoch != uint64(h.Epoch) || o.WorkerIncarnation != core.ActorUID(h.WorkerIncarnation).String()) {
					h.Epoch = 0
				}
				break
			}
		}
	}
	action := DecideReconcile(a, h, m, obs, live, h == nil || h.Epoch == a.Epoch, h == nil || h.WorkerIncarnation == wr.Incarnation)
	switch action {
	case "DESTROY_STALE":
		// Fence the reachable incarnation with the current epoch. Never copy stale ownership.
		if live {
			if err = s.workerClient(wr.Endpoint).DestroyActor(ctx, rpcMeta(ctx, a, wr), a.ActorUID.String(), a.State == core.StateDraining || a.State == core.StateTerminated); err != nil {
				return err
			}
		}
		return s.Store.DeleteSandboxHandle(ctx, a.TenantID, a.ActorUID)
	case "RETRY_START":
		wr, err = s.pickLiveWorker(ctx, a.RuntimeFingerprint)
		if err != nil {
			return err
		}
		return s.startActor(ctx, a, wr)
	case "ADOPT", "PROMOTE_ACTIVE":
		if h != nil {
			h.ObservedState = obs
			h.ObservedAt = time.Now()
			if err = s.Store.UpsertSandboxHandle(ctx, *h); err != nil {
				return err
			}
		}
		return s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateHotActive)
	case "FENCE_AND_RECOVER":
		_, err = s.Store.BumpActorEpochAndState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateRecovering)
		return err
	case "ROLLBACK_OR_RETRY_SNAP":
		if h != nil && h.EgressAdminURL != "" {
			_ = worker.UndrainEgressAdmin(ctx, h.EgressAdminURL)
		}
		return s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateHotActive)
	case "RESUME_COMMIT_SNAP":
		if !live {
			return errors.New("snapshot worker offline, awaiting recovery")
		}
		_, err = s.finishSuspend(ctx, a, wr, *m)
		return err
	case "REMOTE_RESTORE":
		_, err = s.restore(ctx, a.TenantID, a.ActorUID, false)
		return err
	case "NOOP":
		if h != nil && m != nil && m.State == "COMMITTED" && (a.State == core.StateWarmLocal || a.State == core.StateColdRemote) {
			return s.destroyHandle(ctx, a, false)
		}
		if a.State == core.StateDraining && obs == "ABSENT" {
			if err = s.destroyHandle(ctx, a, true); err != nil {
				return err
			}
			if err = s.Store.DeleteSandboxHandle(ctx, a.TenantID, a.ActorUID); err != nil {
				return err
			}
			return s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateTerminated)
		}
	case "DESTROY_ORPHAN":
		if err = s.destroyHandle(ctx, a, a.State == core.StateDraining || a.State == core.StateTerminated); err != nil {
			return err
		}
		if a.State == core.StateDraining {
			return s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateTerminated)
		}
	}
	return nil
}

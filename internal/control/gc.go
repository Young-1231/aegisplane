package control

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"aegisplane/internal/objstore"
	"aegisplane/internal/store"
	"aegisplane/internal/worker"
)

type GCWorker struct {
	store      *store.Store
	objStore   *objstore.Store
	httpClient *http.Client
	interval   time.Duration
	batchLimit int
	grace      time.Duration
}

func NewGCWorker(st *store.Store, obj *objstore.Store, client *http.Client, interval time.Duration, batchLimit int) *GCWorker {
	if interval <= 0 {
		interval = time.Minute
	}
	if batchLimit <= 0 {
		batchLimit = 16
	}
	return &GCWorker{st, obj, client, interval, batchLimit, 60 * time.Second}
}
func (g *GCWorker) Run(ctx context.Context) error {
	tick := time.NewTicker(g.interval)
	defer tick.Stop()
	for {
		if _, err := g.RunOnce(ctx); err != nil && ctx.Err() == nil {
			slog.Error("manifest GC", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
func (g *GCWorker) RunOnce(ctx context.Context) (int, error) {
	if _, err := g.store.SweepExpiredPreparing(ctx, g.grace); err != nil {
		return 0, err
	}
	if _, err := g.store.SweepUnreferencedCommitted(ctx); err != nil {
		return 0, err
	}
	leaves, err := g.store.ClaimGCPendingLeaves(ctx, g.batchLimit)
	if err != nil {
		return 0, err
	}
	completed := 0
	for _, m := range leaves {
		if value(m.RemoteKey) != "" {
			if g.objStore == nil {
				slog.Error("remote GC unavailable", "manifest", m.ManifestID)
				continue
			}
			if err = g.objStore.DeletePrefix(ctx, value(m.RemoteBucket), value(m.RemoteKey)); err != nil {
				slog.Error("remote GC", "error", err)
				continue
			}
		}
		if m.BtrfsSubvolPath != "" {
			workers, e := g.store.ListLiveWorkers(ctx)
			if e != nil {
				slog.Error("local GC workers", "error", e)
				continue
			}
			// Local paths belong to the actor's owning worker.
			a, e := g.store.GetActor(ctx, m.TenantID, m.ActorUID)
			owner := ""
			if e == nil && a.OwnerWorkerID != nil {
				owner = *a.OwnerWorkerID
			}
			if handle, e := g.store.GetSandboxHandle(ctx, m.TenantID, m.ActorUID); e == nil {
				owner = handle.WorkerID
			}
			deleted := false
			for _, w := range workers {
				if owner != "" && w.WorkerID != owner {
					continue
				}
				c := worker.Client{BaseURL: w.Endpoint, HTTP: g.httpClient}
				if e = c.GCLocal(ctx, worker.GCLocalReq{SubvolPath: m.BtrfsSubvolPath, CheckpointPath: value(m.CheckpointPath)}); e == nil {
					deleted = true
					break
				}
			}
			if !deleted {
				slog.Warn("local GC deferred or worker offline", "manifest", m.ManifestID)
				continue
			}
		}
		if err = g.store.CompleteGCManifest(ctx, m.TenantID, m.ManifestID); err != nil {
			slog.Error("complete GC", "error", err)
			continue
		}
		completed++
	}
	return completed, nil
}

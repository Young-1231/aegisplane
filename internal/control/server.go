package control

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/objstore"
	"aegisplane/internal/obs"
	"aegisplane/internal/repoarchive"
	"aegisplane/internal/store"
	"aegisplane/internal/worker"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/singleflight"
)

type ServerConfig struct {
	HTTPClient                                                 *http.Client
	Store                                                      *store.Store
	ObjStore                                                   *objstore.Store
	Metrics                                                    *obs.Metrics
	Hibernate                                                  *core.HysteresisController
	RouterURL                                                  string
	TenantSecrets                                              map[core.TenantID][]byte
	CapSecret                                                  []byte
	RuntimeFingerprint, WorkspaceRoot, CheckpointRoot, UDSRoot string
}

type Server struct {
	Store                                                      *store.Store
	ObjStore                                                   *objstore.Store
	Metrics                                                    *obs.Metrics
	Hibernate                                                  *core.HysteresisController
	RouterURL                                                  string
	TenantSecrets                                              map[core.TenantID][]byte
	CapSecret                                                  []byte
	RuntimeFingerprint, WorkspaceRoot, CheckpointRoot, UDSRoot string
	wake                                                       singleflight.Group
	HTTPClient                                                 *http.Client
}

func NewServer(cfg ServerConfig) *Server {
	if cfg.Metrics == nil {
		cfg.Metrics = obs.NewMetrics()
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	return &Server{Store: cfg.Store, ObjStore: cfg.ObjStore, Metrics: cfg.Metrics, Hibernate: cfg.Hibernate, RouterURL: cfg.RouterURL, TenantSecrets: cfg.TenantSecrets, CapSecret: cfg.CapSecret, RuntimeFingerprint: cfg.RuntimeFingerprint, WorkspaceRoot: cfg.WorkspaceRoot, CheckpointRoot: cfg.CheckpointRoot, UDSRoot: cfg.UDSRoot, HTTPClient: cfg.HTTPClient}
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("write response", "error", err)
	}
}

func failure(w http.ResponseWriter, err error) {
	status := 500
	var rpcErr *worker.RPCStatusError
	if errors.As(err, &rpcErr) && (rpcErr.Status == http.StatusBadRequest || rpcErr.Status == http.StatusRequestEntityTooLarge || rpcErr.Status == http.StatusConflict || rpcErr.Status == http.StatusNotFound || rpcErr.Status == http.StatusInsufficientStorage) {
		status = rpcErr.Status
	}
	switch {
	case errors.Is(err, core.ErrWorkerStale), errors.Is(err, core.ErrAmbiguousHalt), errors.Is(err, core.ErrSuspendRaced), errors.Is(err, core.ErrFingerprintMismatch), errors.Is(err, core.ErrAlreadyPromoted), errors.Is(err, core.ErrPromotedExpired), errors.Is(err, core.ErrStaleBranch):
		status = 409
	case errors.Is(err, core.ErrDrainTimeout):
		status = 504
	case errors.Is(err, core.ErrNotSupported):
		status = 501
	case errors.Is(err, pgx.ErrNoRows):
		status = 404
	}
	http.Error(w, err.Error(), status)
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(v); err != nil {
		http.Error(w, err.Error(), 400)
		return false
	}
	return true
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, map[string]bool{"ok": true}) })
	m.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.Store != nil {
			if err := s.Store.Ping(r.Context()); err != nil {
				http.Error(w, err.Error(), 503)
				return
			}
		}
		reply(w, 200, map[string]bool{"ok": true})
	})
	m.Handle("GET /metrics", s.Metrics.Handler())
	m.HandleFunc("POST /v1/actors", s.create)
	m.HandleFunc("GET /v1/actors", s.listActors)
	m.HandleFunc("POST /v1/fork_groups", s.fork)
	m.HandleFunc("POST /v1/fork_groups/{gid}/promote", s.promote)
	m.HandleFunc("POST /sicp/tool-imminent", s.tool)
	for _, route := range []string{"POST /v1/actors/{uid}/exec", "POST /v1/actors/{uid}/capabilities", "GET /v1/actors/{uid}", "GET /v1/actors/{uid}/cleanup", "GET /v1/actors/{uid}/events", "POST /v1/actors/{uid}/suspend", "POST /v1/actors/{uid}/restore", "DELETE /v1/actors/{uid}", "PUT /v1/actors/{uid}/repo", "GET /v1/actors/{uid}/diff"} {
		m.HandleFunc(route, s.actor)
	}
	return obs.WrapHTTP(m, "control")
}

func (s *Server) spec(a store.ActorRow) core.SandboxSpec {
	id := a.ActorUID.String()
	return core.SandboxSpec{ActorUID: a.ActorUID, TenantID: a.TenantID, WorkspacePath: filepath.Join(s.WorkspaceRoot, id), UDSPath: filepath.Join(s.UDSRoot, id, "egress.sock"), RuntimeFingerprint: a.RuntimeFingerprint, MemoryMB: 2048, CPUQuota: 100000}
}

func newActor(t core.TenantID, l core.LineageRootID, fp string, backend core.BackendID) store.ActorRow {
	id := core.NewActorUID()
	return store.ActorRow{TenantID: t, ActorUID: id, RoutingID: string(t) + "/" + id.String(), LineageRootID: l, Epoch: 1, RuntimeFingerprint: fp, PrimaryBackend: backend, State: core.StateHotActive}
}

func traceIDPtr(ctx context.Context) *string {
	if id := obs.TraceID(ctx); id != "" {
		return &id
	}
	return nil
}

func (s *Server) event(ctx context.Context, a store.ActorRow, seq core.Seq, kind string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	digest, err := payloadDigest(data)
	if err != nil {
		return err
	}
	_, err = s.Store.AppendEvent(ctx, store.EventRow{TenantID: a.TenantID, ActorUID: a.ActorUID, Epoch: a.Epoch, Seq: seq, TraceID: traceIDPtr(ctx), Component: "CONTROL", EventKind: kind, Payload: data, Digest: digest})
	return err
}

func (s *Server) withActorLock(ctx context.Context, t core.TenantID, id core.ActorUID, fn func(pgx.Tx) error) error {
	deadline := time.Now().Add(10 * time.Minute)
	for {
		locked, err := s.Store.WithActorAdvisoryLock(ctx, t, id, fn)
		if err != nil {
			return err
		}
		if locked {
			return nil
		}
		if time.Now().After(deadline) {
			return core.ErrSuspendRaced
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Tenant      core.TenantID      `json:"tenant_id"`
		Lineage     core.LineageRootID `json:"lineage_root_id"`
		Fingerprint string             `json:"runtime_fingerprint"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.Tenant == "" || len(in.Tenant) > 64 {
		http.Error(w, "invalid tenant_id", 400)
		return
	}
	if in.Lineage.IsZero() {
		in.Lineage = core.NewLineageRootID()
	}
	if in.Fingerprint == "" {
		in.Fingerprint = s.RuntimeFingerprint
	}
	ctx := r.Context()
	wr, err := s.pickLiveWorker(ctx, in.Fingerprint)
	if err != nil {
		failure(w, err)
		return
	}
	backend, err := s.registerLineage(ctx, in.Tenant, in.Lineage, core.ForkGroupID{}, 1)
	if err != nil {
		failure(w, err)
		return
	}
	a := newActor(in.Tenant, in.Lineage, in.Fingerprint, backend)
	a.State = core.StateWaking
	a.OwnerWorkerID = &wr.WorkerID
	if err = s.withActorLock(ctx, a.TenantID, a.ActorUID, func(pgx.Tx) error {
		if err := s.Store.CreateActor(ctx, a); err != nil {
			return err
		}
		return s.startActor(ctx, a, wr)
	}); err != nil {
		failure(w, err)
		return
	}
	if err = s.event(ctx, a, 1, "STATE_CHANGE", transition{core.StateWaking, core.StateHotActive}); err != nil {
		failure(w, err)
		return
	}
	reply(w, 201, map[string]any{"actor_uid": a.ActorUID, "routing_id": a.RoutingID, "epoch": a.Epoch, "backend": backend})
}

func (s *Server) actor(w http.ResponseWriter, r *http.Request) {
	t := core.TenantID(r.Header.Get("X-Aegis-Tenant"))
	if t == "" {
		t = core.TenantID(r.URL.Query().Get("tenant"))
	}
	id, err := core.ParseUUID(r.PathValue("uid"))
	if err != nil || t == "" {
		http.Error(w, "invalid actor or tenant", 400)
		return
	}
	ctx := r.Context()
	switch r.Pattern {
	case "GET /v1/actors/{uid}/cleanup":
		a, e := s.Store.GetActor(ctx, t, id)
		if e != nil {
			failure(w, e)
			return
		}
		complete := false
		if a.State == core.StateTerminated {
			complete, e = s.Store.ActorCleanupComplete(ctx, t, id)
			if e != nil {
				failure(w, e)
				return
			}
		}
		reply(w, http.StatusOK, map[string]bool{"complete": complete})
	case "PUT /v1/actors/{uid}/repo":
		var manifest repoarchive.Manifest
		err = s.withActorLock(ctx, t, id, func(pgx.Tx) error {
			a, e := s.Store.GetActor(ctx, t, id)
			if e != nil {
				return e
			}
			if a.State == core.StateDraining || a.State == core.StateTerminated {
				return core.ErrStaleBranch
			}
			if a.State != core.StateHotActive {
				if _, e = s.restoreOpts(ctx, t, id, false, false); e != nil {
					return e
				}
				a, e = s.Store.GetActor(ctx, t, id)
				if e != nil {
					return e
				}
			}
			_, wr, e := s.location(ctx, a)
			if e != nil {
				return e
			}
			uploadCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			defer cancel()
			manifest, e = s.workerClient(wr.Endpoint).UploadRepository(uploadCtx, rpcMeta(uploadCtx, a, wr), core.ActorUID(id).String(), http.MaxBytesReader(w, r.Body, 64<<20))
			return e
		})
		if err != nil {
			failure(w, err)
			return
		}
		reply(w, http.StatusOK, manifest)
	case "GET /v1/actors/{uid}/diff":
		var patch []byte
		err = s.withActorLock(ctx, t, id, func(pgx.Tx) error {
			a, e := s.Store.GetActor(ctx, t, id)
			if e != nil {
				return e
			}
			if a.State == core.StateWarmLocal || a.State == core.StateColdRemote || a.State == core.StateRecovering || a.State == core.StateWaking {
				if _, e = s.restoreOpts(ctx, t, id, false, false); e != nil {
					return e
				}
				a, e = s.Store.GetActor(ctx, t, id)
				if e != nil {
					return e
				}
			}
			_, wr, e := s.location(ctx, a)
			if e != nil {
				return e
			}
			patch, e = s.workerClient(wr.Endpoint).RepositoryDiff(ctx, rpcMeta(ctx, a, wr), core.ActorUID(id).String())
			return e
		})
		if err != nil {
			failure(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.git-patch")
		_, _ = w.Write(patch)
	case "GET /v1/actors/{uid}/events":
		q := r.URL.Query()
		after, limit := int64(0), 100
		if q.Has("after") {
			after, err = strconv.ParseInt(q.Get("after"), 10, 64)
		}
		if err == nil && q.Has("limit") {
			limit, err = strconv.Atoi(q.Get("limit"))
		}
		if err != nil || after < 0 || limit < 1 {
			http.Error(w, "invalid event cursor or limit", 400)
			return
		}
		events, err := s.Store.ListEvents(ctx, t, id, core.Seq(after), limit)
		if err != nil {
			failure(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		enc := json.NewEncoder(w)
		for _, ev := range events {
			if err := enc.Encode(ev); err != nil {
				return
			}
		}
	case "POST /v1/actors/{uid}/restore":
		var v any
		forceRemote := r.URL.Query().Get("force_remote") == "true"
		if err = s.withActorLock(ctx, t, id, func(pgx.Tx) error {
			var e error
			v, e = s.restoreOpts(ctx, t, id, false, forceRemote)
			return e
		}); err != nil {
			failure(w, err)
			return
		}
		reply(w, 200, v)
	default:
		a, err := s.Store.GetActor(ctx, t, id)
		if err != nil {
			failure(w, err)
			return
		}
		switch r.Method {
		case "GET":
			reply(w, 200, a)
		case "POST":
			if strings.HasSuffix(r.URL.Path, "/exec") {
				if err := s.withActorLock(ctx, t, id, func(pgx.Tx) error {
					fresh, err := s.Store.GetActor(ctx, t, id)
					if err != nil {
						return err
					}
					s.exec(w, r, fresh)
					return nil
				}); err != nil {
					failure(w, err)
				}
				return
			}
			if strings.HasSuffix(r.URL.Path, "/capabilities") {
				s.mintCapability(w, r, a)
				return
			}
			var v any
			if err = s.withActorLock(ctx, t, id, func(pgx.Tx) error {
				fresh, e := s.Store.GetActor(ctx, t, id)
				if e != nil {
					return e
				}
				v, e = s.suspendActor(ctx, fresh)
				return e
			}); err != nil {
				failure(w, err)
				return
			}
			reply(w, 200, v)
		case "DELETE":
			if err = s.withActorLock(ctx, t, id, func(pgx.Tx) error {
				fresh, e := s.Store.GetActor(ctx, t, id)
				if e != nil {
					return e
				}
				return s.destroyActor(ctx, fresh)
			}); err != nil {
				failure(w, err)
				return
			}
			w.WriteHeader(202)
		}
	}
}

func (s *Server) destroyActor(ctx context.Context, a store.ActorRow) error {
	var err error
	if a.State != core.StateTerminated {
		err = s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateDraining)
	}
	if err == nil {
		err = s.destroyHandle(ctx, a, true)
	}
	if err == nil {
		err = s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateTerminated)
	}
	if err == nil {
		err = s.notify(ctx, "/sicp/sandbox-state", map[string]any{"actor_uid": a.ActorUID, "epoch": a.Epoch, "state": core.StateTerminated})
	}
	return err
}

func (s *Server) post(ctx context.Context, url string, v any) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := s.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("%s: %s", url, res.Status)
	}
	return nil
}

func (s *Server) notify(ctx context.Context, path string, v any) error {
	if s.RouterURL == "" {
		return nil
	}
	return s.post(ctx, s.RouterURL+path, v)
}

func (s *Server) suspendActor(ctx context.Context, a store.ActorRow) (any, error) {
	count, err := s.Store.CountInProgressOpaque(ctx, a.TenantID, a.ActorUID, a.Epoch)
	if err != nil {
		return nil, err
	}
	if count > 0 {
		return nil, core.ErrAmbiguousHalt
	}
	_, wr, err := s.location(ctx, a)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	id := core.NewManifestID()
	dir := core.CheckpointDir{SubvolPath: filepath.Join(filepath.Dir(s.WorkspaceRoot), "snapshots", id.String()), CheckpointPath: filepath.Join(s.CheckpointRoot, id.String())}
	tier := "LOCAL_BTRFS"
	if s.ObjStore != nil {
		tier = "REMOTE_S3"
	}
	m := store.ManifestRow{TenantID: a.TenantID, ActorUID: a.ActorUID, Epoch: a.Epoch, ManifestID: id, Tier: tier, RuntimeFingerprint: a.RuntimeFingerprint, CheckpointSeq: a.LastEventSeq, BtrfsSubvolPath: dir.SubvolPath, CheckpointPath: &dir.CheckpointPath, SnapshotURI: "file://" + dir.CheckpointPath, PrepareExpiresAt: start.Add(5 * time.Minute)}
	if err = s.Store.BeginManifest(ctx, m); err != nil {
		return nil, err
	}
	return s.finishSuspend(ctx, a, wr, m)
}

func (s *Server) finishSuspend(ctx context.Context, a store.ActorRow, wr store.WorkerRow, m store.ManifestRow) (any, error) {
	start := time.Now()
	resp, err := s.workerClient(wr.Endpoint).Suspend(ctx, rpcMeta(ctx, a, wr), a.ActorUID.String(), worker.SuspendReq{Directory: core.CheckpointDir{SubvolPath: m.BtrfsSubvolPath, CheckpointPath: value(m.CheckpointPath)}, UploadRemote: m.Tier == "REMOTE_S3"})
	if err != nil {
		// Leave SNAP_PREPARING intact so Reconciler decides ROLLBACK_OR_RETRY_SNAP vs RESUME_COMMIT_SNAP
		// based on observed container state (avoids marking a checkpointed/stopped container HOT_ACTIVE).
		s.Metrics.ObserveSuspend(m.Tier, "error", time.Since(start).Seconds())
		return nil, err
	}
	if resp.RemoteKey != "" {
		err = s.Store.MarkManifestUploaded(ctx, a.TenantID, m.ManifestID, resp.RemoteBucket, resp.RemoteKey, resp.RemoteETag, resp.RemoteBundleURI, resp.RemoteBundleSHA256, resp.Snapshot.SizeBytes)
		if err != nil {
			return nil, err
		}
	}
	snap := resp.Snapshot
	payload, _ := json.Marshal(snapshotEvent{m.ManifestID, snap})
	digest, _ := payloadDigest(payload)
	_, err = s.Store.CommitManifest(ctx, store.CommitManifestReq{TenantID: a.TenantID, ActorUID: a.ActorUID, Epoch: a.Epoch, ManifestID: m.ManifestID, WorkspaceHash: snap.WorkspaceHash, SnapshotSHA256: snap.SnapshotSHA256, SizeBytes: snap.SizeBytes, Event: &store.EventRow{Seq: a.LastEventSeq + 1, TraceID: traceIDPtr(ctx), Component: "CONTROL", EventKind: "SUSPEND", Payload: payload, Digest: digest}})
	if err != nil {
		return nil, err
	}
	if err = s.destroyHandle(ctx, a, false); err != nil {
		return nil, err
	}
	state := core.StateWarmLocal
	if m.Tier == "REMOTE_S3" {
		state = core.StateColdRemote
	}
	err = s.notify(ctx, "/sicp/sandbox-state", map[string]any{"actor_uid": a.ActorUID, "epoch": a.Epoch, "state": state})
	s.Metrics.ObserveSuspend(m.Tier, "ok", time.Since(start).Seconds())
	return map[string]any{"manifest_id": m.ManifestID, "suspend_ms": time.Since(start).Milliseconds(), "size_bytes": snap.SizeBytes, "stage_ms": resp.StageMs}, err
}

type snapshotEvent struct {
	Manifest core.ManifestID `json:"manifest_id"`
	Snapshot core.Snapshot   `json:"snapshot"`
}

func value(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
func manifestSnapshot(m store.ManifestRow) core.Snapshot {
	return core.Snapshot{ActorUID: m.ActorUID, TenantID: m.TenantID, SubvolPath: m.BtrfsSubvolPath, CheckpointPath: value(m.CheckpointPath), WorkspaceHash: value(m.WorkspaceHash), SnapshotSHA256: value(m.SnapshotSHA256), RuntimeFingerprint: m.RuntimeFingerprint, SizeBytes: m.SizeBytes}
}
func (s *Server) restore(ctx context.Context, t core.TenantID, id core.ActorUID, prewake bool) (any, error) {
	return s.restoreOpts(ctx, t, id, prewake, false)
}

func (s *Server) restoreOpts(ctx context.Context, t core.TenantID, id core.ActorUID, prewake, forceRemote bool) (any, error) {
	v, err, _ := s.wake.Do(string(t)+"/"+id.String(), func() (any, error) {
		a, err := s.Store.GetActor(ctx, t, id)
		if err != nil {
			return nil, err
		}
		if a.State == core.StateDraining || a.State == core.StateTerminated {
			return nil, core.ErrStaleBranch
		}
		if a.State == core.StateHotActive {
			if _, wr, e := s.location(ctx, a); e == nil && wr.State == "READY" && wr.LeaseExpiresAt.After(time.Now()) {
				list, e := s.workerClient(wr.Endpoint).List(ctx)
				if e == nil {
					for _, o := range list {
						if o.ActorUID == id.String() && strings.EqualFold(o.State, "RUNNING") {
							return a, nil
						}
					}
				}
			}
			if a.ActiveManifestID == nil {
				return nil, core.ErrSuspendRaced
			}
			epoch, e := s.Store.BumpActorEpochAndState(ctx, t, id, a.Epoch, core.StateRecovering)
			if e != nil {
				return nil, e
			}
			a.Epoch = epoch
			a.State = core.StateRecovering
		}
		if a.ActiveManifestID == nil {
			return nil, core.ErrSuspendRaced
		}
		m, err := s.Store.GetManifest(ctx, t, *a.ActiveManifestID)
		if err != nil {
			return nil, err
		}
		if m.Tier == "REMOTE_S3" {
			if err = s.Store.AcquireRestoreLease(ctx, t, m.ManifestID, 5*time.Minute); err != nil {
				return nil, err
			}
			defer func() {
				if e := s.Store.ReleaseRestoreLease(context.WithoutCancel(ctx), t, m.ManifestID); e != nil {
					slog.Error("release restore lease", "error", e)
				}
			}()
		}
		var wr store.WorkerRow
		sameOwner := false
		if a.OwnerWorkerID != nil && !forceRemote {
			cand, e := s.Store.GetWorker(ctx, *a.OwnerWorkerID)
			if e == nil && cand.State == "READY" && cand.LeaseExpiresAt.After(time.Now()) && cand.RuntimeFingerprint == m.RuntimeFingerprint {
				wr = cand
				sameOwner = true
			} else if m.Tier != "REMOTE_S3" {
				if e != nil {
					return nil, e
				}
				if cand.RuntimeFingerprint != m.RuntimeFingerprint {
					return nil, core.ErrFingerprintMismatch
				}
				return nil, errors.New("local snapshot worker offline")
			}
		}
		if wr.WorkerID == "" {
			wr, err = s.pickLiveWorker(ctx, m.RuntimeFingerprint)
			if err != nil {
				return nil, err
			}
		}
		if err = s.Store.UpdateActorState(ctx, t, id, a.Epoch, core.StateWaking); err != nil {
			return nil, err
		}
		q := worker.RestoreReq{Spec: s.spec(a)}
		snap := manifestSnapshot(m)
		if sameOwner && !forceRemote {
			q.LocalSnapshot = &snap
		}
		if m.Tier == "REMOTE_S3" {
			q.RemoteBucket = value(m.RemoteBucket)
			q.RemoteKey = value(m.RemoteKey)
			q.RemoteBundleSHA256 = value(m.RemoteBundleSHA256)
		}
		start := time.Now()
		meta := rpcMeta(ctx, a, wr)
		rResp, err := s.workerClient(wr.Endpoint).Restore(ctx, meta, id.String(), q)
		if err != nil {
			_ = s.Store.UpdateActorState(context.WithoutCancel(ctx), t, id, a.Epoch, core.StateRecovering)
			return nil, err
		}
		if err = s.saveHandle(ctx, a, wr, meta, rResp.Handle); err == nil {
			err = s.Store.UpdateActorState(ctx, t, id, a.Epoch, core.StateHotActive)
		}
		tier := "WARM_LOCAL"
		if rResp.UsedRemote {
			tier = "COLD_REMOTE"
		}
		s.Metrics.ObserveRestore(tier, prewake, "restore", time.Since(start).Seconds())
		return map[string]any{"backend": a.PrimaryBackend, "restore_ms": time.Since(start).Milliseconds(), "restore_tier": tier, "worker_id": wr.WorkerID, "stage_ms": rResp.StageMs}, err
	})
	return v, err
}

func (s *Server) tool(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Tenant  core.TenantID `json:"tenant_id"`
		Actor   core.ActorUID `json:"actor_uid"`
		Routing string        `json:"routing_id"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.Tenant == "" && strings.HasSuffix(in.Routing, "/"+in.Actor.String()) {
		in.Tenant = core.TenantID(strings.TrimSuffix(in.Routing, "/"+in.Actor.String()))
	}
	if in.Tenant == "" || in.Actor.IsZero() {
		http.Error(w, "tenant_id and actor_uid required", 400)
		return
	}
	go func() {
		_, err := s.restore(context.WithoutCancel(r.Context()), in.Tenant, in.Actor, true)
		if err != nil {
			slog.Error("speculative restore", "actor", in.Actor, "error", err)
		}
	}()
	w.WriteHeader(202)
}

func (s *Server) fork(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Tenant   core.TenantID `json:"tenant_id"`
		Parent   core.ActorUID `json:"parent_actor_uid"`
		Count    int           `json:"branch_count"`
		Deadline int           `json:"deadline_s"`
	}
	if !decode(w, r, &in) {
		return
	}
	if in.Count < 2 || in.Count > 8 {
		http.Error(w, "branch_count must be 2..8", 422)
		return
	}
	if in.Deadline <= 0 {
		http.Error(w, "positive deadline_s required", 422)
		return
	}
	secret := s.TenantSecrets[in.Tenant]
	if len(secret) == 0 {
		http.Error(w, "unknown tenant", 403)
		return
	}
	ctx := r.Context()
	parent, err := s.Store.GetActor(ctx, in.Tenant, in.Parent)
	if err != nil {
		failure(w, err)
		return
	}
	if parent.ForkGroupID != nil {
		http.Error(w, "fork requires a root actor", 422)
		return
	}
	gid := core.NewForkGroupID()
	be, err := s.registerLineage(ctx, in.Tenant, parent.LineageRootID, gid, in.Count)
	if err != nil {
		failure(w, err)
		return
	}
	if parent.ActiveManifestID == nil {
		failure(w, core.ErrSuspendRaced)
		return
	}
	m, err := s.Store.GetManifest(ctx, in.Tenant, *parent.ActiveManifestID)
	if err != nil {
		failure(w, err)
		return
	}
	var wr store.WorkerRow
	if parent.OwnerWorkerID != nil {
		cand, e := s.Store.GetWorker(ctx, *parent.OwnerWorkerID)
		if e == nil && cand.State == "READY" && cand.LeaseExpiresAt.After(time.Now()) && cand.RuntimeFingerprint == m.RuntimeFingerprint {
			wr = cand
		} else if m.Tier != "REMOTE_S3" {
			err = errors.New("local parent snapshot worker offline")
			if e == nil && cand.RuntimeFingerprint != m.RuntimeFingerprint {
				err = core.ErrFingerprintMismatch
			}
		} else {
			wr, err = s.pickLiveWorker(ctx, parent.RuntimeFingerprint)
		}
	} else {
		wr, err = s.pickLiveWorker(ctx, parent.RuntimeFingerprint)
	}
	if err != nil {
		failure(w, err)
		return
	}
	group := store.ForkGroupRow{TenantID: in.Tenant, ParentActorUID: in.Parent, LineageRootID: parent.LineageRootID, ForkGroupID: gid, PrimaryBackend: be, BranchCount: in.Count, Epoch: 1, DeadlineAt: time.Now().Add(time.Duration(in.Deadline) * time.Second)}
	branches := make([]store.ActorRow, in.Count)
	ids := make([]core.ActorUID, in.Count)
	specs := make([]core.SandboxSpec, in.Count)
	for i := range branches {
		branches[i] = newActor(in.Tenant, parent.LineageRootID, parent.RuntimeFingerprint, be)
		branches[i].OwnerWorkerID = &wr.WorkerID
		ids[i] = branches[i].ActorUID
		specs[i] = s.spec(branches[i])
	}
	meta := rpcMeta(ctx, parent, wr)
	handles, err := s.workerClient(wr.Endpoint).Fork(ctx, meta, worker.ForkReq{Snapshot: manifestSnapshot(m), Specs: specs})
	if err != nil {
		failure(w, err)
		return
	}
	if err = s.Store.CreateForkGroup(ctx, group, branches); err != nil {
		failure(w, err)
		return
	}
	for i, h := range handles {
		if err = s.saveHandle(ctx, branches[i], wr, meta, h); err != nil {
			failure(w, err)
			return
		}
	}
	reply(w, 201, map[string]any{"fork_group_id": gid, "primary_backend": be, "branches": ids, "cache_salt_fp": fmt.Sprintf("%x", sha256.Sum256([]byte(core.DeriveCacheSalt(secret, parent.LineageRootID))))})
}

func (s *Server) promote(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Tenant core.TenantID `json:"tenant_id"`
		Winner core.ActorUID `json:"winner_branch_id"`
	}
	if !decode(w, r, &in) {
		return
	}
	gid, err := core.ParseUUID(r.PathValue("gid"))
	if err != nil || in.Tenant == "" || in.Winner.IsZero() {
		http.Error(w, "invalid promotion", 400)
		return
	}
	ctx := r.Context()
	p, err := s.Store.Promote(ctx, in.Tenant, gid, in.Winner)
	if err != nil {
		failure(w, err)
		return
	}
	if err = s.notify(ctx, "/sicp/lease-rotated", map[string]any{"epoch": p.Epoch, "fork_group_id": core.ForkGroupID(gid), "winner_branch_id": in.Winner}); err != nil {
		failure(w, err)
		return
	}
	reply(w, 200, map[string]any{"epoch": p.Epoch, "winner_branch_id": p.WinnerBranchID})
}

func (s *Server) workerClient(endpoint string) *worker.Client {
	return &worker.Client{BaseURL: endpoint, HTTP: s.HTTPClient}
}
func (s *Server) pickLiveWorker(ctx context.Context, fp string) (store.WorkerRow, error) {
	rows, err := s.Store.ListLiveWorkers(ctx)
	if err != nil {
		return store.WorkerRow{}, err
	}
	for _, w := range rows {
		if w.State == "READY" && w.RuntimeFingerprint == fp {
			return w, nil
		}
	}
	return store.WorkerRow{}, errors.New("no live worker with matching runtime fingerprint")
}
func rpcMeta(ctx context.Context, a store.ActorRow, w store.WorkerRow) worker.RPCMeta {
	deadline := time.Now().Add(30 * time.Second)
	if d, ok := ctx.Deadline(); ok {
		deadline = d
	}
	return worker.RPCMeta{OperationID: core.NewActorUID().String(), ActorUID: a.ActorUID.String(), Epoch: uint64(a.Epoch), WorkerIncarnation: core.ActorUID(w.Incarnation).String(), DeadlineUnixNano: deadline.UnixNano()}
}
func (s *Server) location(ctx context.Context, a store.ActorRow) (store.SandboxHandleRow, store.WorkerRow, error) {
	h, err := s.Store.GetSandboxHandle(ctx, a.TenantID, a.ActorUID)
	if err != nil {
		return h, store.WorkerRow{}, err
	}
	w, err := s.Store.GetWorker(ctx, h.WorkerID)
	if err == nil && (h.Epoch != a.Epoch || h.WorkerIncarnation != w.Incarnation) {
		err = core.ErrWorkerStale
	}
	return h, w, err
}
func (s *Server) saveHandle(ctx context.Context, a store.ActorRow, w store.WorkerRow, m worker.RPCMeta, h core.SandboxHandle) error {
	op, err := core.ParseUUID(m.OperationID)
	if err != nil {
		return err
	}
	return s.Store.UpsertSandboxHandle(ctx, store.SandboxHandleRow{TenantID: a.TenantID, ActorUID: a.ActorUID, WorkerID: w.WorkerID, WorkerIncarnation: w.Incarnation, Epoch: a.Epoch, OperationID: op, ContainerID: h.ContainerID, InitPID: h.InitPID, WorkspacePath: h.WorkspacePath, UDSPath: h.UDSPath, EgressAdminURL: h.EgressAdminURL, ObservedState: "RUNNING"})
}
func (s *Server) startActor(ctx context.Context, a store.ActorRow, w store.WorkerRow) error {
	meta := rpcMeta(ctx, a, w)
	h, err := s.workerClient(w.Endpoint).Start(ctx, meta, s.spec(a))
	if err == nil {
		err = s.saveHandle(ctx, a, w, meta, h)
	}
	if err == nil {
		err = s.Store.UpdateActorState(ctx, a.TenantID, a.ActorUID, a.Epoch, core.StateHotActive)
	}
	return err
}
func (s *Server) destroyHandle(ctx context.Context, a store.ActorRow, permanent bool) error {
	h, err := s.Store.GetSandboxHandle(ctx, a.TenantID, a.ActorUID)
	if errors.Is(err, pgx.ErrNoRows) {
		if permanent && a.OwnerWorkerID != nil {
			w, e := s.Store.GetWorker(ctx, *a.OwnerWorkerID)
			if e != nil {
				return e
			}
			return s.workerClient(w.Endpoint).DestroyActor(ctx, rpcMeta(ctx, a, w), a.ActorUID.String(), true)
		}
		return nil
	}
	if err != nil {
		return err
	}
	w, err := s.Store.GetWorker(ctx, h.WorkerID)
	if err != nil {
		return err
	}
	if err = s.workerClient(w.Endpoint).DestroyActor(ctx, rpcMeta(ctx, a, w), a.ActorUID.String(), permanent); err != nil {
		return err
	}
	return s.Store.DeleteSandboxHandle(ctx, a.TenantID, a.ActorUID)
}
func (s *Server) exec(w http.ResponseWriter, r *http.Request, a store.ActorRow) {
	var q core.ExecRequest
	if !decode(w, r, &q) {
		return
	}
	if q.TimeoutMs < 0 || q.TimeoutMs > 60000 {
		http.Error(w, "timeout_ms must be between 0 and 60000", http.StatusBadRequest)
		return
	}
	if q.MaxOutput < 0 || q.MaxOutput > 1<<20 {
		http.Error(w, "max_output must be between 0 and 1048576", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	wakeTier := "HOT"
	switch a.State {
	case core.StateDraining, core.StateTerminated:
		failure(w, core.ErrStaleBranch)
		return
	case core.StateWarmLocal, core.StateColdRemote, core.StateRecovering, core.StateWaking:
		restored, err := s.restoreOpts(ctx, a.TenantID, a.ActorUID, false, false)
		if err != nil {
			failure(w, err)
			return
		}
		if m, ok := restored.(map[string]any); ok {
			if tier, ok := m["restore_tier"].(string); ok && tier != "" {
				wakeTier = tier
			}
		}
		fresh, err := s.Store.GetActor(ctx, a.TenantID, a.ActorUID)
		if err != nil {
			failure(w, err)
			return
		}
		a = fresh
	}
	_, wr, err := s.location(ctx, a)
	if err != nil {
		failure(w, err)
		return
	}
	if q.TimeoutMs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(q.TimeoutMs+5000)*time.Millisecond)
		defer cancel()
	}
	result, err := s.workerClient(wr.Endpoint).Exec(ctx, rpcMeta(ctx, a, wr), a.ActorUID.String(), q)
	if err == nil {
		err = s.Store.TouchActorActivity(ctx, a.TenantID, a.ActorUID)
	}
	if err != nil {
		failure(w, err)
		return
	}
	w.Header().Set("X-Aegis-Wake-Tier", wakeTier)
	reply(w, 200, result)
}

type capMintRequest struct {
	Method     string `json:"method"`
	Host       string `json:"host"`
	PathPrefix string `json:"path_prefix"`
	BodySHA256 string `json:"body_sha256"`
	Phase      string `json:"phase"`
	TTLS       int    `json:"ttl_s"`
}

func buildActorCapability(secret []byte, a store.ActorRow, in capMintRequest, now time.Time) (string, core.Phase, int64, error) {
	if len(secret) == 0 {
		return "", 0, 0, core.ErrNotSupported
	}
	if a.State == core.StateDraining || a.State == core.StateTerminated {
		return "", 0, 0, core.ErrStaleBranch
	}
	if a.State != core.StateHotActive {
		return "", 0, 0, core.ErrSuspendRaced
	}
	phase, err := core.ParsePhase(strings.ToUpper(strings.TrimSpace(in.Phase)))
	if err != nil {
		return "", 0, 0, err
	}
	ttl := in.TTLS
	if ttl == 0 {
		ttl = 60
	}
	if ttl < 1 || ttl > 300 {
		return "", 0, 0, core.ErrCapInvalid
	}
	var bodyHash [32]byte
	if in.BodySHA256 == "" {
		bodyHash = sha256.Sum256(nil)
	} else {
		raw, err := hex.DecodeString(strings.TrimSpace(in.BodySHA256))
		if err != nil || len(raw) != 32 {
			return "", 0, 0, core.ErrCapInvalid
		}
		copy(bodyHash[:], raw)
	}
	var groupID core.ForkGroupID
	if a.ForkGroupID != nil {
		groupID = *a.ForkGroupID
	}
	expUnix := now.Add(time.Duration(ttl) * time.Second).Unix()
	token, err := core.MintCap(secret, core.Cap{
		Version:    1,
		Method:     in.Method,
		Host:       in.Host,
		PathPrefix: in.PathPrefix,
		BodySHA256: bodyHash,
		Phase:      phase,
		Tenant:     a.TenantID,
		Actor:      a.ActorUID,
		Branch:     a.ActorUID,
		Group:      groupID,
		Epoch:      a.Epoch,
		ExpUnix:    expUnix,
	})
	if err != nil {
		return "", 0, 0, err
	}
	return token, phase, expUnix, nil
}

func (s *Server) mintCapability(w http.ResponseWriter, r *http.Request, a store.ActorRow) {
	var in capMintRequest
	if !decode(w, r, &in) {
		return
	}
	ctx := r.Context()
	var (
		token   string
		phase   core.Phase
		expUnix int64
		epoch   core.Epoch
	)
	mint := func(cur store.ActorRow) error {
		var err error
		token, phase, expUnix, err = buildActorCapability(s.CapSecret, cur, in, time.Now())
		if err != nil {
			return err
		}
		epoch = cur.Epoch
		if s.Store != nil {
			return s.event(ctx, cur, cur.LastEventSeq+1, "TOOL_PLANNED", map[string]any{
				"action":      "capability_mint",
				"phase":       phase.String(),
				"method":      strings.ToUpper(in.Method),
				"host":        in.Host,
				"path_prefix": in.PathPrefix,
				"exp_unix":    expUnix,
			})
		}
		return nil
	}
	var err error
	if s.Store != nil {
		err = s.withActorLock(ctx, a.TenantID, a.ActorUID, func(pgx.Tx) error {
			fresh, e := s.Store.GetActor(ctx, a.TenantID, a.ActorUID)
			if e != nil {
				return e
			}
			return mint(fresh)
		})
	} else {
		err = mint(a)
	}
	if err != nil {
		if errors.Is(err, core.ErrCapInvalid) || errors.Is(err, core.ErrPhaseDenied) {
			http.Error(w, err.Error(), 400)
			return
		}
		failure(w, err)
		return
	}
	reply(w, 200, map[string]any{
		"capability": token,
		"epoch":      epoch,
		"phase":      phase.String(),
		"exp_unix":   expUnix,
	})
}
func (s *Server) registerLineage(ctx context.Context, t core.TenantID, l core.LineageRootID, g core.ForkGroupID, n int) (core.BackendID, error) {
	if s.RouterURL == "" {
		return 0, nil
	}
	b, _ := json.Marshal(map[string]any{"tenant_id": t, "lineage_root_id": l, "fork_group_id": g, "branch_count": n})
	req, err := http.NewRequestWithContext(ctx, "POST", s.RouterURL+"/sicp/register-lineage", bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	res, err := s.HTTPClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return 0, fmt.Errorf("register lineage: %s", res.Status)
	}
	var v struct {
		Backend core.BackendID `json:"backend"`
	}
	err = json.NewDecoder(res.Body).Decode(&v)
	return v.Backend, err
}

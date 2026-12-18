package worker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/objstore"
	"aegisplane/internal/obs"
	"aegisplane/internal/store"
)

type ServerConfig struct {
	WorkerID, Endpoint, Incarnation, RuntimeFingerprint      string
	OpsDir, BtrfsRoot, CheckpointRoot, UDSRoot               string
	RepositoryRoot                                           string
	EgressBin, PGDSN, CapSecret, EgressPolicyFile, VaultFile string
	UDSUID, UDSGID                                           int
	AllowLoopbackUpstream                                    bool
	Driver                                                   core.SandboxDriver
	Store                                                    *store.Store
	ObjStore                                                 *objstore.Store
	Metrics                                                  *obs.Metrics
	OpsRetention                                             time.Duration
}

type markerMeta struct {
	ActorUID    string    `json:"actor_uid"`
	Kind        string    `json:"kind"`
	CreatedAt   time.Time `json:"created_at"`
	CompletedAt time.Time `json:"completed_at"`
	ManifestID  string    `json:"manifest_id,omitempty"`
}

type opRecord struct {
	markerMeta
	Digest string          `json:"req_digest"`
	Status int             `json:"status"`
	Body   json.RawMessage `json:"body"`
}

type snapshotRecord struct {
	markerMeta
	core.Snapshot
}

type opFlight struct {
	digest string
	record opRecord
	done   chan struct{}
}

type egressProc struct {
	cmd      *exec.Cmd
	adminURL string
	done     chan struct{}
}

func (e *egressProc) alive() bool {
	if e == nil || e.done == nil {
		return false
	}
	select {
	case <-e.done:
		return false
	default:
		return true
	}
}

type Server struct {
	cfg           ServerConfig
	mu            sync.Mutex
	epochs        map[string]uint64
	handles       map[string]core.SandboxHandle
	egresses      map[string]*egressProc
	desiredEgress map[string]string
	countOpaque   func(context.Context, core.TenantID, core.ActorUID, core.Epoch) (int, error)
	opMu          sync.Mutex
	inFlight      map[string]*opFlight
	destroyed     map[string]time.Time
}

func NewServer(c ServerConfig) *Server {
	if c.OpsRetention <= 0 {
		c.OpsRetention = 15 * time.Minute
	}
	if c.OpsDir == "" {
		c.OpsDir = "/var/lib/aegis/operations"
	}
	if c.RepositoryRoot == "" {
		c.RepositoryRoot = filepath.Join(c.OpsDir, "repositories")
	}
	if c.UDSRoot == "" {
		c.UDSRoot = "/run/aegis"
	}
	if c.UDSUID == 0 {
		c.UDSUID = 1000
	}
	if c.UDSGID == 0 {
		c.UDSGID = c.UDSUID
	}
	s := &Server{
		cfg:           c,
		epochs:        map[string]uint64{},
		handles:       map[string]core.SandboxHandle{},
		egresses:      map[string]*egressProc{},
		desiredEgress: map[string]string{},
		inFlight:      map[string]*opFlight{},
		destroyed:     map[string]time.Time{},
	}
	if c.Store != nil {
		s.countOpaque = c.Store.CountInProgressOpaque
	}
	return s
}

func (s *Server) Handler() http.Handler {
	return obs.WrapHTTP(http.HandlerFunc(s.serve), "worker")
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	p := strings.Trim(r.URL.Path, "/")
	switch {
	case p == "healthz" && r.Method == http.MethodGet:
		write(w, 200, map[string]bool{"ok": true})
	case p == "v1/worker" && r.Method == http.MethodGet:
		write(w, 200, s.workerInfo())
	case p == "v1/sandboxes" && r.Method == http.MethodGet:
		s.handleList(w, r)
	case p == "v1/gc/local" && r.Method == http.MethodPost:
		var q GCLocalReq
		if decodeBody(r, &q) != nil {
			fail(w, 400, errors.New("bad request"))
			return
		}
		if err := s.gcLocal(r.Context(), q); err != nil {
			fail(w, 400, err)
			return
		}
		write(w, 200, map[string]bool{"ok": true})
	case p == "v1/sandboxes/start" && r.Method == http.MethodPost:
		s.handleStart(w, r)
	case p == "v1/sandboxes/fork" && r.Method == http.MethodPost:
		s.handleFork(w, r)
	case strings.HasPrefix(p, "v1/sandboxes/"):
		s.handleSandbox(w, r, strings.Split(p, "/"))
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) workerInfo() WorkerInfo {
	info := WorkerInfo{
		WorkerID:           s.cfg.WorkerID,
		Endpoint:           s.cfg.Endpoint,
		Incarnation:        s.cfg.Incarnation,
		RuntimeFingerprint: s.cfg.RuntimeFingerprint,
	}
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		for line := range strings.SplitSeq(string(raw), "\n") {
			if strings.HasPrefix(line, "MemAvailable:") {
				f := strings.Fields(line)
				if len(f) >= 2 {
					if kb, err := strconv.ParseUint(f[1], 10, 64); err == nil {
						info.MemoryBytes = kb * 1024
					}
				}
			}
		}
	}
	return info
}

func (s *Server) observeAll(ctx context.Context) ([]ObservedSandbox, error) {
	if d, ok := s.cfg.Driver.(*RunscDriver); ok {
		v, err := d.List(ctx)
		if err != nil {
			return nil, err
		}
		s.mu.Lock()
		for i := range v {
			if ep := s.egresses[v[i].ContainerID]; ep.alive() {
				v[i].EgressAdminURL = ep.adminURL
			}
			v[i].ActorUID = v[i].ContainerID
			v[i].Epoch = s.epochs[v[i].ActorUID]
			v[i].WorkerIncarnation = s.cfg.Incarnation
			v[i].State = strings.ToUpper(v[i].State)
			if v[i].State == "STOPPED" {
				v[i].State = "ABSENT"
			}
		}
		s.mu.Unlock()
		return v, nil
	}
	s.mu.Lock()
	out := make([]ObservedSandbox, 0, len(s.handles))
	for uid, h := range s.handles {
		adminURL := h.EgressAdminURL
		if ep := s.egresses[uid]; ep.alive() {
			adminURL = ep.adminURL
		}
		out = append(out, ObservedSandbox{Epoch: s.epochs[uid], WorkerIncarnation: s.cfg.Incarnation, ActorUID: uid, ContainerID: h.ContainerID, PID: h.InitPID, State: "RUNNING", EgressAdminURL: adminURL})
	}
	s.mu.Unlock()
	return out, nil
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	v, err := s.observeAll(r.Context())
	if err != nil {
		fail(w, 500, err)
		return
	}
	write(w, 200, v)
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	var q StartReq
	if decodeBody(r, &q) != nil {
		fail(w, 400, errors.New("bad request"))
		return
	}
	if !s.meta(w, r, q.RPCMeta) {
		return
	}
	s.operation(w, q.RPCMeta, q, func() (any, error) {
		adminURL, err := s.ensureEgress(r.Context(), q.ActorUID, q.Spec.UDSPath)
		if err != nil {
			return nil, err
		}
		h, err := s.cfg.Driver.Start(r.Context(), q.Spec)
		if err != nil {
			s.stopEgress(q.ActorUID)
			return nil, err
		}
		h.EgressAdminURL = adminURL
		s.mu.Lock()
		s.epochs[q.ActorUID] = q.Epoch
		s.handles[q.ActorUID] = h
		s.mu.Unlock()
		return StartResp{Handle: h}, nil
	})
}

func (s *Server) handleFork(w http.ResponseWriter, r *http.Request) {
	var q ForkReq
	if decodeBody(r, &q) != nil {
		fail(w, 400, errors.New("bad request"))
		return
	}
	if !s.meta(w, r, q.RPCMeta) {
		return
	}
	s.operation(w, q.RPCMeta, q, func() (any, error) {
		admins := make(map[string]string, len(q.Specs))
		for _, sp := range q.Specs {
			uid := sp.ActorUID.String()
			u, err := s.ensureEgress(r.Context(), uid, sp.UDSPath)
			if err != nil {
				for doneUID := range admins {
					s.stopEgress(doneUID)
				}
				return nil, err
			}
			admins[uid] = u
		}
		hs, err := s.cfg.Driver.Fork(r.Context(), q.Snapshot, q.Specs)
		if err != nil {
			for uid := range admins {
				s.stopEgress(uid)
			}
			return nil, err
		}
		s.mu.Lock()
		for i := range hs {
			uid := hs[i].ActorUID.String()
			hs[i].EgressAdminURL = admins[uid]
			s.epochs[uid] = 1
			s.handles[uid] = hs[i]
		}
		s.mu.Unlock()
		return ForkResp{Handles: hs}, nil
	})
}

func (s *Server) handleSandbox(w http.ResponseWriter, r *http.Request, parts []string) {
	if len(parts) < 3 {
		http.NotFound(w, r)
		return
	}
	uid := parts[2]
	if len(parts) == 3 && r.Method == http.MethodGet {
		v, err := s.observeAll(r.Context())
		if err != nil {
			fail(w, 500, err)
			return
		}
		for _, o := range v {
			if o.ActorUID == uid || o.ContainerID == uid {
				write(w, 200, o)
				return
			}
		}
		fail(w, 404, os.ErrNotExist)
		return
	}
	if len(parts) != 4 || r.Method != http.MethodPost {
		if len(parts) == 4 && parts[3] == "repo" && r.Method == http.MethodPut {
			s.handleRepository(w, r, uid)
			return
		}
		if len(parts) == 4 && parts[3] == "diff" && r.Method == http.MethodGet {
			s.handleRepositoryDiff(w, r, uid)
			return
		}
		http.NotFound(w, r)
		return
	}
	switch parts[3] {
	case "exec":
		var q ExecReq
		if decodeBody(r, &q) != nil {
			fail(w, 400, errors.New("bad request"))
			return
		}
		if !s.meta(w, r, q.RPCMeta) {
			return
		}
		if q.ActorUID != uid {
			fail(w, http.StatusBadRequest, errors.New("sandbox path and RPC actor mismatch"))
			return
		}
		s.mu.Lock()
		h, ok := s.handles[uid]
		s.mu.Unlock()
		if !ok {
			fail(w, 404, os.ErrNotExist)
			return
		}
		v, err := s.cfg.Driver.Exec(r.Context(), h, q.Request)
		if err != nil {
			fail(w, 500, err)
			return
		}
		write(w, 200, ExecResp{Result: v})
	case "suspend":
		var q SuspendReq
		if decodeBody(r, &q) != nil {
			fail(w, 400, errors.New("bad request"))
			return
		}
		if !s.meta(w, r, q.RPCMeta) {
			return
		}
		if q.ActorUID != uid {
			fail(w, http.StatusBadRequest, errors.New("sandbox path and RPC actor mismatch"))
			return
		}
		s.operation(w, q.RPCMeta, q, func() (any, error) {
			if q.UploadRemote && s.cfg.ObjStore == nil {
				return nil, errors.New("remote suspend requires objstore")
			}
			key := sha256.Sum256([]byte(q.Directory.SubvolPath + "\n" + q.Directory.CheckpointPath))
			saved := filepath.Join(s.cfg.OpsDir, fmt.Sprintf("snapshot-%x.json", key))
			var savedSnapshot snapshotRecord
			raw, readErr := os.ReadFile(saved)
			if readErr == nil {
				if err := json.Unmarshal(raw, &savedSnapshot); err != nil {
					return nil, err
				}
			} else if !errors.Is(readErr, os.ErrNotExist) {
				return nil, readErr
			}
			snap := savedSnapshot.Snapshot
			s.mu.Lock()
			h, ok := s.handles[uid]
			s.mu.Unlock()
			stages := map[string]int64{}
			if snap.CheckpointPath == "" {
				if !ok {
					return nil, os.ErrNotExist
				}
				tDrain := time.Now()
				if h.EgressAdminURL != "" {
					if err := DrainEgressAdmin(r.Context(), h.EgressAdminURL, 2*time.Second); err != nil {
						return nil, err
					}
				}
				if s.countOpaque != nil {
					n, err := s.countOpaque(r.Context(), h.TenantID, h.ActorUID, core.Epoch(q.Epoch))
					if err != nil {
						if h.EgressAdminURL != "" {
							_ = UndrainEgressAdmin(context.WithoutCancel(r.Context()), h.EgressAdminURL)
						}
						return nil, err
					}
					if n > 0 {
						if h.EgressAdminURL != "" {
							_ = UndrainEgressAdmin(context.WithoutCancel(r.Context()), h.EgressAdminURL)
						}
						return nil, core.ErrAmbiguousHalt
					}
				}
				stages["drain_ms"] = time.Since(tDrain).Milliseconds()
				tSnap := time.Now()
				var err error
				snap, err = s.cfg.Driver.Suspend(r.Context(), h, q.Directory)
				if err != nil {
					if h.EgressAdminURL != "" {
						_ = UndrainEgressAdmin(context.WithoutCancel(r.Context()), h.EgressAdminURL)
					}
					return nil, err
				}
				stages["local_checkpoint_ms"] = time.Since(tSnap).Milliseconds()
				data, _ := json.Marshal(snapshotRecord{markerMeta: markerMeta{ActorUID: uid, Kind: "snapshot", CreatedAt: tSnap, CompletedAt: time.Now(), ManifestID: filepath.Base(snap.CheckpointPath)}, Snapshot: snap})
				if err := writeDurable(saved, data); err != nil {
					return nil, err
				}
			}
			if !ok {
				h = core.SandboxHandle{ActorUID: snap.ActorUID, TenantID: snap.TenantID}
			}

			resp := SuspendResp{Snapshot: snap, StageMs: stages}
			if q.UploadRemote && s.cfg.ObjStore != nil {
				id, err := core.ParseUUID(filepath.Base(q.Directory.CheckpointPath))
				if err != nil {
					return nil, err
				}
				meta := objstore.BundleManifest{
					TenantID:           string(h.TenantID),
					ActorUID:           h.ActorUID.String(),
					ManifestID:         core.ManifestID(id).String(),
					RuntimeFingerprint: s.cfg.RuntimeFingerprint,
					Epoch:              q.Epoch,
				}
				tUpload := time.Now()
				u, err := s.cfg.ObjStore.UploadBundle(r.Context(), string(h.TenantID), h.ActorUID.String(), core.ManifestID(id).String(), snap.CheckpointPath, snap.SubvolPath, nil, meta)
				if err != nil {
					return nil, err
				}
				stages["s3_pack_upload_ms"] = time.Since(tUpload).Milliseconds()
				resp.RemoteBucket, resp.RemoteKey, resp.RemoteETag = u.Bucket, u.KeyPrefix, u.ETag
				resp.RemoteBundleURI, resp.RemoteBundleSHA256 = u.BundleURI, u.BundleSHA256
			}
			return resp, nil
		})
	case "restore":
		var q RestoreReq
		if decodeBody(r, &q) != nil {
			fail(w, 400, errors.New("bad request"))
			return
		}
		if !s.meta(w, r, q.RPCMeta) {
			return
		}
		if q.ActorUID != uid {
			fail(w, http.StatusBadRequest, errors.New("sandbox path and RPC actor mismatch"))
			return
		}
		s.operation(w, q.RPCMeta, q, func() (any, error) {
			var snap core.Snapshot
			if q.LocalSnapshot != nil {
				snap = *q.LocalSnapshot
			}
			stages := map[string]int64{}
			localReady := snap.CheckpointPath != "" && snap.SubvolPath != ""
			if localReady {
				if _, e := os.Stat(snap.CheckpointPath); e != nil {
					localReady = false
				} else if _, e := os.Stat(snap.SubvolPath); e != nil {
					localReady = false
				}
			}
			needRemote := q.RemoteKey != "" && !localReady
			var tempSub, tempCP string
			if needRemote {
				if s.cfg.ObjStore == nil {
					return nil, errors.New("remote restore requires objstore")
				}
				tDL := time.Now()
				cp := filepath.Join(s.cfg.CheckpointRoot, "remote-"+uid+"-"+q.OperationID)
				sub := filepath.Join(s.cfg.BtrfsRoot, "snapshots", "remote-"+uid+"-"+q.OperationID)
				if err := CreateSubvolume(r.Context(), sub); err != nil {
					return nil, err
				}
				tempSub, tempCP = sub, cp
				defer func() {
					cleanupCtx := context.WithoutCancel(r.Context())
					if tempSub != "" {
						_ = DeleteSubvolume(cleanupCtx, tempSub)
					}
					if tempCP != "" {
						_ = os.RemoveAll(tempCP)
					}
				}()
				if _, _, err := s.cfg.ObjStore.DownloadAndUnpack(r.Context(), q.RemoteBucket, q.RemoteKey, s.cfg.RuntimeFingerprint, q.RemoteBundleSHA256, cp, sub); err != nil {
					return nil, err
				}
				stages["s3_download_unpack_ms"] = time.Since(tDL).Milliseconds()
				snap.CheckpointPath = cp
				snap.SubvolPath = sub
				snap.WorkspaceHash = ""
				snap.RuntimeFingerprint = s.cfg.RuntimeFingerprint
			}
			tEgress := time.Now()
			adminURL, err := s.ensureEgress(r.Context(), uid, q.Spec.UDSPath)
			if err != nil {
				return nil, err
			}
			stages["egress_ready_ms"] = time.Since(tEgress).Milliseconds()
			tRestore := time.Now()
			h, err := s.cfg.Driver.Restore(r.Context(), snap, q.Spec)
			if err != nil {
				s.stopEgress(uid)
				return nil, err
			}
			stages["runsc_restore_ms"] = time.Since(tRestore).Milliseconds()
			h.EgressAdminURL = adminURL
			if adminURL != "" {
				_ = UndrainEgressAdmin(r.Context(), adminURL)
			}
			s.mu.Lock()
			s.epochs[uid] = q.Epoch
			s.handles[uid] = h
			s.mu.Unlock()
			return RestoreResp{Handle: h, UsedRemote: needRemote, StageMs: stages}, nil
		})
	case "destroy":
		var q PermanentDestroyReq
		if decodeBody(r, &q) != nil {
			fail(w, 400, errors.New("bad request"))
			return
		}
		if !s.meta(w, r, q.RPCMeta) {
			return
		}
		if q.ActorUID != uid {
			fail(w, http.StatusBadRequest, errors.New("sandbox path and RPC actor mismatch"))
			return
		}
		if _, err := core.ParseUUID(uid); err != nil {
			fail(w, http.StatusBadRequest, errors.New("invalid actor UID"))
			return
		}
		s.mu.Lock()
		h, ok := s.handles[uid]
		s.mu.Unlock()
		if !ok {
			var list []ObservedSandbox
			var err error
			if d, yes := s.cfg.Driver.(*RunscDriver); yes {
				list, err = d.List(r.Context())
			}
			if err != nil {
				fail(w, 500, err)
				return
			}
			for _, o := range list {
				if o.ContainerID == uid {
					h = core.SandboxHandle{ContainerID: uid, UDSPath: filepath.Join(s.cfg.UDSRoot, uid, "egress.sock")}
					ok = true
					break
				}
			}
		}
		if ok && s.cfg.Driver != nil {
			if err := s.cfg.Driver.Destroy(r.Context(), h); err != nil {
				fail(w, 500, err)
				return
			}
		}
		if _, yes := s.cfg.Driver.(*RunscDriver); yes && (q.Permanent || !ok) {
			workspace := h.WorkspacePath
			if workspace == "" {
				workspace = filepath.Join(s.cfg.BtrfsRoot, "workspaces", uid)
			}
			if err := DeleteSubvolume(r.Context(), workspace); err != nil {
				fail(w, 500, err)
				return
			}
		}
		s.mu.Lock()
		delete(s.handles, uid)
		s.epochs[uid] = q.Epoch
		s.mu.Unlock()
		s.stopEgress(uid)
		_ = os.RemoveAll(filepath.Join(s.cfg.UDSRoot, uid))
		if q.Permanent {
			if err := os.RemoveAll(filepath.Join(s.cfg.RepositoryRoot, uid)); err != nil {
				fail(w, 500, err)
				return
			}
			s.mu.Lock()
			s.destroyed[uid] = time.Now()
			s.mu.Unlock()
			if err := s.reapSnapshots(uid, ""); err != nil {
				fail(w, 500, err)
				return
			}
		}
		write(w, 200, map[string]bool{"ok": true})
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) ensureEgress(ctx context.Context, uid, udsPath string) (string, error) {
	if s.cfg.EgressBin == "" {
		return "", nil
	}
	s.mu.Lock()
	if ep := s.egresses[uid]; ep.alive() {
		u := ep.adminURL
		s.mu.Unlock()
		return u, nil
	}
	delete(s.egresses, uid)
	s.mu.Unlock()
	if udsPath == "" {
		udsPath = filepath.Join(s.cfg.UDSRoot, uid, "egress.sock")
	}
	udsDir := filepath.Dir(udsPath)
	if err := os.MkdirAll(udsDir, 0700); err != nil {
		return "", err
	}
	if os.Geteuid() == 0 {
		if err := os.Chown(udsDir, s.cfg.UDSUID, s.cfg.UDSUID); err != nil {
			return "", err
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	adminAddr := ln.Addr().String()
	_ = ln.Close()
	args := []string{"-mode=egress", "-uds-path=" + udsPath, "-uds-uid=" + strconv.Itoa(s.cfg.UDSUID), "-admin-listen=" + adminAddr, "-pg-dsn=" + s.cfg.PGDSN, "-cap-secret=" + s.cfg.CapSecret}
	if s.cfg.EgressPolicyFile != "" {
		args = append(args, "-egress-policy="+s.cfg.EgressPolicyFile)
	}
	if s.cfg.VaultFile != "" {
		args = append(args, "-vault-file="+s.cfg.VaultFile)
	}
	if s.cfg.AllowLoopbackUpstream {
		args = append(args, "-allow-loopback-upstream")
	}
	_ = os.Remove(udsPath)
	cmd := exec.Command(s.cfg.EgressBin, args...)
	setEgressProcAttr(cmd)
	if err := cmd.Start(); err != nil {
		return "", err
	}
	done := make(chan struct{})
	adminURL := "http://" + adminAddr
	ep := &egressProc{cmd: cmd, adminURL: adminURL, done: done}
	go func() {
		_ = cmd.Wait()
		close(done)
		s.mu.Lock()
		wantPath := s.desiredEgress[uid]
		stillCurrent := s.egresses[uid] == ep
		s.mu.Unlock()
		if wantPath == udsPath && stillCurrent {
			slog.Warn("managed egress exited unexpectedly; respawning", "actor", uid)
			time.Sleep(100 * time.Millisecond)
			if newURL, err := s.ensureEgress(context.Background(), uid, udsPath); err == nil {
				s.mu.Lock()
				if h, ok := s.handles[uid]; ok {
					h.EgressAdminURL = newURL
					s.handles[uid] = h
				}
				s.mu.Unlock()
			} else {
				slog.Error("managed egress respawn failed", "actor", uid, "error", err)
			}
		}
	}()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-done:
			return "", errors.New("managed egress exited before healthz")
		default:
		}
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, adminURL+"/admin/healthz", nil)
		if res, err := http.DefaultClient.Do(req); err == nil {
			res.Body.Close()
			if res.StatusCode == 200 {
				s.mu.Lock()
				s.egresses[uid] = ep
				s.desiredEgress[uid] = udsPath
				s.mu.Unlock()
				return adminURL, nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	_ = cmd.Process.Kill()
	<-done
	return "", errors.New("managed egress failed healthz")
}

func (s *Server) stopEgress(uid string) {
	s.mu.Lock()
	delete(s.desiredEgress, uid)
	ep := s.egresses[uid]
	delete(s.egresses, uid)
	s.mu.Unlock()
	if ep != nil && ep.cmd != nil && ep.cmd.Process != nil {
		if ep.alive() {
			_ = ep.cmd.Process.Kill()
		}
		if ep.done != nil {
			<-ep.done
		}
	}
}

func (s *Server) meta(w http.ResponseWriter, r *http.Request, m RPCMeta) bool {
	code, err := ValidateMeta(r, m, s.cfg.Incarnation)
	if err != nil {
		fail(w, code, err)
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.Epoch < s.epochs[m.ActorUID] {
		fail(w, 409, core.ErrEpochStale)
		return false
	}
	return true
}

func (s *Server) operation(w http.ResponseWriter, m RPCMeta, v any, fn func() (any, error)) {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	digest := hex.EncodeToString(sum[:])
	path := filepath.Join(s.cfg.OpsDir, filepath.Base(m.OperationID)+".json")
	s.opMu.Lock()
	if flight := s.inFlight[path]; flight != nil {
		s.opMu.Unlock()
		if flight.digest != digest {
			fail(w, 409, core.ErrOperationReuse)
			return
		}
		<-flight.done
		writeOp(w, flight.record)
		return
	}
	if err := os.MkdirAll(s.cfg.OpsDir, 0700); err != nil {
		s.opMu.Unlock()
		fail(w, 500, err)
		return
	}
	if raw, err := os.ReadFile(path); err == nil {
		var old opRecord
		if err := json.Unmarshal(raw, &old); err != nil {
			s.opMu.Unlock()
			fail(w, 500, err)
			return
		}
		info, statErr := os.Stat(path)
		if statErr != nil {
			s.opMu.Unlock()
			fail(w, 500, statErr)
			return
		}
		if !s.markerExpired(old.CompletedAt, info.ModTime(), time.Now()) {
			s.opMu.Unlock()
			if old.Digest != digest {
				fail(w, 409, core.ErrOperationReuse)
				return
			}
			writeOp(w, old)
			return
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		s.opMu.Unlock()
		fail(w, 500, err)
		return
	}
	record := opRecord{markerMeta: operationMeta(m, v), Digest: digest}
	flight := &opFlight{digest: digest, record: record, done: make(chan struct{})}
	s.inFlight[path] = flight
	s.opMu.Unlock()
	defer func() {
		s.opMu.Lock()
		flight.record = record
		delete(s.inFlight, path)
		close(flight.done)
		s.opMu.Unlock()
	}()
	// A crash after fn's side effect and before writeDurable can repeat the side
	// effect on retry. Markers cache successful responses within OpsRetention.
	// Runtime side effects and marker writes have separate commit points.
	result, err := fn()
	record.Status = 200
	if err != nil {
		status := 500
		if errors.Is(err, core.ErrEpochStale) || errors.Is(err, core.ErrWorkerStale) || errors.Is(err, core.ErrAmbiguousHalt) || errors.Is(err, core.ErrFingerprintMismatch) {
			status = 409
		} else if errors.Is(err, ErrInsufficientStorage) {
			status = http.StatusInsufficientStorage
		} else if errors.Is(err, os.ErrNotExist) {
			status = 404
		}
		record.Status = status
		record.Body, _ = json.Marshal(map[string]string{"error": err.Error()})
		writeOp(w, record)
		return
	}
	record.Body, _ = json.Marshal(result)
	record.CompletedAt = time.Now()
	data, _ := json.Marshal(record)
	err = writeDurable(path, data)
	if err != nil {
		record.Status = 500
		record.Body, _ = json.Marshal(map[string]string{"error": err.Error()})
		writeOp(w, record)
		return
	}
	writeOp(w, record)
}

func writeOp(w http.ResponseWriter, record opRecord) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(record.Status)
	_, _ = w.Write(record.Body)
}

func (s *Server) workerRow() (store.WorkerRow, error) {
	inc, err := core.ParseUUID(s.cfg.Incarnation)
	if err != nil {
		return store.WorkerRow{}, fmt.Errorf("invalid worker incarnation UUID: %w", err)
	}
	return store.WorkerRow{
		WorkerID:           s.cfg.WorkerID,
		Endpoint:           s.cfg.Endpoint,
		Incarnation:        inc,
		RuntimeFingerprint: s.cfg.RuntimeFingerprint,
		State:              "READY",
		Capabilities:       json.RawMessage(`{}`),
		LeaseExpiresAt:     time.Now().Add(15 * time.Second),
	}, nil
}

func (s *Server) heartbeat(ctx context.Context) error {
	row, err := s.workerRow()
	if err != nil {
		return err
	}
	return s.cfg.Store.UpsertWorker(ctx, row)
}

func (s *Server) RunHeartbeat(ctx context.Context) error {
	if s.cfg.Store == nil {
		return nil
	}
	beat := func() {
		err := s.heartbeat(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Error("worker heartbeat failed", "worker", s.cfg.WorkerID, "error", err)
		}
	}
	beat()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			beat()
		}
	}
}

func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, err error) {
	write(w, status, map[string]string{"error": err.Error()})
}

func writeDurable(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err == nil {
		_, err = f.Write(data)
		if err == nil {
			err = f.Sync()
		}
		err = errors.Join(err, f.Close())
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

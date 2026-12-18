package worker

import (
	"aegisplane/internal/core"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

const (
	HeaderOperationID       = "X-Aegis-Operation-ID"
	HeaderActorUID          = "X-Aegis-Actor-UID"
	HeaderEpoch             = "X-Aegis-Epoch"
	HeaderWorkerIncarnation = "X-Aegis-Worker-Incarnation"
	HeaderDeadlineUnixNano  = "X-Aegis-Deadline-Unix-Nano"
)

var ErrInsufficientStorage = errors.New("worker storage has less than 2 GiB free")

type RPCMeta struct {
	OperationID       string `json:"op_id"`
	ActorUID          string `json:"actor_uid"`
	Epoch             uint64 `json:"epoch"`
	WorkerIncarnation string `json:"worker_incarnation"`
	DeadlineUnixNano  int64  `json:"deadline_unix_nano"`
}

type RPCStatusError struct {
	Status int
	Body   string
}

func (e *RPCStatusError) Error() string {
	return fmt.Sprintf("worker RPC HTTP %d: %s", e.Status, e.Body)
}

func ValidateMeta(r *http.Request, m RPCMeta, inc string) (int, error) {
	if m.Epoch == 0 {
		return 400, errors.New("RPC epoch must be positive")
	}
	for _, p := range [][2]string{
		{HeaderOperationID, m.OperationID},
		{HeaderActorUID, m.ActorUID},
		{HeaderEpoch, strconv.FormatUint(m.Epoch, 10)},
		{HeaderWorkerIncarnation, m.WorkerIncarnation},
	} {
		if p[1] == "" || r.Header.Get(p[0]) != p[1] {
			return 400, errors.New("RPC header/body mismatch")
		}
	}
	if dl := r.Header.Get(HeaderDeadlineUnixNano); m.DeadlineUnixNano > 0 {
		if dl != strconv.FormatInt(m.DeadlineUnixNano, 10) {
			return 400, errors.New("RPC deadline header/body mismatch")
		}
		if time.Now().UnixNano() > m.DeadlineUnixNano {
			return 504, context.DeadlineExceeded
		}
	} else if dl != "" && dl != "0" {
		return 400, errors.New("RPC deadline header/body mismatch")
	}
	if m.WorkerIncarnation != inc {
		return 409, core.ErrWorkerStale
	}
	return 200, nil
}

type WorkerInfo struct {
	WorkerID           string `json:"worker_id"`
	Endpoint           string `json:"endpoint"`
	Incarnation        string `json:"incarnation"`
	RuntimeFingerprint string `json:"runtime_fingerprint"`
	MemoryBytes        uint64 `json:"memory_bytes"`
	DiskBytes          uint64 `json:"disk_bytes"`
}
type ObservedSandbox struct {
	Epoch             uint64 `json:"epoch"`
	WorkerIncarnation string `json:"worker_incarnation"`
	ActorUID          string `json:"actor_uid"`
	ContainerID       string `json:"container_id"`
	PID               int    `json:"pid"`
	State             string `json:"state"`
	EgressAdminURL    string `json:"egress_admin_url,omitempty"`
}
type StartReq struct {
	RPCMeta
	Spec core.SandboxSpec `json:"spec"`
}
type StartResp struct {
	Handle core.SandboxHandle `json:"handle"`
}
type ExecReq struct {
	RPCMeta
	Request core.ExecRequest `json:"request"`
}
type ExecResp struct {
	Result core.ExecResult `json:"result"`
}
type ForkReq struct {
	RPCMeta
	Snapshot core.Snapshot      `json:"snapshot"`
	Specs    []core.SandboxSpec `json:"specs"`
}
type ForkResp struct {
	Handles []core.SandboxHandle `json:"handles"`
}
type SuspendReq struct {
	RPCMeta
	Directory    core.CheckpointDir `json:"directory"`
	UploadRemote bool               `json:"upload_remote"`
}
type SuspendResp struct {
	Snapshot           core.Snapshot    `json:"snapshot"`
	RemoteBucket       string           `json:"remote_bucket,omitempty"`
	RemoteKey          string           `json:"remote_key,omitempty"`
	RemoteETag         string           `json:"remote_etag,omitempty"`
	RemoteBundleURI    string           `json:"remote_bundle_uri,omitempty"`
	RemoteBundleSHA256 string           `json:"remote_bundle_sha256,omitempty"`
	StageMs            map[string]int64 `json:"stage_ms,omitempty"`
}
type RestoreReq struct {
	RPCMeta
	Spec               core.SandboxSpec `json:"spec"`
	LocalSnapshot      *core.Snapshot   `json:"local_snapshot,omitempty"`
	RemoteBucket       string           `json:"remote_bucket,omitempty"`
	RemoteKey          string           `json:"remote_key,omitempty"`
	RemoteBundleSHA256 string           `json:"remote_bundle_sha256,omitempty"`
}
type RestoreResp struct {
	Handle     core.SandboxHandle `json:"handle"`
	UsedRemote bool               `json:"used_remote,omitempty"`
	StageMs    map[string]int64   `json:"stage_ms,omitempty"`
}
type DestroyReq struct{ RPCMeta }
type PermanentDestroyReq struct {
	RPCMeta
	Permanent bool `json:"permanent"`
}
type GCLocalReq struct {
	SubvolPath     string `json:"subvol_path,omitempty"`
	CheckpointPath string `json:"checkpoint_path,omitempty"`
}

func DrainEgressAdmin(ctx context.Context, adminURL string, timeout time.Duration) error {
	u := adminURL + "/admin/drain?timeout_ms=" + strconv.FormatInt(timeout.Milliseconds(), 10)
	return postAdmin(ctx, u)
}
func UndrainEgressAdmin(ctx context.Context, adminURL string) error {
	return postAdmin(ctx, adminURL+"/admin/undrain")
}
func postAdmin(ctx context.Context, u string) error {
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, u, nil)
	if e != nil {
		return e
	}
	res, e := http.DefaultClient.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("egress admin: %s", res.Status)
	}
	return nil
}
func decodeBody(r *http.Request, v any) error { return json.NewDecoder(r.Body).Decode(v) }

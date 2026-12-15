package worker

import (
	"aegisplane/internal/core"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type testDriver struct {
	calls      atomic.Int32
	suspendErr error
}

func (d *testDriver) Start(_ context.Context, s core.SandboxSpec) (core.SandboxHandle, error) {
	d.calls.Add(1)
	return core.SandboxHandle{ActorUID: s.ActorUID, ContainerID: "c"}, nil
}
func (d *testDriver) Suspend(context.Context, core.SandboxHandle, core.CheckpointDir) (core.Snapshot, error) {
	return core.Snapshot{}, d.suspendErr
}
func (d *testDriver) Restore(context.Context, core.Snapshot, core.SandboxSpec) (core.SandboxHandle, error) {
	return core.SandboxHandle{}, nil
}
func (d *testDriver) Fork(_ context.Context, _ core.Snapshot, specs []core.SandboxSpec) ([]core.SandboxHandle, error) {
	out := make([]core.SandboxHandle, len(specs))
	for i, sp := range specs {
		out[i] = core.SandboxHandle{ActorUID: sp.ActorUID, TenantID: sp.TenantID, ContainerID: sp.ActorUID.String(), InitPID: 100 + i}
	}
	return out, nil
}
func (d *testDriver) Destroy(context.Context, core.SandboxHandle) error { return nil }
func (d *testDriver) Exec(context.Context, core.SandboxHandle, core.ExecRequest) (core.ExecResult, error) {
	return core.ExecResult{}, nil
}
func TestValidateMetaHeaders(t *testing.T) {
	m := RPCMeta{OperationID: "o", ActorUID: "a", Epoch: 1, WorkerIncarnation: "i"}
	r := httptest.NewRequest("POST", "/", nil)
	if c, _ := ValidateMeta(r, m, "i"); c != 400 {
		t.Fatal(c)
	}
	r.Header.Set(HeaderOperationID, "o")
	r.Header.Set(HeaderActorUID, "a")
	r.Header.Set(HeaderEpoch, "1")
	r.Header.Set(HeaderWorkerIncarnation, "i")
	if c, _ := ValidateMeta(r, m, "other"); c != 409 {
		t.Fatal(c)
	}
}
func TestStartIdempotencyAndReuse(t *testing.T) {
	d := new(testDriver)
	s := NewServer(ServerConfig{Incarnation: "i", OpsDir: filepath.Join(t.TempDir(), "ops"), Driver: d})
	m := RPCMeta{OperationID: "op", ActorUID: "actor", Epoch: 1, WorkerIncarnation: "i"}
	q := StartReq{RPCMeta: m, Spec: core.SandboxSpec{}}
	call := func(q StartReq) int {
		b, _ := json.Marshal(q)
		r := httptest.NewRequest("POST", "/v1/sandboxes/start", bytesReader(b))
		setMeta(r, m)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		return w.Code
	}
	if c := call(q); c != 200 {
		t.Fatal(c)
	}
	if c := call(q); c != 200 {
		t.Fatal(c)
	}
	if d.calls.Load() != 1 {
		t.Fatal(d.calls.Load())
	}
	q.Spec.MemoryMB = 3
	if c := call(q); c != 409 {
		t.Fatal(c)
	}
}
func TestStaleEpoch(t *testing.T) {
	d := new(testDriver)
	s := NewServer(ServerConfig{Incarnation: "i", OpsDir: t.TempDir(), Driver: d})
	s.epochs["a"] = 4
	m := RPCMeta{OperationID: "x", ActorUID: "a", Epoch: 3, WorkerIncarnation: "i"}
	b, _ := json.Marshal(StartReq{RPCMeta: m})
	r := httptest.NewRequest("POST", "/v1/sandboxes/start", bytesReader(b))
	setMeta(r, m)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 409 {
		t.Fatal(w.Code)
	}
}

func TestSuspendBlockedByInProgressOpaque(t *testing.T) {
	d := new(testDriver)
	s := NewServer(ServerConfig{Incarnation: "i", OpsDir: t.TempDir(), Driver: d})
	uid := core.NewActorUID()
	s.handles[uid.String()] = core.SandboxHandle{TenantID: "t", ActorUID: uid, ContainerID: uid.String()}
	s.countOpaque = func(context.Context, core.TenantID, core.ActorUID, core.Epoch) (int, error) { return 1, nil }
	m := RPCMeta{OperationID: "op-susp", ActorUID: uid.String(), Epoch: 1, WorkerIncarnation: "i"}
	b, _ := json.Marshal(SuspendReq{RPCMeta: m})
	r := httptest.NewRequest("POST", "/v1/sandboxes/"+uid.String()+"/suspend", bytesReader(b))
	setMeta(r, m)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 409 {
		t.Fatalf("expected 409 when opaque in progress, got %d (%s)", w.Code, w.Body.String())
	}
}

func TestForkResetsBranchEpochAndObserve(t *testing.T) {
	d := new(testDriver)
	s := NewServer(ServerConfig{Incarnation: "i", OpsDir: t.TempDir(), Driver: d})
	parent, b1, b2 := core.NewActorUID(), core.NewActorUID(), core.NewActorUID()
	m := RPCMeta{OperationID: "op-fork", ActorUID: parent.String(), Epoch: 5, WorkerIncarnation: "i"}
	b, _ := json.Marshal(ForkReq{RPCMeta: m, Specs: []core.SandboxSpec{{ActorUID: b1}, {ActorUID: b2}}})
	r := httptest.NewRequest("POST", "/v1/sandboxes/fork", bytesReader(b))
	setMeta(r, m)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("fork failed: %d %s", w.Code, w.Body.String())
	}
	// Observe branch via GET /v1/sandboxes/{uid} must report Epoch == 1 (not parent's 5).
	obsReq := httptest.NewRequest("GET", "/v1/sandboxes/"+b1.String(), nil)
	obsW := httptest.NewRecorder()
	s.Handler().ServeHTTP(obsW, obsReq)
	if obsW.Code != 200 {
		t.Fatalf("inspect failed: %d %s", obsW.Code, obsW.Body.String())
	}
	var obs ObservedSandbox
	if err := json.Unmarshal(obsW.Body.Bytes(), &obs); err != nil || obs.Epoch != 1 {
		t.Fatalf("expected branch epoch 1, got %+v err=%v", obs, err)
	}
	// Exec on branch at Epoch 1 must succeed (no ErrEpochStale).
	em := RPCMeta{OperationID: "op-exec", ActorUID: b1.String(), Epoch: 1, WorkerIncarnation: "i"}
	eb, _ := json.Marshal(ExecReq{RPCMeta: em, Request: core.ExecRequest{Argv: []string{"true"}}})
	er := httptest.NewRequest("POST", "/v1/sandboxes/"+b1.String()+"/exec", bytesReader(eb))
	setMeta(er, em)
	ew := httptest.NewRecorder()
	s.Handler().ServeHTTP(ew, er)
	if ew.Code != 200 {
		t.Fatalf("branch exec at epoch 1 failed: %d %s", ew.Code, ew.Body.String())
	}
}

func TestEgressProcReapingOnKill(t *testing.T) {
	cmd := exec.Command("/bin/sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(done)
	}()
	ep := &egressProc{cmd: cmd, adminURL: "http://127.0.0.1:1", done: done}
	if !ep.alive() {
		t.Fatal("expected running child to be alive")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("killed child was not reaped")
	}
	if ep.alive() {
		t.Fatal("expected killed child to report not alive")
	}
}

func TestSuspendUndrainsOnDriverError(t *testing.T) {
	var drained, undrained atomic.Int32
	adminSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/drain":
			drained.Add(1)
		case "/admin/undrain":
			undrained.Add(1)
		}
		w.WriteHeader(200)
	}))
	defer adminSrv.Close()
	d := &testDriver{suspendErr: errors.New("checkpoint failed")}
	s := NewServer(ServerConfig{Incarnation: "i", OpsDir: t.TempDir(), Driver: d})
	uid := core.NewActorUID()
	s.handles[uid.String()] = core.SandboxHandle{TenantID: "t", ActorUID: uid, ContainerID: uid.String(), EgressAdminURL: adminSrv.URL}
	m := RPCMeta{OperationID: "op-susp-err", ActorUID: uid.String(), Epoch: 1, WorkerIncarnation: "i"}
	b, _ := json.Marshal(SuspendReq{RPCMeta: m})
	r := httptest.NewRequest("POST", "/v1/sandboxes/"+uid.String()+"/suspend", bytesReader(b))
	setMeta(r, m)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 500 || drained.Load() != 1 || undrained.Load() != 1 {
		t.Fatalf("expected 500 with drain=1 undrain=1, got code=%d drain=%d undrain=%d", w.Code, drained.Load(), undrained.Load())
	}
}
func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
func setMeta(r *http.Request, m RPCMeta) {
	r.Header.Set(HeaderOperationID, m.OperationID)
	r.Header.Set(HeaderActorUID, m.ActorUID)
	r.Header.Set(HeaderEpoch, strconv.FormatUint(m.Epoch, 10))
	r.Header.Set(HeaderWorkerIncarnation, m.WorkerIncarnation)
	r.Header.Set(HeaderDeadlineUnixNano, strconv.FormatInt(m.DeadlineUnixNano, 10))
}

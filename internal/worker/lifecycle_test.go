package worker

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/store"
)

func TestOperationConcurrentReplayAndRetention(t *testing.T) {
	dir := t.TempDir()
	s := NewServer(ServerConfig{OpsDir: dir})
	m := RPCMeta{OperationID: "op", ActorUID: "actor"}
	q := StartReq{RPCMeta: m}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	fn := func() (any, error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
		return "ok", nil
	}
	var wg sync.WaitGroup
	responses := [2]*httptest.ResponseRecorder{httptest.NewRecorder(), httptest.NewRecorder()}
	wg.Add(1)
	go func() { defer wg.Done(); s.operation(responses[0], m, q, fn) }()
	<-entered
	wg.Add(1)
	duplicateDone := make(chan struct{})
	go func() {
		defer wg.Done()
		s.operation(responses[1], m, q, fn)
		close(duplicateDone)
	}()
	select {
	case <-duplicateDone:
		t.Fatal("duplicate returned before the original completed")
	case <-time.After(20 * time.Millisecond):
	}
	if err := s.GCMarkers(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	conflict := httptest.NewRecorder()
	s.operation(conflict, m, "different request", fn)
	if conflict.Code != 409 {
		t.Fatal(conflict.Code)
	}
	close(release)
	wg.Wait()
	if calls.Load() != 1 || responses[0].Code != 200 || responses[0].Body.String() != responses[1].Body.String() {
		t.Fatalf("calls=%d responses=%v", calls.Load(), responses)
	}
	// Restart preserves replay, including legacy records without metadata.
	path := filepath.Join(dir, "op.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var legacy map[string]any
	if err := json.Unmarshal(raw, &legacy); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"actor_uid", "kind", "created_at", "completed_at", "manifest_id"} {
		delete(legacy, key)
	}
	raw, _ = json.Marshal(legacy)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	s = NewServer(ServerConfig{OpsDir: dir})
	s.operation(httptest.NewRecorder(), m, q, fn)
	if calls.Load() != 1 {
		t.Fatal("restart replay executed side effect")
	}
	if err := s.GCMarkers(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	s.operation(httptest.NewRecorder(), m, q, fn)
	if calls.Load() != 2 {
		t.Fatal("expired operation did not execute")
	}
}

func TestOperationMarkerWriteFailureLeavesCrashWindow(t *testing.T) {
	dir := t.TempDir()
	s := NewServer(ServerConfig{OpsDir: dir})
	m := RPCMeta{OperationID: "op"}
	path := filepath.Join(dir, "op.json")
	calls := 0
	fn := func() (any, error) {
		calls++
		// Simulate marker persistence failing after the side effect.
		if calls == 1 {
			return nil, os.Mkdir(path, 0700)
		}
		return "ok", nil
	}
	w := httptest.NewRecorder()
	s.operation(w, m, m, fn)
	if w.Code != 500 {
		t.Fatal(w.Code)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	s.operation(w, m, m, fn)
	if w.Code != 200 || calls != 2 {
		t.Fatalf("code=%d side effects=%d", w.Code, calls)
	}
}

func TestSnapshotMarkerCollection(t *testing.T) {
	s := NewServer(ServerConfig{OpsDir: t.TempDir()})
	uid := core.NewActorUID()
	checkpoint := t.TempDir()
	path := filepath.Join(s.cfg.OpsDir, "snapshot-legacy.json")
	raw, _ := json.Marshal(core.Snapshot{ActorUID: uid, CheckpointPath: checkpoint})
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	s.inFlight["op"] = &opFlight{record: opRecord{markerMeta: markerMeta{ActorUID: uid.String()}}}
	if err := s.GCMarkers(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("collected in-flight snapshot", err)
	}
	delete(s.inFlight, "op")
	if err := s.reapSnapshots("", checkpoint); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("snapshot marker retained", err)
	}
	if _, err := os.Stat(checkpoint); err != nil {
		t.Fatal("marker GC deleted manifest data", err)
	}
	for _, permanent := range []bool{false, true} {
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		var err error
		if permanent {
			err = s.reapSnapshots(uid.String(), "")
		} else {
			err = s.GCMarkers(time.Now().Add(time.Hour))
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("snapshot marker retained", err)
		}
	}
	s.epochs[uid.String()] = 3
	s.destroyed[uid.String()] = time.Now()
	if err := s.GCMarkers(time.Now()); err != nil {
		t.Fatal(err)
	}
	if s.epochs[uid.String()] != 3 {
		t.Fatal("destroy fencing expired inside the retry window")
	}
	if err := s.GCMarkers(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if len(s.epochs) != 0 || len(s.destroyed) != 0 {
		t.Fatal("destroy fencing retained after the retry window")
	}
}

type restartDriver struct {
	testDriver
	live ObservedSandbox
	used core.SandboxHandle
}

func (d *restartDriver) List(context.Context) ([]ObservedSandbox, error) {
	return []ObservedSandbox{d.live}, nil
}

func (d *restartDriver) Exec(_ context.Context, h core.SandboxHandle, _ core.ExecRequest) (core.ExecResult, error) {
	d.used = h
	return core.ExecResult{}, nil
}

func TestRecoverHandlesAfterRestart(t *testing.T) {
	uid := core.NewActorUID()
	d := &restartDriver{live: ObservedSandbox{ContainerID: uid.String(), PID: 42, State: "running"}}
	s := NewServer(ServerConfig{Incarnation: "i", Driver: d, OpsDir: t.TempDir(), RuntimeFingerprint: "fp"})
	workspace := t.TempDir()
	row := store.SandboxHandleRow{ActorUID: uid, TenantID: "personal", ContainerID: uid.String(), InitPID: 42, Epoch: 3, WorkspacePath: workspace}
	if err := s.recoverHandles(context.Background(), []store.SandboxHandleRow{row}); err != nil {
		t.Fatal(err)
	}
	m := RPCMeta{OperationID: "exec", ActorUID: uid.String(), Epoch: 3, WorkerIncarnation: "i"}
	b, _ := json.Marshal(ExecReq{RPCMeta: m, Request: core.ExecRequest{Argv: []string{"true"}}})
	r := httptest.NewRequest("POST", "/v1/sandboxes/"+uid.String()+"/exec", bytesReader(b))
	setMeta(r, m)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 200 || d.used.WorkspacePath != workspace || d.used.TenantID != "personal" || s.epochs[uid.String()] != 3 {
		t.Fatalf("code=%d recovered=%+v", w.Code, d.used)
	}
	worktree := filepath.Join(workspace, "repo")
	if err := os.Mkdir(worktree, 0700); err != nil {
		t.Fatal(err)
	}
	if err := createBaseline(context.Background(), worktree, filepath.Join(s.cfg.RepositoryRoot, uid.String())); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(worktree, "nonce.txt"), []byte("preserved"), 0600); err != nil {
		t.Fatal(err)
	}
	r = httptest.NewRequest("GET", "/v1/sandboxes/"+uid.String()+"/diff", nil)
	setMeta(r, m)
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "preserved") {
		t.Fatalf("recovered diff: %d %s", w.Code, w.Body.String())
	}
	m.OperationID = "suspend"
	b, _ = json.Marshal(SuspendReq{RPCMeta: m})
	r = httptest.NewRequest("POST", "/v1/sandboxes/"+uid.String()+"/suspend", bytesReader(b))
	setMeta(r, m)
	w = httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("recovered suspend: %d %s", w.Code, w.Body.String())
	}
	// A reused container ID with a different host PID must stay fenced.
	s = NewServer(ServerConfig{Driver: d})
	row.InitPID++
	if err := s.recoverHandles(context.Background(), []store.SandboxHandleRow{row}); err != nil {
		t.Fatal(err)
	}
	if len(s.handles) != 0 {
		t.Fatal("adopted mismatched PID")
	}
}

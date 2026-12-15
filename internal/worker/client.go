package worker

import (
	"aegisplane/internal/core"
	"aegisplane/internal/obs"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func (c *Client) call(ctx context.Context, method, path string, meta RPCMeta, in, out any) error {
	b, e := json.Marshal(in)
	if e != nil {
		return e
	}
	req, e := http.NewRequestWithContext(ctx, method, c.BaseURL+path, bytes.NewReader(b))
	if e != nil {
		return e
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderOperationID, meta.OperationID)
	req.Header.Set(HeaderActorUID, meta.ActorUID)
	req.Header.Set(HeaderEpoch, strconv.FormatUint(meta.Epoch, 10))
	req.Header.Set(HeaderWorkerIncarnation, meta.WorkerIncarnation)
	req.Header.Set(HeaderDeadlineUnixNano, strconv.FormatInt(meta.DeadlineUnixNano, 10))
	obs.InjectTraceparent(ctx, req.Header)
	h := c.HTTP
	if h == nil {
		h = http.DefaultClient
	}
	res, e := h.Do(req)
	if e != nil {
		return e
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		msg := strings.TrimSpace(string(raw))
		if res.StatusCode == http.StatusConflict {
			if strings.Contains(msg, core.ErrAmbiguousHalt.Error()) {
				return fmt.Errorf("%w: %s", core.ErrAmbiguousHalt, msg)
			}
			if strings.Contains(msg, core.ErrWorkerStale.Error()) {
				return fmt.Errorf("%w: %s", core.ErrWorkerStale, msg)
			}
		}
		if msg != "" {
			return fmt.Errorf("worker RPC %s: %s", res.Status, msg)
		}
		return fmt.Errorf("worker RPC: %s", res.Status)
	}
	if out != nil {
		return json.NewDecoder(res.Body).Decode(out)
	}
	return nil
}
func (c *Client) Health(ctx context.Context) error {
	return c.call(ctx, "GET", "/healthz", RPCMeta{}, nil, nil)
}
func (c *Client) Info(ctx context.Context) (WorkerInfo, error) {
	var v WorkerInfo
	e := c.call(ctx, "GET", "/v1/worker", RPCMeta{}, nil, &v)
	return v, e
}
func (c *Client) List(ctx context.Context) ([]ObservedSandbox, error) {
	var v []ObservedSandbox
	e := c.call(ctx, "GET", "/v1/sandboxes", RPCMeta{}, nil, &v)
	return v, e
}
func (c *Client) Inspect(ctx context.Context, uid string) (ObservedSandbox, error) {
	var v ObservedSandbox
	e := c.call(ctx, "GET", "/v1/sandboxes/"+uid, RPCMeta{}, nil, &v)
	return v, e
}
func (c *Client) Start(ctx context.Context, m RPCMeta, s core.SandboxSpec) (core.SandboxHandle, error) {
	var v StartResp
	e := c.call(ctx, "POST", "/v1/sandboxes/start", m, StartReq{RPCMeta: m, Spec: s}, &v)
	return v.Handle, e
}
func (c *Client) Exec(ctx context.Context, m RPCMeta, uid string, q core.ExecRequest) (core.ExecResult, error) {
	var v ExecResp
	e := c.call(ctx, "POST", "/v1/sandboxes/"+uid+"/exec", m, ExecReq{RPCMeta: m, Request: q}, &v)
	return v.Result, e
}
func (c *Client) Fork(ctx context.Context, m RPCMeta, q ForkReq) ([]core.SandboxHandle, error) {
	q.RPCMeta = m
	var v ForkResp
	e := c.call(ctx, "POST", "/v1/sandboxes/fork", m, q, &v)
	return v.Handles, e
}
func (c *Client) Suspend(ctx context.Context, m RPCMeta, uid string, q SuspendReq) (SuspendResp, error) {
	q.RPCMeta = m
	var v SuspendResp
	e := c.call(ctx, "POST", "/v1/sandboxes/"+uid+"/suspend", m, q, &v)
	return v, e
}
func (c *Client) Restore(ctx context.Context, m RPCMeta, uid string, q RestoreReq) (RestoreResp, error) {
	q.RPCMeta = m
	var v RestoreResp
	e := c.call(ctx, "POST", "/v1/sandboxes/"+uid+"/restore", m, q, &v)
	return v, e
}
func (c *Client) Destroy(ctx context.Context, m RPCMeta, uid string) error {
	return c.call(ctx, "POST", "/v1/sandboxes/"+uid+"/destroy", m, DestroyReq{RPCMeta: m}, nil)
}
func (c *Client) GCLocal(ctx context.Context, q GCLocalReq) error {
	return c.call(ctx, "POST", "/v1/gc/local", RPCMeta{}, q, nil)
}

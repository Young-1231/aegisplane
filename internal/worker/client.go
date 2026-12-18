package worker

import (
	"aegisplane/internal/core"
	"aegisplane/internal/obs"
	"aegisplane/internal/repoarchive"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func (c *Client) call(ctx context.Context, method, path string, meta RPCMeta, in, out any) error {
	ctx, cancel := rpcDeadline(ctx, meta)
	defer cancel()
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
	h := c.httpClient(meta)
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
		return &RPCStatusError{Status: res.StatusCode, Body: msg}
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
	return c.DestroyActor(ctx, m, uid, false)
}
func (c *Client) DestroyActor(ctx context.Context, m RPCMeta, uid string, permanent bool) error {
	return c.call(ctx, "POST", "/v1/sandboxes/"+uid+"/destroy", m, PermanentDestroyReq{RPCMeta: m, Permanent: permanent}, nil)
}
func (c *Client) UploadRepository(ctx context.Context, m RPCMeta, uid string, archive io.Reader) (repoarchive.Manifest, error) {
	var response repositoryResponse
	if err := c.repositoryCall(ctx, http.MethodPut, "/v1/sandboxes/"+uid+"/repo", m, archive, &response); err != nil {
		return repoarchive.Manifest{}, err
	}
	return response.Manifest, nil
}
func (c *Client) RepositoryDiff(ctx context.Context, m RPCMeta, uid string) ([]byte, error) {
	var out bytes.Buffer
	err := c.repositoryCall(ctx, http.MethodGet, "/v1/sandboxes/"+uid+"/diff", m, nil, &out)
	return out.Bytes(), err
}
func (c *Client) repositoryCall(ctx context.Context, method, path string, meta RPCMeta, body io.Reader, out any) error {
	ctx, cancel := rpcDeadline(ctx, meta)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set(HeaderOperationID, meta.OperationID)
	req.Header.Set(HeaderActorUID, meta.ActorUID)
	req.Header.Set(HeaderEpoch, strconv.FormatUint(meta.Epoch, 10))
	req.Header.Set(HeaderWorkerIncarnation, meta.WorkerIncarnation)
	req.Header.Set(HeaderDeadlineUnixNano, strconv.FormatInt(meta.DeadlineUnixNano, 10))
	if body != nil {
		req.Header.Set("Content-Type", "application/x-tar")
	}
	obs.InjectTraceparent(ctx, req.Header)
	h := c.httpClient(meta)
	res, err := h.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		raw, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return &RPCStatusError{Status: res.StatusCode, Body: strings.TrimSpace(string(raw))}
	}
	if out == nil {
		return nil
	}
	if writer, ok := out.(io.Writer); ok {
		_, err = io.Copy(writer, res.Body)
		return err
	}
	return json.NewDecoder(res.Body).Decode(out)
}

func (c *Client) httpClient(meta RPCMeta) *http.Client {
	h := c.HTTP
	if h == nil {
		return http.DefaultClient
	}
	if meta.DeadlineUnixNano == 0 || h.Timeout == 0 {
		return h
	}
	copy := *h
	copy.Timeout = 0
	return &copy
}

func rpcDeadline(ctx context.Context, meta RPCMeta) (context.Context, context.CancelFunc) {
	if meta.DeadlineUnixNano == 0 {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, time.Unix(0, meta.DeadlineUnixNano))
}

func (c *Client) GCLocal(ctx context.Context, q GCLocalReq) error {
	return c.call(ctx, "POST", "/v1/gc/local", RPCMeta{}, q, nil)
}

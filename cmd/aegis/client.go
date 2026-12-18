package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"aegisplane/internal/repoarchive"
)

type apiClient struct {
	controlURL string
	routerURL  string
	tenant     string
	http       *http.Client
}

type apiError struct {
	status int
	body   string
}

func (e *apiError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.status, e.body) }

func newAPIClient() *apiClient {
	tenant := os.Getenv("AEGIS_TENANT")
	if tenant == "" {
		tenant = "personal"
	}
	controlURL := os.Getenv("AEGIS_CONTROL_URL")
	if controlURL == "" {
		controlURL = "http://127.0.0.1:8080"
	}
	return &apiClient{controlURL: strings.TrimRight(controlURL, "/"), routerURL: strings.TrimRight(os.Getenv("AEGIS_ROUTER_URL"), "/"), tenant: tenant, http: &http.Client{Timeout: 2 * time.Minute}}
}

func (c *apiClient) request(ctx context.Context, baseURL, method, path string, body io.Reader, contentType string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("X-Aegis-Tenant", c.tenant)
	req.Header.Set("traceparent", newTraceparent())
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		detail, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return &apiError{status: res.StatusCode, body: strings.TrimSpace(string(detail))}
	}
	if out == nil {
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	if writer, ok := out.(io.Writer); ok {
		_, err = io.Copy(writer, res.Body)
		return err
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 16<<20+1))
	if err != nil {
		return err
	}
	if len(data) > 16<<20 {
		return errors.New("Control or Router response exceeds 16 MiB")
	}
	return json.Unmarshal(data, out)
}

func (c *apiClient) jsonRequest(ctx context.Context, method, path string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	return c.request(ctx, c.controlURL, method, path, body, "application/json", output)
}

func (c *apiClient) createActor(ctx context.Context) (map[string]any, error) {
	var response map[string]any
	err := c.jsonRequest(ctx, http.MethodPost, "/v1/actors", map[string]any{"tenant_id": c.tenant}, &response)
	return response, err
}

func (c *apiClient) uploadRepository(ctx context.Context, actor string, archive []byte) (repoarchive.Manifest, error) {
	var manifest repoarchive.Manifest
	err := c.request(ctx, c.controlURL, http.MethodPut, "/v1/actors/"+actor+"/repo", bytes.NewReader(archive), "application/x-tar", &manifest)
	return manifest, err
}

func (c *apiClient) actor(ctx context.Context, actor string) (map[string]any, error) {
	var response map[string]any
	err := c.jsonRequest(ctx, http.MethodGet, "/v1/actors/"+actor, nil, &response)
	return response, err
}

func (c *apiClient) cleanup(ctx context.Context, actor string) (bool, error) {
	var response struct {
		Complete bool `json:"complete"`
	}
	err := c.jsonRequest(ctx, http.MethodGet, "/v1/actors/"+actor+"/cleanup", nil, &response)
	return response.Complete, err
}

func (c *apiClient) listActors(ctx context.Context) ([]map[string]any, error) {
	var response []map[string]any
	err := c.jsonRequest(ctx, http.MethodGet, "/v1/actors", nil, &response)
	return response, err
}

func (c *apiClient) exec(ctx context.Context, actor string, argv []string, timeout time.Duration) (map[string]any, error) {
	var response map[string]any
	input := map[string]any{"Argv": argv, "TimeoutMs": timeout.Milliseconds()}
	err := c.jsonRequest(ctx, http.MethodPost, "/v1/actors/"+actor+"/exec", input, &response)
	return response, err
}

func (c *apiClient) patch(ctx context.Context, actor string) ([]byte, error) {
	var out bytes.Buffer
	err := c.request(ctx, c.controlURL, http.MethodGet, "/v1/actors/"+actor+"/diff", nil, "", &out)
	return out.Bytes(), err
}

func newTraceparent() string {
	var trace [16]byte
	var span [8]byte
	if _, err := rand.Read(trace[:]); err != nil {
		return "00-00000000000000000000000000000000-0000000000000000-01"
	}
	if _, err := rand.Read(span[:]); err != nil {
		return "00-" + hex.EncodeToString(trace[:]) + "-0000000000000000-01"
	}
	return "00-" + hex.EncodeToString(trace[:]) + "-" + hex.EncodeToString(span[:]) + "-01"
}

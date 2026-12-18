package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func TestValidateToolCallsBeforeExecution(t *testing.T) {
	valid := toolCall{ID: "call-1", Type: "function"}
	valid.Function.Name = "sandbox_exec"
	valid.Function.Arguments = `{"argv":["python3","-m","pytest"]}`
	invalid := toolCall{ID: "call-2", Type: "function"}
	invalid.Function.Name = "other"
	if _, err := validateToolCalls([]toolCall{valid, invalid}); err == nil {
		t.Fatal("unknown tool accepted")
	}
	calls, err := validateToolCalls([]toolCall{valid})
	if err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 || calls[0].TimeoutMs != 10000 || !reflect.DeepEqual(calls[0].Argv, []string{"python3", "-m", "pytest"}) {
		t.Fatalf("validated calls=%+v", calls)
	}
	valid.Function.Arguments = `{"argv":["true"],"actor_uid":"other"}`
	if _, err := validateToolCalls([]toolCall{valid}); err == nil {
		t.Fatal("unknown tool argument accepted")
	}
}

func TestSplitCommandDoesNotEvaluateShellSyntax(t *testing.T) {
	argv, err := splitCommand(`python3 -c "print('ok')"`)
	if err != nil || !reflect.DeepEqual(argv, []string{"python3", "-c", "print('ok')"}) {
		t.Fatalf("argv=%v err=%v", argv, err)
	}
	if _, err := splitCommand("echo ok; touch marker"); err == nil {
		t.Fatal("shell syntax accepted")
	}
}

func TestRunAgentExecutesValidatedToolAndExportsArtifacts(t *testing.T) {
	base := t.TempDir()
	repo := filepath.Join(base, "repo")
	if err := os.Mkdir(repo, 0755); err != nil {
		t.Fatal(err)
	}
	if output, err := exec.Command("git", "-C", repo, "init", "-q").CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, output)
	}
	const actor = "b7e1f181-6f28-4ef7-a245-e46999068e6a"
	var modelCalls, execCalls atomic.Int32
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		var status = http.StatusOK
		var body string
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/actors":
			data, _ := json.Marshal(map[string]string{"actor_uid": actor})
			body = string(data)
		case "PUT /v1/actors/" + actor + "/repo":
			_, _ = io.Copy(io.Discard, r.Body)
			body = `{"sha256":"archive"}`
		case "POST /v1/chat/completions":
			var request struct {
				Messages []json.RawMessage `json:"messages"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				return nil, err
			}
			if modelCalls.Add(1) == 1 {
				body = `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call-1","type":"function","function":{"name":"sandbox_exec","arguments":"{\"argv\":[\"true\"],\"timeout_ms\":2500}"}}]}}]}`
			} else {
				body = `{"choices":[{"message":{"role":"assistant","content":"done"}}]}`
			}
		case "POST /v1/actors/" + actor + "/exec":
			var request map[string]any
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				return nil, err
			}
			call := execCalls.Add(1)
			wantTimeout := float64(2500)
			if call == 2 {
				wantTimeout = 60000
			}
			if request["TimeoutMs"] != wantTimeout {
				return nil, fmt.Errorf("exec timeout = %v", request["TimeoutMs"])
			}
			body = `{"ExitCode":0,"TimedOut":false,"Truncated":false}`
		case "GET /v1/actors/" + actor + "/diff":
			body = "diff --git a/a b/a\n"
		default:
			status = http.StatusNotFound
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	client := &apiClient{controlURL: "http://control", routerURL: "http://router", tenant: "personal", http: &http.Client{Transport: transport}}
	if err := runAgentWithClient(context.Background(), []string{"--repo", repo, "--task", "check", "--verify", "true"}, client); err != nil {
		t.Fatal(err)
	}
	if modelCalls.Load() != 2 || execCalls.Load() != 2 {
		t.Fatalf("model calls=%d exec calls=%d", modelCalls.Load(), execCalls.Load())
	}
	outputDir := filepath.Join(base, ".aegis-run-"+actor)
	for _, name := range []string{"change.patch", "run.json", "trace.jsonl"} {
		if _, err := os.Stat(filepath.Join(outputDir, name)); err != nil {
			t.Errorf("missing %s: %v", name, err)
		}
	}
	data, err := os.ReadFile(filepath.Join(outputDir, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var record runRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	if record.ModelCalls != 2 || record.ToolCalls != 1 || !record.Verified || record.Verification != "passed" {
		t.Fatalf("run record = %+v", record)
	}
	trace, err := os.ReadFile(filepath.Join(outputDir, "trace.jsonl"))
	if err != nil || !strings.Contains(string(trace), `"type":"tool"`) {
		t.Fatalf("trace missing tool event: err=%v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"aegisplane/internal/repoarchive"
)

const (
	maxModelTurns  = 20
	maxRunDuration = 10 * time.Minute
)

type runRecord struct {
	ActorUID     string    `json:"actor_uid"`
	Model        string    `json:"model"`
	Task         string    `json:"task"`
	StartedAt    time.Time `json:"started_at"`
	FinishedAt   time.Time `json:"finished_at"`
	ModelCalls   int       `json:"model_calls"`
	ToolCalls    int       `json:"tool_calls"`
	Verification string    `json:"verification"`
	Verified     bool      `json:"verified"`
	Status       string    `json:"status"`
	Error        string    `json:"error,omitempty"`
	OutputDir    string    `json:"output_dir"`
}

type toolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type sandboxToolArgs struct {
	Argv      []string `json:"argv"`
	TimeoutMs int      `json:"timeout_ms"`
}

func runAgent(ctx context.Context, args []string) error {
	return runAgentWithClient(ctx, args, newAPIClient())
}

func runAgentWithClient(ctx context.Context, args []string, client *apiClient) (retErr error) {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	repo := fs.String("repo", "", "local repository path")
	task := fs.String("task", "", "coding task")
	verify := fs.String("verify", "", "verification command executed inside the guest workspace")
	model := fs.String("model", "aegis-coder", "chat model")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *repo == "" || strings.TrimSpace(*task) == "" || *model == "" {
		return errors.New("run requires --repo <path> --task <prompt> and accepts --verify <cmd> --model <name>")
	}
	if client.routerURL == "" {
		return errors.New("AEGIS_ROUTER_URL is required for aegis run")
	}
	budgetCtx, cancel := context.WithTimeout(ctx, maxRunDuration)
	defer cancel()
	repoPath, err := filepath.Abs(*repo)
	if err != nil {
		return err
	}
	repoPath, err = filepath.EvalSymlinks(repoPath)
	if err != nil {
		return err
	}
	archive, skipped, err := repoarchive.Pack(repoPath)
	if err != nil {
		return err
	}
	actor, err := client.createActor(budgetCtx)
	if err != nil {
		return err
	}
	actorUID, ok := actor["actor_uid"].(string)
	if !ok || actorUID == "" {
		return errors.New("control response omitted actor_uid")
	}
	outputDir := filepath.Join(filepath.Dir(repoPath), ".aegis-run-"+actorUID)
	if relative, err := filepath.Rel(repoPath, outputDir); err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return errors.New("run artifact directory would be inside the source repository")
	}
	if err := os.Mkdir(outputDir, 0700); err != nil {
		return err
	}
	traceFile, err := os.OpenFile(filepath.Join(outputDir, "trace.jsonl"), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	trace := bufio.NewWriter(traceFile)
	record := runRecord{ActorUID: actorUID, Model: *model, Task: *task, StartedAt: time.Now().UTC(), Verification: "unverified", Status: "failed", OutputDir: outputDir}
	defer func() {
		record.FinishedAt = time.Now().UTC()
		if retErr != nil {
			record.Error = retErr.Error()
			traceEvent(trace, map[string]any{"type": "error", "error": retErr.Error()})
		} else {
			record.Status = "completed"
		}
		finalCtx, finalCancel := context.WithTimeout(context.Background(), 10*time.Second)
		patch, patchErr := client.patch(finalCtx, actorUID)
		finalCancel()
		if patchErr == nil {
			patchErr = os.WriteFile(filepath.Join(outputDir, "change.patch"), patch, 0600)
		}
		if patchErr != nil && retErr == nil {
			retErr = patchErr
			record.Error = patchErr.Error()
			record.Status = "failed"
		}
		traceEvent(trace, map[string]any{"type": "artifacts", "patch_bytes": len(patch), "skipped": skipped})
		if err := trace.Flush(); err != nil && retErr == nil {
			retErr = err
		}
		if err := traceFile.Close(); err != nil && retErr == nil {
			retErr = err
		}
		data, err := json.MarshalIndent(record, "", "  ")
		if err == nil {
			err = os.WriteFile(filepath.Join(outputDir, "run.json"), append(data, '\n'), 0600)
		}
		if err != nil && retErr == nil {
			retErr = err
		}
	}()
	manifest, err := client.uploadRepository(budgetCtx, actorUID, archive)
	if err != nil {
		return fmt.Errorf("repository upload failed, session %s remains available: %w", actorUID, err)
	}
	traceEvent(trace, map[string]any{"type": "session", "actor_uid": actorUID, "archive_sha256": manifest.SHA256, "skipped": skipped})
	messages := []map[string]any{
		{"role": "system", "content": "You are a coding agent. Use sandbox_exec for every repository command. sandbox_exec executes argv directly with no shell (no pipes, &&, or > redirection); to edit files, run python3 -c with pathlib.Path. Inspect the files, make the minimal fix, run the tests, and stop once they pass."},
		{"role": "user", "content": *task},
	}
	tools := []map[string]any{{"type": "function", "function": map[string]any{
		"name":        "sandbox_exec",
		"description": "Run one argv command inside the current isolated repository sandbox.",
		"parameters":  map[string]any{"type": "object", "properties": map[string]any{"argv": map[string]any{"type": "array", "items": map[string]any{"type": "string"}}, "timeout_ms": map[string]any{"type": "integer", "minimum": 1, "maximum": 60000}}, "required": []string{"argv"}, "additionalProperties": false},
	}}}
	for turn := 0; turn < maxModelTurns; turn++ {
		if err := budgetCtx.Err(); err != nil {
			return fmt.Errorf("agent time budget exhausted, session %s is preserved: %w", actorUID, err)
		}
		request := map[string]any{"model": *model, "messages": messages, "tools": tools, "tool_choice": "auto", "stream": false, "n": 1, "temperature": 0, "max_tokens": 2048, "chat_template_kwargs": map[string]any{"enable_thinking": false}}
		response, err := chatRequest(budgetCtx, client, request)
		if err != nil {
			return fmt.Errorf("model request failed, session %s is preserved: %w", actorUID, err)
		}
		record.ModelCalls++
		traceEvent(trace, map[string]any{"type": "model", "turn": record.ModelCalls, "request": request, "response": response})
		choices, ok := response["choices"].([]any)
		if !ok || len(choices) != 1 {
			return errors.New("chat response must contain exactly one choice")
		}
		choice, ok := choices[0].(map[string]any)
		if !ok {
			return errors.New("invalid chat choice")
		}
		message, ok := choice["message"].(map[string]any)
		if !ok {
			return errors.New("chat response omitted assistant message")
		}
		calls, err := decodeToolCalls(message["tool_calls"])
		if err != nil {
			return err
		}
		messages = append(messages, message)
		conversation, _ := json.Marshal(messages)
		if len(conversation) > 1<<20 {
			return fmt.Errorf("conversation exceeded 1 MiB, session %s is preserved", actorUID)
		}
		if len(calls) == 0 {
			break
		}
		validated, err := validateToolCalls(calls)
		if err != nil {
			canRetry := true
			for _, call := range calls {
				if call.ID == "" || call.Type != "function" || call.Function.Name != "sandbox_exec" {
					canRetry = false
					break
				}
			}
			if !canRetry {
				return err
			}
			encoded, _ := json.Marshal(map[string]string{
				"error": err.Error() + `; pass argv as a JSON array of strings, e.g. ["python3", "-m", "pytest", "-q"]`,
			})
			for _, call := range calls {
				traceEvent(trace, map[string]any{"type": "tool_validation_error", "tool_call_id": call.ID, "error": err.Error()})
				messages = append(messages, map[string]any{"role": "tool", "tool_call_id": call.ID, "content": string(encoded)})
			}
			if turn == maxModelTurns-1 {
				return fmt.Errorf("agent reached the %d-call limit, session %s is preserved", maxModelTurns, actorUID)
			}
			continue
		}
		for _, call := range validated {
			if budgetCtx.Err() != nil {
				return fmt.Errorf("agent time budget exhausted, session %s is preserved: %w", actorUID, budgetCtx.Err())
			}
			result, err := client.exec(budgetCtx, actorUID, call.Argv, time.Duration(call.TimeoutMs)*time.Millisecond)
			if err != nil {
				return fmt.Errorf("sandbox_exec failed, session %s is preserved: %w", actorUID, err)
			}
			record.ToolCalls++
			traceEvent(trace, map[string]any{"type": "tool", "tool_call_id": call.ID, "argv": call.Argv, "timeout_ms": call.TimeoutMs, "result": result})
			encoded, _ := json.Marshal(formatToolResult(result))
			messages = append(messages, map[string]any{"role": "tool", "tool_call_id": call.ID, "content": string(encoded)})
			conversation, _ = json.Marshal(messages)
			if len(conversation) > 1<<20 {
				return fmt.Errorf("conversation exceeded 1 MiB, session %s is preserved", actorUID)
			}
		}
		if turn == maxModelTurns-1 {
			return fmt.Errorf("agent reached the %d-call limit, session %s is preserved", maxModelTurns, actorUID)
		}
	}
	if *verify == "" {
		fmt.Printf("session %s\nartifacts %s\nverification unverified\n", actorUID, outputDir)
		return nil
	}
	argv, err := splitCommand(*verify)
	if err != nil {
		return fmt.Errorf("invalid --verify command: %w", err)
	}
	result, err := client.exec(budgetCtx, actorUID, argv, 60*time.Second)
	if err != nil {
		return fmt.Errorf("verification request failed, session %s is preserved: %w", actorUID, err)
	}
	traceEvent(trace, map[string]any{"type": "verify", "argv": argv, "result": result})
	record.Verification = "failed"
	if code, ok := result["ExitCode"].(float64); ok && code == 0 {
		if timedOut, _ := result["TimedOut"].(bool); !timedOut {
			record.Verified = true
			record.Verification = "passed"
		}
	}
	if record.Verification == "failed" {
		return fmt.Errorf("verification failed in session %s", actorUID)
	}
	fmt.Printf("session %s\nartifacts %s\nverification passed\n", actorUID, outputDir)
	return nil
}

func chatRequest(ctx context.Context, client *apiClient, input any) (map[string]any, error) {
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	var response map[string]any
	err = client.request(ctx, client.routerURL, http.MethodPost, "/v1/chat/completions", bytes.NewReader(data), "application/json", &response)
	return response, err
}

func decodeToolCalls(value any) ([]toolCall, error) {
	if value == nil {
		return nil, nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var calls []toolCall
	if err := json.Unmarshal(data, &calls); err != nil {
		return nil, fmt.Errorf("invalid tool_calls: %w", err)
	}
	return calls, nil
}

type validatedCall struct {
	ID        string
	Argv      []string
	TimeoutMs int
}

func formatToolResult(result map[string]any) map[string]any {
	decode := func(v any) string {
		s, ok := v.(string)
		if !ok || s == "" {
			return ""
		}
		if b, err := base64.StdEncoding.DecodeString(s); err == nil {
			return string(b)
		}
		return s
	}
	return map[string]any{
		"exit_code": result["ExitCode"],
		"stdout":    decode(result["Stdout"]),
		"stderr":    decode(result["Stderr"]),
		"timed_out": result["TimedOut"],
		"truncated": result["Truncated"],
	}
}

func validateToolCalls(calls []toolCall) ([]validatedCall, error) {
	out := make([]validatedCall, 0, len(calls))
	ids := make(map[string]struct{}, len(calls))
	for _, call := range calls {
		if call.ID == "" || call.Type != "function" || call.Function.Name != "sandbox_exec" {
			return nil, errors.New("unknown or incomplete model tool call")
		}
		if _, exists := ids[call.ID]; exists {
			return nil, errors.New("duplicate tool_call_id")
		}
		ids[call.ID] = struct{}{}
		decoder := json.NewDecoder(strings.NewReader(call.Function.Arguments))
		decoder.DisallowUnknownFields()
		var args sandboxToolArgs
		if err := decoder.Decode(&args); err != nil {
			return nil, fmt.Errorf("invalid sandbox_exec arguments: %w", err)
		}
		if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
			return nil, errors.New("sandbox_exec arguments contain trailing data")
		}
		if len(args.Argv) == 0 || len(args.Argv) > 128 {
			return nil, errors.New("sandbox_exec argv must contain 1 to 128 arguments")
		}
		for _, arg := range args.Argv {
			if arg == "" || len(arg) > 8192 || strings.ContainsRune(arg, '\x00') {
				return nil, errors.New("sandbox_exec contains an invalid argument")
			}
		}
		if args.TimeoutMs == 0 {
			args.TimeoutMs = 10000
		}
		if args.TimeoutMs < 1 || args.TimeoutMs > 60000 {
			return nil, errors.New("sandbox_exec timeout_ms must be between 1 and 60000")
		}
		out = append(out, validatedCall{ID: call.ID, Argv: args.Argv, TimeoutMs: args.TimeoutMs})
	}
	return out, nil
}

func splitCommand(command string) ([]string, error) {
	var argv []string
	var token strings.Builder
	var quote rune
	escaped, active := false, false
	for _, r := range command {
		if escaped {
			token.WriteRune(r)
			escaped, active = false, true
			continue
		}
		if quote != 0 {
			if r == quote {
				quote = 0
			} else if r == '\\' && quote == '"' {
				escaped = true
			} else {
				token.WriteRune(r)
			}
			active = true
			continue
		}
		switch {
		case r == '\'' || r == '"':
			quote, active = r, true
		case r == '\\':
			escaped = true
		case r == ';' || r == '|' || r == '&' || r == '>' || r == '<' || r == '$' || r == '`' || r == '(' || r == ')':
			return nil, errors.New("shell operators are not accepted")
		case r == ' ' || r == '\t' || r == '\n':
			if active {
				argv = append(argv, token.String())
				token.Reset()
				active = false
			}
		default:
			token.WriteRune(r)
			active = true
		}
	}
	if escaped || quote != 0 {
		return nil, errors.New("unclosed quote or escape")
	}
	if active {
		argv = append(argv, token.String())
	}
	if len(argv) == 0 {
		return nil, errors.New("command is empty")
	}
	return argv, nil
}

func traceEvent(w *bufio.Writer, event map[string]any) {
	_ = json.NewEncoder(w).Encode(event)
	_ = w.Flush()
}

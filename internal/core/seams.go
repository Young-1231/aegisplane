package core

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
)

type SandboxDriver interface {
	Start(ctx context.Context, spec SandboxSpec) (SandboxHandle, error)
	Suspend(ctx context.Context, h SandboxHandle, dir CheckpointDir) (Snapshot, error)
	Restore(ctx context.Context, snap Snapshot, spec SandboxSpec) (SandboxHandle, error)
	Fork(ctx context.Context, parent Snapshot, specs []SandboxSpec) ([]SandboxHandle, error)
	Destroy(ctx context.Context, h SandboxHandle) error
	Exec(ctx context.Context, h SandboxHandle, req ExecRequest) (ExecResult, error)
}

type ExecRequest struct {
	Argv, Env []string
	Workdir   string
	MaxOutput int
	TimeoutMs int
}
type ExecResult struct {
	ExitCode       int
	Stdout, Stderr []byte
	DurationMs     int64
	TimedOut       bool
	Truncated      bool
}

type SandboxSpec struct {
	ActorUID           ActorUID
	TenantID           TenantID
	WorkspacePath      string
	UDSPath            string
	RuntimeFingerprint string
	ParentSubvolPath   string
	MemoryMB           int
	CPUQuota           int64
}

type SandboxHandle struct {
	ActorUID           ActorUID
	TenantID           TenantID
	WorkspacePath      string
	UDSPath            string
	RuntimeFingerprint string
	ContainerID        string
	InitPID            int
	EgressAdminURL     string
}

type CheckpointDir struct {
	SubvolPath     string
	CheckpointPath string
}

type Snapshot struct {
	ActorUID           ActorUID
	TenantID           TenantID
	SubvolPath         string
	ParentSubvolPath   string
	CheckpointPath     string
	WorkspaceHash      string
	SnapshotSHA256     string
	RuntimeFingerprint string
	SizeBytes          int64
}

type InferenceBackend interface {
	ID() BackendID
	Health(ctx context.Context) error
	FreeBlocks(ctx context.Context) (free int, total int, err error)
	ChatStream(ctx context.Context, req ChatRequest) (*Stream, error)
}

type ChatRequest struct {
	RoutingID      string
	CacheSalt      string
	Model          string
	PromptTokenIDs []int32
	MaxTokens      int
	Temperature    float64
	ExtraBody      map[string]any
}

type Stream struct {
	Body         io.ReadCloser
	Scanner      *bufio.Scanner
	PromptTokens int
	OutputTokens int
	FinishReason string
	ToolImminent bool
	started      bool
	markerTail   string
	closeOnce    sync.Once
	closeErr     error
}

// Include line endings so callers can forward SSE bytes verbatim.
func rawLine(data []byte, atEOF bool) (int, []byte, error) {
	i := bytes.IndexAny(data, "\r\n")
	if i >= 0 {
		end := i + 1
		if data[i] == '\r' {
			if end == len(data) && !atEOF {
				return 0, nil, nil
			}
			if end < len(data) && data[end] == '\n' {
				end++
			}
		}
		return end, data[:end], nil
	}
	if atEOF && len(data) > 0 {
		return len(data), data, nil
	}
	return 0, nil, nil
}

func (s *Stream) Next() ([]byte, bool, error) {
	if !s.started {
		if s.Scanner == nil {
			s.Scanner = bufio.NewScanner(s.Body)
		}
		s.Scanner.Split(rawLine)
		s.Scanner.Buffer(make([]byte, 4096), 16<<20)
		s.started = true
	}
	var frame, data []byte
	for s.Scanner.Scan() {
		line := s.Scanner.Bytes()
		frame = append(frame, line...)
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			break
		}
		if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = append(data, bytes.TrimPrefix(value, []byte(" "))...)
			data = append(data, '\n')
		}
	}
	if len(frame) == 0 {
		return nil, false, s.Scanner.Err()
	}
	if len(data) > 0 && !bytes.Equal(bytes.TrimSpace(data), []byte("[DONE]")) {
		if err := s.observe(data); err != nil {
			return frame, true, err
		}
	}
	return frame, true, nil
}

func (s *Stream) observe(data []byte) error {
	var chunk struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Text         string `json:"text"`
			Delta        struct {
				Content   string            `json:"content"`
				ToolCalls []json.RawMessage `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
		Usage *struct {
			Prompt     int `json:"prompt_tokens"`
			Completion int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(data, &chunk); err != nil {
		return err
	}
	if chunk.Usage != nil {
		s.PromptTokens, s.OutputTokens = chunk.Usage.Prompt, chunk.Usage.Completion
	}
	const marker = "<tool_call>"
	for _, choice := range chunk.Choices {
		if choice.FinishReason != "" {
			s.FinishReason = choice.FinishReason
		}
		content := s.markerTail + choice.Text + choice.Delta.Content
		if choice.FinishReason == "tool_calls" || len(choice.Delta.ToolCalls) > 0 || strings.Contains(content, marker) {
			s.ToolImminent = true
		}
		s.markerTail = content[max(0, len(content)-len(marker)+1):]
	}
	return nil
}

func (s *Stream) Close() error {
	s.closeOnce.Do(func() { s.closeErr = s.Body.Close() })
	return s.closeErr
}

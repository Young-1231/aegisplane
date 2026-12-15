package router

import (
	"bytes"
	"context"
	"slices"

	"aegisplane/internal/core"
)

type ReplayBackend struct {
	backend     core.BackendID
	free, total int
	recording   []byte
}

func NewReplayBackend(id core.BackendID, free, total int, recording []byte) *ReplayBackend {
	return &ReplayBackend{id, free, total, slices.Clone(recording)}
}

func (b *ReplayBackend) ID() core.BackendID { return b.backend }

func (b *ReplayBackend) Health(ctx context.Context) error { return ctx.Err() }

func (b *ReplayBackend) FreeBlocks(ctx context.Context) (int, int, error) {
	return b.free, b.total, ctx.Err()
}

func (b *ReplayBackend) ChatStream(ctx context.Context, req core.ChatRequest) (*core.Stream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &core.Stream{Body: &replayBody{ctx: ctx, Reader: bytes.NewReader(b.recording)}, PromptTokens: len(req.PromptTokenIDs)}, nil
}

type replayBody struct {
	ctx context.Context
	*bytes.Reader
}

func (b *replayBody) Read(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	return b.Reader.Read(p)
}

func (b *replayBody) Close() error { return nil }

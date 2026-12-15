package control

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"aegisplane/internal/obs"
	"aegisplane/internal/store"
)

// ControlLeaderLockKey is the ASCII hex value of "aegisctl", scoping the
// session advisory lock shared by active-active control replicas.
const ControlLeaderLockKey int64 = 0x616567697363746c

type LeaderElector struct {
	runLoop func(ctx context.Context, onLead func(context.Context) error) error
	metrics *obs.Metrics
	leading atomic.Bool
}

func NewLeaderElector(st *store.Store, metrics *obs.Metrics) *LeaderElector {
	return &LeaderElector{
		runLoop: func(ctx context.Context, onLead func(context.Context) error) error {
			return st.RunWithAdvisoryLeader(ctx, ControlLeaderLockKey, 500*time.Millisecond, time.Second, onLead)
		},
		metrics: metrics,
	}
}

func (l *LeaderElector) IsLeader() bool { return l.leading.Load() }

func (l *LeaderElector) Run(ctx context.Context, onLead func(context.Context) error) error {
	l.metrics.SetControlLeader(false)
	return l.runLoop(ctx, func(leadCtx context.Context) error {
		l.leading.Store(true)
		l.metrics.SetControlLeader(true)
		slog.Info("control leader acquired")
		defer func() {
			l.leading.Store(false)
			l.metrics.SetControlLeader(false)
			slog.Info("control leader released")
		}()
		return onLead(leadCtx)
	})
}

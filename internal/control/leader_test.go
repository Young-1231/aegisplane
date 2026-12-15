package control

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"aegisplane/internal/obs"
)

func TestLeaderElectorMutualExclusionAndFailover(t *testing.T) {
	var (
		mu         sync.Mutex
		held       bool
		concurrent atomic.Int32
		maxConc    atomic.Int32
		elected    = make(chan int, 8)
	)
	newReplica := func(id int) (*LeaderElector, context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(context.Background())
		el := &LeaderElector{
			metrics: obs.NewMetrics(),
			runLoop: func(ctx context.Context, onLead func(context.Context) error) error {
				for {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					mu.Lock()
					got := !held
					if got {
						held = true
					}
					mu.Unlock()
					if !got {
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-time.After(5 * time.Millisecond):
							continue
						}
					}
					err := onLead(ctx)
					mu.Lock()
					held = false
					mu.Unlock()
					if ctx.Err() != nil {
						return ctx.Err()
					}
					if err != nil && !errors.Is(err, context.Canceled) {
						return err
					}
				}
			},
		}
		return el, ctx, cancel
	}

	const replicas = 3
	els := make([]*LeaderElector, replicas)
	cancels := make([]context.CancelFunc, replicas)
	done := make([]chan error, replicas)
	for i := range replicas {
		el, ctx, cancel := newReplica(i)
		els[i], cancels[i], done[i] = el, cancel, make(chan error, 1)
		go func(idx int) {
			done[idx] <- el.Run(ctx, func(leadCtx context.Context) error {
				cur := concurrent.Add(1)
				for prev := maxConc.Load(); cur > prev && !maxConc.CompareAndSwap(prev, cur); prev = maxConc.Load() {
				}
				elected <- idx
				<-leadCtx.Done()
				concurrent.Add(-1)
				return leadCtx.Err()
			})
		}(i)
	}
	defer func() {
		for _, c := range cancels {
			c()
		}
	}()

	var first int
	select {
	case first = <-elected:
	case <-time.After(time.Second):
		t.Fatal("no initial leader elected")
	}
	if !els[first].IsLeader() {
		t.Fatalf("replica %d should report IsLeader()=true", first)
	}
	// Simulate crash of the first leader; a standby must take over cleanly.
	cancels[first]()
	select {
	case err := <-done[first]:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("first leader exit: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first leader did not exit")
	}
	if els[first].IsLeader() {
		t.Fatalf("stopped leader %d still reports IsLeader()=true", first)
	}
	var second int
	select {
	case second = <-elected:
	case <-time.After(time.Second):
		t.Fatal("standby replica did not take over after leader crash")
	}
	if second == first {
		t.Fatalf("expected different standby leader, got %d", second)
	}
	if !els[second].IsLeader() {
		t.Fatalf("standby %d should report IsLeader()=true", second)
	}
	if maxConc.Load() != 1 {
		t.Fatalf("mutual exclusion violated: max concurrent leaders = %d", maxConc.Load())
	}
}

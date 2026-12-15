package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"aegisplane/internal/core"
	"aegisplane/internal/router"
	"aegisplane/internal/store"
)

func TestDecideReconcile(t *testing.T) {
	committed := &store.ManifestRow{State: "COMMITTED"}
	preparing := &store.ManifestRow{State: "PREPARING"}
	for _, tt := range []struct {
		name             string
		state            core.ActorState
		manifest         *store.ManifestRow
		observed         string
		live, epoch, inc bool
		want             string
	}{
		{"epoch mismatch", core.StateHotActive, nil, "RUNNING", true, false, true, "DESTROY_STALE"},
		{"incarnation mismatch", core.StateHotActive, nil, "RUNNING", true, true, false, "DESTROY_STALE"},
		{"retry start", core.StateWaking, nil, "ABSENT", true, true, true, "RETRY_START"},
		{"promote", core.StateWaking, nil, "RUNNING", true, true, true, "PROMOTE_ACTIVE"},
		{"adopt", core.StateHotActive, nil, "RUNNING", true, true, true, "ADOPT"},
		{"lost worker", core.StateHotActive, committed, "RUNNING", false, true, true, "FENCE_AND_RECOVER"},
		{"missing sandbox", core.StateHotActive, committed, "ABSENT", true, true, true, "FENCE_AND_RECOVER"},
		{"snapshot rollback", core.StateSnapPreparing, preparing, "RUNNING", true, true, true, "ROLLBACK_OR_RETRY_SNAP"},
		{"snapshot checkpointed", core.StateSnapPreparing, preparing, "CHECKPOINTED", true, true, true, "RESUME_COMMIT_SNAP"},
		{"snapshot absent", core.StateSnapPreparing, preparing, "ABSENT", true, true, true, "RESUME_COMMIT_SNAP"},
		{"warm", core.StateWarmLocal, committed, "ABSENT", true, true, true, "NOOP"},
		{"cold", core.StateColdRemote, committed, "ABSENT", true, true, true, "NOOP"},
		{"restore in progress", core.StateWaking, committed, "RESTORING", true, true, true, "WAIT_RESTORE"},
		{"recover", core.StateRecovering, committed, "ABSENT", false, true, true, "REMOTE_RESTORE"},
		{"draining orphan", core.StateDraining, nil, "RUNNING", true, true, true, "DESTROY_ORPHAN"},
		{"terminated orphan", core.StateTerminated, nil, "RUNNING", true, true, true, "DESTROY_ORPHAN"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := DecideReconcile(store.ActorRow{State: tt.state}, &store.SandboxHandleRow{}, tt.manifest, tt.observed, tt.live, tt.epoch, tt.inc)
			if got != tt.want {
				t.Fatalf("got %s, want %s", got, tt.want)
			}
		})
	}
}
func TestGCRetriesUntilCancellation(t *testing.T) {
	// A missing Unix socket exercises real pgx failures without a TCP listener.
	st, err := store.Open(context.Background(), "host='"+t.TempDir()+"' user=aegis dbname=aegis sslmode=disable connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	g := NewGCWorker(st, nil, nil, time.Millisecond, 1)
	if _, err = g.RunOnce(context.Background()); err == nil {
		t.Fatal("expected database error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- g.Run(ctx) }()
	select {
	case err = <-done:
		t.Fatalf("GC exited on transient error: %v", err)
	case <-time.After(15 * time.Millisecond):
	}
	cancel()
	select {
	case err = <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("GC did not stop")
	}
}
func TestHibernateEligibility(t *testing.T) {
	now := time.Now()
	a := store.ActorRow{ActorUID: core.NewActorUID(), State: core.StateHotActive, LastActiveAt: now.Add(-time.Minute)}
	h := NewHibernateLoop(&Server{}, 0, 0)
	q := router.QueueTelemetry{TelemetryAvailable: true}
	if !h.eligible(a, q, now) {
		t.Fatal("dwell boundary rejected")
	}
	q.TelemetryAvailable = false
	if h.eligible(a, q, now) {
		t.Fatal("missing telemetry allowed demotion")
	}
	q.TelemetryAvailable = true
	a.LastActiveAt = now.Add(-59 * time.Second)
	if h.eligible(a, q, now) {
		t.Fatal("dwell ignored")
	}
	a.LastActiveAt = now.Add(-time.Hour)
	h.lastTransition[a.ActorUID] = now.Add(-119 * time.Second)
	if h.eligible(a, q, now) {
		t.Fatal("cooldown ignored")
	}
	h.lastTransition[a.ActorUID] = now.Add(-120 * time.Second)
	if !h.eligible(a, q, now) {
		t.Fatal("cooldown boundary rejected")
	}
}
func TestHibernateUnavailableSkipsStore(t *testing.T) {
	s := NewServer(ServerConfig{})
	h := NewHibernateLoop(s, 0, 0)
	if err := h.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.RouterURL = "http://router"
	s.Hibernate = core.NewHysteresisController(core.DefaultHibernateConfig())
	s.HTTPClient = &http.Client{}
	// Feed the actual router handler through an in-process transport.
	s.HTTPClient.Transport = handlerTransport{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reply(w, 200, router.QueueTelemetry{}) })}
	if err := h.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type handlerTransport struct{ handler http.Handler }

func (t handlerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	t.handler.ServeHTTP(w, r)
	return w.Result(), nil
}

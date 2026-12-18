package router

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"aegisplane/internal/core"
)

func schedulerFixture(t *testing.T, cfg Policy) *Scheduler {
	t.Helper()
	frame := []byte("data: {\"choices\":[{\"text\":\"ready\"}]}\r\n\r\ndata: [DONE]\n\n")
	backends := [2]core.InferenceBackend{NewReplayBackend(0, 900, 1000, frame), NewReplayBackend(1, 950, 1000, frame)}
	s := NewScheduler(NewPrefixTrie(), NewRoomCache(cfg.HeadroomFrac), backends, cfg)
	for _, b := range backends {
		free, total, err := b.FreeBlocks(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		s.OnBackendSample(b.ID(), free, total, time.Unix(1, 0))
	}
	return s
}

func admit(t *testing.T, s *Scheduler, r AdmitRequest, now time.Time) AdmitDecision {
	t.Helper()
	d, err := s.Admit(r, now)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestDP2AffinityAndCrossGPUSpillover(t *testing.T) {
	cfg := DefaultPolicy()
	cfg.GroupActiveSemaphore = 1
	s := schedulerFixture(t, cfg)
	now := time.Unix(10, 0)
	r := AdmitRequest{Tenant: "t", Lineage: core.LineageRootID{1}, Actor: core.ActorUID{1}, Group: core.ForkGroupID{1}, Tokens: make([]int32, 32), BranchCount: 2}
	if be := s.RegisterLineage(r.Tenant, r.Lineage, r.Group, 2); be != 1 {
		t.Fatalf("primary = %d", be)
	}
	if d := admit(t, s, r, now); d.Queued || d.Spilled || d.Backend != 1 {
		t.Fatal(d)
	}
	s.OnStreamClosed(r.Actor, false, false)
	for _, free := range []int{200, 150, 149, 51, 151, 52, 50} {
		rec := s.OnBackendSample(1, free, 1000, now)
		if len(rec.Paused)+len(rec.Resumed) != 0 {
			t.Fatal(free, rec)
		}
		d := admit(t, s, r, now)
		spill := free <= 150
		if d.Queued || d.Spilled != spill || d.NeedsPrefetch != spill || (d.Backend == 0) != spill {
			t.Fatal(free, d)
		}
		s.OnStreamClosed(r.Actor, false, false)
	}
	s.OnBackendSample(0, 200, 1000, now)
	if d := admit(t, s, r, now); !d.Queued || d.Spilled {
		t.Fatal("peer at 0.80", d)
	}
	for _, free := range []int{51, 150, 199, 200, 100, 200} {
		if d := s.OnBackendSample(1, free, 1000, now); len(d.Resumed)+len(d.Paused) != 0 {
			t.Fatal("hysteresis", d)
		}
	}
	if d := s.OnBackendSample(1, 210, 1000, now); !slices.Equal(d.Resumed, []core.ForkGroupID{r.Group}) {
		t.Fatal(d)
	}
	if d := admit(t, s, r, now); d.Queued {
		t.Fatal(d)
	}
	winner := core.ActorUID{2}
	if losers := s.OnPromote(r.Group, winner, now); !slices.Equal(losers, []core.ActorUID{r.Actor}) {
		t.Fatal(losers)
	}
	r.Actor = winner
	if d := admit(t, s, r, now); !d.Queued {
		t.Fatal("cancel released stream slot")
	}
	s.OnStreamClosed(core.ActorUID{1}, true, true)
	if s.trie.BookedUnionTokens() != 32 {
		t.Fatal("abort timeout refunded booking")
	}
	if d := admit(t, s, r, now); d.Queued {
		t.Fatal("close retained semaphore")
	}
}

func TestTwoTierFairnessAndSingleGroupNoDeadlock(t *testing.T) {
	cfg := DefaultPolicy()
	cfg.TenantTokenQuota = 32
	now := time.Unix(10, 0)
	for _, multiple := range []bool{true, false} {
		s := schedulerFixture(t, cfg)
		add := func(id byte, tenant core.TenantID, blocks int, priority float64) {
			r := AdmitRequest{Tenant: tenant, Lineage: core.LineageRootID{id}, Group: core.ForkGroupID{id}, Actor: core.ActorUID{id}, Tokens: make([]int32, blocks*16), Priority: priority}
			if d := admit(t, s, r, now); d.Queued {
				t.Fatal(d)
			}
			s.OnStreamClosed(r.Actor, false, false)
		}
		add(1, "owner", 8, 1)
		add(2, "peer", 1, 4)
		if multiple {
			add(3, "owner", 2, 1)
			add(4, "owner", 4, 1)
		}
		want := core.ForkGroupID{2}
		if multiple {
			want = core.ForkGroupID{3}
		}
		d := s.OnBackendSample(1, 50, 1000, now)
		if !slices.Equal(d.Paused, []core.ForkGroupID{want}) {
			t.Fatalf("multiple=%v paused=%v", multiple, d.Paused)
		}
		if d := s.OnBackendSample(1, 200, 1000, now); len(d.Resumed) != 0 {
			t.Fatal("resumed at ceiling", d)
		}
		g := s.groups[want]
		if g.effective(now.Add(cfg.DecayTau), cfg) != g.priority/2 || g.effective(now.Add(10*cfg.DecayTau), cfg) != g.priority/32 {
			t.Fatal("incorrect priority decay")
		}
		if d := s.OnBackendSample(1, 220, 1000, now.Add(cfg.DecayTau)); !slices.Equal(d.Resumed, []core.ForkGroupID{want}) {
			t.Fatal(d)
		}
	}
	// Two blocks of capacity: an aged two-block group outranks a fresh one-block group.
	s := schedulerFixture(t, cfg)
	s.OnBackendSample(0, 50, 1000, now)
	s.OnBackendSample(1, 50, 1000, now)
	for i, priority := range []float64{16, 1} {
		id := byte(i + 1)
		r := AdmitRequest{Tenant: "t", Lineage: core.LineageRootID{id}, Group: core.ForkGroupID{id}, Actor: core.ActorUID{id}, Tokens: make([]int32, (2-i)*16), Priority: priority}
		if d := admit(t, s, r, now.Add(time.Duration(i)*6*cfg.DecayTau)); !d.Queued {
			t.Fatal(d)
		}
	}
	if d := s.OnBackendSample(0, 202, 1000, now.Add(6*cfg.DecayTau)); !slices.Equal(d.Resumed, []core.ForkGroupID{{1}}) {
		t.Fatal("aged priority", d)
	}
}

func TestFI08GPUFailoverPreservesBooked(t *testing.T) {
	s := schedulerFixture(t, DefaultPolicy())
	now := time.Unix(10, 0)
	s.OnBackendSample(0, 990, 1000, now)
	r := AdmitRequest{Tenant: "t", Lineage: core.LineageRootID{1}, Group: core.ForkGroupID{1}, Actor: core.ActorUID{1}, Tokens: make([]int32, 49), BranchCount: 2}
	for i := 1; i <= 2; i++ {
		r.Actor = core.ActorUID{byte(i)}
		r.Tokens[32] = int32(i)
		if d := admit(t, s, r, now); d.Backend != 0 || d.Queued {
			t.Fatal(d)
		}
		s.resident(r.Actor, 0)
		s.OnStreamClosed(r.Actor, false, false)
	}
	blocks, _ := core.ChunkBlocks(r.Tenant, r.Lineage, r.Tokens)
	s.trie.MarkResident(1, blocks[:1])
	before := s.trie.BookedUnionTokens()
	f := s.OnBackendFailure(0, now)
	if before != 66 || f.Target == nil || *f.Target != 1 || !slices.Equal(f.Rebound, []core.LineageRootID{r.Lineage}) || s.trie.BookedUnionTokens() != before || s.trie.ResidentUnionTokens(0) != 0 || s.trie.ResidentUnionTokens(1) != 16 {
		t.Fatalf("failover %+v booked=%d", f, s.trie.BookedUnionTokens())
	}
	p := NewProxy(s, map[core.TenantID][]byte{"t": []byte("tenant-secret")}, "")
	for i := 1; i <= 2; i++ {
		r.Actor = core.ActorUID{byte(i)}
		r.Tokens[32] = int32(i)
		d := admit(t, s, r, now)
		if d.Backend != 1 || !d.NeedsPrefetch || d.Queued {
			t.Fatal(d)
		}
		s.OnStreamClosed(r.Actor, false, false)
		payload, err := json.Marshal(completion{Tenant: r.Tenant, Actor: r.Actor, Lineage: r.Lineage, Group: r.Group, Prompt: r.Tokens})
		if err != nil {
			t.Fatal(err)
		}
		response := httptest.NewRecorder()
		p.ServeHTTP(response, httptest.NewRequest("POST", "/v1/completions", bytes.NewReader(payload)))
		if response.Code != 200 || response.Body.String() != "data: {\"choices\":[{\"text\":\"ready\"}]}\r\n\r\ndata: [DONE]\n\n" {
			t.Fatalf("replay status %d, body %q", response.Code, response.Body)
		}
		if d := admit(t, s, r, now); d.NeedsPrefetch {
			t.Fatal("reloaded prefix still cold", d)
		}
		s.OnStreamClosed(r.Actor, true, false)
	}
	if s.trie.BookedUnionTokens() != 0 {
		t.Fatal("rebind leaked a reference")
	}
	if f := s.OnBackendFailure(1, now); f.Target != nil {
		t.Fatal(f)
	}
	if _, err := s.Admit(r, now); !errors.Is(err, core.ErrBackendDown) {
		t.Fatal(err)
	}
}

func TestBackendSampleRecoversDownState(t *testing.T) {
	cfg := DefaultPolicy()
	backend := NewReplayBackend(0, 900, 1000, []byte("data: [DONE]\n\n"))
	s := NewScheduler(NewPrefixTrie(), NewRoomCache(cfg.HeadroomFrac), [2]core.InferenceBackend{backend, nil}, cfg)
	s.OnBackendSample(0, 900, 1000, time.Now())
	s.OnBackendFailure(0, time.Now())
	if !s.room.Snapshot(0).Down {
		t.Fatal("failed backend remained available")
	}
	s.OnBackendSample(0, 900, 1000, time.Now().Add(time.Second))
	if s.room.Snapshot(0).Down || s.room.Snapshot(0).FreeBlocks != 900 {
		t.Fatalf("healthy sample did not restore backend: %+v", s.room.Snapshot(0))
	}
}

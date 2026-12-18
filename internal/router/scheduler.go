package router

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	"aegisplane/internal/core"
)

type AdmitRequest struct {
	Tenant      core.TenantID
	Lineage     core.LineageRootID
	Group       core.ForkGroupID
	Actor       core.ActorUID
	Tokens      []int32
	Priority    float64
	BranchCount int
}

type AdmitDecision struct {
	Backend                        core.BackendID
	Spilled, NeedsPrefetch, Queued bool
	Paused                         []core.ForkGroupID
}

type ReconcileDecision struct{ Paused, Resumed []core.ForkGroupID }

type FailoverDecision struct {
	Target    *core.BackendID
	Rebound   []core.LineageRootID
	Suspended []core.ForkGroupID
}

type lineageKey struct {
	tenant core.TenantID
	root   core.LineageRootID
}

type groupState struct {
	id                core.ForkGroupID
	lineage           lineageKey
	branches, streams int
	priority          float64
	waiting           time.Time
	winner            core.ActorUID
	actors            map[core.ActorUID]*actorState
}

type actorState struct {
	group                                            *groupState
	backend                                          core.BackendID
	blocks                                           []core.BlockID
	tail                                             int
	streaming, suspended, draining, leaked, prefetch bool
	reserved, offline                                bool
	abort                                            func(error)
	stopBackend                                      context.CancelCauseFunc
}

type Scheduler struct {
	mu       sync.Mutex
	trie     *PrefixTrie
	room     *RoomCache
	backends [2]core.InferenceBackend
	cfg      Policy
	primary  map[lineageKey]core.BackendID
	groups   map[core.ForkGroupID]*groupState
	actors   map[core.ActorUID]*actorState
	now      time.Time
}

func NewScheduler(trie *PrefixTrie, room *RoomCache, backends [2]core.InferenceBackend, cfg Policy) *Scheduler {
	for i, backend := range backends {
		if backend == nil {
			room.MarkDown(core.BackendID(i), true)
		}
	}
	return &Scheduler{trie: trie, room: room, backends: backends, cfg: cfg, primary: make(map[lineageKey]core.BackendID), groups: make(map[core.ForkGroupID]*groupState), actors: make(map[core.ActorUID]*actorState)}
}

func (s *Scheduler) RegisterLineage(tenant core.TenantID, lineage core.LineageRootID, group core.ForkGroupID, branchCount int) core.BackendID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.register(lineageKey{tenant, lineage}, group, branchCount)
}

func (s *Scheduler) register(key lineageKey, id core.ForkGroupID, branches int) core.BackendID {
	be, ok := s.primary[key]
	if !ok {
		a, b := s.room.Snapshot(0), s.room.Snapshot(1)
		if !b.Down && (a.Down || b.Util < a.Util) {
			be = 1
		}
		s.primary[key] = be
	}
	if id.IsZero() {
		return be
	}
	if g := s.groups[id]; g != nil {
		if g.lineage != key {
			panic("group lineage changed")
		}
		return be
	}
	if branches < 1 || branches > s.cfg.MaxBranches {
		panic("invalid branch count")
	}
	s.groups[id] = &groupState{id: id, lineage: key, branches: branches, actors: make(map[core.ActorUID]*actorState)}
	return be
}

func (s *Scheduler) Admit(req AdmitRequest, now time.Time) (AdmitDecision, error) {
	return s.admit(req, now, nil)
}

func (s *Scheduler) admit(req AdmitRequest, now time.Time, abort func(error)) (AdmitDecision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
	if req.Group.IsZero() {
		req.Group = core.ForkGroupID(req.Actor)
	}
	primary := s.register(lineageKey{req.Tenant, req.Lineage}, req.Group, max(1, req.BranchCount))
	peer := 1 - primary
	r, p := s.room.Snapshot(primary), s.room.Snapshot(peer)
	if r.Down && p.Down {
		return AdmitDecision{}, core.ErrBackendDown
	}
	g := s.groups[req.Group]
	if !g.winner.IsZero() && g.winner != req.Actor {
		return AdmitDecision{}, core.ErrStaleBranch
	}
	a := s.actors[req.Actor]
	if a != nil && (a.group != g || a.draining) {
		return AdmitDecision{}, core.ErrStaleBranch
	}
	if a != nil && a.leaked {
		return AdmitDecision{}, core.ErrLeakSuspected
	}
	d := AdmitDecision{Backend: primary}
	if g.streams >= s.cfg.GroupActiveSemaphore || (a != nil && a.streaming) {
		d.Queued = true
		return d, nil
	}
	chunkKey := req.Lineage
	if s.trie.FlatMode {
		chunkKey = core.LineageRootID(req.Actor)
	}
	blocks, tail := core.ChunkBlocks(req.Tenant, chunkKey, req.Tokens)
	extra := (tail + core.KVBlockSize - 1) / core.KVBlockSize
	fits := func(be core.BackendID) bool {
		demand := s.pending(be, req.Actor)
		demand.add(blocks, extra)
		return s.room.Fit(be, demand.need(s.trie, be))
	}
	spill := r.Util >= s.cfg.PauseThreshold || (g.branches > 1 && r.Util >= s.cfg.SpillThreshold)
	if r.Down || (spill && p.Util < s.cfg.ResumeCeiling && fits(peer)) {
		d.Backend = peer
		d.Spilled = true
	}
	if a == nil {
		a = &actorState{group: g, suspended: true}
		s.actors[req.Actor] = a
		g.actors[req.Actor] = a
	}
	s.trie.book(req.Tenant, req.Actor, blocks, tail)
	a.blocks, a.tail = blocks, tail
	a.backend = d.Backend
	defer s.refreshRoom()
	if len(g.actors) == 1 || req.Priority != 0 {
		g.priority = req.Priority
	}
	if g.priority == 0 {
		g.priority = 1
	}
	target := s.room.Snapshot(d.Backend)
	if target.Util >= s.cfg.PauseThreshold {
		d.Paused = s.pause(d.Backend, g, now)
	}
	if !g.waiting.IsZero() || target.Util >= s.cfg.PauseThreshold || !fits(d.Backend) {
		d.Queued = true
		a.reserved = false
		s.trie.SetActive(req.Actor, false)
		a.suspended = true
		if !g.acting(0) && !g.acting(1) && g.waiting.IsZero() {
			g.waiting = now
		}
		return d, nil
	}
	a.offline = false
	a.suspended = false
	s.trie.SetActive(req.Actor, true)
	a.reserved = false
	a.streaming = true
	a.abort = abort
	g.streams++
	d.NeedsPrefetch = d.Spilled || a.prefetch
	return d, nil
}

func (s *Scheduler) refreshRoom() { s.room.trieChanged(s.trie.Version()) }

func (g *groupState) acting(be core.BackendID) bool {
	for _, a := range g.actors {
		if a.backend == be && !a.suspended && !a.draining && !a.leaked {
			return true
		}
	}
	return false
}

func (g *groupState) effective(now time.Time, cfg Policy) float64 {
	if g.waiting.IsZero() {
		return g.priority
	}
	boost := math.Exp2(now.Sub(g.waiting).Seconds() / cfg.DecayTau.Seconds())
	return g.priority / min(cfg.MaxDecayBoost, boost)
}

func groupOrder(a, b *groupState) int { return bytes.Compare(a.id[:], b.id[:]) }

type blockDemand struct {
	blocks map[core.BlockID]struct{}
	tails  int
}

func newDemand() blockDemand { return blockDemand{blocks: make(map[core.BlockID]struct{})} }

func (d *blockDemand) add(blocks []core.BlockID, tailBlocks int) {
	for _, b := range blocks {
		d.blocks[b] = struct{}{}
	}
	d.tails += tailBlocks
}

func (d blockDemand) need(t *PrefixTrie, be core.BackendID) int {
	return t.UncachedBlocks(be, slices.Collect(maps.Keys(d.blocks))) + d.tails
}

func (a *actorState) tailBlocks() int { return (a.tail + core.KVBlockSize - 1) / core.KVBlockSize }

func (s *Scheduler) pending(be core.BackendID, exclude core.ActorUID) blockDemand {
	d := newDemand()
	for id, a := range s.actors {
		if id != exclude && a.backend == be && (a.streaming || a.reserved || a.leaked) {
			d.add(a.blocks, a.tailBlocks())
		}
	}
	return d
}

func (g *groupState) demand(be core.BackendID) blockDemand {
	d := newDemand()
	for _, a := range g.actors {
		if a.backend == be && !a.draining && !a.leaked && !a.offline {
			d.add(a.blocks, a.tailBlocks())
		}
	}
	return d
}

func (g *groupState) size(be core.BackendID) int { d := g.demand(be); return len(d.blocks) + d.tails }

func (s *Scheduler) setPaused(g *groupState, now time.Time) {
	g.waiting = now
	for id, a := range g.actors {
		if !a.draining && !a.leaked {
			s.trie.SetActive(id, false)
			a.suspended = true
			a.reserved = false
		}
	}
}

func (s *Scheduler) pause(be core.BackendID, arrival *groupState, now time.Time) []core.ForkGroupID {
	var own, global []*groupState
	tenant := arrival.lineage.tenant
	for _, g := range s.groups {
		if !g.acting(be) {
			continue
		}
		if g.lineage.tenant == tenant {
			own = append(own, g)
		}
		if g.effective(now, s.cfg) > arrival.effective(now, s.cfg) {
			global = append(global, g)
		}
	}
	candidates := global
	if len(own) > 1 && s.trie.TenantBookedTokens(tenant) > s.cfg.TenantTokenQuota {
		candidates = own
	}
	if len(candidates) == 0 {
		return nil
	}
	smallest := slices.MinFunc(candidates, func(a, b *groupState) int {
		if c := cmp.Compare(a.size(be), b.size(be)); c != 0 {
			return c
		}
		return groupOrder(a, b)
	})
	s.setPaused(smallest, now)
	return []core.ForkGroupID{smallest.id}
}

func (s *Scheduler) OnBackendSample(be core.BackendID, free, total int, now time.Time) ReconcileDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
	before := s.room.Snapshot(be)
	crossed := s.room.Sample(be, free, total, s.trie.Version())
	r := s.room.Snapshot(be)
	if r.Down || (!crossed && before.TotalBlocks != 0 && (r.Util >= s.cfg.ResumeCeiling || free == before.FreeBlocks && total == before.TotalBlocks)) {
		return ReconcileDecision{}
	}
	defer s.refreshRoom()
	if r.Util >= s.cfg.PauseThreshold {
		var arrival *groupState
		for _, g := range s.groups {
			if !g.acting(be) && (g.waiting.IsZero() || s.primary[g.lineage] != be) {
				continue
			}
			if arrival == nil || g.effective(now, s.cfg) < arrival.effective(now, s.cfg) || (g.effective(now, s.cfg) == arrival.effective(now, s.cfg) && groupOrder(g, arrival) < 0) {
				arrival = g
			}
		}
		if arrival != nil {
			return ReconcileDecision{Paused: s.pause(be, arrival, now)}
		}
	}
	if r.Util >= s.cfg.ResumeCeiling {
		return ReconcileDecision{}
	}
	type candidate struct {
		g    *groupState
		need int
	}
	var paused []candidate
	for _, g := range s.groups {
		if g.waiting.IsZero() {
			continue
		}
		eligible := true
		present := false
		for _, a := range g.actors {
			if a.draining || a.leaked || a.offline {
				continue
			}
			present = present || a.backend == be
			if a.backend != be {
				other := s.room.Snapshot(a.backend)
				if other.Down || other.Util >= s.cfg.ResumeCeiling {
					eligible = false
				}
			}
		}
		if present && eligible {
			paused = append(paused, candidate{g, g.demand(be).need(s.trie, be)})
		}
	}
	slices.SortFunc(paused, func(a, b candidate) int {
		if c := cmp.Compare(a.g.effective(now, s.cfg), b.g.effective(now, s.cfg)); c != 0 {
			return c
		}
		return groupOrder(a.g, b.g)
	})
	var budget [2]int
	var held [2]blockDemand
	for i := range budget {
		b := core.BackendID(i)
		r := s.room.Snapshot(b)
		held[i] = s.pending(b, core.ActorUID{})
		ceiling := int(math.Floor(s.cfg.ResumeCeiling * float64(r.TotalBlocks)))
		budget[i] = min(r.FreeBlocks-r.Reserved, ceiling-(r.TotalBlocks-r.FreeBlocks)) - held[i].need(s.trie, b)
	}
	selected := paused[:0]
	for _, c := range paused {
		added := [2]blockDemand{newDemand(), newDemand()}
		for _, a := range c.g.actors {
			if a.streaming || a.reserved || a.leaked || a.draining || a.offline {
				continue
			}
			b := a.backend
			for _, id := range a.blocks {
				if _, ok := held[b].blocks[id]; !ok {
					added[b].blocks[id] = struct{}{}
				}
			}
			added[b].tails += a.tailBlocks()
		}
		needs := [2]int{added[0].need(s.trie, 0), added[1].need(s.trie, 1)}
		if needs[be] > budget[be] || (needs[1-be] > 0 && needs[1-be] > budget[1-be]) {
			continue
		}
		selected = append(selected, c)
		for b := range held {
			maps.Copy(held[b].blocks, added[b].blocks)
			budget[b] -= needs[b]
		}
	}
	slices.SortStableFunc(selected, func(a, b candidate) int { return cmp.Compare(b.need, a.need) })
	var d ReconcileDecision
	for _, c := range selected {
		c.g.waiting = time.Time{}
		for id, a := range c.g.actors {
			if !a.draining && !a.leaked && !a.offline {
				a.reserved = !a.streaming
				a.suspended = false
				s.trie.SetActive(id, true)
			}
		}
		d.Resumed = append(d.Resumed, c.g.id)
	}
	return d
}

func (s *Scheduler) OnBackendFailure(be core.BackendID, now time.Time) FailoverDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
	s.room.MarkDown(be, true)
	s.trie.WipeBackendResident(be)
	defer s.refreshRoom()
	peer := 1 - be
	if s.backends[peer] == nil {
		return FailoverDecision{}
	}
	r := s.room.Snapshot(peer)
	for _, a := range s.actors {
		if a.backend == be && a.stopBackend != nil {
			a.stopBackend(core.ErrBackendDown)
		}
	}
	if r.Down {
		return FailoverDecision{}
	}
	d := FailoverDecision{Target: &peer}
	for key, primary := range s.primary {
		if primary == be {
			s.primary[key] = peer
			d.Rebound = append(d.Rebound, key.root)
		}
	}
	slices.SortFunc(d.Rebound, func(a, b core.LineageRootID) int { return bytes.Compare(a[:], b[:]) })
	for _, g := range s.groups {
		moved := false
		for _, a := range g.actors {
			if a.backend == be {
				a.backend = peer
				a.prefetch = true
				moved = true
			}
		}
		if moved && r.Util >= s.cfg.PauseThreshold && g.waiting.IsZero() {
			s.setPaused(g, now)
			d.Suspended = append(d.Suspended, g.id)
		}
	}
	slices.SortFunc(d.Suspended, func(a, b core.ForkGroupID) int { return bytes.Compare(a[:], b[:]) })
	return d
}

func (s *Scheduler) OnPromote(group core.ForkGroupID, winner core.ActorUID, now time.Time) (losers []core.ActorUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.now = now
	g := s.groups[group]
	if g == nil {
		return nil
	}
	if !g.winner.IsZero() && g.winner != winner {
		panic("conflicting promotion")
	}
	g.winner = winner
	for id, a := range g.actors {
		if id == winner || a.draining {
			continue
		}
		losers = append(losers, id)
		s.drain(id, a)
	}
	s.refreshRoom()
	slices.SortFunc(losers, func(a, b core.ActorUID) int { return bytes.Compare(a[:], b[:]) })
	return
}

func (s *Scheduler) drain(id core.ActorUID, a *actorState) {
	a.draining = true
	if a.streaming {
		if a.abort != nil {
			a.abort(core.ErrStaleBranch)
		}
		return
	}
	if !a.leaked {
		s.trie.Release(id)
		delete(a.group.actors, id)
		delete(s.actors, id)
	}
}

func (s *Scheduler) OnSandboxSuspended(actor core.ActorUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.actors[actor]; a != nil {
		a.offline = true
		a.reserved = false
		a.suspended = true
		s.trie.SetActive(actor, false)
		s.refreshRoom()
	}
}

func (s *Scheduler) OnStreamClosed(actor core.ActorUID, aborted bool, leaked bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.actors[actor]
	if a == nil || !a.streaming {
		return
	}
	a.streaming = false
	a.abort = nil
	a.stopBackend = nil
	a.group.streams--
	if leaked {
		a.leaked = true
		a.suspended = true
		s.trie.SetActive(actor, false)
	} else if aborted || a.draining {
		s.trie.Release(actor)
		delete(a.group.actors, actor)
		delete(s.actors, actor)
	}
	s.refreshRoom()
}

func (s *Scheduler) startAttempt(actor core.ActorUID, be core.BackendID, cancel context.CancelCauseFunc) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.actors[actor]
	if a == nil || !a.streaming || a.draining {
		return core.ErrStaleBranch
	}
	if a.backend != be || s.room.Snapshot(be).Down {
		return core.ErrBackendDown
	}
	a.stopBackend = cancel
	return nil
}

func (s *Scheduler) canRebuild(actor core.ActorUID, be core.BackendID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.actors[actor]
	return a != nil && a.streaming && a.backend == be && a.prefetch && !a.suspended && !a.draining && s.room.Fit(be, s.pending(be, core.ActorUID{}).need(s.trie, be))
}

func (s *Scheduler) resident(actor core.ActorUID, be core.BackendID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.actors[actor]
	if a != nil && a.streaming && a.backend == be && !s.room.Snapshot(be).Down {
		s.trie.MarkResident(be, a.blocks)
		a.prefetch = false
		s.refreshRoom()
	}
}

func (s *Scheduler) EstimatedQueueWaitSec() float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var total float64
	count := 0
	for _, g := range s.groups {
		if !g.waiting.IsZero() {
			total += s.now.Sub(g.waiting).Seconds()
			count++
		}
	}
	if count == 0 {
		return 0
	}
	return total / float64(count)
}

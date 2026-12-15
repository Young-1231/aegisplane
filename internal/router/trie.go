package router

import (
	"slices"
	"sync"

	"aegisplane/internal/core"
)

type programHold struct {
	releaseOnce      sync.Once
	tenant           core.TenantID
	blocks           []core.BlockID
	tailLen          int
	active, released bool
}

type PrefixTrie struct {
	mu             sync.Mutex
	FlatMode       bool
	version        uint64
	booked, active map[core.BlockID]int
	resident       [2]map[core.BlockID]struct{}
	holds          map[core.ActorUID]*programHold
}

func NewPrefixTrie() *PrefixTrie {
	return &PrefixTrie{booked: make(map[core.BlockID]int), active: make(map[core.BlockID]int), resident: [2]map[core.BlockID]struct{}{{}, {}}, holds: make(map[core.ActorUID]*programHold)}
}

func (t *PrefixTrie) Book(tenant core.TenantID, lineage core.LineageRootID, actor core.ActorUID, tokens []int32, be core.BackendID) (blocks []core.BlockID, tailLen int) {
	key := lineage
	if t.FlatMode {
		key = core.LineageRootID(actor)
	}
	blocks, tailLen = core.ChunkBlocks(tenant, key, tokens)
	t.book(tenant, actor, blocks, tailLen)
	return
}

func (t *PrefixTrie) book(tenant core.TenantID, actor core.ActorUID, blocks []core.BlockID, tailLen int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := t.holds[actor]
	if h == nil {
		h = &programHold{tenant: tenant, active: true}
		t.holds[actor] = h
	}
	if tenant != h.tenant || len(blocks)*core.KVBlockSize+tailLen < len(h.blocks)*core.KVBlockSize+h.tailLen || !slices.Equal(blocks[:len(h.blocks)], h.blocks) {
		panic("booking must extend the actor's prefix")
	}
	for _, b := range blocks[len(h.blocks):] {
		t.booked[b]++
		if h.active {
			t.active[b]++
		}
	}
	h.blocks = slices.Clone(blocks)
	h.tailLen = tailLen
	t.version++
}

func drop(refs map[core.BlockID]int, b core.BlockID) bool {
	switch refs[b] {
	case 0:
		panic("block refcount underflow")
	case 1:
		delete(refs, b)
		return true
	default:
		refs[b]--
		return false
	}
}

func (t *PrefixTrie) SetActive(actor core.ActorUID, active bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := t.holds[actor]
	if h.active == active {
		return
	}
	for _, b := range h.blocks {
		if active {
			t.active[b]++
		} else {
			drop(t.active, b)
		}
	}
	h.active = active
	t.version++
}

func (t *PrefixTrie) Release(actor core.ActorUID) (freedBlocks int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := t.holds[actor]
	if h == nil {
		return 0
	}
	h.releaseOnce.Do(func() {
		for _, b := range h.blocks {
			if drop(t.booked, b) {
				freedBlocks++
			}
			if h.active {
				drop(t.active, b)
			}
		}
		h.released = true
		delete(t.holds, actor)
		t.version++
	})
	return
}

func (t *PrefixTrie) MarkResident(be core.BackendID, blocks []core.BlockID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	before := len(t.resident[be])
	for _, b := range blocks {
		t.resident[be][b] = struct{}{}
	}
	if before != len(t.resident[be]) {
		t.version++
	}
}

func (t *PrefixTrie) WipeBackendResident(be core.BackendID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	clear(t.resident[be])
	t.version++
}

func (t *PrefixTrie) UncachedBlocks(be core.BackendID, blocks []core.BlockID) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, b := range blocks {
		if _, ok := t.resident[be][b]; !ok {
			n++
		}
	}
	return n
}

func (t *PrefixTrie) ActiveUnionTokens() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(t.active) * core.KVBlockSize
	for _, h := range t.holds {
		if h.active {
			n += h.tailLen
		}
	}
	return n
}

func (t *PrefixTrie) BookedUnionTokens() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(t.booked) * core.KVBlockSize
	for _, h := range t.holds {
		n += h.tailLen
	}
	return n
}

func (t *PrefixTrie) ResidentUnionTokens(be core.BackendID) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.resident[be]) * core.KVBlockSize
}

func (t *PrefixTrie) TenantBookedTokens(tenant core.TenantID) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	blocks := make(map[core.BlockID]struct{})
	tails := 0
	for _, h := range t.holds {
		if h.tenant == tenant {
			for _, b := range h.blocks {
				blocks[b] = struct{}{}
			}
			tails += h.tailLen
		}
	}
	return len(blocks)*core.KVBlockSize + tails
}

func (t *PrefixTrie) Version() uint64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.version
}

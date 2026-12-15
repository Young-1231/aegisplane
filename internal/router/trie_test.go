package router

import (
	"maps"
	"math/rand"
	"slices"
	"sync"
	"testing"

	"aegisplane/internal/core"
)

func TestPrefixTrieBestOf8Accounting(t *testing.T) {
	trie := NewPrefixTrie()
	root := core.LineageRootID{1}
	parent := core.ActorUID{9}
	prefix := make([]int32, 12000)
	for i := range prefix {
		prefix[i] = int32(i)
	}
	trie.Book("tenant", root, parent, prefix, 0)
	for i := 1; i <= 8; i++ {
		tokens := append(slices.Clone(prefix), make([]int32, 1500)...)
		tokens[len(prefix)] = int32(i)
		trie.Book("tenant", root, core.ActorUID{byte(i)}, tokens, 0)
	}
	if got := trie.BookedUnionTokens(); got != 24000 || float64(8*13500)/float64(got) != 4.5 {
		t.Fatalf("best-of-8 union = %d", got)
	}
	trie.SetActive(parent, false)
	if trie.BookedUnionTokens() != 24000 || trie.ActiveUnionTokens() != 24000 {
		t.Fatal("parent suspension lost shared prefix")
	}
	trie.Release(parent)
	for i := 1; i < 8; i++ {
		trie.Release(core.ActorUID{byte(i)})
	}
	if got := trie.BookedUnionTokens(); got != 13500 {
		t.Fatalf("winner union = %d", got)
	}
	trie.Release(core.ActorUID{8})
	if trie.BookedUnionTokens() != 0 || trie.ActiveUnionTokens() != 0 {
		t.Fatal("final release retained tokens")
	}
}

func TestPrefixTrieTailNeverDedup(t *testing.T) {
	for tail := 0; tail < core.KVBlockSize; tail++ {
		trie := NewPrefixTrie()
		tokens := make([]int32, core.KVBlockSize+tail)
		for i := 1; i <= 2; i++ {
			trie.Book("t", core.LineageRootID{1}, core.ActorUID{byte(i)}, tokens, 0)
		}
		want := core.KVBlockSize + 2*tail
		if trie.BookedUnionTokens() != want || trie.TenantBookedTokens("t") != want {
			t.Fatalf("tail %d: union = %d, want %d", tail, trie.BookedUnionTokens(), want)
		}
		trie.SetActive(core.ActorUID{1}, false)
		if trie.ActiveUnionTokens() != len(tokens) {
			t.Fatalf("tail %d: active union = %d", tail, trie.ActiveUnionTokens())
		}
	}
}

func TestPrefixTrieReleaseOnceAndRandomizedProperty(t *testing.T) {
	trie := NewPrefixTrie()
	root := core.LineageRootID{1}
	trie.Book("t", root, core.ActorUID{1}, make([]int32, 32), 0)
	version := trie.Version()
	var wg sync.WaitGroup
	freed := make(chan int, 8)
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); freed <- trie.Release(core.ActorUID{1}) }()
	}
	wg.Wait()
	close(freed)
	n := 0
	for blocks := range freed {
		n += blocks
	}
	if n != 2 || trie.Version() != version+1 {
		t.Fatalf("concurrent release freed %d, version delta %d", n, trie.Version()-version)
	}
	rng := rand.New(rand.NewSource(42))
	type branch struct {
		tokens []int32
		active bool
	}
	var branches [16]*branch
	for step := 0; step < 5000; step++ {
		i := rng.Intn(len(branches))
		id := core.ActorUID{byte(i + 1)}
		b := branches[i]
		if b == nil {
			b = &branch{active: true}
			if parent := branches[rng.Intn(len(branches))]; parent != nil {
				b.tokens = slices.Clone(parent.tokens)
			}
			branches[i] = b
			trie.Book("t", root, id, b.tokens, 0)
		} else {
			switch rng.Intn(3) {
			case 0:
				for range 1 + rng.Intn(32) {
					b.tokens = append(b.tokens, rng.Int31())
				}
				trie.Book("t", root, id, b.tokens, 0)
			case 1:
				b.active = !b.active
				trie.SetActive(id, b.active)
			case 2:
				trie.Release(id)
				branches[i] = nil
			}
		}
		booked, active := map[core.BlockID]int{}, map[core.BlockID]int{}
		tails, activeTails := 0, 0
		for _, b := range branches {
			if b == nil {
				continue
			}
			blocks, tail := core.ChunkBlocks("t", root, b.tokens)
			tails += tail
			if b.active {
				activeTails += tail
			}
			for _, block := range blocks {
				booked[block]++
				if b.active {
					active[block]++
				}
			}
		}
		if !maps.Equal(trie.booked, booked) || !maps.Equal(trie.active, active) || trie.BookedUnionTokens() != len(booked)*16+tails || trie.ActiveUnionTokens() != len(active)*16+activeTails {
			t.Fatalf("ledger mismatch at step %d", step)
		}
	}
}

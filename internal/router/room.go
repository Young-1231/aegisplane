package router

import (
	"math"
	"sync"

	"aegisplane/internal/core"
)

type Room struct {
	Backend                           core.BackendID
	FreeBlocks, TotalBlocks, Reserved int
	Util                              float64
	Gen, TrieVersion                  uint64
	Down                              bool
}

type RoomCache struct {
	mu           sync.Mutex
	gen          uint64
	rooms        [2]Room
	headroomFrac float64
}

func NewRoomCache(headroomFrac float64) *RoomCache {
	return &RoomCache{headroomFrac: headroomFrac, rooms: [2]Room{{Backend: 0}, {Backend: 1}}}
}

func (c *RoomCache) Sample(be core.BackendID, free, total int, trieVersion uint64) (crossedBand bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if total <= 0 || free < 0 || free > total {
		panic("invalid backend capacity")
	}
	r := &c.rooms[be]
	prev := r.Util
	r.FreeBlocks = free
	r.TotalBlocks = total
	r.Reserved = max(0, int(math.Ceil(c.headroomFrac*float64(total))))
	r.Util = float64(total-free) / float64(total)
	if r.Down {
		r.FreeBlocks = 0
	}
	c.gen++
	r.Gen = c.gen
	r.TrieVersion = trieVersion
	for _, threshold := range [...]float64{.80, .85, .95} {
		if (prev < threshold) != (r.Util < threshold) {
			return true
		}
	}
	return false
}

func (c *RoomCache) MarkDown(be core.BackendID, down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := &c.rooms[be]
	r.Down = down
	if down {
		r.FreeBlocks = 0
	}
	c.gen++
	r.Gen = c.gen
}

func (c *RoomCache) trieChanged(version uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := range c.rooms {
		r := &c.rooms[i]
		if r.TrieVersion != version {
			c.gen++
			r.Gen = c.gen
			r.TrieVersion = version
		}
	}
}

func (c *RoomCache) Snapshot(be core.BackendID) Room {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rooms[be]
}

func (c *RoomCache) Fit(be core.BackendID, needBlocks int) bool {
	r := c.Snapshot(be)
	return !r.Down && r.FreeBlocks-r.Reserved >= needBlocks
}

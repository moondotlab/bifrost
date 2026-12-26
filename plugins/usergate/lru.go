package usergate

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"time"
)

const lruShardCount = 64

type lruNode[K comparable, V any] struct {
	key       K
	val       V
	expiresAt time.Time
	prev      *lruNode[K, V]
	next      *lruNode[K, V]
}

type lruShard[K comparable, V any] struct {
	mu    sync.Mutex
	cap   int
	items map[K]*lruNode[K, V]
	head  *lruNode[K, V] // most recently used
	tail  *lruNode[K, V] // least recently used
}

// shardedLRU is a fixed-capacity, concurrency-safe LRU cache with per-entry TTL.
// It uses an intrusive doubly-linked list so cache hits perform zero heap allocations.
type shardedLRU[K comparable, V any] struct {
	hash   func(K) uint64
	shards [lruShardCount]lruShard[K, V]
}

func newShardedLRU[K comparable, V any](maxEntries int, hash func(K) uint64) *shardedLRU[K, V] {
	if maxEntries <= 0 {
		maxEntries = 1
	}
	perShardCap := (maxEntries + lruShardCount - 1) / lruShardCount
	if perShardCap < 1 {
		perShardCap = 1
	}
	c := &shardedLRU[K, V]{hash: hash}
	for i := range c.shards {
		c.shards[i].cap = perShardCap
		c.shards[i].items = make(map[K]*lruNode[K, V], min(perShardCap, 64))
	}
	return c
}

// fnv64a hashes s without allocating.
func fnv64a(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h uint64 = offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

// hashSHA256Key uses the first 8 bytes of a cryptographic digest directly as the shard key.
func hashSHA256Key(k [sha256.Size]byte) uint64 {
	return binary.LittleEndian.Uint64(k[:8])
}

func (c *shardedLRU[K, V]) shardFor(key K) *lruShard[K, V] {
	return &c.shards[c.hash(key)%lruShardCount]
}

// Get returns the cached value if present and not expired at now.
// On a hit, it moves the entry to the front with zero heap allocations.
func (c *shardedLRU[K, V]) Get(key K, now time.Time) (V, bool) {
	s := c.shardFor(key)
	s.mu.Lock()
	n, ok := s.items[key]
	if !ok {
		s.mu.Unlock()
		var zero V
		return zero, false
	}
	if !n.expiresAt.IsZero() && !now.Before(n.expiresAt) {
		s.removeNode(n)
		delete(s.items, key)
		s.mu.Unlock()
		var zero V
		return zero, false
	}
	s.moveToFront(n)
	val := n.val
	s.mu.Unlock()
	return val, true
}

// Set inserts or updates key with the given expiration time.
// If the shard is at capacity, the least-recently-used entry is evicted first.
func (c *shardedLRU[K, V]) Set(key K, val V, expiresAt time.Time) {
	s := c.shardFor(key)
	s.mu.Lock()
	if n, ok := s.items[key]; ok {
		n.val = val
		n.expiresAt = expiresAt
		s.moveToFront(n)
		s.mu.Unlock()
		return
	}
	for len(s.items) >= s.cap && s.tail != nil {
		evicted := s.tail
		s.removeNode(evicted)
		delete(s.items, evicted.key)
	}
	n := &lruNode[K, V]{
		key:       key,
		val:       val,
		expiresAt: expiresAt,
	}
	s.pushFront(n)
	s.items[key] = n
	s.mu.Unlock()
}

// Delete removes key from the cache if present.
func (c *shardedLRU[K, V]) Delete(key K) {
	s := c.shardFor(key)
	s.mu.Lock()
	if n, ok := s.items[key]; ok {
		s.removeNode(n)
		delete(s.items, key)
	}
	s.mu.Unlock()
}

// Len returns the approximate total number of entries across all shards.
func (c *shardedLRU[K, V]) Len() int {
	total := 0
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		total += len(s.items)
		s.mu.Unlock()
	}
	return total
}

func (s *lruShard[K, V]) pushFront(n *lruNode[K, V]) {
	n.prev = nil
	n.next = s.head
	if s.head != nil {
		s.head.prev = n
	} else {
		s.tail = n
	}
	s.head = n
}

func (s *lruShard[K, V]) removeNode(n *lruNode[K, V]) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		s.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		s.tail = n.prev
	}
	n.prev = nil
	n.next = nil
}

func (s *lruShard[K, V]) moveToFront(n *lruNode[K, V]) {
	if s.head == n {
		return
	}
	s.removeNode(n)
	s.pushFront(n)
}

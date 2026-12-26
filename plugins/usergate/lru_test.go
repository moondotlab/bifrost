package usergate

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestShardedLRU_BoundedEvictionAndTTL(t *testing.T) {
	c := newShardedLRU[string, int](128, fnv64a) // 2 entries per shard
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	for i := range 2000 {
		c.Set(fmt.Sprintf("k-%d", i), i, base.Add(time.Minute))
	}
	require.LessOrEqual(t, c.Len(), 128)

	// Verify TTL expiry
	c.Set("expiring", 42, base.Add(10*time.Second))
	v, ok := c.Get("expiring", base.Add(5*time.Second))
	require.True(t, ok)
	require.Equal(t, 42, v)

	_, ok = c.Get("expiring", base.Add(10*time.Second))
	require.False(t, ok)

	// Verify Delete
	c.Set("del", 9, base.Add(time.Minute))
	c.Delete("del")
	_, ok = c.Get("del", base)
	require.False(t, ok)
}

func TestShardedLRU_LRUPromotionOrder(t *testing.T) {
	c := newShardedLRU[string, string](lruShardCount*2, fnv64a)
	now := time.Now()
	exp := now.Add(time.Minute)

	var sameShard []string
	targetShard := fnv64a("seed") % lruShardCount
	for i := 0; len(sameShard) < 3; i++ {
		cand := fmt.Sprintf("key-%d", i)
		if fnv64a(cand)%lruShardCount == targetShard {
			sameShard = append(sameShard, cand)
		}
	}

	c.Set(sameShard[0], "a", exp)
	c.Set(sameShard[1], "b", exp)
	_, ok := c.Get(sameShard[0], now)
	require.True(t, ok)

	c.Set(sameShard[2], "c", exp)
	_, ok0 := c.Get(sameShard[0], now)
	_, ok1 := c.Get(sameShard[1], now)
	_, ok2 := c.Get(sameShard[2], now)
	require.True(t, ok0, "recently accessed key should stay")
	require.False(t, ok1, "least recently used key should be evicted")
	require.True(t, ok2, "newly inserted key should stay")
}

func TestShardedLRU_ConcurrentAccess(t *testing.T) {
	c := newShardedLRU[string, int](1024, fnv64a)
	now := time.Now()
	exp := now.Add(time.Minute)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 2000 {
				k := fmt.Sprintf("g-%d-k-%d", id, i%300)
				c.Set(k, i, exp)
				_, _ = c.Get(k, now)
				if i%17 == 0 {
					c.Delete(k)
				}
			}
		}(g)
	}
	wg.Wait()
	require.LessOrEqual(t, c.Len(), 1024)
}

func BenchmarkShardedLRUGetHit(b *testing.B) {
	c := newShardedLRU[string, int](10000, fnv64a)
	now := time.Now()
	exp := now.Add(time.Hour)
	for i := range 1000 {
		c.Set(fmt.Sprintf("k-%d", i), i, exp)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := c.Get("k-42", now); !ok {
			b.Fatal("expected cache hit")
		}
	}
}

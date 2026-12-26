package usergate

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBatchUsageSink_BatchFlushAndGracefulDrain(t *testing.T) {
	var mu sync.Mutex
	var flushed [][]UsageEvent
	sink := newBatchUsageSink(64, 3, time.Hour, time.Second, func(_ context.Context, batch []UsageEvent) error {
		cp := make([]UsageEvent, len(batch))
		copy(cp, batch)
		mu.Lock()
		flushed = append(flushed, cp)
		mu.Unlock()
		return nil
	}, nil)

	for i := range 5 {
		ok := sink.Enqueue(UsageEvent{RequestID: "r", UserID: "u", InputTokens: uint32(i)})
		require.True(t, ok)
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(flushed) == 1 && len(flushed[0]) == 3
	}, 2*time.Second, 10*time.Millisecond)

	require.NoError(t, sink.Close(context.Background()))
	mu.Lock()
	total := 0
	for _, b := range flushed {
		total += len(b)
	}
	mu.Unlock()
	require.Equal(t, 5, total)

	require.False(t, sink.Enqueue(UsageEvent{RequestID: "after"}))
	require.Equal(t, uint64(1), sink.Dropped())
}

func TestBatchUsageSink_TimerFlush(t *testing.T) {
	var mu sync.Mutex
	var count int
	sink := newBatchUsageSink(16, 100, 20*time.Millisecond, time.Second, func(_ context.Context, batch []UsageEvent) error {
		mu.Lock()
		count += len(batch)
		mu.Unlock()
		return nil
	}, nil)
	defer func() { _ = sink.Close(context.Background()) }()

	require.True(t, sink.Enqueue(UsageEvent{RequestID: "t1", UserID: "u1"}))
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return count == 1
	}, 2*time.Second, 10*time.Millisecond)
}

func TestBatchUsageSink_QueueFullDropsNonBlocking(t *testing.T) {
	release := make(chan struct{})
	sink := newBatchUsageSink(1, 1, time.Hour, 5*time.Second, func(_ context.Context, _ []UsageEvent) error {
		<-release
		return nil
	}, nil)

	sink.Enqueue(UsageEvent{RequestID: "1"})
	time.Sleep(20 * time.Millisecond)
	droppedAny := false
	for range 10 {
		if !sink.Enqueue(UsageEvent{RequestID: "overflow"}) {
			droppedAny = true
			break
		}
	}
	require.True(t, droppedAny)
	require.Greater(t, sink.Dropped(), uint64(0))

	close(release)
	require.NoError(t, sink.Close(context.Background()))
}

func TestBatchUsageSink_ConcurrentEnqueueAndClose(t *testing.T) {
	sink := newBatchUsageSink(256, 16, 5*time.Millisecond, time.Second, func(_ context.Context, _ []UsageEvent) error {
		return nil
	}, nil)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				sink.Enqueue(UsageEvent{RequestID: "r", UserID: "u"})
			}
		}()
	}
	time.Sleep(5 * time.Millisecond)
	require.NoError(t, sink.Close(context.Background()))
	wg.Wait()
}

func TestClickHouseIdentifierValidation(t *testing.T) {
	cfg := &Config{
		Auth: AuthConfig{Mode: AuthModeAPIKey},
		ClickHouse: ClickHouseConfig{
			Enabled:  true,
			Addrs:    []string{"127.0.0.1:9000"},
			Database: "default; DROP TABLE users",
			Table:    "user_usage_events",
		},
	}
	cfg.applyDefaults()
	require.Error(t, cfg.Validate())

	cfg.ClickHouse.Database = "default"
	cfg.ClickHouse.Table = "bad-table-name"
	require.Error(t, cfg.Validate())

	cfg.ClickHouse.Table = "user_usage_events"
	require.NoError(t, cfg.Validate())
}

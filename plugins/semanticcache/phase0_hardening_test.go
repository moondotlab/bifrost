package semanticcache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
)

func TestPostLLMHookClearsCacheStateOnError(t *testing.T) {
	plugin := &Plugin{
		config: &Config{DefaultCacheKey: "bucket"},
	}
	reqID := "req-err-1"
	state := plugin.createCacheState(reqID)
	state.ParamsHash = "abc"

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(schemas.BifrostContextKeyRequestID, reqID)

	_, _, err := plugin.PostLLMHook(ctx, nil, &schemas.BifrostError{
		Error: &schemas.ErrorField{Message: "upstream 500"},
	})
	assert.NoError(t, err)
	assert.Nil(t, plugin.getCacheState(reqID))
}

func TestCacheWriterDropsWhenSemaphoreFull(t *testing.T) {
	plugin := &Plugin{
		config:   &Config{VectorStoreNamespace: "ns"},
		writeSem: make(chan struct{}, 2),
	}

	release := make(chan struct{})
	var started atomic.Int32
	var wg sync.WaitGroup
	wg.Add(2)

	for range 2 {
		plugin.cacheWriter("id-busy", func(context.Context) {
			started.Add(1)
			wg.Done()
			<-release
		})
	}
	wg.Wait()
	assert.Equal(t, int32(2), started.Load())

	var droppedRan atomic.Bool
	plugin.cacheWriter("id-drop", func(context.Context) {
		droppedRan.Store(true)
	})
	time.Sleep(20 * time.Millisecond)
	assert.False(t, droppedRan.Load(), "write must be dropped when writeSem is saturated")

	close(release)
	plugin.WaitForPendingOperations()
}

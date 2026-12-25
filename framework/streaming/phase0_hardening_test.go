package streaming

import (
	"strings"
	"testing"
	"time"

	schemas "github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccumulatorTruncationPreservesMetadataAndBalancesCount(t *testing.T) {
	t.Setenv("BIFROST_STREAM_ACCUMULATOR_MAX_BYTES_PER_STREAM", "128")
	acc := NewAccumulator(nil, &noopLogger{})
	defer acc.Cleanup()

	reqID := "req-truncate-1"
	sc := acc.CreateStreamAccumulator(reqID, time.Now())
	assert.Equal(t, int64(1), acc.ActiveStreams())

	big := strings.Repeat("x", 256)
	raw := big
	err := acc.addChatStreamChunk(reqID, StreamTypeChat, &ChatStreamChunk{
		Timestamp:   time.Now(),
		ChunkIndex:  0,
		Delta:       &schemas.ChatStreamResponseChoiceDelta{Content: &big},
		RawResponse: &raw,
	}, false)
	require.NoError(t, err)

	// Terminal chunk carries usage and finish reason — must still be kept.
	reason := "stop"
	usage := &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 20, TotalTokens: 30}
	err = acc.addChatStreamChunk(reqID, StreamTypeChat, &ChatStreamChunk{
		Timestamp:    time.Now(),
		ChunkIndex:   1,
		FinishReason: &reason,
		TokenUsage:   usage,
		Delta:        &schemas.ChatStreamResponseChoiceDelta{Content: &big},
	}, true)
	require.NoError(t, err)

	sc.mu.Lock()
	assert.True(t, sc.contentTruncated)
	require.Len(t, sc.ChatStreamChunks, 1)
	assert.Nil(t, sc.ChatStreamChunks[0].Delta)
	assert.Nil(t, sc.ChatStreamChunks[0].RawResponse)
	require.NotNil(t, sc.ChatStreamChunks[0].TokenUsage)
	assert.Equal(t, 30, sc.ChatStreamChunks[0].TokenUsage.TotalTokens)
	require.NotNil(t, sc.ChatStreamChunks[0].FinishReason)
	assert.Equal(t, "stop", *sc.ChatStreamChunks[0].FinishReason)
	sc.mu.Unlock()

	require.NoError(t, acc.CleanupStreamAccumulator(reqID))
	assert.Equal(t, int64(0), acc.ActiveStreams())

	// Repeated cleanup must be idempotent and never go negative.
	acc.ForceCleanupStreamAccumulator(reqID)
	assert.Equal(t, int64(0), acc.ActiveStreams())
}

func TestAccumulatorMaxActiveStreamsAndImageFinalMetadata(t *testing.T) {
	t.Setenv("BIFROST_STREAM_ACCUMULATOR_MAX_STREAMS", "2")
	t.Setenv("BIFROST_STREAM_ACCUMULATOR_MAX_BYTES_PER_STREAM", "128")
	acc := NewAccumulator(nil, &noopLogger{})
	defer acc.Cleanup()

	acc.CreateStreamAccumulator("s1", time.Now())
	acc.CreateStreamAccumulator("s2", time.Now())
	acc.CreateStreamAccumulator("s3", time.Now())
	assert.LessOrEqual(t, acc.ActiveStreams(), int64(2))

	// Truncation must not grow ChatChunksSeen for dropped chunks.
	chatID := "chat-seen-cap"
	sc := acc.CreateStreamAccumulator(chatID, time.Now())
	big := strings.Repeat("a", 256)
	for i := range 50 {
		_ = acc.addChatStreamChunk(chatID, StreamTypeChat, &ChatStreamChunk{
			Timestamp:  time.Now(),
			ChunkIndex: i,
			Delta:      &schemas.ChatStreamResponseChoiceDelta{Content: &big},
		}, false)
	}
	sc.mu.Lock()
	assert.True(t, sc.contentTruncated)
	assert.Empty(t, sc.ChatChunksSeen)
	sc.mu.Unlock()

	// Final image chunk must preserve Usage and Latency while stripping B64JSON.
	imgID := "img-trunc"
	imgAcc := acc.CreateStreamAccumulator(imgID, time.Now())
	imgUsage := &schemas.ImageUsage{InputTokens: 5, TotalTokens: 5}
	_ = acc.addImageStreamChunk(imgID, &ImageStreamChunk{
		Timestamp:  time.Now(),
		ChunkIndex: 0,
		Delta: &schemas.BifrostImageGenerationStreamResponse{
			B64JSON:     big,
			Usage:       imgUsage,
			ExtraFields: schemas.BifrostResponseExtraFields{Latency: 42},
		},
	}, true)
	imgAcc.mu.Lock()
	require.Len(t, imgAcc.ImageStreamChunks, 1)
	require.NotNil(t, imgAcc.ImageStreamChunks[0].Delta)
	assert.Empty(t, imgAcc.ImageStreamChunks[0].Delta.B64JSON)
	assert.Equal(t, int64(42), imgAcc.ImageStreamChunks[0].Delta.ExtraFields.Latency)
	require.NotNil(t, imgAcc.ImageStreamChunks[0].Delta.Usage)
	assert.Equal(t, 5, imgAcc.ImageStreamChunks[0].Delta.Usage.TotalTokens)
	imgAcc.mu.Unlock()
}

func BenchmarkAccumulatorAddChatChunk(b *testing.B) {
	acc := NewAccumulator(nil, &noopLogger{})
	defer acc.Cleanup()

	reqID := "bench-stream"
	acc.CreateStreamAccumulator(reqID, time.Now())
	content := "hello"

	b.ResetTimer()
	i := 0
	for b.Loop() {
		chunk := acc.getChatStreamChunk()
		chunk.Timestamp = time.Now()
		chunk.ChunkIndex = i
		chunk.Delta = &schemas.ChatStreamResponseChoiceDelta{Content: &content}
		_ = acc.addChatStreamChunk(reqID, StreamTypeChat, chunk, false)
		i++
	}
}

type noopLogger struct{}

func (*noopLogger) Debug(string, ...any)                                           {}
func (*noopLogger) Info(string, ...any)                                            {}
func (*noopLogger) Warn(string, ...any)                                            {}
func (*noopLogger) Error(string, ...any)                                           {}
func (*noopLogger) Fatal(string, ...any)                                           {}
func (*noopLogger) SetLevel(schemas.LogLevel)                                      {}
func (*noopLogger) SetOutputType(schemas.LoggerOutputType)                         {}
func (*noopLogger) LogHTTPRequest(schemas.LogLevel, string) schemas.LogEventBuilder { return schemas.NoopLogEvent }

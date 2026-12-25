package telemetry

import (
	"context"
	"runtime"
	"testing"
	"time"

	schemas "github.com/maximhq/bifrost/core/schemas"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

func TestLowCardinalityModeDropsIdentityLabels(t *testing.T) {
	low := true
	user := true
	reg := prometheus.NewRegistry()
	plugin, err := Init(&Config{
		Registry:           reg,
		LowCardinalityMode: &low,
		UserLabelsEnabled:  &user,
		CustomLabels:       []string{"selected_key_id", "routing_rule_id", "user_id", "env"},
	}, nil, &noopLogger{})
	require.NoError(t, err)
	defer plugin.Cleanup()

	assert.False(t, plugin.userLabelsEnabled.Load())
	assert.Equal(t, []string{"env"}, plugin.customLabels)
	for _, label := range plugin.allBifrostLabels {
		_, dropped := highCardinalityIdentityLabels[label]
		assert.False(t, dropped, "label %q must be dropped in low cardinality mode", label)
	}
	for _, label := range plugin.allMCPLabels {
		_, dropped := highCardinalityIdentityLabels[label]
		assert.False(t, dropped, "MCP label %q must be dropped in low cardinality mode", label)
	}
}

func TestCollectPrometheusKeyValuesUnmatchedPath(t *testing.T) {
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod("GET")
	ctx.Request.SetRequestURI("/random/scanner/path/12345")

	labels := collectPrometheusKeyValues(ctx)
	assert.Equal(t, "__unmatched__", labels["path"])

	ctx.SetUserValue(string(schemas.BifrostContextKeyHTTPRoute), "/v1/chat/completions")
	labels = collectPrometheusKeyValues(ctx)
	assert.Equal(t, "/v1/chat/completions", labels["path"])
}

func BenchmarkPostLLMHookIntermediateStreamChunk(b *testing.B) {
	low := true
	plugin, err := Init(&Config{
		Registry:           prometheus.NewRegistry(),
		LowCardinalityMode: &low,
	}, nil, &noopLogger{})
	require.NoError(b, err)
	defer plugin.Cleanup()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(startTimeKey, time.Now())
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, false)
	resp := &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionStreamRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o",
				ChunkIndex:             5,
				Latency:                12,
			},
		},
	}

	before := runtime.NumGoroutine()
	b.ResetTimer()
	for b.Loop() {
		_, _, _ = plugin.PostLLMHook(ctx, resp, nil)
	}
	b.StopTimer()
	after := runtime.NumGoroutine()
	if after-before > 2 {
		b.Fatalf("expected no per-chunk goroutine spawn, delta=%d", after-before)
	}
}

type noopLogger struct{}

func (*noopLogger) Debug(string, ...any)                                      {}
func (*noopLogger) Info(string, ...any)                                       {}
func (*noopLogger) Warn(string, ...any)                                       {}
func (*noopLogger) Error(string, ...any)                                      {}
func (*noopLogger) Fatal(string, ...any)                                      {}
func (*noopLogger) SetLevel(schemas.LogLevel)                                 {}
func (*noopLogger) SetOutputType(schemas.LoggerOutputType)                    {}
func (*noopLogger) LogHTTPRequest(schemas.LogLevel, string) schemas.LogEventBuilder {
	return schemas.NoopLogEvent
}

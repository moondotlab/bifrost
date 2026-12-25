package tracing

import (
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
)

func TestFlushExpiredTraceDeletesInternalIDKeys(t *testing.T) {
	l := &phase0NoopLogger{}
	store := NewTraceStore(0, l)
	tracer := NewTracer(store, nil, l)
	defer tracer.Stop()

	trace := &schemas.Trace{
		TraceID:    "external-w3c-trace-id",
		InternalID: "internal-store-key",
	}
	tracer.deferredCompletions.Store(trace.InternalID, true)
	tracer.flushHolds.Store(trace.InternalID, &flushHold{count: 1})

	tracer.FlushExpiredTrace(trace)

	_, hasDeferred := tracer.deferredCompletions.Load(trace.InternalID)
	_, hasHold := tracer.flushHolds.Load(trace.InternalID)
	assert.False(t, hasDeferred, "deferredCompletions entry keyed by InternalID must be removed")
	assert.False(t, hasHold, "flushHolds entry keyed by InternalID must be removed")

	// Active parent trace whose InternalID == child's external TraceID must stay untouched.
	parentID := "parent-internal-id"
	tracer.deferredCompletions.Store(parentID, true)
	tracer.flushHolds.Store(parentID, &flushHold{count: 1})

	child := &schemas.Trace{
		TraceID:    parentID,
		InternalID: "child-internal-id",
	}
	tracer.deferredCompletions.Store(child.InternalID, true)
	tracer.flushHolds.Store(child.InternalID, &flushHold{count: 1})

	tracer.FlushExpiredTrace(child)

	_, childDeferred := tracer.deferredCompletions.Load(child.InternalID)
	_, childHold := tracer.flushHolds.Load(child.InternalID)
	assert.False(t, childDeferred, "child deferredCompletions entry must be removed")
	assert.False(t, childHold, "child flushHolds entry must be removed")

	_, parentDeferred := tracer.deferredCompletions.Load(parentID)
	_, parentHold := tracer.flushHolds.Load(parentID)
	assert.True(t, parentDeferred, "parent deferredCompletions entry must NOT be clobbered")
	assert.True(t, parentHold, "parent flushHolds entry must NOT be clobbered")
}

type phase0NoopLogger struct{}

func (*phase0NoopLogger) Debug(string, ...any)                                           {}
func (*phase0NoopLogger) Info(string, ...any)                                            {}
func (*phase0NoopLogger) Warn(string, ...any)                                            {}
func (*phase0NoopLogger) Error(string, ...any)                                           {}
func (*phase0NoopLogger) Fatal(string, ...any)                                           {}
func (*phase0NoopLogger) SetLevel(schemas.LogLevel)                                      {}
func (*phase0NoopLogger) SetOutputType(schemas.LoggerOutputType)                         {}
func (*phase0NoopLogger) LogHTTPRequest(schemas.LogLevel, string) schemas.LogEventBuilder {
	return schemas.NoopLogEvent
}

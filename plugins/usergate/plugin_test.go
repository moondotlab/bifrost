package usergate

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	schemas "github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/framework/modelcatalog/datasheet"
	"github.com/stretchr/testify/require"
)

type mockQuotaStore struct {
	mu           sync.Mutex
	reserveRes   ReserveResult
	reserveErr   error
	reserveReqs  []ReserveRequest
	settleReqs   []SettleRequest
	settleErrs   int
	settleResult SettleResult
	closed       atomic.Bool
	lookupKeys   map[string]*UserIdentity
	lookupErr    error
}

func (m *mockQuotaStore) LookupAPIKey(_ context.Context, keyHash string) (*UserIdentity, bool, error) {
	if m.lookupErr != nil {
		return nil, false, m.lookupErr
	}
	id, ok := m.lookupKeys[keyHash]
	return id, ok, nil
}

func (m *mockQuotaStore) Reserve(_ context.Context, req ReserveRequest) (ReserveResult, error) {
	m.mu.Lock()
	m.reserveReqs = append(m.reserveReqs, req)
	res, err := m.reserveRes, m.reserveErr
	m.mu.Unlock()
	return res, err
}

func (m *mockQuotaStore) Settle(_ context.Context, req SettleRequest) (SettleResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.settleErrs > 0 {
		m.settleErrs--
		return SettleResult{}, errors.New("transient redis error")
	}
	m.settleReqs = append(m.settleReqs, req)
	res := m.settleResult
	if !res.Settled && res.NewBalanceMicros == 0 {
		res.Settled = true
	}
	return res, nil
}

func (m *mockQuotaStore) Close() error {
	m.closed.Store(true)
	return nil
}

type mockUsageSink struct {
	mu     sync.Mutex
	events []UsageEvent
	closed atomic.Bool
}

func (m *mockUsageSink) Enqueue(ev UsageEvent) bool {
	m.mu.Lock()
	m.events = append(m.events, ev)
	m.mu.Unlock()
	return true
}

func (m *mockUsageSink) Dropped() uint64 { return 0 }
func (m *mockUsageSink) Close(_ context.Context) error {
	m.closed.Store(true)
	return nil
}

func newTestPlugin(t testing.TB, secret string, failOpen bool, q *mockQuotaStore, sink UsageSink) (*UserGatePlugin, string) {
	t.Helper()
	cfg := &Config{
		Enabled: true,
		Auth: AuthConfig{
			Mode:      AuthModeJWT,
			JWTSecret: schemas.NewSecretVar(secret),
		},
		Redis: RedisConfig{
			FailOpen: failOpen,
		},
		Quota: QuotaConfig{
			DefaultRPM:           schemas.Ptr(int64(60)),
			DefaultTPM:           schemas.Ptr(int64(100000)),
			DefaultReserveMicros: schemas.Ptr(int64(50000)),
			SettleWorkers:        2,
			SettleQueueCapacity:  32,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, q)
	require.NoError(t, err)
	p := InitWithDeps(cfg, nil, nil, auth, q, sink)
	tok := signHS256(t, secret, jwt.MapClaims{
		"sub":            "user-42",
		"tier":           "pro",
		"allowed_models": []string{"gpt-4*"},
		"exp":            time.Now().Add(time.Hour).Unix(),
	})
	return p, tok
}

func TestUserGate_BypassBoundaryAndAuthRejection(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	p, _ := newTestPlugin(t, "secret", false, q, sink)
	defer func() { require.NoError(t, p.Cleanup()) }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)

	// Exact bypass paths and A2A discovery/push routes bypass auth
	for _, bypassPath := range []string{
		"/health",
		"/health/details",
		"/livez",
		"/agents/a2a/demo/.well-known/agent-card.json",
		"/agents/a2a/demo/push/callback",
	} {
		resp, err := p.HTTPTransportPreHook(ctx, &schemas.HTTPRequest{Path: bypassPath})
		require.NoError(t, err)
		require.Nil(t, resp, "expected bypass for %s", bypassPath)
	}

	// Sibling prefix and traversal paths must NOT bypass auth
	for _, guardedPath := range []string{
		"/health-admin",
		"/metrics2",
		"/health/../v1/chat/completions",
		"/agents/a2a/demo/v1/message:send",
		"/v1/chat/completions",
	} {
		resp, err := p.HTTPTransportPreHook(ctx, &schemas.HTTPRequest{Path: guardedPath})
		require.NoError(t, err)
		require.NotNil(t, resp, "expected auth rejection for %s", guardedPath)
		require.Equal(t, 401, resp.StatusCode)
	}
	require.Empty(t, q.reserveReqs)
}

func TestUserGate_APIKeyTransportAndWebSocketUpgrade(t *testing.T) {
	const rawKey = "sk-ug-api-transport"
	q := &mockQuotaStore{
		reserveRes: ReserveResult{Allowed: true},
		lookupKeys: map[string]*UserIdentity{
			hashKeyHex(rawKey): {UserID: "api-u1", Tier: "starter"},
		},
	}
	sink := &mockUsageSink{}
	cfg := &Config{
		Enabled: true,
		Auth:    AuthConfig{Mode: AuthModeAPIKey},
		Quota: QuotaConfig{
			DefaultRPM:           schemas.Ptr(int64(60)),
			DefaultTPM:           schemas.Ptr(int64(10000)),
			DefaultReserveMicros: schemas.Ptr(int64(50000)),
			SettleWorkers:        1,
			SettleQueueCapacity:  16,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, q)
	require.NoError(t, err)
	p := InitWithDeps(cfg, nil, nil, auth, q, sink)
	defer func() { require.NoError(t, p.Cleanup()) }()

	// Valid WS upgrade authenticates user, opts identity into realtime turns,
	// and skips upgrade-level reservation.
	wsCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err := p.HTTPTransportPreHook(wsCtx, &schemas.HTTPRequest{
		Method:  "GET",
		Path:    "/v1/realtime",
		Headers: map[string]string{"x-api-key": rawKey, "Upgrade": "websocket"},
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Equal(t, "api-u1", wsCtx.Value(schemas.BifrostContextKeyUserID))
	require.Nil(t, wsCtx.Value(leaseContextKey))
	rtVals := wsCtx.GetRealtimeTurnValues()
	require.NotNil(t, rtVals)
	require.NotNil(t, rtVals[realtimeIdentityContextKey])
	require.Empty(t, q.reserveReqs)

	// Invalid API key returns 401
	resp, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), &schemas.HTTPRequest{
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"x-api-key": "bad-key"},
	})
	require.NoError(t, err)
	require.Equal(t, 401, resp.StatusCode)

	// Backend lookup error returns 503
	q.lookupErr = errors.New("redis down")
	resp, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), &schemas.HTTPRequest{
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"x-api-key": "another-uncached-key"},
	})
	require.NoError(t, err)
	require.Equal(t, 503, resp.StatusCode)
}

func TestUserGate_NoncePreventsRequestIDReplayBypass(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	p, tok := newTestPlugin(t, "secret", false, q, sink)

	// Caller replays same BifrostContextKeyRequestID on two distinct requests
	for range 2 {
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		ctx.SetValue(schemas.BifrostContextKeyRequestID, "attacker-replayed-id")
		httpReq := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}
		resp, err := p.HTTPTransportPreHook(ctx, httpReq)
		require.NoError(t, err)
		require.Nil(t, resp)
		require.NoError(t, p.HTTPTransportPostHook(ctx, httpReq, &schemas.HTTPResponse{StatusCode: 200}))
	}
	require.NoError(t, p.Cleanup())

	require.Len(t, q.reserveReqs, 2)
	require.NotEqual(t, q.reserveReqs[0].RequestID, q.reserveReqs[1].RequestID)
	require.NotEqual(t, "attacker-replayed-id", q.reserveReqs[0].RequestID)
	// ClickHouse event still correlates with BifrostContextKeyRequestID
	require.Len(t, sink.events, 2)
	require.Equal(t, "attacker-replayed-id", sink.events[0].RequestID)
}

func TestUserGate_QuotaDenialsAndFailModes(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: false, DenyReason: DenyReasonRPMExceeded, RetryAfterSeconds: 17}}
	p, tok := newTestPlugin(t, "secret", false, q, &mockUsageSink{})
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	req := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}
	resp, err := p.HTTPTransportPreHook(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 429, resp.StatusCode)
	require.Equal(t, "17", resp.Headers["Retry-After"])
	require.NoError(t, p.Cleanup())

	q2 := &mockQuotaStore{reserveRes: ReserveResult{Allowed: false, DenyReason: DenyReasonInsufficientBalance}}
	p2, tok2 := newTestPlugin(t, "secret", false, q2, &mockUsageSink{})
	resp, err = p2.HTTPTransportPreHook(ctx, &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok2}})
	require.NoError(t, err)
	require.Equal(t, 402, resp.StatusCode)
	require.NoError(t, p2.Cleanup())

	q3 := &mockQuotaStore{reserveErr: errors.New("redis down")}
	p3, tok3 := newTestPlugin(t, "secret", false, q3, &mockUsageSink{})
	resp, err = p3.HTTPTransportPreHook(ctx, &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok3}})
	require.NoError(t, err)
	require.Equal(t, 503, resp.StatusCode)
	require.NoError(t, p3.Cleanup())

	q4 := &mockQuotaStore{reserveErr: errors.New("redis down")}
	p4, tok4 := newTestPlugin(t, "secret", true, q4, &mockUsageSink{})
	ctx4 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = p4.HTTPTransportPreHook(ctx4, &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok4}})
	require.NoError(t, err)
	require.Nil(t, resp)
	lease := ctx4.Value(leaseContextKey).(*requestLease)
	require.Equal(t, int64(0), lease.reservedMicros)
	require.False(t, lease.enforceBalance)
	require.NoError(t, p4.Cleanup())
}

func TestUserGate_ModelAllowlistRejectionRefundsOnce(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	p, tok := newTestPlugin(t, "secret", false, q, sink)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	httpReq := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}

	resp, err := p.HTTPTransportPreHook(ctx, httpReq)
	require.NoError(t, err)
	require.Nil(t, resp)

	_, sc, err := p.PreLLMHook(ctx, &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "claude-3-opus"},
	})
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.Equal(t, 403, *sc.Error.StatusCode)
	require.False(t, *sc.Error.AllowFallbacks)

	require.NoError(t, p.HTTPTransportPostHook(ctx, httpReq, &schemas.HTTPResponse{StatusCode: 403}))
	require.NoError(t, p.HTTPTransportPostHook(ctx, httpReq, &schemas.HTTPResponse{StatusCode: 403}))
	require.NoError(t, p.Cleanup())

	require.Len(t, q.settleReqs, 1)
	require.Equal(t, int64(0), q.settleReqs[0].ActualMicros)
	require.True(t, q.settleReqs[0].EnforceBalance)
	require.Len(t, sink.events, 1)
	require.Equal(t, "error", sink.events[0].Status)
	require.Equal(t, "model_not_allowed", sink.events[0].ErrorType)
}

func TestUserGate_StreamingAndRetryStatusReset(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	p, tok := newTestPlugin(t, "secret", false, q, sink)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	httpReq := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}

	resp, err := p.HTTPTransportPreHook(ctx, httpReq)
	require.NoError(t, err)
	require.Nil(t, resp)

	// Attempt 1 fails with 429
	status429 := 429
	_, _, hErr := p.PostLLMHook(ctx, nil, &schemas.BifrostError{
		StatusCode: &status429,
		ExtraFields: schemas.BifrostErrorExtraFields{
			RequestType: schemas.ChatCompletionStreamRequest,
			Provider:    schemas.OpenAI,
		},
	})
	require.NoError(t, hErr)

	// Attempt 2 streams 50 intermediate chunks then succeeds
	chunk := &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionStreamRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o",
			},
		},
	}
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, false)
	for range 50 {
		out, bErr, err := p.PostLLMHook(ctx, chunk, nil)
		require.NoError(t, err)
		require.Nil(t, bErr)
		require.Same(t, chunk, out)
	}

	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
	finalChunk := &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 100, CompletionTokens: 50},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionStreamRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o",
			},
		},
	}
	_, _, hErr = p.PostLLMHook(ctx, finalChunk, nil)
	require.NoError(t, hErr)

	require.NoError(t, p.HTTPTransportPostHook(ctx, httpReq, &schemas.HTTPResponse{StatusCode: 200}))
	require.NoError(t, p.Cleanup())

	require.Len(t, q.settleReqs, 1)
	require.Equal(t, int64(150), q.settleReqs[0].TotalTokens)
	require.Len(t, sink.events, 1)
	require.Equal(t, "ok", sink.events[0].Status)
	require.Equal(t, uint16(200), sink.events[0].StatusCode, "success retry must reset stale 429")
	require.True(t, sink.events[0].IsStream)
}

func TestUserGate_SettleRetryAndConfigRedaction(t *testing.T) {
	q := &mockQuotaStore{
		reserveRes: ReserveResult{Allowed: true},
		settleErrs: 1, // fail once, succeed on retry
	}
	sink := &mockUsageSink{}
	p, tok := newTestPlugin(t, "super-secret", false, q, sink)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	httpReq := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}
	_, err := p.HTTPTransportPreHook(ctx, httpReq)
	require.NoError(t, err)
	require.NoError(t, p.HTTPTransportPostHook(ctx, httpReq, &schemas.HTTPResponse{StatusCode: 499}))
	require.NoError(t, p.Cleanup())

	require.Len(t, q.settleReqs, 1)
	require.Equal(t, uint64(0), p.FailedSettlements())

	// RedactConfig masks secrets
	redacted, err := p.RedactConfig(map[string]any{
		"enabled": true,
		"auth": map[string]any{
			"jwt_secret": "raw-jwt-secret",
		},
		"redis": map[string]any{
			"password": "raw-redis-password",
		},
	})
	require.NoError(t, err)
	authMap := redacted["auth"].(map[string]any)
	redisMap := redacted["redis"].(map[string]any)
	require.NotContains(t, authMap["jwt_secret"], "raw-jwt-secret")
	require.NotContains(t, redisMap["password"], "raw-redis-password")
}

func TestExtractUsageTokens_SpeechAndBilledUsage(t *testing.T) {
	in, out, _, _ := extractUsageTokens(&schemas.BifrostResponse{
		SpeechResponse: &schemas.BifrostSpeechResponse{
			Usage: &schemas.SpeechUsage{InputTokens: 30, OutputTokens: 120},
		},
	}, nil)
	require.Equal(t, 30, in)
	require.Equal(t, 120, out)

	in, out, _, _ = extractUsageTokens(nil, &schemas.BifrostError{
		ExtraFields: schemas.BifrostErrorExtraFields{
			BilledUsage: &schemas.BifrostLLMUsage{PromptTokens: 15, CompletionTokens: 25},
		},
	})
	require.Equal(t, 15, in)
	require.Equal(t, 25, out)
}

func TestUserGate_GoSDKPathFinalizesInPostLLMHook(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	p, _ := newTestPlugin(t, "secret", false, q, sink)

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(leaseContextKey, &requestLease{
		userID:         "sdk-u1",
		leaseID:        "sdk-lease-1",
		reservedMicros: 10000,
		enforceBalance: true,
		startTime:      time.Now(),
		viaTransport:   false,
	})
	_, _, err := p.PostLLMHook(ctx, &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 12, CompletionTokens: 8},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o",
			},
		},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, p.Cleanup())

	require.Len(t, q.settleReqs, 1)
	require.Equal(t, int64(20), q.settleReqs[0].TotalTokens)
	require.Len(t, sink.events, 1)
	require.Equal(t, "sdk-u1", sink.events[0].UserID)
}

func TestUserGate_RealtimeAndWebRTCPerTurnGovernance(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	p, tok := newTestPlugin(t, "secret", false, q, sink)

	// Unauthenticated WebRTC handshake is still rejected with 401.
	resp, err := p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), &schemas.HTTPRequest{
		Method: "POST",
		Path:   "/v1/realtime/calls",
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 401, resp.StatusCode)

	// Authenticated WebRTC handshake propagates identity only (no upgrade reservation/lease).
	handshakeCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = p.HTTPTransportPreHook(handshakeCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/realtime/calls",
		Headers: map[string]string{"Authorization": "Bearer " + tok},
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Empty(t, q.reserveReqs)

	snapshot := handshakeCtx.GetRealtimeTurnValues()
	require.NotNil(t, snapshot)
	require.Nil(t, snapshot[leaseContextKey], "lease must never be propagated across turns")

	newTurnCtx := func() *schemas.BifrostContext {
		c := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		for k, v := range snapshot {
			c.SetValue(k, v)
		}
		return c
	}

	// Turn 1: disallowed model -> 403 short-circuit, zero Reserve/Settle calls.
	t1Ctx := newTurnCtx()
	_, sc, err := p.PreLLMHook(t1Ctx, &schemas.BifrostRequest{
		RequestType: schemas.RealtimeRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "claude-3-opus"},
	})
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.Equal(t, 403, *sc.Error.StatusCode)
	require.Empty(t, q.reserveReqs)

	// Turn 2: allowed model, quota denied -> 429 short-circuit, zero phantom settle even on PostLLMHook.
	q.reserveRes = ReserveResult{Allowed: false, DenyReason: DenyReasonRPMExceeded, RetryAfterSeconds: 10}
	t2Ctx := newTurnCtx()
	_, sc, err = p.PreLLMHook(t2Ctx, &schemas.BifrostRequest{
		RequestType: schemas.RealtimeRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "gpt-4o-realtime-preview"},
	})
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.Equal(t, 429, *sc.Error.StatusCode)
	_, _, err = p.PostLLMHook(t2Ctx, nil, sc.Error)
	require.NoError(t, err)
	require.Len(t, q.reserveReqs, 1)
	require.Empty(t, q.settleReqs)

	// Turn 3: allowed model, succeeds on final chunk -> Reserve once, Settle once, emit 1 UsageEvent.
	q.reserveRes = ReserveResult{Allowed: true}
	t3Ctx := newTurnCtx()
	_, sc, err = p.PreLLMHook(t3Ctx, &schemas.BifrostRequest{
		RequestType: schemas.RealtimeRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "gpt-4o-realtime-preview"},
	})
	require.NoError(t, err)
	require.Nil(t, sc)
	t3Ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
	_, _, err = p.PostLLMHook(t3Ctx, &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 40, CompletionTokens: 60},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.RealtimeRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o-realtime-preview",
			},
		},
	}, nil)
	require.NoError(t, err)

	// Turn 4: allowed model, upstream failure -> full refund (ActualMicros == 0).
	t4Ctx := newTurnCtx()
	_, sc, err = p.PreLLMHook(t4Ctx, &schemas.BifrostRequest{
		RequestType: schemas.RealtimeRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "gpt-4o-realtime-preview"},
	})
	require.NoError(t, err)
	require.Nil(t, sc)
	status502 := 502
	_, _, err = p.PostLLMHook(t4Ctx, nil, &schemas.BifrostError{
		StatusCode: &status502,
		ExtraFields: schemas.BifrostErrorExtraFields{
			RequestType:            schemas.RealtimeRequest,
			Provider:               schemas.OpenAI,
			OriginalModelRequested: "gpt-4o-realtime-preview",
		},
	})
	require.NoError(t, err)

	// Turn 5: GPT Live control sideband (SkipBudgetAndRateLimits=true) skips Reserve/Settle.
	t5Ctx := newTurnCtx()
	t5Ctx.SetValue(schemas.BifrostContextKeySkipBudgetAndRateLimits, true)
	_, sc, err = p.PreLLMHook(t5Ctx, &schemas.BifrostRequest{
		RequestType: schemas.LiveSidebandRequest,
	})
	require.NoError(t, err)
	require.Nil(t, sc)
	require.Nil(t, t5Ctx.Value(leaseContextKey))

	// Verify all mounted OpenAI WebRTC/Live handshake POST routes are recognized.
	for _, path := range []string{
		"/v1/realtime",
		"/v1/realtime/calls",
		"/openai/realtime",
		"/openai/v1/realtime",
		"/openai/openai/realtime",
		"/openai/realtime/calls",
		"/openai/v1/realtime/calls",
		"/openai/openai/realtime/calls",
		"/v1/live/sessions",
		"/openai/live/sessions",
		"/openai/v1/live/sessions",
	} {
		require.True(t, p.isRealtimeSessionHandshake(&schemas.HTTPRequest{Method: "POST", Path: path}), "expected handshake for %s", path)
	}

	require.NoError(t, p.Cleanup())
	require.Len(t, q.reserveReqs, 3)
	require.Len(t, q.settleReqs, 2)
	turn3ID := q.reserveReqs[1].RequestID
	turn4ID := q.reserveReqs[2].RequestID
	require.NotEqual(t, turn3ID, turn4ID)
	settleByReq := make(map[string]SettleRequest, len(q.settleReqs))
	for _, s := range q.settleReqs {
		settleByReq[s.RequestID] = s
	}
	turn3Settle, ok := settleByReq[turn3ID]
	require.True(t, ok, "missing settlement for turn 3")
	turn4Settle, ok := settleByReq[turn4ID]
	require.True(t, ok, "missing settlement for turn 4")
	require.Equal(t, int64(100), turn3Settle.TotalTokens)
	require.Equal(t, int64(0), turn4Settle.ActualMicros)
	require.Len(t, sink.events, 2)
	require.Equal(t, "ok", sink.events[0].Status)
	require.Equal(t, "error", sink.events[1].Status)
	require.Equal(t, uint16(502), sink.events[1].StatusCode)
}

func TestUserGate_CalculateCostMicrosWithModelCatalog(t *testing.T) {
	inRate := 5e-6  // $5 / 1M input tokens
	outRate := 15e-6 // $15 / 1M output tokens
	ds := datasheet.NewTestStore(nil)
	ds.SetPricingRowsForTest([]configstoreTables.TableModelPricing{
		{
			Model:              "gpt-4o-test",
			Provider:           string(schemas.OpenAI),
			Mode:               "chat",
			InputCostPerToken:  &inRate,
			OutputCostPerToken: &outRate,
		},
	})
	mc := modelcatalog.NewTestCatalogWithDatasheet(ds)

	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	sink := &mockUsageSink{}
	cfg := &Config{
		Enabled: true,
		Auth:    AuthConfig{Mode: AuthModeJWT, JWTSecret: schemas.NewSecretVar("secret")},
		Quota: QuotaConfig{
			DefaultRPM:           schemas.Ptr(int64(60)),
			DefaultTPM:           schemas.Ptr(int64(100000)),
			DefaultReserveMicros: schemas.Ptr(int64(50000)),
			SettleWorkers:        1,
			SettleQueueCapacity:  16,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, q)
	require.NoError(t, err)
	p := InitWithDeps(cfg, nil, mc, auth, q, sink)

	// Normal response: 1000 input ($0.005) + 2000 output ($0.030) = $0.035 = 35_000 micros.
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(leaseContextKey, &requestLease{
		userID:         "u-cost",
		leaseID:        "l-cost-1",
		reservedMicros: 50000,
		enforceBalance: true,
		startTime:      time.Now(),
		viaTransport:   false,
	})
	_, _, err = p.PostLLMHook(ctx, &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 1000, CompletionTokens: 2000},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o-test",
			},
		},
	}, nil)
	require.NoError(t, err)

	// Cancelled/errored stream carrying BilledUsage: 500 input ($0.0025) + 100 output ($0.0015) = $0.004 = 4_000 micros.
	ctx2 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx2.SetValue(leaseContextKey, &requestLease{
		userID:         "u-cost",
		leaseID:        "l-cost-2",
		reservedMicros: 50000,
		enforceBalance: true,
		startTime:      time.Now(),
		viaTransport:   false,
	})
	status499 := 499
	_, _, err = p.PostLLMHook(ctx2, nil, &schemas.BifrostError{
		StatusCode: &status499,
		ExtraFields: schemas.BifrostErrorExtraFields{
			RequestType:            schemas.ChatCompletionStreamRequest,
			Provider:               schemas.OpenAI,
			OriginalModelRequested: "gpt-4o-test",
			BilledUsage:            &schemas.BifrostLLMUsage{PromptTokens: 500, CompletionTokens: 100},
		},
	})
	require.NoError(t, err)

	require.NoError(t, p.Cleanup())
	require.Len(t, q.settleReqs, 2)
	settleByReq := make(map[string]SettleRequest, len(q.settleReqs))
	for _, s := range q.settleReqs {
		settleByReq[s.RequestID] = s
	}
	cost1, ok := settleByReq["l-cost-1"]
	require.True(t, ok, "missing settlement for l-cost-1")
	cost2, ok := settleByReq["l-cost-2"]
	require.True(t, ok, "missing settlement for l-cost-2")
	require.Equal(t, int64(35000), cost1.ActualMicros)
	require.Equal(t, int64(4000), cost2.ActualMicros)
	require.Equal(t, int64(35000), sink.events[0].CostMicros)
	require.Equal(t, int64(4000), sink.events[1].CostMicros)
}

func BenchmarkPreLLMHookRealtimeTurn(b *testing.B) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	p, _ := newTestPlugin(b, "secret", false, q, &mockUsageSink{})
	defer func() { _ = p.Cleanup() }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(realtimeIdentityContextKey, &UserIdentity{
		UserID:        "rt-bench-user",
		Tier:          "pro",
		AllowedModels: []string{"gpt-4*"},
	})
	req := &schemas.BifrostRequest{
		RequestType: schemas.RealtimeRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "gpt-4o-realtime-preview"},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Clear turn-local lease so every iteration exercises the full realtime admission path.
		ctx.ClearValue(leaseContextKey)
		if _, sc, err := p.PreLLMHook(ctx, req); err != nil || sc != nil {
			b.Fatalf("unexpected error=%v sc=%v", err, sc)
		}
	}
}

func BenchmarkPostLLMHookIntermediateStreamChunk(b *testing.B) {
	p, _ := newTestPlugin(b, "secret", false, &mockQuotaStore{}, &mockUsageSink{})
	defer func() { _ = p.Cleanup() }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, false)
	chunk := &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionStreamRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o",
			},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := p.PostLLMHook(ctx, chunk, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPostLLMHookTerminal(b *testing.B) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	p, _ := newTestPlugin(b, "secret", false, q, &mockUsageSink{})
	defer func() { _ = p.Cleanup() }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	lease := &requestLease{
		userID:       "bench-u",
		leaseID:      "bench-lease",
		startTime:    time.Now(),
		viaTransport: true,
	}
	ctx.SetValue(leaseContextKey, lease)
	resp := &schemas.BifrostResponse{
		ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 100, CompletionTokens: 50},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType:            schemas.ChatCompletionRequest,
				Provider:               schemas.OpenAI,
				OriginalModelRequested: "gpt-4o",
			},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHTTPTransportPreHookJWT(b *testing.B) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	p, tok := newTestPlugin(b, "secret", false, q, &mockUsageSink{})
	defer func() { _ = p.Cleanup() }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	req := &schemas.HTTPRequest{
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + tok},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.HTTPTransportPreHook(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHTTPTransportPreHookAPIKey(b *testing.B) {
	const rawKey = "sk-ug-bench-transport"
	q := &mockQuotaStore{
		reserveRes: ReserveResult{Allowed: true},
		lookupKeys: map[string]*UserIdentity{
			hashKeyHex(rawKey): {UserID: "api-bench", Tier: "pro"},
		},
	}
	cfg := &Config{
		Enabled: true,
		Auth:    AuthConfig{Mode: AuthModeAPIKey},
		Quota: QuotaConfig{
			DefaultRPM:           schemas.Ptr(int64(60)),
			DefaultTPM:           schemas.Ptr(int64(100000)),
			DefaultReserveMicros: schemas.Ptr(int64(50000)),
			SettleWorkers:        1,
			SettleQueueCapacity:  16,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, q)
	if err != nil {
		b.Fatal(err)
	}
	p := InitWithDeps(cfg, nil, nil, auth, q, &mockUsageSink{})
	defer func() { _ = p.Cleanup() }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	req := &schemas.HTTPRequest{
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"x-api-key": rawKey},
	}
	if _, err := p.HTTPTransportPreHook(ctx, req); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.HTTPTransportPreHook(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

func TestUserGate_PassthroughVirtualKeys(t *testing.T) {
	const rawKey = "sk-ug-valid-key"
	q := &mockQuotaStore{
		reserveRes: ReserveResult{Allowed: true},
		lookupKeys: map[string]*UserIdentity{
			hashKeyHex(rawKey): {UserID: "ug-u1", Tier: "pro"},
		},
	}
	newPlugin := func(passthrough bool) *UserGatePlugin {
		cfg := &Config{
			Enabled: true,
			Auth: AuthConfig{
				Mode:                   AuthModeBoth,
				JWTSecret:              schemas.NewSecretVar("test-secret"),
				APIKeyPrefix:           "sk-ug-",
				PassthroughVirtualKeys: passthrough,
			},
			Quota: QuotaConfig{
				DefaultRPM:           schemas.Ptr(int64(60)),
				DefaultTPM:           schemas.Ptr(int64(100000)),
				DefaultReserveMicros: schemas.Ptr(int64(50000)),
				SettleWorkers:        1,
				SettleQueueCapacity:  16,
			},
		}
		cfg.applyDefaults()
		auth, err := NewAuthenticator(cfg.Auth, q)
		require.NoError(t, err)
		return InitWithDeps(cfg, nil, nil, auth, q, &mockUsageSink{})
	}

	// Enabled: legacy VK headers pass straight through without touching quota or setting usergate auth flag.
	p := newPlugin(true)
	defer func() { _ = p.Cleanup() }()
	for _, headers := range []map[string]string{
		{"x-bf-vk": "legacy-vk-value"},
		{"Authorization": "Bearer sk-bf-abc123"},
		{"x-api-key": "sk-bf-abc123"},
	} {
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		resp, err := p.HTTPTransportPreHook(ctx, &schemas.HTTPRequest{
			Method:  "POST",
			Path:    "/v1/chat/completions",
			Headers: headers,
		})
		require.NoError(t, err)
		require.Nil(t, resp)
		require.Nil(t, ctx.Value(schemas.BifrostContextKeyUserGateAuthenticated))
		require.Nil(t, ctx.TrustedValue(schemas.BifrostContextKeyUserGateAuthenticated))
		require.Nil(t, ctx.Value(leaseContextKey))
	}
	require.Empty(t, q.reserveReqs)

	// Smuggling x-bf-vk alongside a usergate-prefixed key MUST NOT bypass usergate.
	smuggleCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	smuggleResp, err := p.HTTPTransportPreHook(smuggleCtx, &schemas.HTTPRequest{
		Method: "POST",
		Path:   "/v1/chat/completions",
		Headers: map[string]string{
			"x-bf-vk":       "sk-bf-smuggled",
			"Authorization": "Bearer sk-ug-invalid",
		},
	})
	require.NoError(t, err)
	require.NotNil(t, smuggleResp)
	require.Equal(t, 401, smuggleResp.StatusCode)

	// Valid sk-ug- key sets BifrostContextKeyUserGateAuthenticated in userValues so
	// TransportInterceptorMiddleware propagates it onto fasthttp.RequestCtx.
	okCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	okResp, err := p.HTTPTransportPreHook(okCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.Nil(t, okResp)
	require.Equal(t, true, okCtx.Value(schemas.BifrostContextKeyUserGateAuthenticated))
	require.Equal(t, true, okCtx.GetUserValues()[schemas.BifrostContextKeyUserGateAuthenticated])

	// Realtime handshake propagates BifrostContextKeyUserGateAuthenticated to turn values.
	rtCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	rtResp, err := p.HTTPTransportPreHook(rtCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/realtime/calls",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.Nil(t, rtResp)
	require.Equal(t, true, rtCtx.GetRealtimeTurnValues()[schemas.BifrostContextKeyUserGateAuthenticated])

	// Disabled (default): x-bf-vk is rejected with 401.
	pStrict := newPlugin(false)
	defer func() { _ = pStrict.Cleanup() }()
	strictCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	strictResp, err := pStrict.HTTPTransportPreHook(strictCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"x-bf-vk": "legacy-vk-value"},
	})
	require.NoError(t, err)
	require.NotNil(t, strictResp)
	require.Equal(t, 401, strictResp.StatusCode)
}

func BenchmarkHTTPTransportPreHook_PassthroughVirtualKey(b *testing.B) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	cfg := &Config{
		Enabled: true,
		Auth: AuthConfig{
			Mode:                   AuthModeBoth,
			JWTSecret:              schemas.NewSecretVar("test-secret"),
			APIKeyPrefix:           "sk-ug-",
			PassthroughVirtualKeys: true,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, q)
	if err != nil {
		b.Fatal(err)
	}
	p := InitWithDeps(cfg, nil, nil, auth, q, &mockUsageSink{})
	defer func() { _ = p.Cleanup() }()

	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	req := &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"x-bf-vk": "sk-bf-legacy"},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.HTTPTransportPreHook(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

type mockAdminQuotaStore struct {
	*mockQuotaStore
	mu       sync.Mutex
	balances map[string]int64
	spent    map[string]int64
	keys     map[string]*UserIdentity
}

func newMockAdminQuotaStore() *mockAdminQuotaStore {
	return &mockAdminQuotaStore{
		mockQuotaStore: &mockQuotaStore{
			reserveRes: ReserveResult{Allowed: true},
			lookupKeys: make(map[string]*UserIdentity),
		},
		balances: make(map[string]int64),
		spent:    make(map[string]int64),
		keys:     make(map[string]*UserIdentity),
	}
}

func (m *mockAdminQuotaStore) LookupAPIKey(_ context.Context, keyHashHex string) (*UserIdentity, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.keys[keyHashHex]
	return id, ok, nil
}

func (m *mockAdminQuotaStore) GetUserState(_ context.Context, userID string) (UserState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return UserState{UserID: userID, BalanceMicros: m.balances[userID], SpentMicros: m.spent[userID]}, nil
}

func (m *mockAdminQuotaStore) SetUserBalance(_ context.Context, userID string, balanceMicros int64, asOf *int64) (UserState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	curSpent := m.spent[userID]
	target := balanceMicros
	if asOf != nil && curSpent > *asOf {
		target -= curSpent - *asOf
	}
	m.balances[userID] = target
	return UserState{UserID: userID, BalanceMicros: target, SpentMicros: curSpent}, nil
}

func (m *mockAdminQuotaStore) AdjustUserBalance(_ context.Context, userID string, deltaMicros int64) (UserState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.balances[userID] += deltaMicros
	return UserState{UserID: userID, BalanceMicros: m.balances[userID], SpentMicros: m.spent[userID]}, nil
}

func (m *mockAdminQuotaStore) PutAPIKey(_ context.Context, keyHashHex string, identity *UserIdentity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := *identity
	m.keys[keyHashHex] = &cp
	return nil
}

func (m *mockAdminQuotaStore) DeleteAPIKey(_ context.Context, keyHashHex string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.keys[keyHashHex]; !ok {
		return false, nil
	}
	delete(m.keys, keyHashHex)
	return true, nil
}

func (m *mockAdminQuotaStore) ListUserAPIKeyHashes(_ context.Context, userID string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for h, id := range m.keys {
		if id.UserID == userID {
			out = append(out, h)
		}
	}
	return out, nil
}

func (m *mockAdminQuotaStore) RevokeUserAPIKeys(_ context.Context, userID string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for h, id := range m.keys {
		if id.UserID == userID {
			out = append(out, h)
			delete(m.keys, h)
		}
	}
	return out, nil
}

func TestUserGate_RelayPluginAndBilling(t *testing.T) {
	q := newMockAdminQuotaStore()
	sink := &mockUsageSink{}
	enforce := true
	reserve := int64(50_000)
	cfg := &Config{
		Enabled: true,
		Auth: AuthConfig{
			Mode:         AuthModeBoth,
			JWTSecret:    schemas.NewSecretVar("relay-secret"),
			APIKeyPrefix: "sk-ug-",
		},
		Quota: QuotaConfig{
			EnforceBalance:       &enforce,
			DefaultReserveMicros: &reserve,
		},
	}
	cfg.applyDefaults()
	auth, err := NewAuthenticator(cfg.Auth, q)
	require.NoError(t, err)
	p := InitWithDeps(cfg, nil, nil, auth, q, sink)

	// Passthrough request (no lease) returns untouched.
	passCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	relayReq := &schemas.BifrostRelayRequest{RelayName: "deepseek", Method: "POST", Path: "/v1/tools/search"}
	gotReq, sc, err := p.PreRelayHook(passCtx, relayReq)
	require.NoError(t, err)
	require.Nil(t, sc)
	require.Equal(t, relayReq, gotReq)

	// Create key with deepseek grant only.
	deepseekKey, deepseekHash, err := p.CreateAPIKey(context.Background(), &UserIdentity{
		UserID:        "prod:acc:u_relay",
		Tier:          "pro",
		AllowedRelays: []string{"deepseek"},
	})
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(deepseekKey, "sk-ug-"))
	require.NoError(t, ValidateAPIKeyHash(deepseekHash))

	// Denied relay returns 403.
	denyCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err := p.HTTPTransportPreHook(denyCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/relay/other/v1/search",
		Headers: map[string]string{"Authorization": "Bearer " + deepseekKey},
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	_, sc, err = p.PreRelayHook(denyCtx, &schemas.BifrostRelayRequest{RelayName: "other"})
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.NotNil(t, sc.Error)
	require.Equal(t, 403, *sc.Error.StatusCode)
	require.NoError(t, p.HTTPTransportPostHook(denyCtx, &schemas.HTTPRequest{Path: "/relay/other/v1/search"}, &schemas.HTTPResponse{StatusCode: 403}))

	// Allowed relay settles exact Usage.Cost and emits ClickHouse UsageEvent.
	okCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = p.HTTPTransportPreHook(okCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/relay/deepseek/v1/tools/search",
		Headers: map[string]string{"Authorization": "Bearer " + deepseekKey},
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	gotReq, sc, err = p.PreRelayHook(okCtx, relayReq)
	require.NoError(t, err)
	require.Nil(t, sc)
	require.Equal(t, relayReq, gotReq)

	_, _, err = p.PostRelayHook(okCtx, &schemas.BifrostRelayResponse{
		RelayName:  "deepseek",
		StatusCode: 200,
		Usage: &schemas.RelayUsage{
			Cost:         0.0125,
			InputTokens:  120,
			OutputTokens: 30,
		},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, p.HTTPTransportPostHook(okCtx, &schemas.HTTPRequest{Path: "/relay/deepseek/v1/tools/search"}, &schemas.HTTPResponse{StatusCode: 200}))

	// Wildcard relay grant is allowed; empty relay grant is denied.
	require.True(t, IsRelayAllowed([]string{"*"}, "anything"))
	require.False(t, IsRelayAllowed(nil, "deepseek"))
	require.False(t, IsRelayAllowed([]string{}, "deepseek"))

	// Deleting key evicts L1 cache immediately.
	deleted, err := p.DeleteAPIKey(context.Background(), deepseekHash)
	require.NoError(t, err)
	require.True(t, deleted)
	afterDelCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	unauthResp, err := p.HTTPTransportPreHook(afterDelCtx, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/relay/deepseek/v1/tools/search",
		Headers: map[string]string{"Authorization": "Bearer " + deepseekKey},
	})
	require.NoError(t, err)
	require.NotNil(t, unauthResp)
	require.Equal(t, 401, unauthResp.StatusCode)

	require.NoError(t, p.Cleanup())

	// Verify settlement and UsageEvent captured the exact relay cost (12,500 micros).
	q.mu.Lock()
	defer q.mu.Unlock()
	foundRelaySettle := false
	for _, s := range q.settleReqs {
		if s.ActualMicros == 12_500 && s.TotalTokens == 150 {
			foundRelaySettle = true
		}
	}
	require.True(t, foundRelaySettle, "expected relay settlement of 12500 micros and 150 tokens, got %+v", q.settleReqs)

	sink.mu.Lock()
	defer sink.mu.Unlock()
	foundEvent := false
	for _, ev := range sink.events {
		if ev.Provider == "relay" && ev.Model == "deepseek" && ev.CostMicros == 12_500 && ev.Status == "ok" {
			foundEvent = true
		}
	}
	require.True(t, foundEvent, "expected relay UsageEvent, got %+v", sink.events)
}

func BenchmarkPreRelayHook_Passthrough(b *testing.B) {
	p := InitWithDeps(&Config{Enabled: true}, nil, nil, nil, nil, nil)
	defer func() { _ = p.Cleanup() }()
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	req := &schemas.BifrostRelayRequest{RelayName: "deepseek"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := p.PreRelayHook(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPreRelayHook_Allowed(b *testing.B) {
	p := InitWithDeps(&Config{Enabled: true}, nil, nil, nil, nil, nil)
	defer func() { _ = p.Cleanup() }()
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(leaseContextKey, &requestLease{
		userID:        "prod:acc:u1",
		allowedRelays: []string{"deepseek"},
	})
	req := &schemas.BifrostRelayRequest{RelayName: "deepseek"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := p.PreRelayHook(ctx, req); err != nil {
			b.Fatal(err)
		}
	}
}

type mockInvalidationBus struct {
	*mockAdminQuotaStore
	mu          sync.Mutex
	subscribers []func(string)
	published   []string
}

func newMockInvalidationBus() *mockInvalidationBus {
	return &mockInvalidationBus{mockAdminQuotaStore: newMockAdminQuotaStore()}
}

func (b *mockInvalidationBus) PublishAPIKeyInvalidations(_ context.Context, keyHashes []string) error {
	b.mu.Lock()
	subs := append([]func(string){}, b.subscribers...)
	b.published = append(b.published, keyHashes...)
	b.mu.Unlock()
	for _, h := range keyHashes {
		for _, fn := range subs {
			fn(h)
		}
	}
	return nil
}

func (b *mockInvalidationBus) SubscribeAPIKeyInvalidations(ctx context.Context, onHash func(string)) error {
	b.mu.Lock()
	b.subscribers = append(b.subscribers, onHash)
	b.mu.Unlock()
	<-ctx.Done()
	return nil
}

func TestUserGate_CrossInstanceInvalidationBus(t *testing.T) {
	bus := newMockInvalidationBus()
	newPeer := func() *UserGatePlugin {
		cfg := &Config{
			Enabled: true,
			Auth: AuthConfig{
				Mode:                  AuthModeAPIKey,
				APIKeyPrefix:          "sk-ug-",
				APIKeyCacheTTLSeconds:         60,
				APIKeyNegativeCacheTTLSeconds: 60,
			},
		}
		cfg.applyDefaults()
		auth, err := NewAuthenticator(cfg.Auth, bus)
		require.NoError(t, err)
		return InitWithDeps(cfg, nil, nil, auth, bus, nil)
	}
	pA := newPeer()
	pB := newPeer()
	defer func() { _ = pA.Cleanup() }()
	defer func() { _ = pB.Cleanup() }()

	// Wait briefly for subscription callbacks to register.
	require.Eventually(t, func() bool {
		bus.mu.Lock()
		defer bus.mu.Unlock()
		return len(bus.subscribers) == 2
	}, time.Second, 5*time.Millisecond)

	rawKey, keyHash, err := pA.CreateAPIKey(context.Background(), &UserIdentity{UserID: "prod:acc:bus-u1", Tier: "pro"})
	require.NoError(t, err)

	// Warm L1 cache on peer B.
	ctxB1 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err := pB.HTTPTransportPreHook(ctxB1, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.Nil(t, resp)

	// Revoking on peer A publishes invalidation and evicts peer B's L1 cache immediately.
	revoked, err := pA.RevokeUserAPIKeys(context.Background(), "prod:acc:bus-u1")
	require.NoError(t, err)
	require.Equal(t, []string{keyHash}, revoked)

	ctxB2 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = pB.HTTPTransportPreHook(ctxB2, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 401, resp.StatusCode)

	// Re-inserting via PutAPIKey invalidates negative cache on peer B.
	require.NoError(t, pA.PutAPIKey(context.Background(), keyHash, &UserIdentity{UserID: "prod:acc:bus-u1", Tier: "pro"}))
	ctxB3 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = pB.HTTPTransportPreHook(ctxB3, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.Nil(t, resp)

	// DeleteAPIKey on peer A invalidates positive cache on peer B.
	deleted, err := pA.DeleteAPIKey(context.Background(), keyHash)
	require.NoError(t, err)
	require.True(t, deleted)
	ctxB4 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = pB.HTTPTransportPreHook(ctxB4, &schemas.HTTPRequest{
		Method:  "POST",
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer " + rawKey},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, 401, resp.StatusCode)
}

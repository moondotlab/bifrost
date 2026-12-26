package usergate

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	schemas "github.com/maximhq/bifrost/core/schemas"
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

func newTestPlugin(t testing.TB, secret string, failOpen bool, q *mockQuotaStore, sink *mockUsageSink) (*UserGatePlugin, string) {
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

	// Valid WS upgrade authenticates user but skips upgrade-level reservation
	wsCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err := p.HTTPTransportPreHook(wsCtx, &schemas.HTTPRequest{
		Path:    "/v1/realtime",
		Headers: map[string]string{"x-api-key": rawKey, "Upgrade": "websocket"},
	})
	require.NoError(t, err)
	require.Nil(t, resp)
	require.Equal(t, "api-u1", wsCtx.Value(schemas.BifrostContextKeyUserID))
	require.Nil(t, wsCtx.Value(leaseContextKey))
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

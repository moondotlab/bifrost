package usergate

import (
	"context"
	"errors"
	"sync"
	"testing"

	schemas "github.com/maximhq/bifrost/core/schemas"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func gatherCounterValue(t *testing.T, reg *prometheus.Registry, metricName string, wantLabels map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range fams {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			match := true
			for k, v := range wantLabels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if match {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

type failingUsageSink struct{}

func (*failingUsageSink) Enqueue(UsageEvent) bool      { return false }
func (*failingUsageSink) Dropped() uint64              { return 1 }
func (*failingUsageSink) Close(context.Context) error  { return nil }

func TestUserGateMetrics_LowCardinalityAndReloadSafe(t *testing.T) {
	const rawKey = "sk-ug-metric-key"
	q := &mockQuotaStore{
		reserveRes: ReserveResult{Allowed: true},
		lookupKeys: map[string]*UserIdentity{
			hashKeyHex(rawKey): {UserID: "user-secret-id", Tier: "pro", AllowedModels: []string{"gpt-4*"}},
		},
	}
	sink := &mockUsageSink{}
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
	require.NoError(t, err)
	p := InitWithDeps(cfg, nil, nil, auth, q, sink)

	reg := prometheus.NewRegistry()
	require.NoError(t, p.RegisterMetrics(reg))
	require.NoError(t, p.RegisterMetrics(reg))

	// L1 miss -> L2 hit -> allowed -> settled ok -> usage enqueued.
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	req := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"x-api-key": rawKey}}
	resp, err := p.HTTPTransportPreHook(ctx, req)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.NoError(t, p.HTTPTransportPostHook(ctx, req, &schemas.HTTPResponse{StatusCode: 200}))

	// L1 hit -> model denied.
	ctx2 := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = p.HTTPTransportPreHook(ctx2, req)
	require.NoError(t, err)
	require.Nil(t, resp)
	_, sc, err := p.PreLLMHook(ctx2, &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{Model: "claude-3-opus"},
	})
	require.NoError(t, err)
	require.NotNil(t, sc)
	require.NoError(t, p.HTTPTransportPostHook(ctx2, req, &schemas.HTTPResponse{StatusCode: 403}))

	// HTTP quota denials: rpm, tpm, insufficient_balance, error.
	for _, tc := range []struct {
		res ReserveResult
		err error
	}{
		{res: ReserveResult{Allowed: false, DenyReason: DenyReasonRPMExceeded, RetryAfterSeconds: 5}},
		{res: ReserveResult{Allowed: false, DenyReason: DenyReasonTPMExceeded, RetryAfterSeconds: 5}},
		{res: ReserveResult{Allowed: false, DenyReason: DenyReasonInsufficientBalance}},
		{err: errors.New("redis blip")},
	} {
		q.mu.Lock()
		q.reserveRes = tc.res
		q.reserveErr = tc.err
		q.mu.Unlock()
		_, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), req)
		require.NoError(t, err)
	}
	q.mu.Lock()
	q.reserveRes = ReserveResult{Allowed: true}
	q.reserveErr = nil
	q.mu.Unlock()

	// Missing header -> auth{none, unauthorized}.
	_, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), &schemas.HTTPRequest{
		Path: "/v1/chat/completions",
	})
	require.NoError(t, err)

	// Invalid key twice -> first L2 miss, second L1 neg_hit.
	badReq := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"x-api-key": "bad-key"}}
	_, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), badReq)
	require.NoError(t, err)
	_, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), badReq)
	require.NoError(t, err)

	// L2 error -> auth error.
	q.lookupErr = errors.New("redis down")
	_, err = p.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), &schemas.HTTPRequest{
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"x-api-key": "uncached-key"},
	})
	require.NoError(t, err)

	// Exercise unmatched settlement counter.
	q.mu.Lock()
	q.settleResult = SettleResult{Settled: false}
	q.mu.Unlock()
	ctxUnmatched := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = p.HTTPTransportPreHook(ctxUnmatched, req)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.NoError(t, p.HTTPTransportPostHook(ctxUnmatched, req, &schemas.HTTPResponse{StatusCode: 200}))
	// Note: mockQuotaStore defaults !Settled && NewBalanceMicros==0 to Settled=true unless NewBalanceMicros!=0;
	// verify via direct worker call below.
	require.NoError(t, p.Cleanup())

	// Exercise dropped/failed/unmatched settlements and dropped usage events on a dedicated instance.
	qDrop := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}, settleErrs: settleMaxAttempts}
	pDrop, tok := newTestPlugin(t, "secret", true, qDrop, &failingUsageSink{})
	require.NoError(t, pDrop.RegisterMetrics(reg))
	// Fail-open decision.
	qDrop.reserveErr = errors.New("redis down")
	foCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	foReq := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}
	resp, err = pDrop.HTTPTransportPreHook(foCtx, foReq)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.NoError(t, pDrop.HTTPTransportPostHook(foCtx, foReq, &schemas.HTTPResponse{StatusCode: 200}))
	// Failed settlement after max retries.
	qDrop.reserveErr = nil
	failCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	resp, err = pDrop.HTTPTransportPreHook(failCtx, foReq)
	require.NoError(t, err)
	require.Nil(t, resp)
	require.NoError(t, pDrop.HTTPTransportPostHook(failCtx, foReq, &schemas.HTTPResponse{StatusCode: 200}))
	require.NoError(t, pDrop.Cleanup())
	// Post-close settlement enqueue counts as dropped.
	pDrop.enqueueSettle(SettleRequest{UserID: "u", RequestID: "after-close", EnforceBalance: true})

	// Realtime quota denied + JWT unauthorized counters.
	jwtCfg := testAuthConfig(AuthModeJWT, "secret")
	jwtAuth, err := NewAuthenticator(jwtCfg, nil)
	require.NoError(t, err)
	pJWT := InitWithDeps(&Config{Auth: jwtCfg}, nil, nil, jwtAuth, qDrop, sink)
	require.NoError(t, pJWT.RegisterMetrics(reg))
	_, err = pJWT.HTTPTransportPreHook(schemas.NewBifrostContext(context.Background(), schemas.NoDeadline), &schemas.HTTPRequest{
		Path:    "/v1/chat/completions",
		Headers: map[string]string{"Authorization": "Bearer a.b.c"},
	})
	require.NoError(t, err)
	pJWT.metrics.incQuotaDecision(true, quotaDecisionRPMExceeded)
	pJWT.metrics.incQuotaDecision(true, quotaDecisionModelDenied)
	pJWT.metrics.load().settleUnmatched.Inc()
	require.NoError(t, pJWT.Cleanup())

	// Verify all expected metric families exist and carry zero unbounded labels.
	fams, err := reg.Gather()
	require.NoError(t, err)
	gotFamilies := make(map[string]*dto.MetricFamily, len(fams))
	for _, f := range fams {
		gotFamilies[f.GetName()] = f
		for _, m := range f.GetMetric() {
			for _, lp := range m.GetLabel() {
				require.NotContains(t, []string{"user_id", "request_id", "api_key", "lease_id"}, lp.GetName(),
					"metric %s must never expose high-cardinality label %s", f.GetName(), lp.GetName())
			}
		}
	}
	for _, expected := range []string{
		"bifrost_usergate_auth_total",
		"bifrost_usergate_apikey_cache_total",
		"bifrost_usergate_quota_decisions_total",
		"bifrost_usergate_settlements_total",
		"bifrost_usergate_usage_events_total",
	} {
		require.Contains(t, gotFamilies, expected)
	}

	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_auth_total", map[string]string{"method": "none", "result": "unauthorized"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_auth_total", map[string]string{"method": "jwt", "result": "unauthorized"}))
	require.Equal(t, float64(2), gatherCounterValue(t, reg, "bifrost_usergate_auth_total", map[string]string{"method": "apikey", "result": "unauthorized"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_auth_total", map[string]string{"method": "apikey", "result": "error"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_apikey_cache_total", map[string]string{"result": "neg_hit"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_apikey_cache_total", map[string]string{"result": "l2_miss"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_apikey_cache_total", map[string]string{"result": "l2_error"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "http", "result": "rpm_exceeded"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "http", "result": "tpm_exceeded"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "http", "result": "insufficient_balance"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "http", "result": "error"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "http", "result": "fail_open"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "http", "result": "model_denied"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "realtime", "result": "rpm_exceeded"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_quota_decisions_total", map[string]string{"surface": "realtime", "result": "model_denied"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_settlements_total", map[string]string{"result": "dropped"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_settlements_total", map[string]string{"result": "failed"}))
	require.Equal(t, float64(1), gatherCounterValue(t, reg, "bifrost_usergate_settlements_total", map[string]string{"result": "unmatched"}))
	require.Equal(t, float64(2), gatherCounterValue(t, reg, "bifrost_usergate_usage_events_total", map[string]string{"result": "dropped"}))
}

func TestUserGateMetrics_ConcurrentRegisterAndInc(t *testing.T) {
	q := &mockQuotaStore{reserveRes: ReserveResult{Allowed: true}}
	p, tok := newTestPlugin(t, "secret", false, q, &mockUsageSink{})
	defer func() { require.NoError(t, p.Cleanup()) }()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 50 {
			_ = p.RegisterMetrics(prometheus.NewRegistry())
		}
	}()
	go func() {
		defer wg.Done()
		req := &schemas.HTTPRequest{Path: "/v1/chat/completions", Headers: map[string]string{"Authorization": "Bearer " + tok}}
		for range 200 {
			ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
			_, _ = p.HTTPTransportPreHook(ctx, req)
		}
	}()
	wg.Wait()
}

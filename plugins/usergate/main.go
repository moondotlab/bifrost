// Package usergate provides an embedded, stateless, O(concurrency)-memory user
// governance plugin for multi-instance Bifrost deployments.
//
// It authenticates callers via stateless JWT or L1-LRU-cached API keys,
// enforces atomic per-user RPM/TPM rate limits and balance pre-reservation
// against Redis / Redis Cluster using hash-tagged Lua scripts, settles actual
// usage exactly once via a bounded async worker pool, and emits compact
// UsageEvents to ClickHouse in batches.
package usergate

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	bifrost "github.com/maximhq/bifrost/core"
	schemas "github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/modelcatalog"
)

const leaseContextKey schemas.BifrostContextKey = "bf-usergate-lease"

const (
	settleMaxAttempts = 3
	settleRetryDelay  = 50 * time.Millisecond
)

// Precomputed static JSON error bodies to avoid fmt.Sprintf allocations when shedding traffic.
var (
	errBodyInvalidAPIKey        = []byte(`{"error":{"message":"invalid or missing user credentials","type":"authentication_error","code":"invalid_api_key"}}`)
	errBodyAuthUnavailable      = []byte(`{"error":{"message":"authentication backend unavailable","type":"server_error","code":"auth_unavailable"}}`)
	errBodyQuotaUnavailable     = []byte(`{"error":{"message":"quota backend unavailable","type":"server_error","code":"quota_unavailable"}}`)
	errBodyInsufficientBalance  = []byte(`{"error":{"message":"user balance is insufficient for this request","type":"insufficient_quota","code":"insufficient_balance"}}`)
	errBodyTPMExceeded          = []byte(`{"error":{"message":"token rate limit exceeded","type":"rate_limit_error","code":"tpm_exceeded"}}`)
	errBodyRPMExceeded          = []byte(`{"error":{"message":"request rate limit exceeded","type":"rate_limit_error","code":"rpm_exceeded"}}`)
	staticContentTypeJSONHeader = map[string]string{"Content-Type": "application/json"}
)

// Compile-time checks that UserGatePlugin implements the required hook interfaces.
var (
	_ schemas.HTTPTransportPlugin    = (*UserGatePlugin)(nil)
	_ schemas.LLMPlugin              = (*UserGatePlugin)(nil)
	_ schemas.ConfigMarshallerPlugin = (*UserGatePlugin)(nil)
)

// requestLease holds compact, O(1)-size per-request state shared between
// HTTPTransportPreHook, PreLLMHook, PostLLMHook, and HTTPTransportPostHook.
// It never stores request/response payloads or streaming chunks.
type requestLease struct {
	userID         string
	tier           string
	leaseID        string // unforgeable nonce used as Redis resKey idempotency key
	reservedMicros int64
	enforceBalance bool
	startTime      time.Time
	allowedModels  []string
	viaTransport   bool

	// settled guarantees at-most-once settlement and usage emission per request.
	settled atomic.Bool

	// mu guards terminal attempt fields; never acquired on intermediate stream chunks.
	mu               sync.Mutex
	provider         string
	model            string
	requestType      string
	inputTokens      uint32
	outputTokens     uint32
	cacheReadTokens  uint32
	cacheWriteTokens uint32
	costMicros       int64
	isStream         bool
	statusCode       uint16
	errorType        string
	succeeded        bool
	hasLLMOutcome    bool
}

type settleJob struct {
	req SettleRequest
}

// UserGatePlugin implements high-concurrency per-user auth, quota, and usage tracking.
type UserGatePlugin struct {
	cfg            *Config
	logger         schemas.Logger
	pricingManager *modelcatalog.ModelCatalog
	auth           *Authenticator
	quota          QuotaStore
	usageSink      UsageSink
	enforceBalance bool

	settleCh             chan settleJob
	settleWG             sync.WaitGroup
	settleMu             sync.RWMutex
	settleClosed         bool
	droppedSettlements   atomic.Uint64
	failedSettlements    atomic.Uint64
	unmatchedSettlements atomic.Uint64
	cleanupOnce          sync.Once
}

// Init constructs a UserGatePlugin using real Redis / ClickHouse backends from cfg.
func Init(ctx context.Context, cfg *Config, logger schemas.Logger, pricingManager *modelcatalog.ModelCatalog) (*UserGatePlugin, error) {
	if cfg == nil {
		cfg = &Config{}
	}
	cp := *cfg
	cp.applyDefaults()
	if err := cp.Validate(); err != nil {
		return nil, err
	}

	var quotaStore QuotaStore
	var apiLookup APIKeyLookup
	if len(cp.Redis.Addrs) > 0 {
		rs, err := NewRedisQuotaStore(ctx, cp.Redis, cp.Quota)
		if err != nil {
			return nil, err
		}
		quotaStore = rs
		apiLookup = rs
	}

	auth, err := NewAuthenticator(cp.Auth, apiLookup)
	if err != nil {
		if quotaStore != nil {
			_ = quotaStore.Close()
		}
		return nil, err
	}

	var usageSink UsageSink
	if cp.ClickHouse.Enabled {
		chSink, err := NewClickHouseSink(ctx, cp.ClickHouse, logger)
		if err != nil {
			if quotaStore != nil {
				_ = quotaStore.Close()
			}
			return nil, err
		}
		usageSink = chSink
	}

	return InitWithDeps(&cp, logger, pricingManager, auth, quotaStore, usageSink), nil
}

// InitWithDeps builds a UserGatePlugin with caller-supplied dependencies (useful for testing).
func InitWithDeps(
	cfg *Config,
	logger schemas.Logger,
	pricingManager *modelcatalog.ModelCatalog,
	auth *Authenticator,
	quota QuotaStore,
	usageSink UsageSink,
) *UserGatePlugin {
	cp := *cfg
	cp.applyDefaults()

	p := &UserGatePlugin{
		cfg:            &cp,
		logger:         logger,
		pricingManager: pricingManager,
		auth:           auth,
		quota:          quota,
		usageSink:      usageSink,
		enforceBalance: cp.Quota.shouldEnforceBalance(quota != nil),
	}
	if quota != nil {
		p.settleCh = make(chan settleJob, cp.Quota.SettleQueueCapacity)
		for range cp.Quota.SettleWorkers {
			p.settleWG.Add(1)
			go p.runSettleWorker()
		}
	}
	return p
}

// GetName implements schemas.BasePlugin.
func (p *UserGatePlugin) GetName() string {
	return PluginName
}

// MarshalConfigForStorage implements schemas.ConfigMarshallerPlugin.
func (*UserGatePlugin) MarshalConfigForStorage(raw map[string]any) (map[string]any, error) {
	b, err := sonic.Marshal(raw)
	if err != nil {
		return raw, err
	}
	var c Config
	if err := sonic.Unmarshal(b, &c); err != nil {
		return raw, err
	}
	normalized, err := c.MarshalForStorage()
	if err != nil {
		return raw, err
	}
	var out map[string]any
	if err := sonic.Unmarshal(normalized, &out); err != nil {
		return raw, err
	}
	return out, nil
}

// RedactConfig implements schemas.ConfigMarshallerPlugin.
func (*UserGatePlugin) RedactConfig(raw map[string]any) (map[string]any, error) {
	b, err := sonic.Marshal(raw)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := sonic.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	out, err := sonic.Marshal(c.Redacted())
	if err != nil {
		return nil, err
	}
	var result map[string]any
	if err := sonic.Unmarshal(out, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// DroppedSettlements returns how many async settlement jobs were dropped due to queue saturation or shutdown.
func (p *UserGatePlugin) DroppedSettlements() uint64 {
	return p.droppedSettlements.Load()
}

// FailedSettlements returns how many settlements exhausted retries against the quota store.
func (p *UserGatePlugin) FailedSettlements() uint64 {
	return p.failedSettlements.Load()
}

// UnmatchedSettlements returns how many settlements found an expired/missing reservation lease.
func (p *UserGatePlugin) UnmatchedSettlements() uint64 {
	return p.unmatchedSettlements.Load()
}

// HTTPTransportPreAuthHook is a no-op; usergate runs after Bifrost's own auth middleware.
func (*UserGatePlugin) HTTPTransportPreAuthHook(_ *schemas.BifrostContext, _ *schemas.HTTPRequest) (*schemas.HTTPResponse, error) {
	return nil, nil
}

// HTTPTransportPreHook authenticates the caller and atomically enforces RPM/TPM limits
// and balance pre-reservation before entering Bifrost core provider queues.
func (p *UserGatePlugin) HTTPTransportPreHook(ctx *schemas.BifrostContext, req *schemas.HTTPRequest) (*schemas.HTTPResponse, error) {
	if p.shouldBypass(req.Path) {
		return nil, nil
	}

	identity, err := p.auth.Authenticate(ctx, req.Headers)
	if err != nil {
		if err == ErrUnauthorized {
			return staticErrorResponse(401, errBodyInvalidAPIKey, 0), nil
		}
		if p.logger != nil {
			p.logger.Warn("usergate: auth lookup error: %v", err)
		}
		return staticErrorResponse(503, errBodyAuthUnavailable, 0), nil
	}

	// WebSocket upgrades hijack the connection and run HTTPTransportPostHook before any
	// session turns execute. Still authenticate the caller, but skip upgrade-level balance
	// pre-reservation so reservations are never refunded before turns run (per-turn WS
	// metering is handled separately).
	if isWebSocketUpgrade(req.Headers) {
		ctx.SetValue(schemas.BifrostContextKeyUserID, identity.UserID)
		return nil, nil
	}

	// Always mint a fresh unforgeable nonce for Redis resKey idempotency; never trust
	// caller-supplied x-request-id for billing deduplication.
	leaseID := uuid.NewString()

	rpmLimit := identity.RPM
	if rpmLimit <= 0 {
		rpmLimit = p.cfg.Quota.defaultRPMValue()
	}
	tpmLimit := identity.TPM
	if tpmLimit <= 0 {
		tpmLimit = p.cfg.Quota.defaultTPMValue()
	}
	reserveMicros := identity.ReserveMicros
	if reserveMicros <= 0 {
		reserveMicros = p.cfg.Quota.defaultReserveMicrosValue()
	}

	now := time.Now()
	enforce := p.enforceBalance
	reservedApplied := int64(0)

	if p.quota != nil {
		res, qErr := p.quota.Reserve(ctx, ReserveRequest{
			UserID:         identity.UserID,
			RequestID:      leaseID,
			RPMLimit:       rpmLimit,
			TPMLimit:       tpmLimit,
			ReserveMicros:  reserveMicros,
			EnforceBalance: enforce,
			Now:            now,
		})
		if qErr != nil {
			if !p.cfg.Redis.FailOpen {
				return staticErrorResponse(503, errBodyQuotaUnavailable, 0), nil
			}
			if p.logger != nil {
				p.logger.Warn("usergate: quota reserve failed for user %s (fail-open): %v", identity.UserID, qErr)
			}
			enforce = false
		} else if !res.Allowed {
			switch res.DenyReason {
			case DenyReasonInsufficientBalance:
				return staticErrorResponse(402, errBodyInsufficientBalance, 0), nil
			case DenyReasonTPMExceeded:
				return staticErrorResponse(429, errBodyTPMExceeded, res.RetryAfterSeconds), nil
			default:
				return staticErrorResponse(429, errBodyRPMExceeded, res.RetryAfterSeconds), nil
			}
		} else if enforce && reserveMicros > 0 {
			reservedApplied = reserveMicros
		}
	}

	lease := &requestLease{
		userID:         identity.UserID,
		tier:           identity.Tier,
		leaseID:        leaseID,
		reservedMicros: reservedApplied,
		enforceBalance: enforce && reservedApplied > 0,
		startTime:      now,
		allowedModels:  identity.AllowedModels,
		viaTransport:   true,
	}
	ctx.SetValue(schemas.BifrostContextKeyUserID, identity.UserID)
	ctx.SetValue(leaseContextKey, lease)
	return nil, nil
}

// PreRequestHook implements schemas.LLMPlugin (no-op).
func (*UserGatePlugin) PreRequestHook(_ *schemas.BifrostContext, _ *schemas.BifrostRequest) error {
	return nil
}

// PreLLMHook enforces per-user model allowlists before dispatching to any provider.
func (p *UserGatePlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	lease, _ := ctx.Value(leaseContextKey).(*requestLease)
	if lease == nil || req == nil {
		return req, nil, nil
	}
	_, model, _ := req.GetRequestFields()
	if !IsModelAllowed(lease.allowedModels, model) {
		lease.mu.Lock()
		lease.model = model
		lease.statusCode = 403
		lease.errorType = "model_not_allowed"
		lease.hasLLMOutcome = true
		lease.mu.Unlock()

		status := 403
		allowFallbacks := false
		errType := "permission_error"
		errCode := "model_not_allowed"
		return nil, &schemas.LLMPluginShortCircuit{
			Error: &schemas.BifrostError{
				IsBifrostError: true,
				StatusCode:     &status,
				AllowFallbacks: &allowFallbacks,
				Error: &schemas.ErrorField{
					Type:    &errType,
					Code:    &errCode,
					Message: fmt.Sprintf("model %q is not allowed for this user", model),
				},
			},
		}, nil
	}
	return req, nil, nil
}

// PostLLMHook accumulates terminal usage/cost into the request lease.
// Intermediate streaming chunks return immediately with zero allocations.
func (p *UserGatePlugin) PostLLMHook(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	// Zero-allocation fast path for intermediate streaming chunks.
	if bifrostErr == nil && resp != nil {
		reqType := resp.GetExtraFields().RequestType
		if bifrost.IsStreamRequestType(reqType) {
			if isFinal, ok := ctx.Value(schemas.BifrostContextKeyStreamEndIndicator).(bool); !ok || !isFinal {
				return resp, nil, nil
			}
		}
	}

	lease, _ := ctx.Value(leaseContextKey).(*requestLease)
	if lease == nil {
		return resp, bifrostErr, nil
	}

	requestType, provider, originalModel, resolvedModel := bifrost.GetResponseFields(resp, bifrostErr)
	model := originalModel
	if resolvedModel != "" {
		model = resolvedModel
	}
	isStream := bifrost.IsStreamRequestType(requestType)

	inTok, outTok, cacheRead, cacheWrite := extractUsageTokens(resp, bifrostErr)
	costMicros := p.calculateCostMicros(ctx, resp, bifrostErr, provider, model, requestType)

	lease.mu.Lock()
	lease.hasLLMOutcome = true
	lease.provider = string(provider)
	if model != "" {
		lease.model = model
	}
	lease.requestType = string(requestType)
	lease.isStream = lease.isStream || isStream
	lease.inputTokens += clampUint32(inTok)
	lease.outputTokens += clampUint32(outTok)
	lease.cacheReadTokens += clampUint32(cacheRead)
	lease.cacheWriteTokens += clampUint32(cacheWrite)
	lease.costMicros += costMicros
	if bifrostErr != nil {
		lease.succeeded = false
		if bifrostErr.StatusCode != nil && *bifrostErr.StatusCode > 0 {
			lease.statusCode = uint16(*bifrostErr.StatusCode)
		}
		if bifrostErr.Error != nil && bifrostErr.Error.Type != nil {
			lease.errorType = *bifrostErr.Error.Type
		} else {
			lease.errorType = "provider_error"
		}
	} else {
		lease.succeeded = true
		lease.errorType = ""
		lease.statusCode = 200
	}
	lease.mu.Unlock()

	// Go SDK callers do not run HTTPTransportPostHook, so finalize here on terminal outcome.
	if !lease.viaTransport {
		code := 200
		if bifrostErr != nil {
			code = 500
			if bifrostErr.StatusCode != nil && *bifrostErr.StatusCode > 0 {
				code = *bifrostErr.StatusCode
			}
		}
		p.finalizeLease(ctx, lease, code)
	}

	return resp, bifrostErr, nil
}

// HTTPTransportPostHook guarantees exactly-once settlement and UsageEvent emission
// for every admitted HTTP request, including aborts, short-circuits, retries, and streams.
func (p *UserGatePlugin) HTTPTransportPostHook(ctx *schemas.BifrostContext, _ *schemas.HTTPRequest, resp *schemas.HTTPResponse) error {
	lease, _ := ctx.Value(leaseContextKey).(*requestLease)
	if lease == nil {
		return nil
	}
	statusCode := 0
	if resp != nil {
		statusCode = resp.StatusCode
	}
	p.finalizeLease(ctx, lease, statusCode)
	return nil
}

// HTTPTransportResponseHeadersHook leaves response headers unchanged.
func (*UserGatePlugin) HTTPTransportResponseHeadersHook(_ *schemas.BifrostContext, _ *schemas.HTTPRequest, _ *schemas.HTTPResponseMetadata) error {
	return nil
}

// HTTPTransportStreamChunkHook passes streaming chunks through untouched.
func (*UserGatePlugin) HTTPTransportStreamChunkHook(_ *schemas.BifrostContext, _ *schemas.HTTPRequest, chunk *schemas.BifrostStreamChunk) (*schemas.BifrostStreamChunk, error) {
	return chunk, nil
}

func (p *UserGatePlugin) finalizeLease(ctx *schemas.BifrostContext, lease *requestLease, transportStatusCode int) {
	if !lease.settled.CompareAndSwap(false, true) {
		return
	}

	lease.mu.Lock()
	provider := lease.provider
	model := lease.model
	requestType := lease.requestType
	inTok := lease.inputTokens
	outTok := lease.outputTokens
	cacheRead := lease.cacheReadTokens
	cacheWrite := lease.cacheWriteTokens
	costMicros := lease.costMicros
	isStream := lease.isStream
	statusCode := lease.statusCode
	errorType := lease.errorType
	succeeded := lease.succeeded
	hasLLM := lease.hasLLMOutcome
	lease.mu.Unlock()

	if statusCode == 0 && transportStatusCode > 0 {
		statusCode = uint16(transportStatusCode)
	}
	status := "ok"
	if !succeeded {
		if !hasLLM && statusCode >= 200 && statusCode < 400 {
			status = "ok"
		} else {
			status = "error"
			if errorType == "" {
				errorType = "request_aborted"
			}
		}
	}

	totalTokens := int64(inTok) + int64(outTok)
	now := time.Now()

	if p.quota != nil && (lease.enforceBalance || totalTokens > 0) {
		p.enqueueSettle(SettleRequest{
			UserID:         lease.userID,
			RequestID:      lease.leaseID,
			ActualMicros:   costMicros,
			TotalTokens:    totalTokens,
			EnforceBalance: lease.enforceBalance,
			Now:            now,
		})
	}

	if p.usageSink != nil {
		eventReqID := ""
		if ctx != nil {
			eventReqID = bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyRequestID)
		}
		if eventReqID == "" {
			eventReqID = lease.leaseID
		}
		latencyMs := uint32(0)
		if d := now.Sub(lease.startTime); d > 0 {
			latencyMs = clampUint32(int(d.Milliseconds()))
		}
		p.usageSink.Enqueue(UsageEvent{
			Timestamp:        now.UTC(),
			RequestID:        eventReqID,
			UserID:           lease.userID,
			Tier:             lease.tier,
			Provider:         provider,
			Model:            model,
			RequestType:      requestType,
			Status:           status,
			ErrorType:        errorType,
			StatusCode:       statusCode,
			InputTokens:      inTok,
			OutputTokens:     outTok,
			CacheReadTokens:  cacheRead,
			CacheWriteTokens: cacheWrite,
			CostMicros:       costMicros,
			ReservedMicros:   lease.reservedMicros,
			LatencyMs:        latencyMs,
			IsStream:         isStream,
		})
	}
}

func (p *UserGatePlugin) enqueueSettle(req SettleRequest) {
	p.settleMu.RLock()
	if p.settleClosed {
		p.settleMu.RUnlock()
		p.droppedSettlements.Add(1)
		return
	}
	select {
	case p.settleCh <- settleJob{req: req}:
		p.settleMu.RUnlock()
	default:
		p.settleMu.RUnlock()
		p.droppedSettlements.Add(1)
		if p.logger != nil {
			p.logger.Warn("usergate: settlement queue full; dropping settle for req %s user %s", req.RequestID, req.UserID)
		}
	}
}

func (p *UserGatePlugin) runSettleWorker() {
	defer p.settleWG.Done()
	for job := range p.settleCh {
		var err error
		var res SettleResult
		for attempt := range settleMaxAttempts {
			res, err = p.quota.Settle(context.Background(), job.req)
			if err == nil {
				break
			}
			if attempt+1 < settleMaxAttempts {
				time.Sleep(settleRetryDelay * time.Duration(attempt+1))
			}
		}
		if err != nil {
			p.failedSettlements.Add(1)
			if p.logger != nil {
				p.logger.Warn("usergate: settle failed after %d attempts for lease %s user %s: %v", settleMaxAttempts, job.req.RequestID, job.req.UserID, err)
			}
			continue
		}
		if job.req.EnforceBalance && !res.Settled {
			p.unmatchedSettlements.Add(1)
			if p.logger != nil {
				p.logger.Warn("usergate: settlement lease %s missing/expired for user %s", job.req.RequestID, job.req.UserID)
			}
		}
	}
}

// Cleanup drains pending settlements, flushes the usage sink, and closes Redis connections.
func (p *UserGatePlugin) Cleanup() error {
	var firstErr error
	p.cleanupOnce.Do(func() {
		timeout := time.Duration(p.cfg.Quota.ShutdownTimeoutMs) * time.Millisecond
		if timeout <= 0 {
			timeout = defaultShutdownTimeoutMs * time.Millisecond
		}

		if p.settleCh != nil {
			p.settleMu.Lock()
			p.settleClosed = true
			close(p.settleCh)
			p.settleMu.Unlock()

			done := make(chan struct{})
			go func() {
				p.settleWG.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(timeout):
				firstErr = fmt.Errorf("usergate: timed out draining settlement workers after %s", timeout)
			}
		}

		if p.usageSink != nil {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			err := p.usageSink.Close(ctx)
			cancel()
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}

		if p.quota != nil {
			if err := p.quota.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

func (p *UserGatePlugin) shouldBypass(path string) bool {
	if path == "" || strings.Contains(path, "/../") || strings.HasSuffix(path, "/..") {
		return false
	}
	for _, prefix := range p.cfg.BypassPaths {
		trimmed := strings.TrimSuffix(prefix, "/")
		if trimmed == "" {
			continue
		}
		if path == trimmed || strings.HasPrefix(path, trimmed+"/") {
			return true
		}
	}
	// A2A agent cards and push callbacks use their own discovery/push-token auth boundaries.
	if strings.HasPrefix(path, "/agents/a2a/") {
		if strings.HasSuffix(path, "/.well-known/agent-card.json") || strings.Contains(path, "/push/") || strings.HasSuffix(path, "/push") {
			return true
		}
	}
	return false
}

func isWebSocketUpgrade(headers map[string]string) bool {
	if len(headers) == 0 {
		return false
	}
	if v := headers["Upgrade"]; v != "" {
		return strings.EqualFold(strings.TrimSpace(v), "websocket")
	}
	if v := headers["upgrade"]; v != "" {
		return strings.EqualFold(strings.TrimSpace(v), "websocket")
	}
	for k, v := range headers {
		if strings.EqualFold(k, "Upgrade") {
			return strings.EqualFold(strings.TrimSpace(v), "websocket")
		}
	}
	return false
}

func (p *UserGatePlugin) calculateCostMicros(
	ctx *schemas.BifrostContext,
	resp *schemas.BifrostResponse,
	bifrostErr *schemas.BifrostError,
	provider schemas.ModelProvider,
	model string,
	reqType schemas.RequestType,
) int64 {
	if p.pricingManager == nil {
		return 0
	}
	scopes := modelcatalog.PricingLookupScopesFromContext(ctx, string(provider))
	var costUSD float64
	if resp != nil {
		costUSD = p.pricingManager.CalculateCost(resp, scopes)
	} else if bifrostErr != nil && bifrostErr.ExtraFields.BilledUsage != nil {
		costUSD = p.pricingManager.CalculateCostForUsage(bifrostErr.ExtraFields.BilledUsage, provider, model, reqType, scopes)
	}
	if costUSD <= 0 || math.IsNaN(costUSD) || math.IsInf(costUSD, 0) {
		return 0
	}
	return int64(math.Round(costUSD * float64(microsPerUSD)))
}

func extractUsageTokens(resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (inTok, outTok, cacheRead, cacheWrite int) {
	if resp == nil {
		if bifrostErr != nil && bifrostErr.ExtraFields.BilledUsage != nil {
			u := bifrostErr.ExtraFields.BilledUsage
			inTok = u.PromptTokens
			outTok = u.CompletionTokens
			if u.PromptTokensDetails != nil {
				cacheRead = u.PromptTokensDetails.CachedReadTokens
				cacheWrite = u.PromptTokensDetails.CachedWriteTokens
			}
		}
		return
	}

	switch {
	case resp.ChatResponse != nil && resp.ChatResponse.Usage != nil:
		u := resp.ChatResponse.Usage
		inTok, outTok = u.PromptTokens, u.CompletionTokens
		if u.PromptTokensDetails != nil {
			cacheRead, cacheWrite = u.PromptTokensDetails.CachedReadTokens, u.PromptTokensDetails.CachedWriteTokens
		}
	case resp.TextCompletionResponse != nil && resp.TextCompletionResponse.Usage != nil:
		u := resp.TextCompletionResponse.Usage
		inTok, outTok = u.PromptTokens, u.CompletionTokens
		if u.PromptTokensDetails != nil {
			cacheRead, cacheWrite = u.PromptTokensDetails.CachedReadTokens, u.PromptTokensDetails.CachedWriteTokens
		}
	case resp.ResponsesResponse != nil && resp.ResponsesResponse.Usage != nil:
		u := resp.ResponsesResponse.Usage
		inTok, outTok = u.InputTokens, u.OutputTokens
		if u.InputTokensDetails != nil {
			cacheRead, cacheWrite = u.InputTokensDetails.CachedReadTokens, u.InputTokensDetails.CachedWriteTokens
		}
	case resp.ResponsesStreamResponse != nil && resp.ResponsesStreamResponse.Response != nil && resp.ResponsesStreamResponse.Response.Usage != nil:
		u := resp.ResponsesStreamResponse.Response.Usage
		inTok, outTok = u.InputTokens, u.OutputTokens
		if u.InputTokensDetails != nil {
			cacheRead, cacheWrite = u.InputTokensDetails.CachedReadTokens, u.InputTokensDetails.CachedWriteTokens
		}
	case resp.EmbeddingResponse != nil && resp.EmbeddingResponse.Usage != nil:
		inTok = resp.EmbeddingResponse.Usage.PromptTokens
		outTok = resp.EmbeddingResponse.Usage.CompletionTokens
	case resp.SpeechResponse != nil && resp.SpeechResponse.Usage != nil:
		inTok = resp.SpeechResponse.Usage.InputTokens
		outTok = resp.SpeechResponse.Usage.OutputTokens
	case resp.SpeechStreamResponse != nil && resp.SpeechStreamResponse.Usage != nil:
		inTok = resp.SpeechStreamResponse.Usage.InputTokens
		outTok = resp.SpeechStreamResponse.Usage.OutputTokens
	case resp.TranscriptionResponse != nil && resp.TranscriptionResponse.Usage != nil:
		if resp.TranscriptionResponse.Usage.InputTokens != nil {
			inTok = *resp.TranscriptionResponse.Usage.InputTokens
		}
		if resp.TranscriptionResponse.Usage.OutputTokens != nil {
			outTok = *resp.TranscriptionResponse.Usage.OutputTokens
		}
	case resp.TranscriptionStreamResponse != nil && resp.TranscriptionStreamResponse.Usage != nil:
		if resp.TranscriptionStreamResponse.Usage.InputTokens != nil {
			inTok = *resp.TranscriptionStreamResponse.Usage.InputTokens
		}
		if resp.TranscriptionStreamResponse.Usage.OutputTokens != nil {
			outTok = *resp.TranscriptionStreamResponse.Usage.OutputTokens
		}
	case resp.CompactionResponse != nil && resp.CompactionResponse.Usage != nil:
		if u := resp.CompactionResponse.Usage.ToBifrostLLMUsage(); u != nil {
			inTok = u.PromptTokens
			outTok = u.CompletionTokens
		}
	case resp.ImageGenerationResponse != nil && resp.ImageGenerationResponse.Usage != nil:
		inTok = resp.ImageGenerationResponse.Usage.InputTokens
		outTok = resp.ImageGenerationResponse.Usage.OutputTokens
	case resp.PassthroughResponse != nil && resp.PassthroughResponse.PassthroughUsage != nil && resp.PassthroughResponse.PassthroughUsage.LLMUsage != nil:
		u := resp.PassthroughResponse.PassthroughUsage.LLMUsage
		inTok = u.PromptTokens
		outTok = u.CompletionTokens
	}
	return
}

func staticErrorResponse(status int, body []byte, retryAfter int) *schemas.HTTPResponse {
	headers := staticContentTypeJSONHeader
	if retryAfter > 0 {
		headers = map[string]string{
			"Content-Type": "application/json",
			"Retry-After":  strconv.Itoa(retryAfter),
		}
	}
	return &schemas.HTTPResponse{
		StatusCode: status,
		Headers:    headers,
		Body:       body,
	}
}

func clampUint32(n int) uint32 {
	if n <= 0 {
		return 0
	}
	if uint64(n) > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(n)
}

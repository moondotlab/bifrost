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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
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

const (
	leaseContextKey            schemas.BifrostContextKey = "bf-usergate-lease"
	realtimeIdentityContextKey schemas.BifrostContextKey = "bf-usergate-rt-identity"
)

const (
	settleMaxAttempts = 3
	settleRetryDelay  = 50 * time.Millisecond
)

type denySpec struct {
	status  int
	errType string
	errCode string
	message string
	body    []byte
}

// Precomputed static JSON error bodies to avoid fmt.Sprintf allocations when shedding traffic.
var (
	errBodyInvalidAPIKey        = []byte(`{"error":{"message":"invalid or missing user credentials","type":"authentication_error","code":"invalid_api_key"}}`)
	errBodyAuthUnavailable      = []byte(`{"error":{"message":"authentication backend unavailable","type":"server_error","code":"auth_unavailable"}}`)
	staticContentTypeJSONHeader = map[string]string{"Content-Type": "application/json"}

	denyQuotaUnavailable = denySpec{
		status: 503, errType: "server_error", errCode: "quota_unavailable",
		message: "quota backend unavailable",
		body:    []byte(`{"error":{"message":"quota backend unavailable","type":"server_error","code":"quota_unavailable"}}`),
	}
	denyInsufficientBalance = denySpec{
		status: 402, errType: "insufficient_quota", errCode: "insufficient_balance",
		message: "user balance is insufficient for this request",
		body:    []byte(`{"error":{"message":"user balance is insufficient for this request","type":"insufficient_quota","code":"insufficient_balance"}}`),
	}
	denyTPMExceeded = denySpec{
		status: 429, errType: "rate_limit_error", errCode: "tpm_exceeded",
		message: "token rate limit exceeded",
		body:    []byte(`{"error":{"message":"token rate limit exceeded","type":"rate_limit_error","code":"tpm_exceeded"}}`),
	}
	denyRPMExceeded = denySpec{
		status: 429, errType: "rate_limit_error", errCode: "rpm_exceeded",
		message: "request rate limit exceeded",
		body:    []byte(`{"error":{"message":"request rate limit exceeded","type":"rate_limit_error","code":"rpm_exceeded"}}`),
	}

	defaultWebRTCSessionPaths = map[string]struct{}{
		"/v1/realtime":                {},
		"/v1/realtime/calls":          {},
		"/openai/realtime":            {},
		"/openai/v1/realtime":         {},
		"/openai/openai/realtime":     {},
		"/openai/realtime/calls":      {},
		"/openai/v1/realtime/calls":   {},
		"/openai/openai/realtime/calls": {},
		"/v1/live/sessions":           {},
		"/openai/live/sessions":       {},
		"/openai/v1/live/sessions":    {},
	}
)

// Compile-time checks that UserGatePlugin implements the required hook interfaces.
var (
	_ schemas.HTTPTransportPlugin    = (*UserGatePlugin)(nil)
	_ schemas.LLMPlugin              = (*UserGatePlugin)(nil)
	_ schemas.RelayPlugin            = (*UserGatePlugin)(nil)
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
	allowedRelays  []string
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
	enforceBalance     bool
	metrics            *userGateMetrics
	webRTCSessionPaths atomic.Pointer[map[string]struct{}]

	settleCh             chan settleJob
	settleWG             sync.WaitGroup
	settleMu             sync.RWMutex
	settleClosed         bool
	invCancel            context.CancelFunc
	invWG                sync.WaitGroup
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

	m := newUserGateMetrics()
	if auth != nil {
		auth.SetMetrics(m)
	}
	p := &UserGatePlugin{
		cfg:            &cp,
		logger:         logger,
		pricingManager: pricingManager,
		auth:           auth,
		quota:          quota,
		usageSink:      usageSink,
		enforceBalance: cp.Quota.shouldEnforceBalance(quota != nil),
		metrics:        m,
	}
	if quota != nil {
		p.settleCh = make(chan settleJob, cp.Quota.SettleQueueCapacity)
		for range cp.Quota.SettleWorkers {
			p.settleWG.Add(1)
			go p.runSettleWorker()
		}
	}
	if auth != nil && auth.apiKeyCache != nil {
		if bus, ok := quota.(APIKeyInvalidationBus); ok {
			invCtx, invCancel := context.WithCancel(context.Background())
			p.invCancel = invCancel
			p.invWG.Add(1)
			go func() {
				defer p.invWG.Done()
				_ = bus.SubscribeAPIKeyInvalidations(invCtx, auth.InvalidateAPIKeyHash)
			}()
		}
	}
	return p
}

// SetWebRTCSessionPaths replaces the POST paths treated as WebRTC/Live session
// handshakes (injected from transports/bifrost-http/integrations so paths never drift).
func (p *UserGatePlugin) SetWebRTCSessionPaths(paths []string) {
	if p == nil || len(paths) == 0 {
		return
	}
	set := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		if path != "" {
			set[path] = struct{}{}
		}
	}
	p.webRTCSessionPaths.Store(&set)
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
	if p.cfg.Auth.PassthroughVirtualKeys && p.auth.ShouldPassthroughVirtualKey(req.Headers) {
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

	// WebSocket upgrades and WebRTC session handshakes return before any session
	// turns execute. Authenticate here and opt the compact immutable *UserIdentity
	// into realtime turn propagation so PreLLMHook/PostLLMHook meter each turn in
	// isolation without leaking an upgrade-level reservation.
	// Use SetValue (not SetTrustedValue) on the HTTP transport path because
	// TransportInterceptorMiddleware only copies GetUserValues() onto fasthttp.RequestCtx.
	if p.isRealtimeSessionHandshake(req) {
		ctx.SetValue(schemas.BifrostContextKeyUserID, identity.UserID)
		ctx.SetValue(schemas.BifrostContextKeyUserGateAuthenticated, true)
		ctx.SetValueForRealtimeTurns(realtimeIdentityContextKey, identity)
		ctx.SetValueForRealtimeTurns(schemas.BifrostContextKeyUserGateAuthenticated, true)
		return nil, nil
	}

	lease, deny, retryAfter := p.reserveForIdentity(ctx, identity, false)
	if deny != nil {
		return staticErrorResponse(deny.status, deny.body, retryAfter), nil
	}
	ctx.SetValue(schemas.BifrostContextKeyUserID, identity.UserID)
	ctx.SetValue(schemas.BifrostContextKeyUserGateAuthenticated, true)
	ctx.SetValue(leaseContextKey, lease)
	return nil, nil
}

func (p *UserGatePlugin) reserveForIdentity(ctx *schemas.BifrostContext, identity *UserIdentity, isRealtime bool) (*requestLease, *denySpec, int) {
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
				p.metrics.incQuotaDecision(isRealtime, quotaDecisionError)
				return nil, &denyQuotaUnavailable, 0
			}
			p.metrics.incQuotaDecision(isRealtime, quotaDecisionFailOpen)
			if p.logger != nil {
				p.logger.Warn("usergate: quota reserve failed for user %s (fail-open): %v", identity.UserID, qErr)
			}
			enforce = false
		} else if !res.Allowed {
			switch res.DenyReason {
			case DenyReasonInsufficientBalance:
				p.metrics.incQuotaDecision(isRealtime, quotaDecisionInsufficientBalance)
				return nil, &denyInsufficientBalance, 0
			case DenyReasonTPMExceeded:
				p.metrics.incQuotaDecision(isRealtime, quotaDecisionTPMExceeded)
				return nil, &denyTPMExceeded, res.RetryAfterSeconds
			default:
				p.metrics.incQuotaDecision(isRealtime, quotaDecisionRPMExceeded)
				return nil, &denyRPMExceeded, res.RetryAfterSeconds
			}
		} else {
			p.metrics.incQuotaDecision(isRealtime, quotaDecisionAllowed)
			if enforce && reserveMicros > 0 {
				reservedApplied = reserveMicros
			}
		}
	} else {
		p.metrics.incQuotaDecision(isRealtime, quotaDecisionAllowed)
	}

	return &requestLease{
		userID:         identity.UserID,
		tier:           identity.Tier,
		leaseID:        leaseID,
		reservedMicros: reservedApplied,
		enforceBalance: enforce && reservedApplied > 0,
		startTime:      now,
		allowedModels:  identity.AllowedModels,
		allowedRelays:  identity.AllowedRelays,
		viaTransport:   !isRealtime,
	}, nil, 0
}

// PreRequestHook implements schemas.LLMPlugin (no-op).
func (*UserGatePlugin) PreRequestHook(_ *schemas.BifrostContext, _ *schemas.BifrostRequest) error {
	return nil
}

// PreLLMHook enforces per-user model allowlists for HTTP requests and performs
// per-turn allowlist + quota admission for WebSocket/WebRTC/Live/Speech turns.
func (p *UserGatePlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if req == nil {
		return req, nil, nil
	}
	lease, _ := ctx.Value(leaseContextKey).(*requestLease)
	if lease != nil {
		_, model, _ := req.GetRequestFields()
		if !IsModelAllowed(lease.allowedModels, model) {
			p.metrics.incQuotaDecision(false, quotaDecisionModelDenied)
			lease.mu.Lock()
			lease.model = model
			lease.statusCode = 403
			lease.errorType = "model_not_allowed"
			lease.hasLLMOutcome = true
			lease.mu.Unlock()
			return nil, modelDeniedShortCircuit(model), nil
		}
		return req, nil, nil
	}

	// Realtime/WS/WebRTC/Live/Speech turn path: identity was propagated from handshake.
	identity, _ := ctx.Value(realtimeIdentityContextKey).(*UserIdentity)
	if identity == nil {
		return req, nil, nil
	}
	// Honor core's skip flag (used by GPT Live control sidebands and read-only calls)
	// so already-admitted sessions stay controllable even when budget/rate limits are hit.
	if skip, _ := ctx.Value(schemas.BifrostContextKeySkipBudgetAndRateLimits).(bool); skip {
		return req, nil, nil
	}
	_, model, _ := req.GetRequestFields()
	if !IsModelAllowed(identity.AllowedModels, model) {
		p.metrics.incQuotaDecision(true, quotaDecisionModelDenied)
		return nil, modelDeniedShortCircuit(model), nil
	}
	turnLease, deny, _ := p.reserveForIdentity(ctx, identity, true)
	if deny != nil {
		return nil, denySpecShortCircuit(deny), nil
	}
	// Store the turn lease as a turn-local value (never SetValueForRealtimeTurns)
	// so every turn settles in isolation.
	ctx.SetValue(schemas.BifrostContextKeyUserID, identity.UserID)
	ctx.SetTrustedValue(schemas.BifrostContextKeyUserGateAuthenticated, true)
	ctx.SetValue(leaseContextKey, turnLease)
	return req, nil, nil
}

func modelDeniedShortCircuit(model string) *schemas.LLMPluginShortCircuit {
	status := 403
	allowFallbacks := false
	errType := "permission_error"
	errCode := "model_not_allowed"
	return &schemas.LLMPluginShortCircuit{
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
	}
}

func denySpecShortCircuit(d *denySpec) *schemas.LLMPluginShortCircuit {
	status := d.status
	allowFallbacks := false
	errType := d.errType
	errCode := d.errCode
	return &schemas.LLMPluginShortCircuit{
		Error: &schemas.BifrostError{
			IsBifrostError: true,
			StatusCode:     &status,
			AllowFallbacks: &allowFallbacks,
			Error: &schemas.ErrorField{
				Type:    &errType,
				Code:    &errCode,
				Message: d.message,
			},
		},
	}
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

// PreRelayHook enforces per-user relay grants (deny-by-default) for usergate-authenticated
// requests. Passthrough requests (no lease) return immediately with zero allocations.
func (p *UserGatePlugin) PreRelayHook(ctx *schemas.BifrostContext, req *schemas.BifrostRelayRequest) (*schemas.BifrostRelayRequest, *schemas.RelayPluginShortCircuit, error) {
	if req == nil {
		return req, nil, nil
	}
	lease, _ := ctx.Value(leaseContextKey).(*requestLease)
	if lease == nil {
		return req, nil, nil
	}
	if !IsRelayAllowed(lease.allowedRelays, req.RelayName) {
		p.metrics.incQuotaDecision(false, quotaDecisionRelayDenied)
		lease.mu.Lock()
		lease.hasLLMOutcome = true
		lease.provider = "relay"
		lease.model = req.RelayName
		lease.requestType = string(schemas.RelayRequest)
		lease.statusCode = 403
		lease.errorType = "relay_not_allowed"
		lease.mu.Unlock()
		return nil, relayDeniedShortCircuit(req.RelayName), nil
	}
	return req, nil, nil
}

func relayDeniedShortCircuit(relayName string) *schemas.RelayPluginShortCircuit {
	status := 403
	allowFallbacks := false
	errType := "permission_error"
	errCode := "relay_not_allowed"
	return &schemas.RelayPluginShortCircuit{
		Error: &schemas.BifrostError{
			IsBifrostError: true,
			StatusCode:     &status,
			AllowFallbacks: &allowFallbacks,
			Error: &schemas.ErrorField{
				Type:    &errType,
				Code:    &errCode,
				Message: fmt.Sprintf("relay %q is not allowed for this user", relayName),
			},
			ExtraFields: schemas.BifrostErrorExtraFields{
				ErrorType:   schemas.ErrorTypePolicyAccessDenied,
				RequestType: schemas.RelayRequest,
			},
		},
	}
}

// PostRelayHook records relay usage and cost onto the request lease so
// HTTPTransportPostHook settles Redis balance/spent and emits ClickHouse usage events.
func (p *UserGatePlugin) PostRelayHook(ctx *schemas.BifrostContext, resp *schemas.BifrostRelayResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostRelayResponse, *schemas.BifrostError, error) {
	lease, _ := ctx.Value(leaseContextKey).(*requestLease)
	if lease == nil {
		return resp, bifrostErr, nil
	}

	var costMicros int64
	var inTok, outTok int
	var relayName string
	var streamed bool
	if resp != nil {
		relayName = resp.RelayName
		streamed = resp.Streamed
		if resp.Usage != nil {
			inTok = resp.Usage.InputTokens
			outTok = resp.Usage.OutputTokens
			if resp.Usage.Cost > 0 && !math.IsNaN(resp.Usage.Cost) && !math.IsInf(resp.Usage.Cost, 0) {
				costMicros = int64(math.Round(resp.Usage.Cost * float64(microsPerUSD)))
			}
		}
	}

	lease.mu.Lock()
	lease.hasLLMOutcome = true
	lease.provider = "relay"
	if relayName != "" {
		lease.model = relayName
	}
	lease.requestType = string(schemas.RelayRequest)
	lease.isStream = lease.isStream || streamed
	lease.inputTokens += clampUint32(inTok)
	lease.outputTokens += clampUint32(outTok)
	lease.costMicros += costMicros
	if bifrostErr != nil {
		lease.succeeded = false
		if bifrostErr.StatusCode != nil && *bifrostErr.StatusCode > 0 {
			lease.statusCode = uint16(*bifrostErr.StatusCode)
		}
		if bifrostErr.Error != nil && bifrostErr.Error.Type != nil {
			lease.errorType = *bifrostErr.Error.Type
		} else {
			lease.errorType = "relay_error"
		}
	} else if resp != nil {
		if resp.StatusCode > 0 {
			lease.statusCode = uint16(resp.StatusCode)
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 400 {
			lease.succeeded = true
			lease.errorType = ""
		} else {
			lease.succeeded = false
			if lease.errorType == "" {
				lease.errorType = "relay_error"
			}
		}
	}
	lease.mu.Unlock()

	return resp, bifrostErr, nil
}

func (p *UserGatePlugin) adminStore() (AdminStore, error) {
	if p == nil || p.quota == nil {
		return nil, ErrAdminStoreUnavailable
	}
	store, ok := p.quota.(AdminStore)
	if !ok {
		return nil, ErrAdminStoreUnavailable
	}
	return store, nil
}

// GetUserState returns a user's current Redis balance and monotonic spent counter.
func (p *UserGatePlugin) GetUserState(ctx context.Context, userID string) (UserState, error) {
	if err := ValidateUserID(userID); err != nil {
		return UserState{}, err
	}
	store, err := p.adminStore()
	if err != nil {
		return UserState{}, err
	}
	return store.GetUserState(ctx, userID)
}

// SetUserBalance sets a user's spendable balance, optionally subtracting spend after asOfSpentMicros.
func (p *UserGatePlugin) SetUserBalance(ctx context.Context, userID string, balanceMicros int64, asOfSpentMicros *int64) (UserState, error) {
	if err := ValidateUserID(userID); err != nil {
		return UserState{}, err
	}
	store, err := p.adminStore()
	if err != nil {
		return UserState{}, err
	}
	return store.SetUserBalance(ctx, userID, balanceMicros, asOfSpentMicros)
}

// AdjustUserBalance atomically adjusts a user's spendable balance by deltaMicros.
func (p *UserGatePlugin) AdjustUserBalance(ctx context.Context, userID string, deltaMicros int64) (UserState, error) {
	if err := ValidateUserID(userID); err != nil {
		return UserState{}, err
	}
	store, err := p.adminStore()
	if err != nil {
		return UserState{}, err
	}
	return store.AdjustUserBalance(ctx, userID, deltaMicros)
}

// CreateAPIKey generates a random prefixed API key, stores its SHA-256 hash record,
// and returns the plaintext key once alongside its hex SHA-256 hash.
func (p *UserGatePlugin) CreateAPIKey(ctx context.Context, identity *UserIdentity) (string, string, error) {
	if identity == nil {
		return "", "", ErrInvalidUserID
	}
	if err := ValidateUserID(identity.UserID); err != nil {
		return "", "", err
	}
	store, err := p.adminStore()
	if err != nil {
		return "", "", err
	}

	var randBytes [24]byte
	if _, err := rand.Read(randBytes[:]); err != nil {
		return "", "", fmt.Errorf("usergate: generate api key: %w", err)
	}
	prefix := "sk-ug-"
	if p.cfg != nil && p.cfg.Auth.APIKeyPrefix != "" {
		prefix = p.cfg.Auth.APIKeyPrefix
	}
	rawKey := prefix + hex.EncodeToString(randBytes[:])
	sum := sha256.Sum256([]byte(rawKey))
	keyHashHex := hex.EncodeToString(sum[:])

	if err := store.PutAPIKey(ctx, keyHashHex, identity); err != nil {
		return "", "", err
	}
	if p.auth != nil {
		p.auth.InvalidateAPIKeyHash(keyHashHex)
	}
	return rawKey, keyHashHex, nil
}

func (p *UserGatePlugin) publishKeyInvalidations(ctx context.Context, keyHashes []string) {
	if p == nil || len(keyHashes) == 0 || p.quota == nil {
		return
	}
	bus, ok := p.quota.(APIKeyInvalidationBus)
	if !ok {
		return
	}
	if err := bus.PublishAPIKeyInvalidations(ctx, keyHashes); err != nil && p.logger != nil {
		p.logger.Warn("usergate: failed to publish API key invalidation: %v", err)
	}
}

// PutAPIKey stores or replaces an API key identity by SHA-256 hex hash and evicts the local and peer L1 caches.
func (p *UserGatePlugin) PutAPIKey(ctx context.Context, keyHashHex string, identity *UserIdentity) error {
	if err := ValidateAPIKeyHash(keyHashHex); err != nil {
		return err
	}
	if identity == nil {
		return ErrInvalidUserID
	}
	if err := ValidateUserID(identity.UserID); err != nil {
		return err
	}
	store, err := p.adminStore()
	if err != nil {
		return err
	}
	if err := store.PutAPIKey(ctx, keyHashHex, identity); err != nil {
		return err
	}
	if p.auth != nil {
		p.auth.InvalidateAPIKeyHash(keyHashHex)
	}
	p.publishKeyInvalidations(ctx, []string{keyHashHex})
	return nil
}

// GetAPIKey returns the stored identity for keyHashHex.
func (p *UserGatePlugin) GetAPIKey(ctx context.Context, keyHashHex string) (*UserIdentity, bool, error) {
	if err := ValidateAPIKeyHash(keyHashHex); err != nil {
		return nil, false, err
	}
	if p == nil || p.quota == nil {
		return nil, false, ErrAdminStoreUnavailable
	}
	return p.quota.LookupAPIKey(ctx, keyHashHex)
}

// DeleteAPIKey deletes an API key by SHA-256 hex hash and evicts the local and peer L1 caches.
func (p *UserGatePlugin) DeleteAPIKey(ctx context.Context, keyHashHex string) (bool, error) {
	if err := ValidateAPIKeyHash(keyHashHex); err != nil {
		return false, err
	}
	store, err := p.adminStore()
	if err != nil {
		return false, err
	}
	deleted, err := store.DeleteAPIKey(ctx, keyHashHex)
	if err != nil {
		return false, err
	}
	if p.auth != nil {
		p.auth.InvalidateAPIKeyHash(keyHashHex)
	}
	if deleted {
		p.publishKeyInvalidations(ctx, []string{keyHashHex})
	}
	return deleted, nil
}

// ListUserAPIKeyHashes returns the sorted SHA-256 hex hashes associated with userID.
func (p *UserGatePlugin) ListUserAPIKeyHashes(ctx context.Context, userID string) ([]string, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}
	store, err := p.adminStore()
	if err != nil {
		return nil, err
	}
	return store.ListUserAPIKeyHashes(ctx, userID)
}

// RevokeUserAPIKeys revokes all API keys associated with userID and evicts them from the local L1 cache.
func (p *UserGatePlugin) RevokeUserAPIKeys(ctx context.Context, userID string) ([]string, error) {
	if err := ValidateUserID(userID); err != nil {
		return nil, err
	}
	store, err := p.adminStore()
	if err != nil {
		return nil, err
	}
	hashes, err := store.RevokeUserAPIKeys(ctx, userID)
	if err != nil {
		return nil, err
	}
	if p.auth != nil {
		for _, h := range hashes {
			p.auth.InvalidateAPIKeyHash(h)
		}
	}
	p.publishKeyInvalidations(ctx, hashes)
	return hashes, nil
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
		ok := p.usageSink.Enqueue(UsageEvent{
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
		if h := p.metrics.load(); h != nil {
			if ok {
				h.usageEnqueued.Inc()
			} else {
				h.usageDropped.Inc()
			}
		}
	}
}

func (p *UserGatePlugin) enqueueSettle(req SettleRequest) {
	p.settleMu.RLock()
	if p.settleClosed {
		p.settleMu.RUnlock()
		p.droppedSettlements.Add(1)
		if h := p.metrics.load(); h != nil {
			h.settleDropped.Inc()
		}
		return
	}
	select {
	case p.settleCh <- settleJob{req: req}:
		p.settleMu.RUnlock()
	default:
		p.settleMu.RUnlock()
		p.droppedSettlements.Add(1)
		if h := p.metrics.load(); h != nil {
			h.settleDropped.Inc()
		}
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
			if h := p.metrics.load(); h != nil {
				h.settleFailed.Inc()
			}
			if p.logger != nil {
				p.logger.Warn("usergate: settle failed after %d attempts for lease %s user %s: %v", settleMaxAttempts, job.req.RequestID, job.req.UserID, err)
			}
			continue
		}
		if job.req.EnforceBalance && !res.Settled {
			p.unmatchedSettlements.Add(1)
			if h := p.metrics.load(); h != nil {
				h.settleUnmatched.Inc()
			}
			if p.logger != nil {
				p.logger.Warn("usergate: settlement lease %s missing/expired for user %s", job.req.RequestID, job.req.UserID)
			}
			continue
		}
		if h := p.metrics.load(); h != nil {
			h.settleOK.Inc()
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

		if p.invCancel != nil {
			p.invCancel()
			p.invWG.Wait()
		}

		if p.auth != nil {
			p.auth.Close()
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

func (p *UserGatePlugin) isRealtimeSessionHandshake(req *schemas.HTTPRequest) bool {
	if req == nil {
		return false
	}
	if isWebSocketUpgrade(req.Headers) {
		return true
	}
	if !strings.EqualFold(req.Method, "POST") {
		return false
	}
	paths := p.webRTCSessionPaths.Load()
	if paths != nil {
		_, ok := (*paths)[req.Path]
		return ok
	}
	_, ok := defaultWebRTCSessionPaths[req.Path]
	return ok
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

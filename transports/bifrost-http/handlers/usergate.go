package handlers

import (
	"context"
	"errors"
	"net/url"

	"github.com/bytedance/sonic"
	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/plugins/usergate"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/valyala/fasthttp"
)

// UserGateAdmin is the minimal management contract required by UserGateHandler.
// Satisfied by *usergate.UserGatePlugin.
type UserGateAdmin interface {
	GetUserState(ctx context.Context, userID string) (usergate.UserState, error)
	SetUserBalance(ctx context.Context, userID string, balanceMicros int64, asOfSpentMicros *int64) (usergate.UserState, error)
	AdjustUserBalance(ctx context.Context, userID string, deltaMicros int64) (usergate.UserState, error)
	CreateAPIKey(ctx context.Context, identity *usergate.UserIdentity) (rawKey string, keyHashHex string, err error)
	PutAPIKey(ctx context.Context, keyHashHex string, identity *usergate.UserIdentity) error
	GetAPIKey(ctx context.Context, keyHashHex string) (*usergate.UserIdentity, bool, error)
	DeleteAPIKey(ctx context.Context, keyHashHex string) (bool, error)
	ListUserAPIKeyHashes(ctx context.Context, userID string) ([]string, error)
	RevokeUserAPIKeys(ctx context.Context, userID string) ([]string, error)
}

// UserGateAdminResolver returns the currently loaded usergate plugin or nil if disabled.
// Resolved per request so plugin reloads via /api/plugins take effect immediately.
type UserGateAdminResolver func() UserGateAdmin

// UserGateHandler exposes admin HTTP endpoints under /api/usergate/* for managing
// Redis-backed balances, cumulative spend reads, and API keys from external control planes.
type UserGateHandler struct {
	resolve UserGateAdminResolver
}

// NewUserGateHandler creates a UserGateHandler wired to resolve the live plugin instance.
func NewUserGateHandler(resolve UserGateAdminResolver) *UserGateHandler {
	return &UserGateHandler{resolve: resolve}
}

// RegisterRoutes mounts the /api/usergate/* admin routes behind the provided middlewares.
func (h *UserGateHandler) RegisterRoutes(r *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
	r.GET("/api/usergate/users/{userId}/state", lib.ChainMiddlewares(h.getUserState, middlewares...))
	r.PUT("/api/usergate/users/{userId}/balance", lib.ChainMiddlewares(h.setUserBalance, middlewares...))
	r.POST("/api/usergate/users/{userId}/balance/adjust", lib.ChainMiddlewares(h.adjustUserBalance, middlewares...))
	r.GET("/api/usergate/users/{userId}/api-keys", lib.ChainMiddlewares(h.listUserAPIKeys, middlewares...))
	r.DELETE("/api/usergate/users/{userId}/api-keys", lib.ChainMiddlewares(h.revokeUserAPIKeys, middlewares...))

	r.POST("/api/usergate/api-keys", lib.ChainMiddlewares(h.createAPIKey, middlewares...))
	r.GET("/api/usergate/api-keys/{keyHash}", lib.ChainMiddlewares(h.getAPIKey, middlewares...))
	r.PUT("/api/usergate/api-keys/{keyHash}", lib.ChainMiddlewares(h.putAPIKey, middlewares...))
	r.DELETE("/api/usergate/api-keys/{keyHash}", lib.ChainMiddlewares(h.deleteAPIKey, middlewares...))
}

type setUserBalanceRequest struct {
	BalanceMicros   *int64 `json:"balance_micros"`
	AsOfSpentMicros *int64 `json:"as_of_spent_micros,omitempty"`
}

type adjustUserBalanceRequest struct {
	DeltaMicros *int64 `json:"delta_micros"`
}

func (h *UserGateHandler) plugin(ctx *fasthttp.RequestCtx) UserGateAdmin {
	if h == nil || h.resolve == nil {
		SendError(ctx, fasthttp.StatusServiceUnavailable, "usergate plugin is not loaded")
		return nil
	}
	p := h.resolve()
	if p == nil {
		SendError(ctx, fasthttp.StatusServiceUnavailable, "usergate plugin is not loaded")
		return nil
	}
	return p
}

func sendUserGateError(ctx *fasthttp.RequestCtx, err error, fallback string) {
	switch {
	case errors.Is(err, usergate.ErrAdminStoreUnavailable):
		SendError(ctx, fasthttp.StatusServiceUnavailable, err.Error())
	case errors.Is(err, usergate.ErrInvalidUserID), errors.Is(err, usergate.ErrInvalidAPIKeyHash):
		SendError(ctx, fasthttp.StatusBadRequest, err.Error())
	default:
		SendError(ctx, fasthttp.StatusInternalServerError, fallback)
	}
}

func decodePathUserID(ctx *fasthttp.RequestCtx) (string, bool) {
	raw, ok := ctx.UserValue("userId").(string)
	if !ok || raw == "" {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid user ID")
		return "", false
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid user ID encoding")
		return "", false
	}
	if err := usergate.ValidateUserID(decoded); err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, err.Error())
		return "", false
	}
	return decoded, true
}

func decodePathKeyHash(ctx *fasthttp.RequestCtx) (string, bool) {
	raw, ok := ctx.UserValue("keyHash").(string)
	if !ok || raw == "" {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid API key hash")
		return "", false
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid API key hash encoding")
		return "", false
	}
	if err := usergate.ValidateAPIKeyHash(decoded); err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, err.Error())
		return "", false
	}
	return decoded, true
}

func (h *UserGateHandler) getUserState(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	userID, ok := decodePathUserID(ctx)
	if !ok {
		return
	}
	state, err := p.GetUserState(ctx, userID)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to read user state")
		return
	}
	SendJSON(ctx, state)
}

func (h *UserGateHandler) setUserBalance(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	userID, ok := decodePathUserID(ctx)
	if !ok {
		return
	}
	var req setUserBalanceRequest
	if err := sonic.Unmarshal(ctx.PostBody(), &req); err != nil || req.BalanceMicros == nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid JSON body: balance_micros is required")
		return
	}
	state, err := p.SetUserBalance(ctx, userID, *req.BalanceMicros, req.AsOfSpentMicros)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to set user balance")
		return
	}
	lib.RecordAuditChange(ctx, "usergate.balance.set", "usergate_user", userID, userID, nil, map[string]any{
		"user_id":        userID,
		"balance_micros": state.BalanceMicros,
		"spent_micros":   state.SpentMicros,
	})
	SendJSON(ctx, state)
}

func (h *UserGateHandler) adjustUserBalance(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	userID, ok := decodePathUserID(ctx)
	if !ok {
		return
	}
	var req adjustUserBalanceRequest
	if err := sonic.Unmarshal(ctx.PostBody(), &req); err != nil || req.DeltaMicros == nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid JSON body: delta_micros is required")
		return
	}
	state, err := p.AdjustUserBalance(ctx, userID, *req.DeltaMicros)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to adjust user balance")
		return
	}
	lib.RecordAuditChange(ctx, "usergate.balance.adjusted", "usergate_user", userID, userID, nil, map[string]any{
		"user_id":        userID,
		"delta_micros":   *req.DeltaMicros,
		"balance_micros": state.BalanceMicros,
	})
	SendJSON(ctx, state)
}

func (h *UserGateHandler) listUserAPIKeys(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	userID, ok := decodePathUserID(ctx)
	if !ok {
		return
	}
	hashes, err := p.ListUserAPIKeyHashes(ctx, userID)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to list user API keys")
		return
	}
	if hashes == nil {
		hashes = []string{}
	}
	SendJSON(ctx, map[string]any{
		"user_id":    userID,
		"key_hashes": hashes,
	})
}

func (h *UserGateHandler) revokeUserAPIKeys(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	userID, ok := decodePathUserID(ctx)
	if !ok {
		return
	}
	hashes, err := p.RevokeUserAPIKeys(ctx, userID)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to revoke user API keys")
		return
	}
	if hashes == nil {
		hashes = []string{}
	}
	lib.RecordAuditChange(ctx, "usergate.apikeys.revoked", "usergate_user", userID, userID, nil, map[string]any{
		"user_id":       userID,
		"revoked_count": len(hashes),
	})
	SendJSON(ctx, map[string]any{
		"user_id":            userID,
		"revoked_key_hashes": hashes,
	})
}

func (h *UserGateHandler) createAPIKey(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	var identity usergate.UserIdentity
	if err := sonic.Unmarshal(ctx.PostBody(), &identity); err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid JSON body")
		return
	}
	if err := usergate.ValidateUserID(identity.UserID); err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, err.Error())
		return
	}
	rawKey, keyHash, err := p.CreateAPIKey(ctx, &identity)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to create API key")
		return
	}
	// Never record the plaintext API key in audit logs.
	lib.RecordAuditChange(ctx, "usergate.apikey.created", "usergate_apikey", keyHash, identity.UserID, nil, map[string]any{
		"key_hash": keyHash,
		"user_id":  identity.UserID,
	})
	SendJSONWithStatus(ctx, map[string]any{
		"key":      rawKey,
		"key_hash": keyHash,
		"identity": identity,
	}, fasthttp.StatusCreated)
}

func (h *UserGateHandler) getAPIKey(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	keyHash, ok := decodePathKeyHash(ctx)
	if !ok {
		return
	}
	identity, found, err := p.GetAPIKey(ctx, keyHash)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to read API key")
		return
	}
	if !found || identity == nil {
		SendError(ctx, fasthttp.StatusNotFound, "API key not found")
		return
	}
	SendJSON(ctx, map[string]any{
		"key_hash": keyHash,
		"identity": identity,
	})
}

func (h *UserGateHandler) putAPIKey(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	keyHash, ok := decodePathKeyHash(ctx)
	if !ok {
		return
	}
	var identity usergate.UserIdentity
	if err := sonic.Unmarshal(ctx.PostBody(), &identity); err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, "Invalid JSON body")
		return
	}
	if err := usergate.ValidateUserID(identity.UserID); err != nil {
		SendError(ctx, fasthttp.StatusBadRequest, err.Error())
		return
	}
	if err := p.PutAPIKey(ctx, keyHash, &identity); err != nil {
		sendUserGateError(ctx, err, "Failed to update API key")
		return
	}
	lib.RecordAuditChange(ctx, "usergate.apikey.updated", "usergate_apikey", keyHash, identity.UserID, nil, map[string]any{
		"key_hash": keyHash,
		"user_id":  identity.UserID,
	})
	SendJSON(ctx, map[string]any{
		"key_hash": keyHash,
		"identity": identity,
	})
}

func (h *UserGateHandler) deleteAPIKey(ctx *fasthttp.RequestCtx) {
	p := h.plugin(ctx)
	if p == nil {
		return
	}
	keyHash, ok := decodePathKeyHash(ctx)
	if !ok {
		return
	}
	deleted, err := p.DeleteAPIKey(ctx, keyHash)
	if err != nil {
		sendUserGateError(ctx, err, "Failed to delete API key")
		return
	}
	lib.RecordAuditChange(ctx, "usergate.apikey.deleted", "usergate_apikey", keyHash, keyHash, nil, map[string]any{
		"key_hash": keyHash,
		"deleted":  deleted,
	})
	SendJSON(ctx, map[string]any{
		"key_hash": keyHash,
		"deleted":  deleted,
	})
}

package handlers

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/plugins/usergate"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

type fakeUserGateAdmin struct {
	balances map[string]int64
	spent    map[string]int64
	keys     map[string]*usergate.UserIdentity
}

func newFakeUserGateAdmin() *fakeUserGateAdmin {
	return &fakeUserGateAdmin{
		balances: make(map[string]int64),
		spent:    make(map[string]int64),
		keys:     make(map[string]*usergate.UserIdentity),
	}
}

func (f *fakeUserGateAdmin) GetUserState(_ context.Context, userID string) (usergate.UserState, error) {
	return usergate.UserState{UserID: userID, BalanceMicros: f.balances[userID], SpentMicros: f.spent[userID]}, nil
}

func (f *fakeUserGateAdmin) SetUserBalance(_ context.Context, userID string, balanceMicros int64, asOf *int64) (usergate.UserState, error) {
	curSpent := f.spent[userID]
	target := balanceMicros
	if asOf != nil && curSpent > *asOf {
		target -= curSpent - *asOf
	}
	f.balances[userID] = target
	return usergate.UserState{UserID: userID, BalanceMicros: target, SpentMicros: curSpent}, nil
}

func (f *fakeUserGateAdmin) AdjustUserBalance(_ context.Context, userID string, deltaMicros int64) (usergate.UserState, error) {
	f.balances[userID] += deltaMicros
	return usergate.UserState{UserID: userID, BalanceMicros: f.balances[userID], SpentMicros: f.spent[userID]}, nil
}

func (f *fakeUserGateAdmin) CreateAPIKey(_ context.Context, identity *usergate.UserIdentity) (string, string, error) {
	h := strings.Repeat("c", 64)
	cp := *identity
	f.keys[h] = &cp
	return "sk-ug-secret-plaintext", h, nil
}

func (f *fakeUserGateAdmin) PutAPIKey(_ context.Context, keyHashHex string, identity *usergate.UserIdentity) error {
	cp := *identity
	f.keys[keyHashHex] = &cp
	return nil
}

func (f *fakeUserGateAdmin) GetAPIKey(_ context.Context, keyHashHex string) (*usergate.UserIdentity, bool, error) {
	id, ok := f.keys[keyHashHex]
	return id, ok, nil
}

func (f *fakeUserGateAdmin) DeleteAPIKey(_ context.Context, keyHashHex string) (bool, error) {
	if _, ok := f.keys[keyHashHex]; !ok {
		return false, nil
	}
	delete(f.keys, keyHashHex)
	return true, nil
}

func (f *fakeUserGateAdmin) ListUserAPIKeyHashes(_ context.Context, userID string) ([]string, error) {
	var out []string
	for h, id := range f.keys {
		if id.UserID == userID {
			out = append(out, h)
		}
	}
	return out, nil
}

func (f *fakeUserGateAdmin) RevokeUserAPIKeys(_ context.Context, userID string) ([]string, error) {
	var out []string
	for h, id := range f.keys {
		if id.UserID == userID {
			out = append(out, h)
			delete(f.keys, h)
		}
	}
	return out, nil
}

func callUserGateRoute(r *router.Router, method, uri string, body string) *fasthttp.RequestCtx {
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod(method)
	ctx.Request.SetRequestURI(uri)
	if body != "" {
		ctx.Request.Header.SetContentType("application/json")
		ctx.Request.SetBodyString(body)
	}
	r.Handler(ctx)
	return ctx
}

func TestUserGateHandler_DisabledReturns503(t *testing.T) {
	r := router.New()
	NewUserGateHandler(func() UserGateAdmin { return nil }).RegisterRoutes(r)

	ctx := callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/users/u1/state", "")
	require.Equal(t, fasthttp.StatusServiceUnavailable, ctx.Response.StatusCode())
}

func TestUserGateHandler_AllRoutesAndValidation(t *testing.T) {
	fake := newFakeUserGateAdmin()
	r := router.New()
	NewUserGateHandler(func() UserGateAdmin { return fake }).RegisterRoutes(r)

	userID := "prod:acc:123"
	escaped := url.PathEscape(userID)
	fake.spent[userID] = 25_000

	// 1. PUT balance with as_of_spent_micros.
	ctx := callUserGateRoute(r, fasthttp.MethodPut, "/api/usergate/users/"+escaped+"/balance", `{"balance_micros":100000,"as_of_spent_micros":10000}`)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	var state usergate.UserState
	require.NoError(t, json.Unmarshal(ctx.Response.Body(), &state))
	require.Equal(t, userID, state.UserID)
	require.Equal(t, int64(85_000), state.BalanceMicros)
	require.Equal(t, int64(25_000), state.SpentMicros)

	// 2. POST adjust balance.
	ctx = callUserGateRoute(r, fasthttp.MethodPost, "/api/usergate/users/"+escaped+"/balance/adjust", `{"delta_micros":15000}`)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.NoError(t, json.Unmarshal(ctx.Response.Body(), &state))
	require.Equal(t, int64(100_000), state.BalanceMicros)

	// 3. GET state.
	ctx = callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/users/"+escaped+"/state", "")
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.NoError(t, json.Unmarshal(ctx.Response.Body(), &state))
	require.Equal(t, int64(100_000), state.BalanceMicros)

	// 4. POST create API key.
	ctx = callUserGateRoute(r, fasthttp.MethodPost, "/api/usergate/api-keys", `{"user_id":"prod:acc:123","tier":"pro","allowed_relays":["deepseek"]}`)
	require.Equal(t, fasthttp.StatusCreated, ctx.Response.StatusCode())
	var created struct {
		Key      string                `json:"key"`
		KeyHash  string                `json:"key_hash"`
		Identity usergate.UserIdentity `json:"identity"`
	}
	require.NoError(t, json.Unmarshal(ctx.Response.Body(), &created))
	require.Equal(t, "sk-ug-secret-plaintext", created.Key)
	require.Equal(t, strings.Repeat("c", 64), created.KeyHash)
	require.Equal(t, []string{"deepseek"}, created.Identity.AllowedRelays)

	// 5. GET API key & 404 for missing.
	ctx = callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/api-keys/"+created.KeyHash, "")
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	ctx = callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/api-keys/"+strings.Repeat("d", 64), "")
	require.Equal(t, fasthttp.StatusNotFound, ctx.Response.StatusCode())

	// 6. PUT API key.
	ctx = callUserGateRoute(r, fasthttp.MethodPut, "/api/usergate/api-keys/"+created.KeyHash, `{"user_id":"prod:acc:123","tier":"team","disabled":true}`)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.True(t, fake.keys[created.KeyHash].Disabled)

	// 7. GET user API keys.
	ctx = callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/users/"+escaped+"/api-keys", "")
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.Contains(t, string(ctx.Response.Body()), created.KeyHash)

	// 8. DELETE API key.
	ctx = callUserGateRoute(r, fasthttp.MethodDelete, "/api/usergate/api-keys/"+created.KeyHash, "")
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.Contains(t, string(ctx.Response.Body()), `"deleted":true`)

	// 9. DELETE user API keys (revoke all).
	fake.keys[strings.Repeat("e", 64)] = &usergate.UserIdentity{UserID: userID}
	ctx = callUserGateRoute(r, fasthttp.MethodDelete, "/api/usergate/users/"+escaped+"/api-keys", "")
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.Contains(t, string(ctx.Response.Body()), strings.Repeat("e", 64))

	// Invalid inputs return 400.
	ctx = callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/users/"+url.PathEscape("bad{id}")+"/state", "")
	require.Equal(t, fasthttp.StatusBadRequest, ctx.Response.StatusCode())
	ctx = callUserGateRoute(r, fasthttp.MethodGet, "/api/usergate/api-keys/not-hex", "")
	require.Equal(t, fasthttp.StatusBadRequest, ctx.Response.StatusCode())
	ctx = callUserGateRoute(r, fasthttp.MethodPut, "/api/usergate/users/"+escaped+"/balance", `{}`)
	require.Equal(t, fasthttp.StatusBadRequest, ctx.Response.StatusCode())
	ctx = callUserGateRoute(r, fasthttp.MethodPost, "/api/usergate/users/"+escaped+"/balance/adjust", `{}`)
	require.Equal(t, fasthttp.StatusBadRequest, ctx.Response.StatusCode())
	ctx = callUserGateRoute(r, fasthttp.MethodPost, "/api/usergate/api-keys", `{"user_id":"bad{id}"}`)
	require.Equal(t, fasthttp.StatusBadRequest, ctx.Response.StatusCode())
}

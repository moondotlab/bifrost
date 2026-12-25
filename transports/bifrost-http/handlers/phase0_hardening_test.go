package handlers

import (
	"bytes"
	"testing"

	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/stretchr/testify/assert"
	"github.com/valyala/fasthttp"
)

func TestHealthLivezAndReadyzDraining(t *testing.T) {
	h := NewHealthHandler(&lib.Config{ClientConfig: &configstore.ClientConfig{}})
	r := router.New()
	h.RegisterRoutes(r)

	liveCtx := &fasthttp.RequestCtx{}
	liveCtx.Request.Header.SetMethod(fasthttp.MethodGet)
	liveCtx.Request.SetRequestURI("/livez")
	r.Handler(liveCtx)
	assert.Equal(t, fasthttp.StatusOK, liveCtx.Response.StatusCode())

	readyCtx := &fasthttp.RequestCtx{}
	readyCtx.Request.Header.SetMethod(fasthttp.MethodGet)
	readyCtx.Request.SetRequestURI("/readyz")
	r.Handler(readyCtx)
	assert.Equal(t, fasthttp.StatusOK, readyCtx.Response.StatusCode())

	h.SetDraining(true)

	liveAfter := &fasthttp.RequestCtx{}
	liveAfter.Request.Header.SetMethod(fasthttp.MethodGet)
	liveAfter.Request.SetRequestURI("/livez")
	r.Handler(liveAfter)
	assert.Equal(t, fasthttp.StatusOK, liveAfter.Response.StatusCode(), "liveness must stay 200 while draining")

	readyAfter := &fasthttp.RequestCtx{}
	readyAfter.Request.Header.SetMethod(fasthttp.MethodGet)
	readyAfter.Request.SetRequestURI("/readyz")
	r.Handler(readyAfter)
	assert.Equal(t, fasthttp.StatusServiceUnavailable, readyAfter.Response.StatusCode(), "readiness must return 503 while draining")
}

func TestRequestBodyMiddlewareBudgetExhaustion(t *testing.T) {
	t.Setenv("BIFROST_REQUEST_BODY_BUDGET_MB", "1")
	cfg := &lib.Config{ClientConfig: &configstore.ClientConfig{MaxRequestBodySizeMB: 2}}
	handler := RequestBodyMiddleware(cfg)(func(ctx *fasthttp.RequestCtx) {
		ctx.SetStatusCode(fasthttp.StatusOK)
	})

	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod(fasthttp.MethodPost)
	ctx.Request.SetRequestURI("/v1/chat/completions")
	payload := bytes.Repeat([]byte("a"), 2*1024*1024)
	ctx.Request.Header.SetContentLength(len(payload))
	ctx.Request.SetBodyStream(bytes.NewReader(payload), len(payload))

	handler(ctx)
	assert.Equal(t, fasthttp.StatusServiceUnavailable, ctx.Response.StatusCode())
	assert.True(t, ctx.Response.ConnectionClose())
}

func TestServerRootHandlerOuterPanicRecovery(t *testing.T) {
	SetLogger(nil)
	defer SetLogger(&mockLogger{})
	cfg := &lib.Config{
		ClientConfig: &configstore.ClientConfig{},
		ServerConfig: &lib.ServerConfig{BasePath: "/gw"},
	}
	// Passing nil cors panics inside cors.Middleware(), outside the inner
	// RecoveryMiddleware — proving the outer recover() handles both the panic
	// and nil logger/cors safely.
	h := ServerRootHandler(nil, cfg, func(*fasthttp.RequestCtx) {
		t.Fatal("inner handler should not be reached")
	})

	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetMethod(fasthttp.MethodGet)
	ctx.Request.SetRequestURI("/gw/test")
	h(ctx)
	assert.Equal(t, fasthttp.StatusInternalServerError, ctx.Response.StatusCode())
}

func TestClientRateLimitKeyProxyHeaders(t *testing.T) {
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.Set("X-Forwarded-For", "spoofed-value, 203.0.113.10, 198.51.100.9")
	ctx.Request.Header.Set("X-Real-IP", "198.51.100.7")

	t.Setenv("BIFROST_TRUST_PROXY_HEADERS", "false")
	assert.Equal(t, ctx.RemoteIP().String(), clientRateLimitKey(ctx))

	t.Setenv("BIFROST_TRUST_PROXY_HEADERS", "true")
	t.Setenv("BIFROST_TRUSTED_PROXY_HOPS", "1")
	assert.Equal(t, "198.51.100.9", clientRateLimitKey(ctx))

	t.Setenv("BIFROST_TRUSTED_PROXY_HOPS", "2")
	assert.Equal(t, "203.0.113.10", clientRateLimitKey(ctx))

	// Invalid XFF entry must fall back to validated X-Real-IP, then RemoteIP.
	ctx.Request.Header.Set("X-Forwarded-For", "not-an-ip")
	t.Setenv("BIFROST_TRUSTED_PROXY_HOPS", "1")
	assert.Equal(t, "198.51.100.7", clientRateLimitKey(ctx))

	ctx.Request.Header.Set("X-Real-IP", "also-invalid")
	assert.Equal(t, ctx.RemoteIP().String(), clientRateLimitKey(ctx))
}

package handlers

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/valyala/fasthttp"
)

// HealthHandler manages HTTP requests for health checks.
type HealthHandler struct {
	config   *lib.Config
	draining atomic.Bool
}

// NewHealthHandler creates a new health handler instance.
func NewHealthHandler(config *lib.Config) *HealthHandler {
	return &HealthHandler{
		config: config,
	}
}

// SetDraining marks the server as draining so readiness checks fail immediately
// during graceful shutdown while liveness checks stay healthy.
func (h *HealthHandler) SetDraining(draining bool) {
	h.draining.Store(draining)
}

// RegisterRoutes registers the health-related routes.
func (h *HealthHandler) RegisterRoutes(r *router.Router, middlewares ...schemas.BifrostHTTPMiddleware) {
	r.GET("/health", lib.ChainMiddlewares(h.getHealth, middlewares...))
	r.GET("/livez", lib.ChainMiddlewares(h.getLivez, middlewares...))
	r.GET("/readyz", lib.ChainMiddlewares(h.getReadyz, middlewares...))
}

// getLivez handles GET /livez - pure process liveness check with zero external I/O.
func (h *HealthHandler) getLivez(ctx *fasthttp.RequestCtx) {
	SendJSON(ctx, map[string]any{"status": "ok"})
}

// getReadyz handles GET /readyz - readiness check verifying draining state and
// only critical config-store reachability (never non-critical log/vector stores).
func (h *HealthHandler) getReadyz(ctx *fasthttp.RequestCtx) {
	if h.draining.Load() {
		SendJSONWithStatus(ctx, map[string]any{"status": "draining"}, fasthttp.StatusServiceUnavailable)
		return
	}
	if h.config.ClientConfig.DisableDBPingsInHealth || h.config.ConfigStore == nil {
		SendJSON(ctx, map[string]any{"status": "ok"})
		return
	}
	reqCtx, cancel := RequestWorkContext(ctx, 3*time.Second)
	defer cancel()
	if err := h.config.ConfigStore.Ping(reqCtx); err != nil {
		SendError(ctx, fasthttp.StatusServiceUnavailable, "config store not available")
		return
	}
	SendJSON(ctx, map[string]any{"status": "ok"})
}

// getHealth handles GET /api/health - Get the health status of the server.
func (h *HealthHandler) getHealth(ctx *fasthttp.RequestCtx) {
	// If DB pings are disabled, just return OK
	if h.config.ClientConfig.DisableDBPingsInHealth {
		SendJSON(ctx, map[string]any{"status": "ok", "components": map[string]any{"db_pings": "disabled"}})
		return
	}
	// Pinging config store
	reqCtx, cancel := RequestWorkContext(ctx, 10*time.Second)
	defer cancel()
	var errors []string
	var mu sync.Mutex
	var wg sync.WaitGroup

	if h.config.ConfigStore != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := h.config.ConfigStore.Ping(reqCtx); err != nil {
				mu.Lock()
				errors = append(errors, "config store not available")
				mu.Unlock()
			}
		}()
	}

	// Pinging log store
	if h.config.LogsStore != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := h.config.LogsStore.Ping(reqCtx); err != nil {
				mu.Lock()
				errors = append(errors, "log store not available")
				mu.Unlock()
			}
		}()
	}

	// Pinging vector store
	if h.config.VectorStore != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := h.config.VectorStore.Ping(reqCtx); err != nil {
				mu.Lock()
				errors = append(errors, "vector store not available")
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	if len(errors) > 0 {
		SendError(ctx, fasthttp.StatusServiceUnavailable, errors[0])
		return
	}
	SendJSON(ctx, map[string]any{"status": "ok", "components": map[string]any{"db_pings": "ok"}})
}

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	ScenarioUnary = "unary"
	ScenarioSSE   = "sse"
	ScenarioMixed = "mixed"

	AuthJWT    = "jwt"
	AuthAPIKey = "apikey"
	AuthNone   = "none"

	defaultUserPrefix        = "loaduser-"
	defaultAPIKeyPrefix      = "sk-ug-load-"
	defaultUsers             = 10000
	defaultTokenPoolSize     = 4096
	defaultConcurrency       = 64
	defaultDuration          = 30 * time.Second
	defaultModel             = "openai/gpt-4o-mini"
	defaultRequestTimeout    = 30 * time.Second
	defaultMaxUserGateSeries = 200
	defaultMaxLatencySamples = 200_000
	workerLatencyBatchSize   = 128
)

var (
	sseDataPrefix = []byte("data:")
	sseDoneToken  = []byte("[DONE]")
)

// SLOGates configures pass/fail production thresholds evaluated at the end of a load run.
// A zero value disables that specific gate (except MaxUserGateSeries when MetricsURL is set).
type SLOGates struct {
	MaxP99LatencyMs    float64 `json:"max_p99_latency_ms,omitempty"`
	MaxTTFTP99Ms       float64 `json:"max_ttft_p99_ms,omitempty"`
	MaxErrorRate       float64 `json:"max_error_rate,omitempty"`
	MaxHeapMB          float64 `json:"max_heap_mb,omitempty"`
	MaxGoroutineGrowth int64   `json:"max_goroutine_growth,omitempty"`
	MaxUserGateSeries  int     `json:"max_usergate_series,omitempty"`
}

// RunConfig defines parameters for a load-test run.
type RunConfig struct {
	TargetURL      string
	MetricsURL     string
	Scenario       string
	AuthMode       string
	JWTSecret      string
	JWTIssuer      string
	JWTAudience    string
	UserPrefix     string
	APIKeyPrefix   string
	Users          int
	TokenPoolSize  int
	Concurrency    int
	Duration       time.Duration
	TargetRPS      int
	Model          string
	RequestTimeout time.Duration
	SLO            SLOGates
}

// LatencyStats summarizes latency quantiles in milliseconds.
type LatencyStats struct {
	Samples int     `json:"samples"`
	P50Ms   float64 `json:"p50_ms"`
	P90Ms   float64 `json:"p90_ms"`
	P95Ms   float64 `json:"p95_ms"`
	P99Ms   float64 `json:"p99_ms"`
	MaxMs   float64 `json:"max_ms"`
}

// SLOCheck records the outcome of one SLO gate.
type SLOCheck struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

// RunReport is the structured JSON output of a completed load test.
type RunReport struct {
	Scenario          string           `json:"scenario"`
	AuthMode          string           `json:"auth_mode"`
	Users             int              `json:"users"`
	Concurrency       int              `json:"concurrency"`
	DurationSeconds   float64          `json:"duration_seconds"`
	TotalRequests     int64            `json:"total_requests"`
	AbortedAtDeadline int64            `json:"aborted_at_deadline,omitempty"`
	AchievedRPS       float64          `json:"achieved_rps"`
	StatusCodes       map[int]int64    `json:"status_codes"`
	NetworkErrors     int64            `json:"network_errors"`
	ExpectedShed401   int64            `json:"expected_shed_401"`
	UnexpectedErrors  int64            `json:"unexpected_errors"`
	ErrorRate         float64          `json:"error_rate"`
	TotalLatency      LatencyStats     `json:"total_latency"`
	SSETTFT           LatencyStats     `json:"sse_ttft"`
	SSEChunks         int64            `json:"sse_chunks"`
	SSEChunksPerSec   float64          `json:"sse_chunks_per_sec"`
	MetricsURLSet     bool             `json:"-"`
	MetricsScrapeErr  string           `json:"metrics_scrape_error,omitempty"`
	MetricsBefore     *MetricsSnapshot `json:"metrics_before,omitempty"`
	MetricsAfter      *MetricsSnapshot `json:"metrics_after,omitempty"`
	SLOResults        []SLOCheck       `json:"slo_results"`
	Passed            bool             `json:"passed"`
}

type probeKind uint8

const (
	probeUnary probeKind = iota
	probeSSE
	probeInvalidAuth
)

// reservoir holds up to cap duration samples using Algorithm R reservoir sampling
// so even multi-million-request runs use strictly bounded memory.
type reservoir struct {
	mu      sync.Mutex
	samples []int64 // nanoseconds
	seen    int64
	cap     int
	rng     *rand.Rand
}

func newReservoir(capacity int, seed uint64) *reservoir {
	if capacity <= 0 {
		capacity = defaultMaxLatencySamples
	}
	return &reservoir{
		samples: make([]int64, 0, min(capacity, 4096)),
		cap:     capacity,
		rng:     rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
	}
}

func (r *reservoir) add(ns int64) {
	r.mu.Lock()
	r.addLocked(ns)
	r.mu.Unlock()
}

func (r *reservoir) addBatch(batch []int64) {
	if len(batch) == 0 {
		return
	}
	r.mu.Lock()
	for _, ns := range batch {
		r.addLocked(ns)
	}
	r.mu.Unlock()
}

func (r *reservoir) addLocked(ns int64) {
	r.seen++
	if len(r.samples) < r.cap {
		r.samples = append(r.samples, ns)
		return
	}
	j := r.rng.Int64N(r.seen)
	if j < int64(r.cap) {
		r.samples[j] = ns
	}
}

func (r *reservoir) stats() LatencyStats {
	r.mu.Lock()
	cp := make([]int64, len(r.samples))
	copy(cp, r.samples)
	r.mu.Unlock()
	if len(cp) == 0 {
		return LatencyStats{}
	}
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	pct := func(p float64) float64 {
		idx := int(float64(len(cp)-1) * p)
		return float64(cp[idx]) / float64(time.Millisecond)
	}
	return LatencyStats{
		Samples: len(cp),
		P50Ms:   pct(0.50),
		P90Ms:   pct(0.90),
		P95Ms:   pct(0.95),
		P99Ms:   pct(0.99),
		MaxMs:   float64(cp[len(cp)-1]) / float64(time.Millisecond),
	}
}

type workerStats struct {
	totalReqs        int64
	abortedDeadline  int64
	netErrors        int64
	expectedShed401  int64
	unexpectedErrors int64
	sseChunks        int64
	statusCodes      map[int]int64
}

func (c *RunConfig) applyDefaults() {
	if c.Scenario == "" {
		c.Scenario = ScenarioMixed
	}
	if c.AuthMode == "" {
		c.AuthMode = AuthJWT
	}
	if c.UserPrefix == "" {
		c.UserPrefix = defaultUserPrefix
	}
	if c.APIKeyPrefix == "" {
		c.APIKeyPrefix = defaultAPIKeyPrefix
	}
	if c.Users <= 0 {
		c.Users = defaultUsers
	}
	if c.TokenPoolSize <= 0 {
		c.TokenPoolSize = defaultTokenPoolSize
	}
	if c.Concurrency <= 0 {
		c.Concurrency = defaultConcurrency
	}
	if c.Duration <= 0 {
		c.Duration = defaultDuration
	}
	if c.Model == "" {
		c.Model = defaultModel
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = defaultRequestTimeout
	}
	if c.MetricsURL != "" && c.SLO.MaxUserGateSeries <= 0 {
		c.SLO.MaxUserGateSeries = defaultMaxUserGateSeries
	}
}

func validateRunConfig(cfg RunConfig) error {
	if cfg.TargetURL == "" {
		return errors.New("loadtest: target URL is required")
	}
	switch cfg.Scenario {
	case ScenarioUnary, ScenarioSSE, ScenarioMixed:
	default:
		return fmt.Errorf("loadtest: unsupported scenario %q", cfg.Scenario)
	}
	switch cfg.AuthMode {
	case AuthJWT, AuthAPIKey, AuthNone:
	default:
		return fmt.Errorf("loadtest: unsupported auth mode %q", cfg.AuthMode)
	}
	if cfg.AuthMode == AuthJWT && cfg.JWTSecret == "" {
		return errors.New("loadtest: jwt-secret is required when auth mode is jwt")
	}
	return nil
}

// buildJWTPool bounds JWT memory strictly to min(Users, TokenPoolSize) even when Users = 10_000_000.
func buildJWTPool(cfg RunConfig) ([]string, error) {
	if cfg.AuthMode != AuthJWT {
		return nil, nil
	}
	poolSize := min(cfg.Users, cfg.TokenPoolSize)
	pool := make([]string, poolSize)
	ttl := max(24*time.Hour, cfg.Duration+time.Hour)
	exp := time.Now().Add(ttl).Unix()
	for i := range poolSize {
		claims := jwt.MapClaims{
			"sub":  cfg.UserPrefix + strconv.Itoa(i),
			"tier": "loadtest",
			"exp":  exp,
		}
		if cfg.JWTIssuer != "" {
			claims["iss"] = cfg.JWTIssuer
		}
		if cfg.JWTAudience != "" {
			claims["aud"] = cfg.JWTAudience
		}
		tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(cfg.JWTSecret))
		if err != nil {
			return nil, fmt.Errorf("loadtest: sign jwt %d: %w", i, err)
		}
		pool[i] = "Bearer " + tok
	}
	return pool, nil
}

// startRPSPacer refills tokens in batches on a coarse 5ms tick so high TargetRPS
// values are not throttled by OS sub-millisecond timer coalescing.
func startRPSPacer(ctx context.Context, targetRPS int) (<-chan struct{}, func()) {
	if targetRPS <= 0 {
		return nil, func() {}
	}
	const tickInterval = 5 * time.Millisecond
	capSize := max(1, targetRPS/10)
	ch := make(chan struct{}, capSize)
	pCtx, pCancel := context.WithCancel(ctx)
	perTick := float64(targetRPS) * tickInterval.Seconds()

	go func() {
		ticker := time.NewTicker(tickInterval)
		defer ticker.Stop()
		var carry float64
		for {
			select {
			case <-pCtx.Done():
				return
			case <-ticker.C:
				carry += perTick
				emit := int(carry)
				carry -= float64(emit)
				for range emit {
					select {
					case ch <- struct{}{}:
					default:
					}
				}
			}
		}
	}()
	return ch, pCancel
}

type workerDeps struct {
	cfg       RunConfig
	client    *http.Client
	unaryBody []byte
	sseBody   []byte
	jwtPool   []string
	paceCh    <-chan struct{}
	totalLat  *reservoir
	ttftLat   *reservoir
}

func runWorker(runCtx context.Context, workerID int, seed int64, deps workerDeps, out *workerStats) {
	rng := rand.New(rand.NewPCG(uint64(workerID)+1, uint64(seed)))
	br := bufio.NewReaderSize(nil, 16*1024)
	latBuf := make([]int64, 0, workerLatencyBatchSize)
	ttftBuf := make([]int64, 0, workerLatencyBatchSize)
	out.statusCodes = make(map[int]int64, 8)
	defer func() {
		deps.totalLat.addBatch(latBuf)
		deps.ttftLat.addBatch(ttftBuf)
	}()

	for {
		if runCtx.Err() != nil {
			return
		}
		if deps.paceCh != nil {
			select {
			case <-deps.paceCh:
			case <-runCtx.Done():
				return
			}
		}

		kind := pickProbeKind(deps.cfg.Scenario, deps.cfg.AuthMode, rng)
		body := deps.unaryBody
		if kind == probeSSE {
			body = deps.sseBody
		}

		req, err := http.NewRequestWithContext(runCtx, http.MethodPost, deps.cfg.TargetURL, bytes.NewReader(body))
		if err != nil {
			out.totalReqs++
			out.netErrors++
			out.unexpectedErrors++
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if kind == probeInvalidAuth {
			if deps.cfg.AuthMode == AuthAPIKey {
				req.Header.Set("x-api-key", "sk-invalid-probe")
			} else {
				req.Header.Set("Authorization", "Bearer invalid.probe.token")
			}
		} else if deps.cfg.AuthMode == AuthJWT {
			req.Header.Set("Authorization", deps.jwtPool[rng.IntN(len(deps.jwtPool))])
		} else if deps.cfg.AuthMode == AuthAPIKey {
			req.Header.Set("x-api-key", deps.cfg.APIKeyPrefix+strconv.Itoa(rng.IntN(deps.cfg.Users)))
		}

		reqStart := time.Now()
		resp, err := deps.client.Do(req)
		if err != nil {
			if runCtx.Err() != nil && errors.Is(err, context.DeadlineExceeded) {
				out.abortedDeadline++
				return
			}
			out.totalReqs++
			out.netErrors++
			out.unexpectedErrors++
			continue
		}

		code := resp.StatusCode
		out.totalReqs++
		out.statusCodes[code]++

		var streamErr error
		var sawDone bool
		if kind == probeSSE && code == http.StatusOK {
			var chunks int64
			var ttftNs int64
			chunks, ttftNs, sawDone, streamErr = drainSSE(br, resp.Body, reqStart)
			out.sseChunks += chunks
			if ttftNs > 0 {
				ttftBuf = append(ttftBuf, ttftNs)
				if len(ttftBuf) >= workerLatencyBatchSize {
					deps.ttftLat.addBatch(ttftBuf)
					ttftBuf = ttftBuf[:0]
				}
			}
		} else {
			_, streamErr = io.Copy(io.Discard, resp.Body)
		}
		_ = resp.Body.Close()

		elapsedNs := time.Since(reqStart).Nanoseconds()
		if runCtx.Err() != nil && errors.Is(streamErr, context.DeadlineExceeded) {
			out.abortedDeadline++
			out.totalReqs--
			out.statusCodes[code]--
			return
		}

		latBuf = append(latBuf, elapsedNs)
		if len(latBuf) >= workerLatencyBatchSize {
			deps.totalLat.addBatch(latBuf)
			latBuf = latBuf[:0]
		}

		if streamErr != nil {
			out.netErrors++
			out.unexpectedErrors++
			continue
		}
		if kind == probeSSE && code == http.StatusOK && !sawDone {
			out.unexpectedErrors++
			continue
		}
		if kind == probeInvalidAuth {
			if code == http.StatusUnauthorized {
				out.expectedShed401++
			} else {
				out.unexpectedErrors++
			}
		} else if code != http.StatusOK {
			out.unexpectedErrors++
		}
	}
}

// Run executes the configured load-test scenario and evaluates all SLO gates.
func Run(ctx context.Context, cfg RunConfig) (RunReport, error) {
	cfg.applyDefaults()
	if err := validateRunConfig(cfg); err != nil {
		return RunReport{}, err
	}
	jwtPool, err := buildJWTPool(cfg)
	if err != nil {
		return RunReport{}, err
	}

	client := &http.Client{
		Timeout: cfg.RequestTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Concurrency * 2,
			MaxIdleConnsPerHost: cfg.Concurrency * 2,
			MaxConnsPerHost:     cfg.Concurrency * 2,
			IdleConnTimeout:     60 * time.Second,
		},
	}

	var beforeSnap *MetricsSnapshot
	var metricsScrapeErr string
	if cfg.MetricsURL != "" {
		snap, sErr := ScrapeMetrics(ctx, client, cfg.MetricsURL)
		if sErr != nil {
			metricsScrapeErr = fmt.Sprintf("before scrape failed: %v", sErr)
		} else {
			beforeSnap = &snap
		}
	}

	paceCh, paceStop := startRPSPacer(ctx, cfg.TargetRPS)
	defer paceStop()

	deps := workerDeps{
		cfg:       cfg,
		client:    client,
		unaryBody: []byte(fmt.Sprintf(`{"model":%q,"stream":false,"messages":[{"role":"user","content":"ping"}]}`, cfg.Model)),
		sseBody:   []byte(fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":"ping"}]}`, cfg.Model)),
		jwtPool:   jwtPool,
		paceCh:    paceCh,
		totalLat:  newReservoir(defaultMaxLatencySamples, 1),
		ttftLat:   newReservoir(defaultMaxLatencySamples, 2),
	}

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	perWorker := make([]workerStats, cfg.Concurrency)
	var wg sync.WaitGroup
	start := time.Now()
	seed := start.UnixNano()
	for w := range cfg.Concurrency {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runWorker(runCtx, id, seed, deps, &perWorker[id])
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var afterSnap *MetricsSnapshot
	if cfg.MetricsURL != "" {
		snap, sErr := ScrapeMetrics(ctx, client, cfg.MetricsURL)
		if sErr != nil {
			if metricsScrapeErr != "" {
				metricsScrapeErr += "; "
			}
			metricsScrapeErr += fmt.Sprintf("after scrape failed: %v", sErr)
		} else {
			afterSnap = &snap
		}
	}

	var totalReqs, abortedDeadline, netErrors, expected401, unexpectedErrors, totalChunks int64
	statusCodes := make(map[int]int64, 8)
	for i := range perWorker {
		ws := &perWorker[i]
		totalReqs += ws.totalReqs
		abortedDeadline += ws.abortedDeadline
		netErrors += ws.netErrors
		expected401 += ws.expectedShed401
		unexpectedErrors += ws.unexpectedErrors
		totalChunks += ws.sseChunks
		for code, n := range ws.statusCodes {
			if n > 0 {
				statusCodes[code] += n
			}
		}
	}

	secs := elapsed.Seconds()
	if secs <= 0 {
		secs = 1
	}
	errRate := 0.0
	if totalReqs > 0 {
		errRate = float64(unexpectedErrors) / float64(totalReqs)
	}

	report := RunReport{
		Scenario:          cfg.Scenario,
		AuthMode:          cfg.AuthMode,
		Users:             cfg.Users,
		Concurrency:       cfg.Concurrency,
		DurationSeconds:   secs,
		TotalRequests:     totalReqs,
		AbortedAtDeadline: abortedDeadline,
		AchievedRPS:       float64(totalReqs) / secs,
		StatusCodes:       statusCodes,
		NetworkErrors:     netErrors,
		ExpectedShed401:   expected401,
		UnexpectedErrors:  unexpectedErrors,
		ErrorRate:         errRate,
		TotalLatency:      deps.totalLat.stats(),
		SSETTFT:           deps.ttftLat.stats(),
		SSEChunks:         totalChunks,
		SSEChunksPerSec:   float64(totalChunks) / secs,
		MetricsURLSet:     cfg.MetricsURL != "",
		MetricsScrapeErr:  metricsScrapeErr,
		MetricsBefore:     beforeSnap,
		MetricsAfter:      afterSnap,
	}
	report.SLOResults, report.Passed = evaluateSLOs(cfg.SLO, report)
	return report, nil
}

func pickProbeKind(scenario, authMode string, rng *rand.Rand) probeKind {
	switch scenario {
	case ScenarioUnary:
		return probeUnary
	case ScenarioSSE:
		return probeSSE
	default:
		roll := rng.IntN(100)
		if roll < 60 {
			return probeSSE
		}
		if roll < 95 || authMode == AuthNone {
			return probeUnary
		}
		return probeInvalidAuth
	}
}

func drainSSE(br *bufio.Reader, r io.Reader, reqStart time.Time) (chunks int64, ttftNs int64, sawDone bool, err error) {
	br.Reset(r)
	for {
		line, readErr := br.ReadSlice('\n')
		for errors.Is(readErr, bufio.ErrBufferFull) {
			if len(line) > 0 && bytes.HasPrefix(line, sseDataPrefix) && ttftNs == 0 {
				ttftNs = time.Since(reqStart).Nanoseconds()
			}
			line, readErr = br.ReadSlice('\n')
		}
		if len(line) > 0 && bytes.HasPrefix(line, sseDataPrefix) {
			if ttftNs == 0 {
				ttftNs = time.Since(reqStart).Nanoseconds()
			}
			payload := bytes.TrimSpace(line[len(sseDataPrefix):])
			if bytes.Equal(payload, sseDoneToken) {
				sawDone = true
			} else if len(payload) > 0 {
				chunks++
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return chunks, ttftNs, sawDone, nil
			}
			return chunks, ttftNs, sawDone, readErr
		}
	}
}

func evaluateSLOs(slo SLOGates, rep RunReport) ([]SLOCheck, bool) {
	var checks []SLOCheck
	allPassed := true
	add := func(name string, ok bool, detail string) {
		checks = append(checks, SLOCheck{Name: name, Passed: ok, Detail: detail})
		if !ok {
			allPassed = false
		}
	}

	// Guard against hung targets that produce zero completed HTTP responses.
	add("completed_requests", rep.TotalLatency.Samples > 0,
		fmt.Sprintf("completed=%d aborted_at_deadline=%d", rep.TotalLatency.Samples, rep.AbortedAtDeadline))

	if slo.MaxErrorRate > 0 {
		add("error_rate", rep.ErrorRate <= slo.MaxErrorRate,
			fmt.Sprintf("actual=%.4f max=%.4f", rep.ErrorRate, slo.MaxErrorRate))
	}
	if slo.MaxP99LatencyMs > 0 {
		add("p99_latency_ms", rep.TotalLatency.Samples > 0 && rep.TotalLatency.P99Ms <= slo.MaxP99LatencyMs,
			fmt.Sprintf("actual=%.2fms max=%.2fms", rep.TotalLatency.P99Ms, slo.MaxP99LatencyMs))
	}
	if slo.MaxTTFTP99Ms > 0 && rep.SSETTFT.Samples > 0 {
		add("sse_ttft_p99_ms", rep.SSETTFT.P99Ms <= slo.MaxTTFTP99Ms,
			fmt.Sprintf("actual=%.2fms max=%.2fms", rep.SSETTFT.P99Ms, slo.MaxTTFTP99Ms))
	}
	if rep.MetricsURLSet && rep.MetricsScrapeErr != "" {
		add("metrics_scrape", false, rep.MetricsScrapeErr)
	}
	if rep.MetricsAfter != nil {
		add("usergate_no_high_cardinality", !rep.MetricsAfter.HighCardinalityLeak,
			fmt.Sprintf("leak=%v usergate_series=%d", rep.MetricsAfter.HighCardinalityLeak, rep.MetricsAfter.UserGateSeries))
		if slo.MaxUserGateSeries > 0 {
			add("usergate_series_bound", rep.MetricsAfter.UserGateSeries <= slo.MaxUserGateSeries,
				fmt.Sprintf("actual=%d max=%d", rep.MetricsAfter.UserGateSeries, slo.MaxUserGateSeries))
		}
		if slo.MaxHeapMB > 0 {
			heapMB := rep.MetricsAfter.HeapAllocBytes / (1024 * 1024)
			add("heap_alloc_mb", heapMB <= slo.MaxHeapMB,
				fmt.Sprintf("actual=%.1fMB max=%.1fMB", heapMB, slo.MaxHeapMB))
		}
		if slo.MaxGoroutineGrowth > 0 && rep.MetricsBefore != nil {
			growth := int64(rep.MetricsAfter.Goroutines - rep.MetricsBefore.Goroutines)
			add("goroutine_growth", growth <= slo.MaxGoroutineGrowth,
				fmt.Sprintf("growth=%d max=%d", growth, slo.MaxGoroutineGrowth))
		}
	}
	return checks, allPassed
}

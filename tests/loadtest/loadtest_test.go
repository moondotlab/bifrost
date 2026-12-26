package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestMockUpstream_DirectUnarySSEAndHealth(t *testing.T) {
	mock, err := StartMockUpstream(MockUpstreamConfig{
		SSEChunks:        4,
		ChunkInterval:    time.Millisecond,
		PromptTokens:     50,
		CompletionTokens: 25,
		UnaryDelay:       2 * time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = mock.Close(context.Background()) }()

	// /health
	hResp, err := http.Get(mock.Addr + "/health")
	require.NoError(t, err)
	_ = hResp.Body.Close()
	require.Equal(t, http.StatusOK, hResp.StatusCode)

	// Unary on /chat/completions alias
	uResp, err := http.Post(mock.Addr+"/chat/completions", "application/json", bytes.NewBufferString(`{"model":"gpt-4o-mini","stream": false}`))
	require.NoError(t, err)
	uBody, err := io.ReadAll(uResp.Body)
	_ = uResp.Body.Close()
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, uResp.StatusCode)
	require.Contains(t, string(uBody), `"total_tokens":75`)

	// SSE with exact chunk count and [DONE]
	sResp, err := http.Post(mock.Addr+"/v1/chat/completions", "application/json", bytes.NewBufferString(`{"model":"gpt-4o-mini","stream": true}`))
	require.NoError(t, err)
	defer sResp.Body.Close()
	br := bufio.NewReaderSize(sResp.Body, 16*1024)
	chunks, ttftNs, sawDone, err := drainSSE(br, sResp.Body, time.Now())
	require.NoError(t, err)
	require.True(t, sawDone)
	require.Greater(t, ttftNs, int64(0))
	require.Equal(t, int64(5), chunks) // 4 delta + 1 final usage chunk
}

func TestMockUpstreamAndRunner_MixedWithMetricsAndSLOs(t *testing.T) {
	mock, err := StartMockUpstream(MockUpstreamConfig{
		SSEChunks:     5,
		ChunkInterval: time.Millisecond,
		UnaryDelay:    time.Millisecond,
	})
	require.NoError(t, err)
	defer func() { _ = mock.Close(context.Background()) }()

	metricsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprint(w, strings.Join([]string{
			"# HELP go_memstats_alloc_bytes heap alloc",
			"go_memstats_alloc_bytes 20971520",
			"go_memstats_heap_inuse_bytes 31457280",
			"go_goroutines 42",
			`bifrost_usergate_auth_total{method="jwt",result="ok"} 12`,
			`bifrost_usergate_auth_total{method="apikey",result="ok"} 8`,
			`bifrost_usergate_quota_decisions_total{surface="http",result="allowed"} 20`,
		}, "\n"))
	}))
	defer metricsSrv.Close()

	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer invalid.probe.token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":"invalid_api_key"}}`))
			return
		}
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, mock.Addr+r.URL.Path, r.Body)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		buf := make([]byte, 4096)
		flusher, canFlush := w.(http.Flusher)
		for {
			n, readErr := resp.Body.Read(buf)
			if n > 0 {
				_, _ = w.Write(buf[:n])
				if canFlush {
					flusher.Flush()
				}
			}
			if readErr != nil {
				break
			}
		}
	}))
	defer gateway.Close()

	rep, err := Run(context.Background(), RunConfig{
		TargetURL:   gateway.URL + "/v1/chat/completions",
		MetricsURL:  metricsSrv.URL,
		Scenario:    ScenarioMixed,
		AuthMode:    AuthJWT,
		JWTSecret:   "test-secret",
		Users:       100,
		Concurrency: 8,
		Duration:    300 * time.Millisecond,
		SLO: SLOGates{
			MaxErrorRate:       0.01,
			MaxP99LatencyMs:    2000,
			MaxTTFTP99Ms:       1000,
			MaxHeapMB:          100,
			MaxGoroutineGrowth: 10,
			MaxUserGateSeries:  50,
		},
	})
	require.NoError(t, err)
	require.True(t, rep.Passed, "expected SLOs to pass: %+v", rep.SLOResults)
	require.Greater(t, rep.TotalRequests, int64(0))
	require.Greater(t, rep.SSEChunks, int64(0))
	require.Greater(t, rep.SSETTFT.Samples, 0)
	require.Equal(t, int64(0), rep.UnexpectedErrors)
	require.NotNil(t, rep.MetricsAfter)
	require.Equal(t, 3, rep.MetricsAfter.UserGateSeries)
	require.InDelta(t, 20.0, rep.MetricsAfter.UserGateCounters["bifrost_usergate_auth_total"], 0.001)
	require.False(t, rep.MetricsAfter.HighCardinalityLeak)
}

func TestRunner_TruncatedSSEAndAuthModesAndPacer(t *testing.T) {
	// Truncated SSE (200 OK without [DONE]) must count as unexpected error.
	truncSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"))
	}))
	defer truncSrv.Close()

	truncRep, err := Run(context.Background(), RunConfig{
		TargetURL:   truncSrv.URL,
		Scenario:    ScenarioSSE,
		AuthMode:    AuthNone,
		Concurrency: 2,
		Duration:    100 * time.Millisecond,
		SLO:         SLOGates{MaxErrorRate: 0.01},
	})
	require.NoError(t, err)
	require.False(t, truncRep.Passed)
	require.Greater(t, truncRep.UnexpectedErrors, int64(0))

	// AuthAPIKey + TargetRPS pacing.
	mock, err := StartMockUpstream(MockUpstreamConfig{UnaryDelay: 0})
	require.NoError(t, err)
	defer func() { _ = mock.Close(context.Background()) }()

	var seenAPIKey string
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if seenAPIKey == "" {
			seenAPIKey = r.Header.Get("x-api-key")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer apiSrv.Close()

	pacedRep, err := Run(context.Background(), RunConfig{
		TargetURL:    apiSrv.URL,
		Scenario:     ScenarioUnary,
		AuthMode:     AuthAPIKey,
		APIKeyPrefix: "sk-test-",
		Users:        10,
		Concurrency:  4,
		TargetRPS:    200,
		Duration:     250 * time.Millisecond,
		SLO:          SLOGates{MaxErrorRate: 0.01},
	})
	require.NoError(t, err)
	require.True(t, pacedRep.Passed)
	require.True(t, strings.HasPrefix(seenAPIKey, "sk-test-"))
	require.Less(t, pacedRep.AchievedRPS, 400.0)
}

func TestEvaluateSLOs_FailureCases(t *testing.T) {
	// Hung target: zero completed responses must FAIL.
	_, ok := evaluateSLOs(SLOGates{MaxErrorRate: 0.01, MaxP99LatencyMs: 100}, RunReport{
		AbortedAtDeadline: 8,
	})
	require.False(t, ok)

	// Failed metrics scrape must FAIL closed.
	checks, ok := evaluateSLOs(SLOGates{MaxUserGateSeries: 10}, RunReport{
		TotalLatency:     LatencyStats{Samples: 10, P99Ms: 5},
		MetricsURLSet:    true,
		MetricsScrapeErr: "HTTP 500",
	})
	require.False(t, ok)
	require.Equal(t, "metrics_scrape", checks[len(checks)-1].Name)

	// High-cardinality leak / heap / goroutine growth / error rate failures.
	_, ok = evaluateSLOs(SLOGates{
		MaxErrorRate:       0.01,
		MaxHeapMB:          10,
		MaxGoroutineGrowth: 5,
		MaxUserGateSeries:  10,
	}, RunReport{
		TotalRequests: 100,
		ErrorRate:     0.2,
		TotalLatency:  LatencyStats{Samples: 100, P99Ms: 50},
		MetricsBefore: &MetricsSnapshot{Goroutines: 10},
		MetricsAfter: &MetricsSnapshot{
			Goroutines:          50,
			HeapAllocBytes:      50 * 1024 * 1024,
			UserGateSeries:      50,
			HighCardinalityLeak: true,
		},
	})
	require.False(t, ok)
}

func TestParsePrometheusSampleAndScrapeMetrics(t *testing.T) {
	name, labels, val, ok := parsePrometheusSample(`bifrost_usergate_auth_total{method="jwt"} 42 1700000000`)
	require.True(t, ok)
	require.Equal(t, "bifrost_usergate_auth_total", name)
	require.Equal(t, `method="jwt"`, labels)
	require.Equal(t, 42.0, val)

	name, _, val, ok = parsePrometheusSample("go_goroutines\t17")
	require.True(t, ok)
	require.Equal(t, "go_goroutines", name)
	require.Equal(t, 17.0, val)

	_, _, _, ok = parsePrometheusSample(`broken{label="x" 12`)
	require.False(t, ok)

	for _, badLabel := range []string{`user_id="u1"`, `request_id="r1"`, `api_key="k1"`, `lease_id="l1"`} {
		require.True(t, hasForbiddenCardinalityLabel(badLabel), "expected leak detection for %s", badLabel)
	}

	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer errSrv.Close()
	_, err := ScrapeMetrics(context.Background(), errSrv.Client(), errSrv.URL)
	require.Error(t, err)
}

func TestReservoir_BoundedMemory(t *testing.T) {
	r := newReservoir(50, 42)
	for i := range 5000 {
		r.add(int64(i) * int64(time.Millisecond))
	}
	st := r.stats()
	require.Equal(t, 50, st.Samples)
	require.GreaterOrEqual(t, st.MaxMs, st.P99Ms)
	require.GreaterOrEqual(t, st.P99Ms, st.P50Ms)
}

func TestSeedRedis_ValidationAndBatchFlush(t *testing.T) {
	_, err := SeedRedis(context.Background(), SeedConfig{})
	require.Error(t, err)
	_, err = SeedRedis(context.Background(), SeedConfig{Addrs: []string{"127.0.0.1:6379"}, Users: 0})
	require.Error(t, err)
	_, err = SeedRedis(context.Background(), SeedConfig{Addrs: []string{"127.0.0.1:6379"}, Users: 1, KeyPrefix: "ug:{bad}"})
	require.Error(t, err)

	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server not installed")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())

	cmd := exec.Command(bin,
		"--port", fmt.Sprintf("%d", port),
		"--bind", "127.0.0.1",
		"--save", "",
		"--appendonly", "no",
		"--dir", t.TempDir(),
		"--loglevel", "warning",
	)
	require.NoError(t, cmd.Start())
	defer func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	}()

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c, dErr := net.DialTimeout("tcp", addr, 100*time.Millisecond); dErr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Seed 250 users so the >=200 pipeline batch flush path executes.
	seeded, err := SeedRedis(context.Background(), SeedConfig{
		Addrs:         []string{addr},
		KeyPrefix:     "ug",
		Users:         250,
		UserPrefix:    "lu-",
		APIKeyPrefix:  "sk-lu-",
		BalanceMicros: 5_000_000,
		RPM:           120,
		TPM:           200000,
		Workers:       2,
	})
	require.NoError(t, err)
	require.Equal(t, 250, seeded)

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = rdb.Close() }()
	bal, err := rdb.Get(context.Background(), "ug:{lu-249}:bal").Int64()
	require.NoError(t, err)
	require.Equal(t, int64(5_000_000), bal)

	sum := sha256.Sum256([]byte("sk-lu-249"))
	rec, err := rdb.Get(context.Background(), "ug:apikey:"+hex.EncodeToString(sum[:])).Result()
	require.NoError(t, err)
	require.Contains(t, rec, `"user_id":"lu-249"`)
	require.Contains(t, rec, `"rpm":120`)
}

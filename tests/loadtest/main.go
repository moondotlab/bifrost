package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		serveMock    = flag.Bool("serve-mock-upstream", false, "run standalone OpenAI-compatible mock upstream server")
		mockAddr     = flag.String("mock-addr", "127.0.0.1:18080", "listen address for mock upstream")
		sseChunks    = flag.Int("sse-chunks", 20, "SSE delta chunks per streaming mock response")
		chunkInt     = flag.Duration("chunk-interval", 5*time.Millisecond, "delay between mock SSE chunks")
		unaryDelay   = flag.Duration("unary-delay", 2*time.Millisecond, "delay for mock unary responses")
		seedRedis    = flag.Bool("seed-redis", false, "seed synthetic user balances and API keys into Redis / Redis Cluster")
		redisAddrs   = flag.String("redis-addrs", "127.0.0.1:6379", "comma-separated Redis addresses")
		redisCluster = flag.Bool("redis-cluster", false, "force Redis Cluster mode")
		redisUser    = flag.String("redis-user", "", "Redis username")
		redisPass    = flag.String("redis-password", "", "Redis password (or set BIFROST_USERGATE_REDIS_PASSWORD)")
		redisPrefix  = flag.String("redis-prefix", defaultRedisPrefix, "usergate Redis key prefix")
		balance      = flag.Int64("balance-micros", defaultSeedBalanceMicros, "initial per-user balance in micro-dollars ($1 = 1_000_000)")
		seedRPM      = flag.Int64("seed-rpm", 0, "optional per-user RPM limit written into seeded API key records")
		seedTPM      = flag.Int64("seed-tpm", 0, "optional per-user TPM limit written into seeded API key records")
		seedWorkers  = flag.Int("seed-workers", defaultSeedWorkers, "concurrent Redis seeder workers")

		targetURL   = flag.String("target", "http://127.0.0.1:8080/v1/chat/completions", "target Bifrost chat completions URL")
		metricsURL  = flag.String("metrics", "", "optional Bifrost /metrics URL for memory/goroutine/cardinality SLO checks")
		scenario    = flag.String("scenario", ScenarioMixed, "scenario: unary | sse | mixed")
		authMode    = flag.String("auth", AuthJWT, "auth mode: jwt | apikey | none")
		jwtSecret   = flag.String("jwt-secret", "", "HS256 secret for synthetic JWT auth")
		jwtIssuer   = flag.String("jwt-issuer", "", "optional JWT iss claim")
		jwtAudience = flag.String("jwt-audience", "", "optional JWT aud claim")
		userPrefix  = flag.String("user-prefix", defaultUserPrefix, "synthetic user ID prefix")
		apiPrefix   = flag.String("api-key-prefix", defaultAPIKeyPrefix, "synthetic API key prefix")
		users       = flag.Int("users", defaultUsers, "number of simulated users (memory stays O(token-pool))")
		tokenPool   = flag.Int("token-pool", defaultTokenPoolSize, "max cached JWTs in memory")
		concurrency = flag.Int("concurrency", defaultConcurrency, "number of concurrent worker goroutines")
		duration    = flag.Duration("duration", defaultDuration, "load test duration")
		targetRPS   = flag.Int("rps", 0, "optional global RPS cap (0 = max throughput)")
		model       = flag.String("model", defaultModel, "target model name")
		reqTimeout  = flag.Duration("timeout", defaultRequestTimeout, "per-request timeout")
		jsonOut     = flag.String("json-out", "", "optional path to write JSON report")

		maxErrRate  = flag.Float64("max-error-rate", 0.01, "SLO gate: max unexpected error rate (0 = disabled)")
		maxP99Ms    = flag.Float64("max-p99-ms", 0, "SLO gate: max p99 total latency in ms (0 = disabled)")
		maxTTFTMs   = flag.Float64("max-ttft-p99-ms", 0, "SLO gate: max p99 SSE TTFT in ms (0 = disabled)")
		maxHeapMB   = flag.Float64("max-heap-mb", 0, "SLO gate: max Go heap alloc MB from /metrics (0 = disabled)")
		maxGorGrow  = flag.Int64("max-goroutine-growth", 0, "SLO gate: max goroutine growth from /metrics (0 = disabled)")
		maxUGSeries = flag.Int("max-usergate-series", defaultMaxUserGateSeries, "SLO gate: max bifrost_usergate_* series count (defaults to 200 when -metrics is set)")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *serveMock {
		mock, err := StartMockUpstream(MockUpstreamConfig{
			ListenAddr:    *mockAddr,
			SSEChunks:     *sseChunks,
			ChunkInterval: *chunkInt,
			UnaryDelay:    *unaryDelay,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("mock upstream listening at %s\n", mock.Addr)
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = mock.Close(shutCtx)
		return
	}

	if *seedRedis {
		pw := *redisPass
		if pw == "" {
			pw = os.Getenv("BIFROST_USERGATE_REDIS_PASSWORD")
		}
		addrs := splitCSV(*redisAddrs)
		start := time.Now()
		n, err := SeedRedis(ctx, SeedConfig{
			Addrs:         addrs,
			ForceCluster:  *redisCluster,
			Username:      *redisUser,
			Password:      pw,
			KeyPrefix:     *redisPrefix,
			Users:         *users,
			UserPrefix:    *userPrefix,
			APIKeyPrefix:  *apiPrefix,
			BalanceMicros: *balance,
			RPM:           *seedRPM,
			TPM:           *seedTPM,
			Workers:       *seedWorkers,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "seed failed after %d users: %v\n", n, err)
			os.Exit(1)
		}
		fmt.Printf("seeded %d users into Redis in %s\n", n, time.Since(start).Round(time.Millisecond))
		return
	}

	rep, err := Run(ctx, RunConfig{
		TargetURL:      *targetURL,
		MetricsURL:     *metricsURL,
		Scenario:       *scenario,
		AuthMode:       *authMode,
		JWTSecret:      *jwtSecret,
		JWTIssuer:      *jwtIssuer,
		JWTAudience:    *jwtAudience,
		UserPrefix:     *userPrefix,
		APIKeyPrefix:   *apiPrefix,
		Users:          *users,
		TokenPoolSize:  *tokenPool,
		Concurrency:    *concurrency,
		Duration:       *duration,
		TargetRPS:      *targetRPS,
		Model:          *model,
		RequestTimeout: *reqTimeout,
		SLO: SLOGates{
			MaxErrorRate:       *maxErrRate,
			MaxP99LatencyMs:    *maxP99Ms,
			MaxTTFTP99Ms:       *maxTTFTMs,
			MaxHeapMB:          *maxHeapMB,
			MaxGoroutineGrowth: *maxGorGrow,
			MaxUserGateSeries:  *maxUGSeries,
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	enc, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error encoding report: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(enc))
	if *jsonOut != "" {
		if err := os.WriteFile(*jsonOut, enc, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "error writing %s: %v\n", *jsonOut, err)
			os.Exit(1)
		}
	}
	if !rep.Passed {
		os.Exit(2)
	}
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

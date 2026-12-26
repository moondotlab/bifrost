# `tests/loadtest` — Production Load Test Harness & Regression Benchmark Gate

Go load generator (no external load-test binary required; uses `jwt/v5` and `go-redis/v9`), optional Redis Cluster seeder, mock OpenAI upstream, Prometheus `/metrics` SLO & cardinality checker, companion k6 script, and deterministic CI benchmark regression gate for Bifrost (100k → 10M users).

---

## 1. Deterministic Benchmark Regression Gate (Runs in CI)

Guards all Phase 0/1/2 hot-path benchmarks against `allocs/op`, `B/op`, and severe `ns/op` regressions:

```bash
python3 tests/loadtest/benchcheck_test.py
python3 tests/loadtest/benchcheck.py --benchtime 250ms
# Fail hard on ns/op warnings too:
python3 tests/loadtest/benchcheck.py --benchtime 500ms --strict-ns
# Evaluate saved multi-package benchmark output and export JSON:
python3 tests/loadtest/benchcheck.py --parse-file bench.txt --json-out bench.json
```

Edit [baselines.json](baselines.json) only with benchmark evidence when intentionally adding or optimizing a hot path. Hard `0 allocs/op` gates protect:
- `plugins/usergate`: `BenchmarkShardedLRUGetHit`, `BenchmarkAuthenticateAPIKeyL1Hit`, `BenchmarkPostLLMHookIntermediateStreamChunk`, `BenchmarkPostLLMHookTerminal`
- `framework/kvstore`: `BenchmarkStoreGetSet`

---

## 2. Local End-to-End Load Test (Mock Upstream)

Start the built-in high-throughput mock OpenAI upstream (supports both unary and SSE):

```bash
cd tests/loadtest
go run . -serve-mock-upstream -mock-addr 127.0.0.1:18080 -sse-chunks 20 -chunk-interval 5ms
```

Point a Bifrost instance at `http://127.0.0.1:18080` and run a mixed workload (60% SSE, 35% unary, 5% invalid-auth 401 flood) with Prometheus SLO & cardinality checks:

```bash
go run . \
  -target http://127.0.0.1:8080/v1/chat/completions \
  -metrics http://127.0.0.1:8080/metrics \
  -scenario mixed \
  -auth jwt -jwt-secret your-hs256-secret \
  -users 100000 -token-pool 4096 \
  -concurrency 128 -duration 60s \
  -max-error-rate 0.01 \
  -max-p99-ms 2000 \
  -max-ttft-p99-ms 500 \
  -max-heap-mb 2048 \
  -max-goroutine-growth 200 \
  -max-usergate-series 200 \
  -json-out report.json
```

Exit codes: `0` = all SLO gates passed, `2` = one or more SLO gates failed, `1` = setup/usage error.

---

## 3. Staging 100k–10M User API Key Seeding (Redis Cluster)

Seed synthetic user balances (`ug:{<user_id>}:bal`) and hashed API keys (`ug:apikey:<sha256>`) using bounded worker concurrency (`O(workers)` memory):

```bash
BIFROST_USERGATE_REDIS_PASSWORD=... \
go run . -seed-redis \
  -redis-addrs redis-0:6379,redis-1:6379,redis-2:6379 \
  -redis-cluster \
  -users 100000 \
  -balance-micros 100000000 \
  -seed-rpm 60 -seed-tpm 100000 \
  -seed-workers 32
```

Then run API-key load traffic against Bifrost:

```bash
go run . \
  -target http://bifrost.staging.internal/v1/chat/completions \
  -metrics http://bifrost.staging.internal/metrics \
  -auth apikey -users 100000 \
  -concurrency 256 -duration 5m
```

---

Optional flags: `-rps`, `-model`, `-timeout`, `-jwt-issuer`, `-jwt-audience`, `-user-prefix`, `-api-key-prefix`, `-redis-user`, `-redis-password`, `-redis-prefix`, `-unary-delay`.

## 4. Optional k6 Workload

Pass `-e JWT=<token>` to authenticate with a Bearer JWT instead of `API_KEY`.

```bash
k6 run \
  -e TARGET_URL=http://127.0.0.1:8080/v1/chat/completions \
  -e API_KEY=sk-ug-load-0 \
  -e MODEL=openai/gpt-4o-mini \
  -e VUS=200 -e DURATION=60s \
  tests/loadtest/k6/bifrost-scale.js
```

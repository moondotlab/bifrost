# `plugins/usergate` — Embedded High-Concurrency User Governance Plugin

`usergate` is a stateless, `O(concurrency)`-memory built-in Bifrost plugin designed to scale multi-instance deployments from **100k → 1M → 10M users** with zero `O(Users)` heap state, no Kafka hop, and minimal per-request overhead.

- **Default state**: Off (`0 ns/op, 0 allocs/op` overhead when disabled).
- **Auth**: Stateless JWT (`HS*` / `RS*` / `ES*` / `EdDSA` with strict algorithm allowlist and typed default-claim fast path) and/or SHA-256 API keys backed by a 64-shard bounded LRU (`[32]byte` keys, `0 allocs/op` on L1 hits) + negative cache.
- **Rate Limits & Billing**: Atomic single-slot Redis / Redis Cluster Lua scripts using `{<user_id>}` hash tags (RPM, TPM, reserve/settle micro-dollars where `1 USD = 1_000_000 micros`).
- **Usage Pipeline**: Bounded async `BatchUsageSink` writing flat `UsageEvent` records to ClickHouse `MergeTree` with retention `TTL`.
- **Realtime / WebSocket / WebRTC / Live / Speech**: Handshakes authenticate once and propagate the compact `*UserIdentity` via `SetValueForRealtimeTurns`; `PreLLMHook` / `PostLLMHook` admit and settle **each turn independently** with zero upgrade-level balance leaks.
- **Observability**: Low-cardinality Prometheus counters (`bifrost_usergate_*`, never exposing `user_id` or `request_id`) registered onto `telemetry`'s registry.

---

## Enablement

### Option A: Environment Variables
```bash
BIFROST_USERGATE_ENABLED=true
BIFROST_USERGATE_AUTH_MODE=both
BIFROST_USERGATE_JWT_PUBLIC_KEY_PEM="$(cat jwt_public.pem)"
BIFROST_USERGATE_REDIS_ADDRS=redis-cluster-0:6379,redis-cluster-1:6379,redis-cluster-2:6379
BIFROST_USERGATE_REDIS_FORCE_CLUSTER=true
BIFROST_USERGATE_REDIS_PASSWORD=...
BIFROST_USERGATE_DEFAULT_RPM=60
BIFROST_USERGATE_DEFAULT_TPM=100000
BIFROST_USERGATE_DEFAULT_RESERVE_MICROS=50000
BIFROST_USERGATE_ENFORCE_BALANCE=true
BIFROST_USERGATE_CLICKHOUSE_ADDRS=clickhouse:9000
BIFROST_USERGATE_CLICKHOUSE_DATABASE=default
BIFROST_USERGATE_CLICKHOUSE_TABLE=user_usage_events
BIFROST_USERGATE_CLICKHOUSE_USERNAME=bifrost
BIFROST_USERGATE_CLICKHOUSE_PASSWORD=...
```

### Option B: `config.json` Plugin Entry
```json
{
  "plugins": [
    {
      "name": "usergate",
      "enabled": true,
      "config": {
        "auth": {
          "mode": "both",
          "jwt_public_key_pem": "env.BIFROST_USERGATE_JWT_PUBLIC_KEY_PEM",
          "jwt_issuer": "https://auth.example.com",
          "jwt_audience": "bifrost",
          "api_key_prefix": "sk-ug-",
          "api_key_cache_max_entries": 100000,
          "api_key_cache_ttl_seconds": 30
        },
        "redis": {
          "addrs": ["redis-cluster:6379"],
          "force_cluster": true,
          "password": "env.BIFROST_USERGATE_REDIS_PASSWORD",
          "key_prefix": "ug",
          "fail_open": false
        },
        "quota": {
          "default_rpm": 60,
          "default_tpm": 100000,
          "default_reserve_micros": 50000,
          "reservation_ttl_seconds": 600,
          "enforce_balance": true
        },
        "clickhouse": {
          "enabled": true,
          "addrs": ["clickhouse:9000"],
          "database": "default",
          "table": "user_usage_events",
          "username": "env.BIFROST_USERGATE_CLICKHOUSE_USERNAME",
          "password": "env.BIFROST_USERGATE_CLICKHOUSE_PASSWORD",
          "retention_days": 90
        }
      }
    }
  ]
}
```

> **Note**: `user_id` and `redis.key_prefix` must not contain `{` or `}` so all per-user keys are guaranteed to land on a single Redis Cluster slot. Set `quota.reservation_ttl_seconds` higher than your longest streaming request duration.

---

## Redis Cluster Key Schema

All keys for a single user share the `{<user_id>}` hash tag:

| Key | Type | Purpose |
| --- | --- | --- |
| `<prefix>:{<user_id>}:bal` | Integer (micro-dollars) | Current spendable balance |
| `<prefix>:{<user_id>}:spent` | Integer (micro-dollars) | Monotonic cumulative settled spend |
| `<prefix>:{<user_id>}:keys` | Set of SHA-256 hex hashes | Per-user API key index for listing/revocation |
| `<prefix>:{<user_id>}:rpm:<bucket>` | Integer (TTL `window+10s`) | Fixed-window request counter |
| `<prefix>:{<user_id>}:tpm:<bucket>` | Integer (TTL `window+10s`) | Fixed-window actual token counter |
| `<prefix>:{<user_id>}:res:<lease_nonce>` | Integer (TTL `reservation_ttl_seconds`) | In-flight reservation lease (idempotent settlement) |
| `<prefix>:apikey:<sha256_hex>` | JSON string | `UserIdentity` record for API key auth (includes optional `allowed_relays`, deny-by-default) |

### HTTP Admin API (`/api/usergate/*`)

Guarded by Bifrost's standard `APIMiddleware()` admin authentication. URL-escape `{userId}` when it contains `:` (e.g., `prod%3Aacc%3A123`).

- `GET /api/usergate/users/{userId}/state` — returns `{user_id, balance_micros, spent_micros}`
- `PUT /api/usergate/users/{userId}/balance` — body `{balance_micros, as_of_spent_micros?}`; atomically deducts any spend settled after `as_of_spent_micros`
- `POST /api/usergate/users/{userId}/balance/adjust` — body `{delta_micros}`
- `GET /api/usergate/users/{userId}/api-keys` — lists SHA-256 key hashes for `userId`
- `DELETE /api/usergate/users/{userId}/api-keys` — revokes all API keys for `userId` (cluster-safe per-key `DEL`) and evicts local L1 cache
- `POST /api/usergate/api-keys` — body `UserIdentity`; returns `201` with `{key, key_hash, identity}` (plaintext returned once)
- `GET /api/usergate/api-keys/{keyHash}` — returns `{key_hash, identity}` or `404`
- `PUT /api/usergate/api-keys/{keyHash}` — body `UserIdentity`; replaces record and evicts local L1 cache
- `DELETE /api/usergate/api-keys/{keyHash}` — deletes record and evicts local L1 cache

### Provisioning Examples
```bash
# Top up $10.00 (10,000,000 micro-dollars) for user u_123
redis-cli -c INCRBY "ug:{u_123}:bal" 10000000

# Register an API key (store lowercase hex SHA-256 of the raw key, never plaintext)
KEY_HASH=$(printf '%s' 'sk-ug-your-raw-key' | sha256sum | awk '{print $1}')
redis-cli -c SET "ug:apikey:${KEY_HASH}" '{"user_id":"u_123","tier":"pro","rpm":120,"tpm":500000,"allowed_models":["gpt-4*","claude-*"]}'
```

---

## Prometheus Metrics (Low-Cardinality)

Registered automatically onto Bifrost's `telemetry` registry when both plugins are enabled:

- `bifrost_usergate_auth_total{method,result}` — `method ∈ {jwt, apikey, none}`, `result ∈ {ok, unauthorized, error}`
- `bifrost_usergate_apikey_cache_total{result}` — `result ∈ {hit, neg_hit, miss, l2_hit, l2_miss, l2_error}`
- `bifrost_usergate_quota_decisions_total{surface,result}` — `surface ∈ {http, realtime}`, `result ∈ {allowed, rpm_exceeded, tpm_exceeded, insufficient_balance, model_denied, fail_open, error}`
- `bifrost_usergate_settlements_total{result}` — `result ∈ {ok, dropped, failed, unmatched}`
- `bifrost_usergate_usage_events_total{result}` — `result ∈ {enqueued, dropped}`

---

## Retained Memory Bounds

| Structure | Bound |
| --- | --- |
| API key L1 cache | `api_key_cache_max_entries` (default `100,000`) × pointer-free `[32]byte` key + `*UserIdentity` |
| Async settlement channel | `settle_queue_capacity` (default `65,536`) |
| ClickHouse batch channel | `clickhouse.queue_capacity` (default `65,536`) × flat `UsageEvent` |
| Per-request / per-turn lease | Fixed scalar struct; dropped immediately upon completion |

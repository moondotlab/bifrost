# Bifrost on Zeabur OSS (`zeabur-moondotlab`)

Declarative Kubernetes manifests and deployment helper for running `moondotlab/bifrost` on the Zeabur OSS cluster (`https://zeabur.moondotlab.xyz`, namespace `bifrost`).

## Architecture & Auto-Deploy Flow

```text
git push dev
  -> .github/workflows/temps-image.yml (Blacksmith 4vCPU)
  -> builds transports/Dockerfile.local + deploy/temps wrapper layer
  -> pushes registry.moondotlab.xyz/bifrost/bifrost:<short-sha> and :temps
  -> in-cluster Keel (keel namespace, polls every 2m)
  -> detects new :temps digest (keel.sh/policy: force, match-tag: "true")
  -> rolling update of bifrost-1 and bifrost-2 (maxSurge: 1, maxUnavailable: 0)
```

No public TCP 6443 exposure and no cluster credentials in GitHub Secrets are required.

### Multi-Instance HA & Shared State

- **Shared load-balanced ingress**: `bifrost-1.nextsociable.com` routes to `service/bifrost` (selector `app.kubernetes.io/component: gateway`), load-balancing traffic across both `bifrost-1` (`157.180.107.71`) and `bifrost-2` (`37.27.127.96`).
  - `bifrost-2.nextsociable.com` continues pointing directly to `service/bifrost-2` for single-pod canary/debug checks.
  - `PodDisruptionBudget/bifrost` enforces `minAvailable: 1` across the gateway pods.
- **Dedicated Redis** (`redis.bifrost.svc:6379`, password from `secret/redis-secret` key `REDIS_PASSWORD`):
  - Runs with AOF persistence (`10Gi` `local-path` PVC), `maxmemory 1536mb`, `volatile-lru`, and soft anti-affinity against `postgres`.
  - Powers shared KVStore immediately via `BIFROST_KVSTORE_REDIS_ADDRS=redis.bifrost.svc:6379` (`BIFROST_KVSTORE_REDIS_PREFIX=bifrost:kv:`).
- **Graceful draining & split probes**:
  - `startupProbe` and `readinessProbe` target `/readyz`; `livenessProbe` targets `/livez` (zero external I/O).
  - `preStop: sleep 15` + `BIFROST_PRE_SHUTDOWN_DELAY_SECONDS=15` + `terminationGracePeriodSeconds: 90` let Traefik/Endpoints drain traffic before closing the listener.
- **Runtime tuning**: `GOGC=200`, `GOMEMLIMIT=3600MiB`, `BIFROST_TELEMETRY_LOW_CARDINALITY=true`, CPU limit `4` (`GOMAXPROCS=4`), memory limit `4Gi`.

### Configuration Source of Truth

- Provider configs, virtual keys, and governance state are managed via the Bifrost UI and persisted in PostgreSQL.
- `deploy/temps/config.json` is baked into the image at `/etc/bifrost/config.json`. At startup, `/entrypoint-temps.sh` copies it to `/app/data/config.json` and substitutes `BIFROST_URL` (`https://bifrost-1.nextsociable.com` or `https://bifrost-2.nextsociable.com`, sourced from `secret/bifrost-{1,2}-env`).
- Legacy `secret/bifrost-1-config` and `secret/bifrost-2-config` are no longer used and have been removed.

### Embedded `plugins/usergate` (Dual-Mode Active)

`plugins/usergate` is **enabled** in dual-mode (`BIFROST_USERGATE_ENABLED=true`, `BIFROST_USERGATE_AUTH_MODE=both`, `BIFROST_USERGATE_PASSTHROUGH_VIRTUAL_KEYS=true`):

- **New users (JWT or `sk-ug-...` API keys)**: authenticated by `usergate` with atomic per-user Redis Lua RPM/TPM limits, reserve/settle billing (`enforce_balance=true`), and async ClickHouse usage events (`bifrost.user_usage_events`).
- **Legacy callers (`x-bf-vk` / `sk-bf-...`)**: transparently passed through (`0 allocs/op`) to `plugins/governance` so `kavobot-official-gateway/1.0` keeps running with zero interruption. Smuggling `x-bf-vk` alongside a `sk-ug-` key is blocked from bypassing `usergate`.
- **JWT keys (Production + Staging Supabase)**:
  - Auto-refreshes JWKS every 15m (`BIFROST_USERGATE_JWT_JWKS_URLS`) for both:
    - Production: `https://kkpwzowpyfazjxqlhtjs.supabase.co/auth/v1`
    - Staging/Test: `https://owwsrtpgwnucurnhsedd.supabase.co/auth/v1`
  - Requires `aud: "authenticated"` (`BIFROST_USERGATE_JWT_AUDIENCE`) and enforces `BIFROST_USERGATE_JWT_ISSUERS`.
  - `secret/usergate-secret` (`JWT_PUBLIC_KEY_PEM`) stores both ES256 public keys concatenated as an offline startup fallback seed.

#### Provisioning a User Key & Balance in Redis

```sh
# Top up $10.00 (10,000,000 micro-dollars)
kubectl -n bifrost exec deploy/redis -- sh -c \
  'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli INCRBY "ug:{u_123}:bal" 10000000'

# Register a sk-ug- API key (store lowercase hex SHA-256 only, never plaintext)
KEY_HASH=$(printf '%s' 'sk-ug-your-raw-key' | sha256sum | awk '{print $1}')
kubectl -n bifrost exec deploy/redis -- sh -c \
  "REDISCLI_AUTH=\"\$REDIS_PASSWORD\" redis-cli SET \"ug:apikey:${KEY_HASH}\" '{\"user_id\":\"u_123\",\"tier\":\"pro\",\"rpm\":60,\"tpm\":100000,\"allowed_models\":[\"*\"]}'"
```

#### Completing Migration to Strict `usergate`

Once all legacy `x-bf-vk` / `sk-bf-...` callers migrate to JWT or `sk-ug-...`, set `BIFROST_USERGATE_PASSTHROUGH_VIRTUAL_KEYS: "false"` in `bifrost-1.yaml` and `bifrost-2.yaml`.

## Files

- `keel.yaml` — Official Zeabur Catalog `keel` component (`v1.2.3`) installed as a K3s `HelmChart` under `kube-system`.
- `redis.yaml` — Dedicated `redis:7-alpine` Deployment, `10Gi` PVC, and ClusterIP Service in `bifrost` (requires `secret/redis-secret` with key `REDIS_PASSWORD`).
- `bifrost-2.yaml` / `bifrost-1.yaml` — Hardened gateway Deployments with Redis KVStore, split probes, graceful drain, `podAntiAffinity`, and Keel auto-deploy annotations.
- `routing.yaml` — Shared `service/bifrost`, load-balanced `ingress/bifrost-1`, and `PodDisruptionBudget/bifrost`.
- `clickhouse-config.yaml` — `clickhouse-config` ConfigMap with dual-stack wildcard listen (`::` only).
- `deploy.sh` — Local helper script for `status`, `diff`, `apply`, `rollback`, and emergency `pin`.

## Local Usage

The cluster blocks external TCP 6443 by firewall policy. Open an SSH tunnel before using `deploy.sh` or `kubectl`:

```sh
# 1. Start local SSH tunnel (keep running)
ssh -N -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -L 127.0.0.1:6443:127.0.0.1:6443 root@157.180.107.71

# 2. Operate with your personal OIDC kubeconfig (~/.kube/zeabur-moondotlab.yaml)
./deploy/zeabur/deploy.sh status
./deploy/zeabur/deploy.sh diff
./deploy/zeabur/deploy.sh apply
./deploy/zeabur/deploy.sh rollback bifrost-2
./deploy/zeabur/deploy.sh pin <short-sha>
```

To restore automatic Keel deployments after running `pin`, run `./deploy/zeabur/deploy.sh apply`.

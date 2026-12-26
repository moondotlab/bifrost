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

### Configuration Source of Truth

- `deploy/temps/config.json` is baked into the image at `/etc/bifrost/config.json`.
- At container startup, `/entrypoint-temps.sh` copies `/etc/bifrost/config.json` to `/app/data/config.json` and replaces `https://dwoqmoxxxx.zeabur.app` with the instance's `BIFROST_URL` (`https://bifrost-1.nextsociable.com` or `https://bifrost-2.nextsociable.com`, sourced from `secret/bifrost-{1,2}-env`).
- Because the redundant `init-data` initContainer has been removed, the existing `secret/bifrost-1-config` and `secret/bifrost-2-config` Secrets are no longer mounted by Pods. Keep them as backups until verified, then remove manually if desired.

## Files

- `keel.yaml` — Official Zeabur Catalog `keel` component (`v1.2.3`) installed as a K3s `HelmChart` under `kube-system` with `app.kubernetes.io/managed-by: zeabur`.
- `bifrost-2.yaml` / `bifrost-1.yaml` — Hardened Deployments with `resources` limits (`cpu: 4`, `memory: 4Gi` -> `GOMAXPROCS=4`), `startupProbe`, `podAntiAffinity` across cluster nodes, `fsGroup: 1000`, and Keel auto-deploy annotations.
- `clickhouse-config.yaml` — `clickhouse-config` ConfigMap with dual-stack wildcard listen (`::` only) to avoid `Address already in use` warnings on startup.
- `deploy.sh` — Local helper script for `status`, `diff`, `apply` (canary `bifrost-2` then `bifrost-1`), `rollback`, and emergency `pin`.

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

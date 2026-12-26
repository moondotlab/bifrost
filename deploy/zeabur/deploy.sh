#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export KUBECONFIG="${KUBECONFIG:-$HOME/.kube/zeabur-moondotlab.yaml}"
CONTEXT="${KUBE_CONTEXT:-zeabur-moondotlab}"
NAMESPACE="bifrost"
IMAGE_REPO="registry.moondotlab.xyz/bifrost/bifrost"

k() {
  kubectl --context "$CONTEXT" "$@"
}

usage() {
  cat <<EOF
Usage: $(basename "$0") <command>

Commands:
  status                    Show deployments, pods, LB endpoints, PDB, Keel status, and running versions
  diff                      Show kubectl diff for all managed manifests
  apply                     Apply redis/routing and canary-apply bifrost-2 then bifrost-1
  rollback <bifrost-1|bifrost-2>
                            Roll back a deployment to its previous revision
  pin <short-sha>           Pin bifrost-1 and bifrost-2 to ${IMAGE_REPO}:<short-sha>
EOF
}

cmd="${1:-}"
case "$cmd" in
  status)
    echo "=== Bifrost Deployments ==="
    k -n "$NAMESPACE" get deploy -o wide
    echo
    echo "=== Bifrost Pods ==="
    k -n "$NAMESPACE" get pods -o wide
    echo
    echo "=== Shared Service Endpoints & PDB ==="
    k -n "$NAMESPACE" get endpointslices -l kubernetes.io/service-name=bifrost -o wide
    k -n "$NAMESPACE" get pdb,ingress
    echo
    echo "=== Keel Status ==="
    k -n keel get deploy,pods -o wide
    echo
    echo "=== Running Bifrost Versions ==="
    for svc in bifrost-1 bifrost-2; do
      logs_out="$(k -n "$NAMESPACE" logs "deploy/${svc}" 2>/dev/null || true)"
      ver="$(printf '%s\n' "$logs_out" | awk '/v[0-9a-f]{7,}/ { match($0, /v[0-9a-f]{7,}/); print substr($0, RSTART, RLENGTH); found=1; exit } END { if (!found) print "unknown" }')"
      img="$(k -n "$NAMESPACE" get "deploy/${svc}" -o jsonpath='{.spec.template.spec.containers[0].image}')"
      echo "${svc}: image=${img} version=${ver}"
    done
    ;;
  diff)
    rc=0
    for f in redis.yaml bifrost-2.yaml bifrost-1.yaml routing.yaml clickhouse-config.yaml; do
      echo "=== diff ${f} ==="
      k diff -f "${SCRIPT_DIR}/${f}" || {
        status=$?
        if [ "$status" -eq 1 ]; then
          rc=1
        else
          exit "$status"
        fi
      }
    done
    exit "$rc"
    ;;
  apply)
    echo "=== Applying redis.yaml ==="
    k apply -f "${SCRIPT_DIR}/redis.yaml"
    k -n "$NAMESPACE" rollout status deployment/redis --timeout=3m
    echo
    echo "=== Canary applying bifrost-2 ==="
    k apply -f "${SCRIPT_DIR}/bifrost-2.yaml"
    k -n "$NAMESPACE" rollout status deployment/bifrost-2 --timeout=3m
    echo
    echo "=== Applying bifrost-1 ==="
    k apply -f "${SCRIPT_DIR}/bifrost-1.yaml"
    k -n "$NAMESPACE" rollout status deployment/bifrost-1 --timeout=3m
    echo
    echo "=== Applying routing.yaml ==="
    k apply -f "${SCRIPT_DIR}/routing.yaml"
    ;;
  rollback)
    target="${2:-}"
    if [[ "$target" != "bifrost-1" && "$target" != "bifrost-2" ]]; then
      echo "Error: target must be bifrost-1 or bifrost-2" >&2
      exit 2
    fi
    k -n "$NAMESPACE" rollout undo "deployment/${target}"
    k -n "$NAMESPACE" rollout status "deployment/${target}" --timeout=3m
    ;;
  pin)
    sha="${2:-}"
    if [[ -z "$sha" ]]; then
      echo "Error: short-sha is required" >&2
      exit 2
    fi
    pinned="${IMAGE_REPO}:${sha}"
    echo "Pinning bifrost-2 and bifrost-1 to ${pinned} (disabling Keel auto-update via policy=never)"
    for svc in bifrost-2 bifrost-1; do
      k -n "$NAMESPACE" annotate "deployment/${svc}" keel.sh/policy=never --overwrite
      k -n "$NAMESPACE" set image "deployment/${svc}" "bifrost=${pinned}"
      k -n "$NAMESPACE" rollout status "deployment/${svc}" --timeout=3m
    done
    ;;
  *)
    usage
    exit 2
    ;;
esac

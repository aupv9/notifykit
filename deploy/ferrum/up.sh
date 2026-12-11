#!/usr/bin/env bash
# A small k3d cluster running NotifyKit behind Ferrum Gateway (in place of
# ingress-nginx). See README.md in this directory.
#
#   FERRUM_SRC=~/src/ferrum-gateway deploy/ferrum/up.sh
#
# Settings: CLUSTER (notifykit), FERRUM_SRC (a ferrum-gateway checkout),
# SKIP_BUILD=1 to reuse the images. Never switches your kubectl context.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
CLUSTER=${CLUSTER:-notifykit}
ctx=k3d-$CLUSTER
kc() { kubectl --context "$ctx" "$@"; }

# gateway.yaml relies on Ferrum honouring `timeouts.request: 0s` and giving
# GRPCRoutes no request deadline (8476a82); older versions end streams
# after 30 s.
: "${FERRUM_SRC:?set FERRUM_SRC to a ferrum-gateway checkout}"
if git -C "$FERRUM_SRC" rev-parse --git-dir >/dev/null 2>&1 &&
  ! git -C "$FERRUM_SRC" merge-base --is-ancestor 8476a82 HEAD 2>/dev/null; then
  echo "error: $FERRUM_SRC predates Ferrum 8476a82, which gateway.yaml needs (git pull)" >&2
  exit 1
fi

# 1. The cluster: one server, one agent, no Traefik, no ServiceLB.
if ! k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
  k3d cluster create "$CLUSTER" --servers 1 --agents 1 --wait \
    --k3s-arg "--disable=traefik@server:*" --k3s-arg "--disable=servicelb@server:*" \
    --kubeconfig-update-default --kubeconfig-switch-context=false
fi

# 2. Images, loaded into the nodes rather than pulled by them: k3d nodes on
# Colima can fail registry pulls (their DNS answers SERVFAIL for the CDN's
# AAAA record), and `k3d image import` can't export a multi-platform image
# by name, so public images are saved for the node platform first. The
# k3s images listed are the ones k3s v1.35 needs.
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  docker build -f "$root/deploy/docker/Dockerfile" -t notifykit/server:dev "$root"
  docker build -f "$root/deploy/loadtest/bench.Dockerfile" -t notifykit/bench:dev "$root"
  docker build -f "$FERRUM_SRC/deploy/docker/Dockerfile" --build-arg FERRUM_FEATURES=kubernetes \
    -t ferrum-gateway:notifykit-test "$FERRUM_SRC"
fi
arch=$(docker info --format '{{.Architecture}}')
case $arch in aarch64 | arm64) platform=linux/arm64 ;; *) platform=linux/amd64 ;; esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
for image in rancher/mirrored-pause:3.6 rancher/mirrored-coredns-coredns:1.14.3 \
  rancher/local-path-provisioner:v0.0.36 rancher/mirrored-metrics-server:v0.8.1 \
  rancher/mirrored-library-busybox:1.37.0 postgres:16-alpine redis:7-alpine curlimages/curl:8.11.1; do
  docker pull --quiet --platform "$platform" "$image" >/dev/null
  docker save --platform "$platform" -o "$tmp/$(echo "$image" | tr '/:' '__').tar" "$image"
done
k3d image import "$tmp"/*.tar notifykit/server:dev notifykit/bench:dev ferrum-gateway:notifykit-test \
  --cluster "$CLUSTER" --mode direct

# 3. Ferrum: the controller, the GatewayClass and the Gateway API CRDs.
helm --kube-context "$ctx" upgrade --install ferrum "$FERRUM_SRC/deploy/helm/ferrum-gateway" \
  --namespace ferrum-system --create-namespace \
  --set image.repository=ferrum-gateway --set image.tag=notifykit-test --set image.pullPolicy=Never \
  --set replicaCount=1 --set dataPlane.replicas=2 --wait --timeout 5m

# 4. PostgreSQL, Redis and NotifyKit (split roles).
kc apply -f "$here/backing.yaml"
kc -n notifykit rollout status statefulset/postgres --timeout=300s
kc -n notifykit rollout status deployment/redis --timeout=180s
helm --kube-context "$ctx" upgrade --install notifykit "$root/deploy/helm/notifykit" \
  --namespace notifykit -f "$here/values.yaml" --set image.tag=dev --wait --timeout 5m

# 5. The Gateway and its routes.
kc apply -f "$here/gateway.yaml"
kc -n notifykit wait --for=condition=Programmed gateway/notifykit --timeout=300s
kc -n notifykit get pod curl >/dev/null 2>&1 ||
  kc -n notifykit run curl --image=curlimages/curl:8.11.1 --image-pull-policy=Never \
    --restart=Never --command -- sleep 86400 >/dev/null

service=$(kc -n notifykit get svc -l app.kubernetes.io/managed-by=ferrum-controller \
  -o jsonpath='{.items[0].metadata.name}')
cat <<EOF

NotifyKit is behind Ferrum at http://$service.notifykit (in the cluster).
From this machine:
  kubectl --context $ctx -n notifykit port-forward svc/$service 18780:80
  curl -N 'http://127.0.0.1:18780/v1/stream?tenant=acme&user=alice'
Remove everything: deploy/ferrum/down.sh
EOF

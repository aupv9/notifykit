#!/usr/bin/env sh
# Checks the Helm chart's alerts: renders templates/prometheusrule.yaml as a
# Prometheus rule file, then runs `promtool check rules` and the unit tests
# in notifykit-rules.test.yaml. Needs helm and Docker (promtool runs in the
# Prometheus image; files go in through stdin, so no bind mounts).
set -eu

here=$(cd "$(dirname "$0")" && pwd)
image=${PROMETHEUS_IMAGE:-prom/prometheus:v3.5.0}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

helm template notifykit "$here/../helm/notifykit" --namespace notifykit \
  --set metrics.prometheusRule.enabled=true \
  --set metrics.prometheusRule.runbookUrl=https://runbook.example/notifykit.md \
  --show-only templates/prometheusrule.yaml |
  awk '/^spec:/ { rules = 1; next } rules' | sed 's/^  //' >"$work/rules.yaml"
cp "$here/notifykit-rules.test.yaml" "$work/"

tar -C "$work" -cf - . |
  docker run --rm -i --entrypoint sh "$image" -c '
    mkdir -p /tmp/rules && cd /tmp/rules && tar -xf - &&
    promtool check rules rules.yaml &&
    promtool test rules notifykit-rules.test.yaml'

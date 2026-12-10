#!/usr/bin/env bash
# Multi-node load test in local containers (compose project nk-load).
# See README.md in this directory.
#
#   ./run.sh up                         build the images, start the cluster
#   ./run.sh scenario <name> [flags]    ephemeral, durable, broadcast,
#                                       failover, partition, freeze, or all
#   ./run.sh bench [flags]              the load generator, with your flags
#   ./run.sh chaos <kill|stop|pause|partition> <leader|stream|container> [s]
#   ./run.sh leader | status | down
#
# Settings (environment): NODES=3, BROKER=redis|nats|kafka,
# TOPOLOGY=all|split (API_NODES=2, GATEWAY_NODES=2, WORKER_NODES=2),
# MONITORING=1, NODE_CPUS=1, BENCH_CPUS=2, PG_POOL=20, SKIP_BUILD=1.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
out="$here/.out"
project=nk-load
network=${project}_default
all_profiles=redis,nats,kafka,all,split,monitoring,bench

: "${NODES:=3}" "${BROKER:=redis}" "${TOPOLOGY:=all}" "${MONITORING:=0}"
: "${API_NODES:=2}" "${GATEWAY_NODES:=2}" "${WORKER_NODES:=2}"
export BROKER

die() {
  echo "error: $*" >&2
  exit 1
}

profiles() {
  local list="$BROKER,$TOPOLOGY"
  if [ "$MONITORING" = 1 ]; then list="$list,monitoring"; fi
  echo "$list"
}

compose() {
  COMPOSE_PROFILES=${COMPOSE_PROFILES:-$(profiles)} \
    docker compose -f "$here/compose.yaml" "$@"
}

# Containers of a compose service, in any state, in order.
containers() {
  docker ps -a \
    --filter "label=com.docker.compose.project=$project" \
    --filter "label=com.docker.compose.service=$1" \
    --format '{{.Names}}' | sort -V
}

# Nodes serving a role: every node in topology "all", else the role's own.
nodes_for() {
  local nodes
  nodes=$(containers node)
  if [ -n "$nodes" ]; then
    echo "$nodes"
    return
  fi
  case $1 in
    stream) containers gateway ;;
    publish) containers api ;;
    relay) containers worker ;;
  esac
}

# urls <port> <container>... -> http://c1:port,http://c2:port
urls() {
  local port=$1 list="" name
  shift
  for name in "$@"; do list="$list${list:+,}http://$name:$port"; done
  echo "$list"
}

build() {
  docker build -f "$root/deploy/docker/Dockerfile" -t notifykit/server:loadtest "$root"
  docker build -f "$here/bench.Dockerfile" -t notifykit/bench:loadtest "$root"
}

# Prometheus scrapes the nodes by container name, with the labels the Helm
# chart's alerts and dashboard expect (namespace, job per role).
write_monitoring() {
  mkdir -p "$out/prometheus"
  local config="$out/prometheus/prometheus.yml"
  {
    echo "global: {scrape_interval: 5s, evaluation_interval: 5s}"
    echo "rule_files: [/etc/prometheus/rules.yaml]"
    echo "scrape_configs:"
    if [ "$TOPOLOGY" = split ]; then
      scrape_job notifykit api "$API_NODES"
      scrape_job notifykit-gateway gateway "$GATEWAY_NODES"
      scrape_job notifykit-worker worker "$WORKER_NODES"
    else
      scrape_job notifykit node "$NODES"
    fi
  } >"$config"
  if command -v helm >/dev/null; then
    helm template notifykit "$root/deploy/helm/notifykit" --namespace loadtest \
      --set metrics.prometheusRule.enabled=true \
      --show-only templates/prometheusrule.yaml |
      awk '/^spec:/ { rules = 1; next } rules' | sed 's/^  //' >"$out/prometheus/rules.yaml"
  else
    echo "helm not found: Prometheus runs without the chart's alerts" >&2
    echo "groups: []" >"$out/prometheus/rules.yaml"
  fi
}

scrape_job() {
  local job=$1 service=$2 count=$3 i targets=""
  for i in $(seq 1 "$count"); do targets="$targets${targets:+, }$project-$service-$i:9464"; done
  echo "  - job_name: $job"
  echo "    static_configs:"
  echo "      - targets: [$targets]"
  echo "        labels: {namespace: loadtest}"
}

up() {
  if [ "${SKIP_BUILD:-0}" != 1 ]; then build; fi
  if [ "$MONITORING" = 1 ]; then write_monitoring; fi
  local scale=(--scale "node=$NODES")
  if [ "$TOPOLOGY" = split ]; then
    scale=(--scale "api=$API_NODES" --scale "gateway=$GATEWAY_NODES" --scale "worker=$WORKER_NODES")
  fi
  compose up -d --wait "${scale[@]}"
  status
}

down() {
  COMPOSE_PROFILES=$all_profiles compose down -v --remove-orphans
}

status() {
  docker ps -a --filter "label=com.docker.compose.project=$project" \
    --format 'table {{.Names}}\t{{.Status}}'
  echo "relay leader: $(leader || echo none)"
  local port
  if port=$(docker port "$project-prometheus-1" 9090 2>/dev/null); then
    echo "Prometheus: http://${port%%$'\n'*}"
  fi
  if port=$(docker port "$project-grafana-1" 3000 2>/dev/null); then
    echo "Grafana:    http://${port%%$'\n'*}  (dashboard: NotifyKit)"
  fi
}

# The load generator, aimed at the running nodes. Later flags win.
bench() {
  local streams publishes
  streams=$(urls 8080 $(nodes_for stream))
  publishes=$(urls 8080 $(nodes_for publish))
  [ -n "$streams" ] || die "no cluster: ./run.sh up"
  compose run --rm --no-deps -T bench \
    --url "$streams" --publish-url "$publishes" --wait 120 --idle-timeout 15 "$@"
}

# The container holding the relay lease.
leader() {
  local metrics
  metrics=$(urls 9464 $(nodes_for relay))
  [ -n "$metrics" ] || return 1
  compose run --rm --no-deps -T bench leader --metrics "$metrics" 2>/dev/null |
    head -n 1 | sed -E 's#^http://([^:]+):.*#\1#' | grep .
}

# Seconds since the current scenario started publishing (or the epoch).
chaos_start=0
stamp() { echo "[t+$(($(date +%s) - chaos_start))s] $*"; }

chaos() {
  local action=$1 target=$2 seconds=${3:-15} name current
  case $target in
    leader) name=$(leader) || {
      stamp "chaos: no node holds the relay lease"
      return 1
    } ;;
    # A node serving streams that doesn't hold the relay lease.
    stream)
      current=$(leader || echo none)
      name=$(nodes_for stream | grep -vx "$current" | tail -n 1)
      ;;
    *) name=$target ;;
  esac
  stamp "chaos: $action $name for ${seconds}s"
  case $action in
    kill) docker kill "$name" >/dev/null ;;
    stop) docker stop -t 30 "$name" >/dev/null ;;
    pause) docker pause "$name" >/dev/null ;;
    partition) docker network disconnect "$network" "$name" ;;
    *) die "chaos: kill, stop, pause or partition, not $action" ;;
  esac
  sleep "$seconds"
  case $action in
    kill | stop) docker start "$name" >/dev/null ;;
    pause) docker unpause "$name" >/dev/null ;;
    partition) docker network connect "$network" "$name" ;;
  esac
  stamp "chaos: $name is back"
}

# run_scenario <name> "<at:action:target:seconds> ..." <bench flags>...
# Faults start <at> seconds after publishing starts, one after another.
failed=0
run_scenario() {
  local name=$1 faults=$2 log="$out/$1.log" step at action target seconds now
  shift 2
  mkdir -p "$out"
  : >"$log"
  echo "== $name${faults:+ (faults: $faults)}"
  (bench --json true "$@" 2>&1 | tee -a "$log") &
  local pid=$!
  if [ -n "$faults" ]; then
    until grep -q '^publishing:' "$log"; do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.2
    done
    chaos_start=$(date +%s)
    for step in $faults; do
      IFS=: read -r at action target seconds <<<"$step"
      now=$(($(date +%s) - chaos_start))
      if [ "$at" -gt "$now" ]; then sleep $((at - now)); fi
      chaos "$action" "$target" "$seconds" 2>&1 | tee -a "$log" || true
    done
  fi
  local status=0
  wait "$pid" || status=$?
  if [ "$status" != 0 ]; then failed=1; fi
  local result
  result=$(grep '^RESULT ' "$log" | tail -n 1 | cut -c8-) || true
  if [ -n "$result" ]; then
    printf '%s\t%s\n' "$name" "$result" >>"$out/results.tsv"
  fi
}

# The broker of the running cluster.
running_broker() {
  local broker
  for broker in redis nats kafka; do
    if [ -n "$(containers "$broker")" ]; then
      echo "$broker"
      return
    fi
  done
  echo none
}

summary() {
  [ -s "$out/results.tsv" ] || return 0
  echo "== results ($(running_broker), $(nodes_for stream | wc -l | tr -d ' ') stream node(s))"
  {
    printf 'scenario\tmode\taccepted/s\tdelivered/s\tmissing\tdup\torder\tp50 ms\tp99 ms\tmax ms\treconnects\tverdict\n'
    while IFS=$'\t' read -r name json; do
      jq -r --arg name "$name" '[$name, .mode,
          (.accepted_per_s | round), (.delivered_per_s | round),
          .missing, .duplicates, .out_of_order,
          .latency_ms.p50, .latency_ms.p99, .latency_ms.max,
          .reconnects, (if .passed then "PASS" else "FAIL" end)] | @tsv' <<<"$json"
    done <"$out/results.tsv"
  } | column -t -s $'\t'
}

scenario() {
  local name=${1:-}
  shift || true
  case $name in
    ephemeral)
      run_scenario ephemeral "" --connections 3000 --users 3000 \
        --rate 3000 --duration 30 "$@" ;;
    durable)
      run_scenario durable "" --connections 3000 --users 3000 --tenants 10 \
        --rate 2000 --duration 30 --delivery durable "$@" ;;
    broadcast)
      run_scenario broadcast "" --connections 1000 --users 1000 \
        --rate 50 --duration 30 --target broadcast "$@" ;;
    # The relay leader crashes, later another node shuts down gracefully.
    failover)
      run_scenario failover "15:kill:leader:15 40:stop:stream:10" \
        --connections 2000 --users 2000 --tenants 10 --rate 1000 --duration 60 \
        --delivery durable --timeline 5 --drain 60 "$@" ;;
    # The relay leader loses the network for 30 s.
    partition)
      run_scenario partition "10:partition:leader:30" \
        --connections 2000 --users 2000 --tenants 10 --rate 1000 --duration 60 \
        --delivery durable --timeline 5 --drain 90 "$@" ;;
    # The relay leader freezes for 20 s (paused: its kernel still answers).
    freeze)
      run_scenario freeze "10:pause:leader:20" \
        --connections 2000 --users 2000 --tenants 10 --rate 1000 --duration 45 \
        --delivery durable --timeline 5 --drain 60 "$@" ;;
    all)
      local each
      for each in ephemeral durable broadcast failover partition; do
        scenario "$each" "$@"
      done
      return ;;
    *) die "scenario: ephemeral, durable, broadcast, failover, partition, freeze or all" ;;
  esac
}

command=${1:-}
shift || true
case $command in
  up) up ;;
  down) down ;;
  status) status ;;
  build) build ;;
  leader) leader ;;
  bench) bench "$@" ;;
  chaos)
    [ $# -ge 2 ] || die "chaos <kill|stop|pause|partition> <leader|stream|container> [seconds]"
    chaos_start=$(date +%s)
    chaos "$@" ;;
  scenario)
    rm -f "$out/results.tsv"
    scenario "$@"
    summary
    exit "$failed" ;;
  *) sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac

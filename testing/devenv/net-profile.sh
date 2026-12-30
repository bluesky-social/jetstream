#!/usr/bin/env bash
# Configure Toxiproxy network profiles and PostgreSQL lock stalls against the
# local `just up` stack. Invoked via `just net-profile <profile> [args...]`.
set -euo pipefail

API="${TOXIPROXY_URL:-http://127.0.0.1:8474}"
PROXIES=(postgres seaweedfs minio)

usage() {
    cat >&2 <<'EOF'
Usage: just net-profile <profile> [args...]

Profiles:
  pop1-steady                 PG ~78ms RTT (±16ms; 39ms ±8ms each way); S3 ~10ms RTT
  pop1-degraded               PG ~120ms RTT (±60ms; 60ms ±30ms each way) + 2048 KB/s cap; S3 ~30ms RTT
  pop1-severe                 PG ~200ms RTT (±100ms; 100ms ±50ms each way) + 512 KB/s cap; S3 ~50ms RTT
  pg-blackhole [seconds=8]    Silent packet drop on PG proxy for N seconds, then restore
  pg-reset-storm [prob=0.15]  PG ~80ms RTT (±20ms) + TCP RST mid-stream at probability prob (0..1]
  pg-lock-stall [sec=6] [db]  Hold ACCESS EXCLUSIVE lock on metadata_kv in Postgres for N seconds
  s3-slow                     S3 ~300ms RTT (±60ms; 150ms ±30ms each way) + 512 KB/s cap; PG untouched
  reset                       Remove all toxics from postgres, seaweedfs, and minio
  status                      Show current proxies and active toxics
EOF
    exit 2
}

require_toxiproxy() {
    if ! curl -fsS --max-time 2 "${API}/version" >/dev/null 2>&1; then
        echo "net-profile: toxiproxy is not reachable at ${API}; run \`just up\` first" >&2
        exit 1
    fi
}

clear_proxy() {
    local proxy="$1"
    local toxics
    toxics="$(curl -fsS "${API}/proxies/${proxy}/toxics")"
    # Extract toxic names without requiring jq (fallback if jq is absent).
    local names
    if command -v jq >/dev/null 2>&1; then
        mapfile -t names < <(jq -r '.[].name' <<<"${toxics}")
    else
        mapfile -t names < <(grep -oE '"name"[[:space:]]*:[[:space:]]*"[^"]+"' <<<"${toxics}" | sed -E 's/.*"([^"]+)"$/\1/')
    fi
    for name in "${names[@]}"; do
        [[ -n "${name}" ]] || continue
        curl -fsS -X DELETE "${API}/proxies/${proxy}/toxics/${name}" >/dev/null
    done
}

add_toxic() {
    local proxy="$1"
    local payload="$2"
    curl -fsS -X POST -H 'Content-Type: application/json' \
        -d "${payload}" "${API}/proxies/${proxy}/toxics" >/dev/null
}

set_latency_pair() {
    local proxy="$1"
    local one_way_ms="$2"
    local jitter_ms="$3"
    add_toxic "${proxy}" "{\"name\":\"latency_up\",\"type\":\"latency\",\"stream\":\"upstream\",\"attributes\":{\"latency\":${one_way_ms},\"jitter\":${jitter_ms}}}"
    add_toxic "${proxy}" "{\"name\":\"latency_down\",\"type\":\"latency\",\"stream\":\"downstream\",\"attributes\":{\"latency\":${one_way_ms},\"jitter\":${jitter_ms}}}"
}

set_bandwidth_pair() {
    local proxy="$1"
    local rate_kbps="$2"
    add_toxic "${proxy}" "{\"name\":\"bw_up\",\"type\":\"bandwidth\",\"stream\":\"upstream\",\"attributes\":{\"rate\":${rate_kbps}}}"
    add_toxic "${proxy}" "{\"name\":\"bw_down\",\"type\":\"bandwidth\",\"stream\":\"downstream\",\"attributes\":{\"rate\":${rate_kbps}}}"
}

reset_all() {
    for p in "${PROXIES[@]}"; do
        clear_proxy "${p}"
    done
}

validate_positive_number() {
    local val="$1"
    local label="$2"
    if ! [[ "${val}" =~ ^[0-9]+([.][0-9]+)?$ ]] || [[ "${val}" =~ ^0+([.]0+)?$ ]]; then
        echo "net-profile: ${label} must be a positive number, got ${val:?}" >&2
        exit 2
    fi
}

validate_probability() {
    local val="$1"
    if ! [[ "${val}" =~ ^(0(\.[0-9]+)?|1(\.0+)?)$ ]] || [[ "${val}" =~ ^0+(\.0+)?$ ]]; then
        echo "net-profile: probability must be in (0, 1], got ${val:?}" >&2
        exit 2
    fi
}

profile="${1:-}"
[[ -n "${profile}" ]] || usage
shift || true

case "${profile}" in
reset)
    require_toxiproxy
    reset_all
    echo "net-profile: reset all toxics on postgres (:15433), seaweedfs (:18334), minio (:19002)"
    ;;

status)
    require_toxiproxy
    if command -v jq >/dev/null 2>&1; then
        curl -fsS "${API}/proxies" | jq 'to_entries | map({proxy: .key, listen: .value.listen, upstream: .value.upstream, toxics: (.value.toxics | map({name, type, stream, toxicity, attributes}))})'
    else
        curl -fsS "${API}/proxies"
        echo
    fi
    ;;

pop1-steady)
    require_toxiproxy
    reset_all
    set_latency_pair postgres 39 8
    set_latency_pair seaweedfs 5 2
    set_latency_pair minio 5 2
    echo "net-profile: pop1-steady applied (PG ~78ms RTT ±16ms; S3 ~10ms RTT)"
    ;;

pop1-degraded)
    require_toxiproxy
    reset_all
    set_latency_pair postgres 60 30
    set_bandwidth_pair postgres 2048
    set_latency_pair seaweedfs 15 5
    set_latency_pair minio 15 5
    echo "net-profile: pop1-degraded applied (PG ~120ms RTT ±60ms + 2048 KB/s; S3 ~30ms RTT)"
    ;;

pop1-severe)
    require_toxiproxy
    reset_all
    set_latency_pair postgres 100 50
    set_bandwidth_pair postgres 512
    set_latency_pair seaweedfs 25 10
    set_latency_pair minio 25 10
    echo "net-profile: pop1-severe applied (PG ~200ms RTT ±100ms + 512 KB/s; S3 ~50ms RTT)"
    ;;

pg-blackhole)
    require_toxiproxy
    secs="${1:-8}"
    validate_positive_number "${secs}" "seconds"
    cleanup_blackhole() {
        curl -fsS -X DELETE "${API}/proxies/postgres/toxics/blackhole_up" >/dev/null 2>&1 || true
        curl -fsS -X DELETE "${API}/proxies/postgres/toxics/blackhole_down" >/dev/null 2>&1 || true
    }
    trap cleanup_blackhole EXIT INT TERM
    cleanup_blackhole
    add_toxic postgres '{"name":"blackhole_up","type":"timeout","stream":"upstream","attributes":{"timeout":0}}'
    add_toxic postgres '{"name":"blackhole_down","type":"timeout","stream":"downstream","attributes":{"timeout":0}}'
    echo "net-profile: pg-blackhole active on :15433 for ${secs}s..."
    sleep "${secs}"
    cleanup_blackhole
    trap - EXIT INT TERM
    echo "net-profile: pg-blackhole cleared"
    ;;

pg-reset-storm)
    require_toxiproxy
    prob="${1:-0.15}"
    validate_probability "${prob}"
    clear_proxy postgres
    set_latency_pair postgres 40 10
    add_toxic postgres "{\"name\":\"reset_peer_down\",\"type\":\"reset_peer\",\"stream\":\"downstream\",\"toxicity\":${prob},\"attributes\":{\"timeout\":200}}"
    echo "net-profile: pg-reset-storm applied (PG ~80ms RTT + reset_peer toxicity=${prob})"
    ;;

pg-lock-stall)
    secs="${1:-6}"
    db="${2:-jetstream}"
    validate_positive_number "${secs}" "seconds"
    if ! [[ "${db}" =~ ^[A-Za-z0-9_]+$ ]]; then
        echo "net-profile: invalid database name ${db}" >&2
        exit 2
    fi
    if [[ -z "${2:-}" ]]; then
        echo "net-profile: locking default db '${db}' (pass the scratch db name as arg 2 when targeting storagebench)" >&2
    fi
    echo "net-profile: holding ACCESS EXCLUSIVE lock on ${db}.metadata_kv for ${secs}s..."
    docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U jetstream -d "${db}" \
        -c "BEGIN; LOCK TABLE metadata_kv IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(${secs}); COMMIT;" >/dev/null
    echo "net-profile: pg-lock-stall released"
    ;;

s3-slow)
    require_toxiproxy
    clear_proxy seaweedfs
    clear_proxy minio
    set_latency_pair seaweedfs 150 30
    set_bandwidth_pair seaweedfs 512
    set_latency_pair minio 150 30
    set_bandwidth_pair minio 512
    echo "net-profile: s3-slow applied (S3 ~300ms RTT ±60ms + 512 KB/s)"
    ;;

*)
    usage
    ;;
esac

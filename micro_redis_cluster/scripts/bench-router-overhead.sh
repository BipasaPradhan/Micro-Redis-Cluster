#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

REQUESTS="${REQUESTS:-100000}"
if ! command -v redis-benchmark >/dev/null 2>&1; then
    echo "redis-benchmark not found (macOS: brew install redis)" >&2
    exit 1
fi
cargo build --release --quiet
mkdir -p results
out=results/router-overhead.csv
echo "target,clients,test,requests_per_sec,p50_ms,p99_ms" >"$out"

# bench TARGET_NAME PORT: run redis-benchmark and append its numbers
bench() {
    local name=$1 port=$2
    for clients in 1 50; do
        echo "  $name, $clients client(s)..." >&2
        # --csv columns: "test","rps","avg_latency_ms","min_latency_ms",
        #                "p50_latency_ms","p95_latency_ms","p99_latency_ms","max_latency_ms"
        redis-benchmark -h "$PUBLIC_HOST" -p "$port" -t set,get -n "$REQUESTS" \
            -c "$clients" -r 100000 -d 100 --csv 2>/dev/null |
            tail -n +2 | tr -d '"' |
            awk -F, -v name="$name" -v c="$clients" '{ printf "%s,%s,%s,%s,%s,%s\n", name, c, $1, $2, $5, $7 }' >>"$out"
    done
}

scripts/stop-cluster.sh >/dev/null

echo "direct: one standalone node" >&2
ensure_port_free 7900 node-standalone
start node-standalone "$BIN/node" --host "$BIND_HOST" --port 7900 \
    --advertise "$PUBLIC_HOST:7900" --standalone
wait_for_port 7900 node-standalone
bench direct 7900
stop_pidfile "$RUN/node-standalone.pid"

echo "through a router: 3-node cluster" >&2
scripts/start-cluster.sh >/dev/null
bench router 6379
scripts/stop-cluster.sh >/dev/null

echo >&2
sed "s/,/\t/g" "$out"
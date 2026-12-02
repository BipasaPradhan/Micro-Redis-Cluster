#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

if [ $# -lt 1 ]; then
    echo "usage: $0 NODE_ADDR [NODE_ADDR ...]" >&2
    exit 1
fi
port="${COORDINATOR_PORT:-7400}"
nodes=$(IFS=,; echo "$*") # "a b c" -> "a,b,c"

build_if_needed
ensure_port_free "$port" coordinator
start coordinator "$BIN/coordinator" --host "$BIND_HOST" --port "$port" \
    --nodes "$nodes" --vnodes "${VNODES:-100}"
wait_for_port "$port" coordinator
echo "$PUBLIC_HOST:$port"
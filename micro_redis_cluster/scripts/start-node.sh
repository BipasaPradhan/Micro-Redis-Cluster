
#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

port="${1:-$((7100 + ${MRC_NODE_SEQ:-1}))}"

build_if_needed
ensure_port_free "$port" "node-$port"
start "node-$port" "$BIN/node" --host "$BIND_HOST" --port "$port" \
    --advertise "$PUBLIC_HOST:$port"
wait_for_port "$port" "node-$port"
echo "$PUBLIC_HOST:$port"
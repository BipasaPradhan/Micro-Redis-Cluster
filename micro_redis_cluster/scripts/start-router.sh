
#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

port="${1:?usage: start-router.sh PORT [COORDINATOR_ADDR]}"
coordinator="${2:-$PUBLIC_HOST:${COORDINATOR_PORT:-7400}}"

build_if_needed
ensure_port_free "$port" "router-$port"
start "router-$port" "$BIN/router" --host "$BIND_HOST" --port "$port" \
    --coordinator "$coordinator"
wait_for_port "$port" "router-$port"
echo "$PUBLIC_HOST:$port"
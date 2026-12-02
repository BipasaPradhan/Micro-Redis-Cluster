#!/usr/bin/env bash

# Start a small cluster on this machine:
#   coordinator   127.0.0.1:7000
#   storage nodes 127.0.0.1:7001, :7002, :7003
#   routers       127.0.0.1:6379, :6380

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

if ls "$RUN"/*.pid >/dev/null 2>&1; then
    echo "$RUN/ has pid files: something may be running. Run scripts/stop-cluster.sh first." >&2
    exit 1
fi

echo "building..." >&2
cargo build --release --quiet

nodes=""
for port in 7001 7002 7003; do
    nodes="$nodes $(scripts/start-node.sh "$port")"
done
coordinator=$(scripts/start-coordinator.sh $nodes)
routers=""
for port in 6379 6380; do
    routers="$routers $(scripts/start-router.sh "$port" "$coordinator")"
done

echo "cluster is up:"
echo "  coordinator: $coordinator"
echo "  nodes: $nodes  (${VNODES:-100} vnodes each)"
echo "  routers: $routers"
echo "try: redis-cli -h $PUBLIC_HOST -p 6379 SET hello world"
echo "     $BIN/cluster-ctl --coordinator $coordinator status"
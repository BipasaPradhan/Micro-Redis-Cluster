#!/usr/bin/env bash
# Experiment 3: latency of moving vs non-moving keys while a node is added.

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

cargo build --release --quiet
scripts/stop-cluster.sh >/dev/null
scripts/start-cluster.sh >/dev/null
spare=$(scripts/start-node.sh 7101)

"$BIN/bench" --router "$PUBLIC_HOST:6379" --router "$PUBLIC_HOST:6380" \
    --coordinator "$PUBLIC_HOST:${COORDINATOR_PORT:-7400}" \
    --add-node "$spare" --out results "$@"

scripts/stop-cluster.sh >/dev/null
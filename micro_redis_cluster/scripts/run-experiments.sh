#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

cargo build --release --quiet
mkdir -p results

echo "== 1+2. balance and movement" >&2
"$BIN/ring-stats" --out results | tee results/ring-stats.txt

echo "== 3. latency during add-node" >&2
scripts/bench-migration.sh | tee results/latency.txt

echo "== 4. router overhead" >&2
scripts/bench-router-overhead.sh | tee results/router-overhead.txt

echo "== plots" >&2
python3 scripts/plot.py

#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

stopped=0
for file in "$RUN"/*.pid; do
    [ -e "$file" ] || continue
    stop_pidfile "$file"
    stopped=$((stopped + 1))
done
echo "stopped $stopped process(es) on this machine"
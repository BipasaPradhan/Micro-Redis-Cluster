
#!/usr/bin/env bash

set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh
 
addr="${MRC_NODE_ADDR:-${1:?usage: stop-node.sh host:port}}"
port="${addr##*:}"
file="$RUN/node-$port.pid"
if [ ! -e "$file" ]; then
    echo "no pid file for $addr ($file)" >&2
    exit 1
fi
stop_pidfile "$file"
echo "stopped $addr" >&2
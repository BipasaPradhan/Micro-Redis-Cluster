BIN=./target/release
RUN="${RUN_DIR:-run}"
BIND_HOST="${BIND_HOST:-127.0.0.1}"

ulimit -n 10240 2>/dev/null || true

detect_ip() {
    local ip=""
    if command -v ipconfig >/dev/null 2>&1; then # macOS
        ip=$(ipconfig getifaddr en0 2>/dev/null || ipconfig getifaddr en1 2>/dev/null || true)
    fi
    if [ -z "$ip" ]; then # Linux
        ip=$(hostname -I 2>/dev/null | awk '{print $1}' || true)
    fi
    echo "$ip"
}

if [ -z "${PUBLIC_HOST:-}" ]; then
    if [ "$BIND_HOST" = "0.0.0.0" ]; then
        PUBLIC_HOST=$(detect_ip)
        if [ -z "$PUBLIC_HOST" ]; then
            echo "can't work out this machine's IP address; set PUBLIC_HOST" >&2
            exit 1
        fi
    else
        PUBLIC_HOST="$BIND_HOST"
    fi
fi

if [ "$BIND_HOST" = "0.0.0.0" ]; then
    PROBE_HOST=127.0.0.1
else
    PROBE_HOST="$BIND_HOST"
fi

ensure_port_free() {
    local port=$1 name=$2
    if (: >"/dev/tcp/$PROBE_HOST/$port") 2>/dev/null; then
        echo "can't start $name: port $port is already in use by another program." >&2
        if command -v lsof >/dev/null 2>&1; then
            lsof -nP -iTCP:"$port" -sTCP:LISTEN >&2 || true
        fi
        echo "Stop that program, or pick another port." >&2
        exit 1
    fi
}

start() {
    local name=$1
    shift
    mkdir -p "$RUN"
    if [ -e "$RUN/$name.pid" ] && kill -0 "$(cat "$RUN/$name.pid")" 2>/dev/null; then
        echo "$name is already running (pid $(cat "$RUN/$name.pid"))" >&2
        exit 1
    fi
    "$@" >"$RUN/$name.log" 2>&1 &
    echo $! >"$RUN/$name.pid"
}

wait_for_port() {
    local port=$1 name=$2 pid
    pid=$(cat "$RUN/$name.pid")
    for _ in $(seq 1 300); do 
        if (: >"/dev/tcp/$PROBE_HOST/$port") 2>/dev/null; then
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "$name exited during start-up. Its log:" >&2
            tail -n 20 "$RUN/$name.log" >&2
            exit 1
        fi
        sleep 0.05
    done
    echo "timed out waiting for $name on port $port. Its log:" >&2
    tail -n 20 "$RUN/$name.log" >&2
    exit 1
}

stop_pidfile() {
    local file=$1 pid
    pid=$(cat "$file")
    kill -CONT "$pid" 2>/dev/null || true # in case mrc-check left it paused
    kill "$pid" 2>/dev/null || true
    rm -f "$file"
}

build_if_needed() {
    for bin in node router coordinator cluster-ctl; do
        if [ ! -x "$BIN/$bin" ]; then
            cargo build --release --quiet >&2
            return
        fi
    done
}
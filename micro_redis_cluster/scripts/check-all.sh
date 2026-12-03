#!/usr/bin/env bash
# Run the mrc-check scenarios one after another, each on a fresh cluster, and print a summary.
#
#   scripts/check-all.sh              every scenario, D1 three times (about 9 minutes)
#   scripts/check-all.sh quick        the three the spec requires (about 3 minutes)
#   scripts/check-all.sh B2 D1        just these scenarios
#   scripts/check-all.sh D1 D1 D1     a scenario several times (each run keeps its own log)
#
# mrc-check must be on your PATH, or set MRC_CHECK=/path/to/mrc-check.
# Each run's full output goes to run/check-<n>-<name>.log and its history to
# run/history-<n>-<name>.jsonl, where <n> is its position in the list (01, 02, ...).

set -uo pipefail
cd "$(dirname "$0")/.."
source scripts/lib.sh

MRC="${MRC_CHECK:-./mrc-check}"
if ! command -v "$MRC" >/dev/null 2>&1; then
    echo "can't find mrc-check; put it on your PATH or set MRC_CHECK" >&2
    exit 1
fi

H="$PUBLIC_HOST"
COORDINATOR="$H:${COORDINATOR_PORT:-7400}"
ONE_ROUTER=(--router "$H:6379")
TWO_ROUTERS=(--router "$H:6379" --router "$H:6380")
PAUSABLE=(--router-pid "@$RUN/router-6380.pid")
CHANGES=(
    --node "$H:7001" --node "$H:7002" --node "$H:7003"
    --start-node ./scripts/start-node.sh
    --stop-node ./scripts/stop-node.sh
    --ctl "$BIN/cluster-ctl --coordinator $COORDINATOR"
)
TIGHT="stop,add,sleep:0.5,cont,sleep:0.5,remove,sleep:0.5"

# name | what it checks | mrc-check arguments
scenario() {
    case "$1" in
    A1) echo "traffic only, 1 router";                        args=("${ONE_ROUTER[@]}" --schedule "" --duration 20s) ;;
    A2) echo "traffic only, 2 routers";                       args=("${TWO_ROUTERS[@]}" --schedule "" --duration 20s) ;;
    A3) echo "router paused 5 s, no membership change";       args=("${TWO_ROUTERS[@]}" "${PAUSABLE[@]}" --duration 15s) ;;
    B1) echo "SPEC: default schedule, 1 router";               args=("${ONE_ROUTER[@]}" "${CHANGES[@]}") ;;
    B2) echo "SPEC: default schedule, 2 routers, 1 paused";    args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" "${PAUSABLE[@]}") ;;
    C1) echo "B2 in strict mode";                              args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" "${PAUSABLE[@]}" --strict --duration 30s) ;;
    D1) echo "stress: pause/add/resume/remove every 1.5 s";    args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" "${PAUSABLE[@]}" --strict --schedule "$TIGHT" --repeat --duration 40s) ;;
    D2) echo "big data, 64 clients, full speed";               args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" "${PAUSABLE[@]}" --clients 64 --string-keys 5000 --list-keys 500 --rate 0 --duration 30s) ;;
    D3) echo "remove a chosen node first, then add";           args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" --schedule "sleep:3,remove:$H:7002,sleep:3,add,sleep:3" --duration 12s) ;;
    D4) echo "shrink to a single node";                        args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" --schedule "sleep:3,remove,sleep:3,remove,sleep:3" --duration 12s) ;;
    D5) echo "router paused during a remove";                  args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" "${PAUSABLE[@]}" --schedule "sleep:3,stop,remove,sleep:2,cont,sleep:3" --duration 12s) ;;
    D6) echo "grow to six nodes";                              args=("${TWO_ROUTERS[@]}" "${CHANGES[@]}" --schedule "sleep:2,add,sleep:1,add,sleep:1,add,sleep:2" --duration 10s) ;;
    *) return 1 ;;
    esac
}

ALL="A1 A2 A3 B1 B2 C1 D1 D2 D3 D4 D5 D6"
# D1 is the run that once exposed a timing bug, so the full set repeats it
FULL="A1 A2 A3 B1 B2 C1 D1 D1 D1 D2 D3 D4 D5 D6"
case "${1:-all}" in
all) names="$FULL" ;;
quick) names="A2 B1 B2" ;;
*) names="$*" ;;
esac

mkdir -p "$RUN"
summary=()
failed=0
position=0
for name in $names; do
    position=$((position + 1))
    tag=$(printf '%02d-%s' "$position" "$name") # e.g. 08-D1: unique even when a name repeats
    if ! what=$(scenario "$name"); then
        echo "unknown scenario $name (choose from: $ALL)" >&2
        exit 1
    fi
    scenario "$name" >/dev/null # sets args
    echo "=== $tag: $what" >&2

    scripts/stop-cluster.sh >/dev/null 2>&1
    rm -f "$RUN"/node-*.log "$RUN"/router-*.log "$RUN"/coordinator.log "$RUN"/*.pid 2>/dev/null
    if ! scripts/start-cluster.sh >/dev/null 2>"$RUN/start-$tag.err"; then
        echo "    cluster didn't start; see $RUN/start-$tag.err" >&2
        summary+=("$tag  FAIL  (cluster didn't start)  $what")
        failed=$((failed + 1))
        continue
    fi

    log="$RUN/check-$tag.log"
    "$MRC" run "${args[@]}" --history "$RUN/history-$tag.jsonl" >"$log" 2>&1
    status=$?
    outcomes=$(grep -m1 '^outcomes:' "$log" | sed 's/^outcomes: //')
    if [ $status -eq 0 ] && grep -q '^PASS' "$log"; then
        result=PASS
    else
        result=FAIL
        failed=$((failed + 1))
    fi
    changes=$(grep -c ': done' "$RUN/coordinator.log" 2>/dev/null || true)
    changes=${changes:-0}
    echo "    $result: $outcomes; $changes membership change(s)" >&2
    summary+=("$tag  $result  $changes change(s)  $what")
    # keep this scenario's cluster logs next to its result
    for f in "$RUN"/coordinator.log "$RUN"/router-*.log; do
        [ -e "$f" ] && cp "$f" "$RUN/$tag-$(basename "$f")"
    done
done
scripts/stop-cluster.sh >/dev/null 2>&1

echo
echo "summary:"
printf '  %s\n' "${summary[@]}"
if [ $failed -eq 0 ]; then
    echo "all passed"
else
    echo "$failed run(s) failed: see $RUN/check-<n>-<name>.log"
    exit 1
fi
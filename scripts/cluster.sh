#!/usr/bin/env bash
# Foreground local demo. Stop with Ctrl-C, then rerun to reopen existing state.
set -eu
cd "$(dirname "$0")/.."
make build
peers='a=127.0.0.1:7100,b=127.0.0.1:7110,c=127.0.0.1:7120'
pids=()
cleanup() {
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    wait || true
}
trap cleanup EXIT
trap 'exit 0' INT TERM
for id in a b c; do
    bin/shardkv -node "$id" -peers "$peers" -data "data/demo/$id" &
    pids+=("$!")
done
wait

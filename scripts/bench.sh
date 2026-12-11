#!/usr/bin/env bash
# Runs every benchmark in docs/benchmarks.md and writes JSON lines to
# bench-results/results.jsonl, then prints a Markdown summary.
#
# All nodes and the load generator run on one machine as local processes,
# each with its own data directory, with fsync on. Run it on an idle machine.
#
#   make build && ./scripts/bench.sh            # full run (~25 minutes)
#   REPEAT=1 DURATION=10s ./scripts/bench.sh    # quick look
set -euo pipefail
cd "$(dirname "$0")/.."

REPEAT=${REPEAT:-3}
DURATION=${DURATION:-30s}
CLIENTS=${CLIENTS:-64}
FAILOVER_RUNS=${FAILOVER_RUNS:-20}
OUT=${OUT:-bench-results/results.jsonl}
mkdir -p "$(dirname "$OUT")"
: > "$OUT"

bench() { # label nodes read-ratio server-args...
  local label=$1 nodes=$2 rr=$3; shift 3
  for i in $(seq "$REPEAT"); do
    echo ">>> $label (run $i/$REPEAT)" >&2
    ./bin/raftkv-bench --spawn "$nodes" --clients "$CLIENTS" --duration "$DURATION" --warmup 5s \
      --read-ratio "$rr" --server-args "$*" --label "$label" --json "$OUT" >/dev/null
  done
}

bench "3 nodes, writes"                       3 0
bench "5 nodes, writes"                       5 0
bench "3 nodes, writes, no batching"          3 0 --max-batch=1
bench "3 nodes, writes, no pipelining"        3 0 --max-inflight=1
bench "3 nodes, writes, no batching or pipelining" 3 0 --max-batch=1 --max-inflight=1
bench "3 nodes, writes, fsync off (unsafe)"   3 0 --unsafe-no-fsync
bench "3 nodes, 90% reads, ReadIndex"         3 0.9
bench "3 nodes, 90% reads, lease reads"       3 0.9 --lease-read
bench "5 nodes, 90% reads, ReadIndex"         5 0.9

for n in 3 5; do
  echo ">>> failover, $n nodes" >&2
  ./bin/raftkv-bench --spawn "$n" --mode failover --runs "$FAILOVER_RUNS" --label "failover, $n nodes" --json "$OUT" >/dev/null
done

python3 scripts/bench_summary.py "$OUT"

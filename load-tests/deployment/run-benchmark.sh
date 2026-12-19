#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"
source "$PROJECT_ROOT/load-tests/deployment/mongodb-config.sh"
source "$PROJECT_ROOT/load-tests/deployment/deploy-mongodb.sh"

# Benchmark flow. Each step lives in benchmark/ and runs in this shell, in order.
BENCH_DIR="$PROJECT_ROOT/load-tests/deployment/benchmark"
for step in 01-config 02-remote 03-cleanup 04-preflight 05-start-consumer 06-run-load 07-verify-report; do
  source "$BENCH_DIR/$step.sh"
done

# Keep the result folder readable: raw collector output and verification records move to raw/
# only after the report is final. A failed run keeps every file in place for debugging.
# PRUNE_RAW=true deletes raw/ instead of keeping it.
archive_raw_files() {
  local raw="$RESULT_DIR/raw" f
  mkdir -p "$raw"
  shopt -s nullglob
  for f in "$RESULT_DIR"/consumer-journal.log "$RESULT_DIR"/client.log "$RESULT_DIR"/client-heap.csv \
           "$RESULT_DIR"/mongodb-status.jsonl "$RESULT_DIR"/mongodb-locks.csv "$RESULT_DIR"/mongodb-disk-io.log \
           "$RESULT_DIR"/mongodb-device-chain.log "$RESULT_DIR"/mongodb-filesystem.json \
           "$RESULT_DIR"/rabbitmq-resources.log "$RESULT_DIR"/queue-policies.json \
           "$RESULT_DIR"/metrics*.log "$RESULT_DIR"/ingest-*.log "$RESULT_DIR"/ingest-log-offset-*.txt \
           "$RESULT_DIR"/expected-*.txt "$RESULT_DIR"/runtime-*.txt \
           "$RESULT_DIR"/git-sha.txt "$RESULT_DIR"/git-status.txt; do
    mv -f "$f" "$raw/"
  done
  shopt -u nullglob
  if [[ "${PRUNE_RAW:-false}" == true ]]; then rm -rf "$raw"; fi
}
archive_raw_files || echo "WARNING: could not archive raw files" >&2
echo 'Benchmark completed successfully.'

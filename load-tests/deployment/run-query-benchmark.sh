#!/usr/bin/env bash
# Usage: [TARGET_HOST=...] [RUN_SNAPSHOT=true] ./run-query-benchmark.sh START_UTC END_UTC
set -euo pipefail
source "$(dirname "$0")/cluster.env"
source "$(dirname "$0")/mongodb-config.sh"
[[ $# == 2 ]] || { echo "Usage: $0 START_UTC END_UTC" >&2; exit 2; }
start=$1
end=$2
host=${TARGET_HOST:-$EC1_IP}
: "${host:?Set TARGET_HOST or EC1_IP in the environment or cluster.local.env}"
if [[ "$host" == "$ALB_HOST" ]]; then default_port=80; else default_port=8080; fi
export TARGET_PORT=${TARGET_PORT:-$default_port}
output=${RESULT_DIR:-"$PROJECT_ROOT/load-tests/query-results/$(date +%Y%m%d_%H%M%S)-$$"}
mkdir -p "$output"
echo "Query results: $output"
summary="$output/query-status.txt"
: > "$summary"
rc=0
stage() {
  local name=$1
  shift
  if "$@" > "$output/$name.log" 2>&1; then
    echo "$name PASS" | tee -a "$summary"
  else
    local status=$?
    echo "$name FAIL exit=$status" | tee -a "$summary"
    rc=1
    return 1
  fi
}
query() {
  local args="$host $start $end $1" command
  if [[ -n "${REMOTE_QUERY_DIR:-}" ]]; then
    [[ "$REMOTE_QUERY_DIR" =~ ^/tmp/skitrak-client\.[a-zA-Z0-9]+$ ]] || return 2
    printf -v command '%q ' env "TARGET_PORT=$TARGET_PORT" /usr/bin/mvn -q -f "$REMOTE_QUERY_DIR/pom.xml" \
      compile exec:java -Dexec.mainClass=MetricsClient "-Dexec.args=$args"
    ssh -n -i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10 "$CLIENT_SSH_HOST" "$command"
  else
    mvn -q -f "$PROJECT_ROOT/consumer-v3/pom.xml" compile exec:java -Dexec.mainClass=MetricsClient "-Dexec.args=$args"
  fi
}
refresh() (
  MONGODB_URI=$(mongo_uri 127.0.0.1 27018) || exit 1
  export MONGODB_URI
  mvn -q -f "$PROJECT_ROOT/server-v2/pom.xml" compile exec:java -Dexec.mainClass=AnalyticsRefresh \
    -Dexec.args="$start $end 3600"
)
# Optimized path does not require rebuilding the old raw analytics materialization.
# Keep the original comparison workflow available via RUN_LEGACY_QUERY_COMPARISON=true.
if [[ "$REDIS_ENABLED" == true ]]; then
  stage metrics-buckets query buckets || :
  if [[ ${RUN_LEGACY_QUERY_COMPARISON:-false} != true ]]; then
    printf '%s SKIP legacy-comparison-disabled\n' metrics analytics-refresh metrics-snapshot metrics-redis >> "$summary"
    exit "$rc"
  fi
fi
stage metrics query raw || :
if [[ ${RUN_SNAPSHOT:-true} != true ]]; then
  printf '%s SKIP disabled\n' analytics-refresh metrics-snapshot metrics-redis >> "$summary"
elif stage analytics-refresh refresh; then
  stage metrics-snapshot query snapshot || :
  if [[ "$REDIS_ENABLED" == true ]]; then
    stage redis-warm query redis || :
    redis_hit() {
      query redis > "$output/redis-response.log" || return 1
      grep -Eq '"cacheStatus"[[:space:]]*:[[:space:]]*"hit"' "$output/redis-response.log"
    }
    stage metrics-redis redis_hit || :
  else
    echo 'metrics-redis SKIP disabled' >> "$summary"
  fi
else
  printf '%s SKIP refresh-failed\n' metrics-snapshot metrics-redis >> "$summary"
fi
exit "$rc"

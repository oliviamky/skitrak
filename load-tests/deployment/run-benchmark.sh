#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"
source "$PROJECT_ROOT/load-tests/deployment/mongodb-config.sh"
source "$PROJECT_ROOT/load-tests/deployment/deploy-mongodb.sh"

CLIENT_THREADS="${CLIENT_THREADS:-256}"
CONSUMER_THREADS="${CONSUMER_THREADS:-10}"
PREFETCH_COUNT="${PREFETCH_COUNT:-1000}"
CHANNEL_POOL_SIZE="${CHANNEL_POOL_SIZE:-128}"
BATCH_ACK_SIZE="${BATCH_ACK_SIZE:-50}"
DB_BATCH_SIZE="${DB_BATCH_SIZE:-1000}"
DB_FLUSH_MS="${DB_FLUSH_MS:-500}"
DB_WRITER_THREADS="${DB_WRITER_THREADS:-4}"
REDIS_PROJECTION_THREADS="${REDIS_PROJECTION_THREADS:-2}"
MONGO_MAX_POOL_SIZE="${MONGO_MAX_POOL_SIZE:-10}"
DYNAMIC_SCALING="${DYNAMIC_SCALING:-false}"
TOTAL_SWIPES="${TOTAL_SWIPES:-500000}"

CLIENT_LOCATION="${CLIENT_LOCATION:-remote}"
CLIENT_REMOTE_DIR=''

TARGET_HOST="${TARGET_HOST:-${ALB_HOST:-$EC1_IP}}"
: "${TARGET_HOST:?Set TARGET_HOST, ALB_HOST or EC1_IP before starting the benchmark}"

if [[ "$TARGET_HOST" == "$ALB_HOST" ]]; then
    TARGET_PORT="${TARGET_PORT:-80}"
else
    TARGET_PORT="${TARGET_PORT:-8080}"
fi

[[ "$CLIENT_LOCATION" == local || \
   "$CLIENT_LOCATION" == remote ]] || exit 2

TARGET_RPS="${TARGET_RPS:-0}"
POST_RATE_LIMIT="${POST_RATE_LIMIT:-0}"
OVERLOAD_ENABLED="${OVERLOAD_ENABLED:-true}"
OVERLOAD_GLOBAL_RPS="${OVERLOAD_GLOBAL_RPS:-10727}"
OVERLOAD_POLL_SECONDS="${OVERLOAD_POLL_SECONDS:-2}"
# This deployment is a disposable benchmark environment. Override with RESET_DB=false to preserve data.
RESET_DB="${RESET_DB:-true}"
DEPLOY_REDIS="${DEPLOY_REDIS:-$REDIS_ENABLED}"
RUN_SNAPSHOT="${RUN_SNAPSHOT:-false}"

export TOTAL_SWIPES TARGET_RPS TARGET_PORT
EXPECTED="$TOTAL_SWIPES"

cd "$PROJECT_ROOT/consumer-v3"

SERVICE="${SERVICE:-skitrak-consumer.service}"
RESULT_ROOT="${RESULT_ROOT:-$PROJECT_ROOT/load-tests/benchmark-results}"
SAMPLE_SEC="${SAMPLE_SEC:-5}"
MAX_DRAIN_SEC="${MAX_DRAIN_SEC:-240}"
ZERO_SAMPLES="${ZERO_SAMPLES:-3}"

RUN_ID="$(date +%Y%m%d_%H%M%S)"
RESULT_DIR="$RESULT_ROOT/$RUN_ID"
mkdir -p "$RESULT_ROOT"
mkdir "$RESULT_DIR"  # Refuse to overwrite an existing run.
cat > "$RESULT_DIR/config.txt" <<EOF
CLIENT_THREADS=$CLIENT_THREADS
CONSUMER_THREADS=$CONSUMER_THREADS
PREFETCH_COUNT=$PREFETCH_COUNT
CHANNEL_POOL_SIZE=$CHANNEL_POOL_SIZE
BATCH_ACK_SIZE=$BATCH_ACK_SIZE
DB_BATCH_SIZE=$DB_BATCH_SIZE
DB_FLUSH_MS=$DB_FLUSH_MS
DB_WRITER_THREADS=$DB_WRITER_THREADS
REDIS_PROJECTION_THREADS=$REDIS_PROJECTION_THREADS
MONGO_MAX_POOL_SIZE=$MONGO_MAX_POOL_SIZE
DYNAMIC_SCALING=$DYNAMIC_SCALING
TOTAL_SWIPES=$TOTAL_SWIPES
TARGET_RPS=$TARGET_RPS
POST_RATE_LIMIT=$POST_RATE_LIMIT
OVERLOAD_ENABLED=$OVERLOAD_ENABLED
OVERLOAD_GLOBAL_RPS=$([[ "$OVERLOAD_ENABLED" == true ]] && echo "$OVERLOAD_GLOBAL_RPS" || echo "DISABLED")
OVERLOAD_POLL_SECONDS=$([[ "$OVERLOAD_ENABLED" == true ]] && echo "$OVERLOAD_POLL_SECONDS" || echo "DISABLED")
OVERLOAD_INGEST_COUNT=${#SERVERS[@]}
OVERLOAD_METRICS_URL=${OVERLOAD_METRICS_URL:-}
TARGET_HOST=$TARGET_HOST
TARGET_PORT=$TARGET_PORT
CLIENT_LOCATION=$CLIENT_LOCATION
CLIENT_INSTANCE=$EC7_IP
INGEST_COUNT=${#SERVERS[@]}
INGEST_SERVERS=${SERVERS[*]}
RESET_DB=$RESET_DB
REDIS_ENABLED=$REDIS_ENABLED
DEPLOY_REDIS=$DEPLOY_REDIS
RUN_SNAPSHOT=$RUN_SNAPSHOT
EOF

printf 'Benchmark target %s:%s | swipes=%s | client threads=%s | client location=%s | reset DB=%s\n' \
  "$TARGET_HOST" "$TARGET_PORT" "$TOTAL_SWIPES" "$CLIENT_THREADS" "$CLIENT_LOCATION" "$RESET_DB"
if [[ "$RESET_DB" == true ]]; then
  printf 'WARNING: Benchmark data will be reset before load. Use RESET_DB=false to preserve existing data.\n' >&2
fi
CLIENT_LOG="$RESULT_DIR/client.log"
QUEUE_CSV="$RESULT_DIR/queue-depth.csv"
REPORT="$RESULT_DIR/report.txt"
CONSUMER_JOURNAL="$RESULT_DIR/consumer-journal.log"
SUMMARY_FILE="$RESULT_DIR/consumer-summary.log"
SSH_OPTS=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=10 -o ServerAliveCountMax=3)
source "$PROJECT_ROOT/load-tests/deployment/monitor-benchmark.sh"

ssh_consumer() { ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" "$@"; }
ssh_broker() { ssh "${SSH_OPTS[@]}" "$RABBIT_HOST" "$@"; }
ssh_client() {
    ssh "${SSH_OPTS[@]}" "$SSH_USER@$EC7_IP" "$@"
}

verify_redis_readiness() {
  [[ "$REDIS_ENABLED" == true ]] || return 0
  local journal=$1
  grep -Fq 'REDIS_STARTUP_READY namespace=' "$journal" ||
    fail_run 'Redis projection readiness missing in current consumer invocation'
  if grep -Eq 'REDIS_STARTUP_(DEGRADED|UNAVAILABLE|REBUILD_INCOMPLETE)|REDIS_BUCKETS_(INVALID|UNAVAILABLE)' "$journal"; then
    fail_run 'Redis projection degraded in current consumer invocation'
  fi
}

apply_tuning() {
  local host="$1"
  local service="$2"
  shift 2

  local dir="/etc/systemd/system/$service.d"

  {
    printf '[Service]\n'
    printf 'Environment="%s"\n' "$@"
  } | ssh "${SSH_OPTS[@]}" "$host" "sudo -n mkdir -p '$dir' && sudo -n tee '$dir/90-tuning.conf' >/dev/null &&
     sudo -n systemctl daemon-reload"
}

# Sum ready/unacked for all ten resort queues and all ten DLQs.
read_queues() {
  ssh_broker 'sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged' | \
    awk '
      $1 ~ /^resort\.(10|[1-9])$/ {
        if ($2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ || seen[$1]++) bad=1
        if ($2 > largest) largest=$2; ready += $2; unacked += $3; resorts++
      }
      $1 ~ /^resort\.(10|[1-9])\.dlq$/ {
        if ($2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ || seen[$1]++) bad=1
        dead += $2 + $3; dlqs++
      }
      END {
        if (bad || resorts != 10 || dlqs != 10) {
          printf "ERROR: invalid queue data: expected 10 resorts + 10 DLQs, found %d + %d\n", resorts, dlqs > "/dev/stderr"
          exit 1
        }
        printf "%d %d %d %d\n", ready, unacked, dead, largest
      }'
}

get_invocation_id() {
  ssh_consumer "systemctl show -p InvocationID --value '$SERVICE'" | tr -d '\r\n'
}

assert_same_invocation() {
  local current
  current=$(get_invocation_id) || return 1
  if [[ "$current" != "$INVOCATION_ID" ]]; then
    echo 'ERROR: Consumer JVM changed during benchmark; refusing reset.' >&2
    return 1
  fi
  ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'"
}

read_journal() {
  ssh_consumer "sudo -n journalctl --no-pager -o cat _SYSTEMD_INVOCATION_ID=$INVOCATION_ID"
}

# Select the latest completed timing block, never a partial one.
# Require all event counts to match this benchmark before allowing reset.
find_completed_summary() {
  awk -v expected="$EXPECTED" '
    /TIMING_SUMMARY_STARTED/ {
      active=1; stats=""; block=$0 ORS; next
    }
    active {
      block=block $0 ORS
      if ($0 ~ /CONSUMER_(FINAL|INCOMPLETE)_STATS /) stats=$0
      if ($0 ~ /TIMING_SUMMARY_COMPLETED/) {
        pattern="received=" expected " consumed=" expected           " processed=" expected " aggregationFailures=0$"
        result=(stats ~ pattern ? block : "")
        active=0
      }
    }
    END { if (result != "") printf "%s", result }
  '
}

RESTART_NEEDED=0
CLIENT_PID=''
FAIL_REASON=''
LOAD_STARTED=false
REMOTE_ATTEMPTED=false
CLIENT_CSVS=(warmup_metric.csv main_metrics.csv throughput_10s.csv)
LOCK_HELD=false
KEEP_LOCK=false
DB_RESET_SAFE=true
RESET_RC=0
STOPPED_INGEST=()
RESOURCE="$RESULT_DIR/resource-metrics.log"
touch "$RESOURCE" "$CLIENT_LOG" "$CONSUMER_JOURNAL" "$REPORT" "$RESULT_DIR/failure-reason.txt"
fail_run() { FAIL_REASON=$*; echo "ERROR: $*" >&2; exit 1; }
stop_client() {
  if [[ -n "$CLIENT_PID" ]]; then
    kill "$CLIENT_PID" 2>/dev/null || :
    for ((k=0;k<5;k++)); do kill -0 "$CLIENT_PID" 2>/dev/null || break; sleep 1; done
    kill -KILL "$CLIENT_PID" 2>/dev/null || :
    wait "$CLIENT_PID" 2>/dev/null || :
    CLIENT_PID=''
  fi
  if [[ "$REMOTE_ATTEMPTED" == true ]]; then
    ssh_client "state=\$(systemctl show -p LoadState --value skitrak-client-$RUN_ID.service) || exit 1;
      if [ \"\$state\" != not-found ]; then sudo -n systemctl stop skitrak-client-$RUN_ID.service; fi" || {
      echo "WARNING: unable to confirm remote client stop" >> "$REPORT"
      return 1
    }
  fi
  return 0
}
restore_stopped_services() {
  local ip invocation logs i healthy
  if (( RESTART_NEEDED )); then
    ssh_consumer "sudo -n systemctl start '$SERVICE'" || return 1
    invocation=$(get_invocation_id) || return 1
    [[ "$invocation" =~ ^[0-9a-fA-F]{32}$ ]] || return 1
    local recovery_timeout="${CONSUMER_RECOVERY_TIMEOUT_SEC:-1800}"
    local recovery_attempts=$((recovery_timeout / 2))
    for ((i=0; i<recovery_attempts; i++)); do
      logs=$(ssh_consumer "sudo -n journalctl --no-pager -o cat _SYSTEMD_INVOCATION_ID=$invocation") || return 1
      if [[ "$logs" == *"ConsumerPool started:"* ]] &&
         ssh_consumer "systemctl is-active --quiet '$SERVICE'" &&
         [[ "$(get_invocation_id)" == "$invocation" ]]; then
        break
      fi
      sleep 2
    done
    (( i < recovery_attempts )) || return 1
  fi

  for ip in "${STOPPED_INGEST[@]+"${STOPPED_INGEST[@]}"}"; do
    ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" 'sudo -n systemctl start skitrak-tomcat.service' || return 1
    healthy=false
    for ((i=0; i<30; i++)); do
      if curl -fsS --max-time 5 "http://$ip:8080/ski-servlet/health" >/dev/null &&
         ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" 'systemctl is-active --quiet skitrak-tomcat.service'; then
        healthy=true
        break
      fi
      sleep 2
    done
    [[ "$healthy" == true ]] || return 1
  done
  return 0
}

cleanup() {
  local rc=$? zeros=0 until_sec csv available copied=true
  trap - EXIT ERR
  trap '' INT TERM
  set +e
  if (( rc != 0 )); then
    if ! stop_client; then
      KEEP_LOCK=true
      echo "WARNING: Remote client stop unconfirmed; benchmark lock retained." >> "$REPORT"
    fi
    if [[ "$LOAD_STARTED" == true ]]; then
      until_sec=$((SECONDS + MAX_DRAIN_SEC))
      while (( SECONDS <= until_sec )); do
        record_queues || break
        if (( ready == 0 && unacked == 0 && dead == 0 )); then zeros=$((zeros+1)); else zeros=0; fi
        (( zeros >= ZERO_SAMPLES )) && break
        sleep "$SAMPLE_SEC"
      done
      echo "Failure drain: consecutive empty samples=$zeros; required=$ZERO_SAMPLES" >> "$REPORT"
      if (( zeros < ZERO_SAMPLES )); then
        KEEP_LOCK=true
      fi
    fi
    if [[ -n "${INVOCATION_ID:-}" ]]; then
      read_journal > "$CONSUMER_JOURNAL.tmp" && mv "$CONSUMER_JOURNAL.tmp" "$CONSUMER_JOURNAL"
    elif [[ "$LOCK_HELD" == true ]]; then
      ssh_consumer "sudo -n journalctl -u '$SERVICE' -n 150 --no-pager" > "$CONSUMER_JOURNAL"
    fi
    if [[ -z "$FAIL_REASON" ]]; then
      FAIL_REASON=$(tail -1 "$RESULT_DIR/benchmark-errors.log" 2>/dev/null)
    fi
    echo "${FAIL_REASON:-Benchmark exited with status $rc; see benchmark-errors.log}" > "$RESULT_DIR/failure-reason.txt"
    echo "Overall result: FAIL (exit $rc): $(cat "$RESULT_DIR/failure-reason.txt")" >> "$REPORT"
  fi
  if ! finish_monitoring; then
    echo "Monitoring incomplete, see monitor.log and benchmark-errors.log" >> "$REPORT"
    rc=1
  fi
  if [[ "$CLIENT_REMOTE_DIR" =~ ^/tmp/skitrak-client\.[a-zA-Z0-9]+$ && "$KEEP_LOCK" == false ]]; then
    # A failed client can still have a complete warmup or partial main CSV.
    if (( rc != 0 )) && [[ "$REMOTE_ATTEMPTED" == true ]]; then
      for csv in "${CLIENT_CSVS[@]}"; do
        available=$(ssh_client "if test -f '$CLIENT_REMOTE_DIR/$csv'; then echo yes; fi") || copied=false
        if [[ "$available" == yes ]]; then
          scp "${SSH_OPTS[@]}" "$CLIENT_SSH_HOST:$CLIENT_REMOTE_DIR/$csv" "$RESULT_DIR/$csv" || copied=false
        fi
      done
    fi
    if [[ "$copied" == true ]]; then
      ssh_client "rm -rf -- '$CLIENT_REMOTE_DIR'" || copied=false
    fi
    [[ "$copied" == true ]] || echo "Temporary client directory retained: $CLIENT_REMOTE_DIR" >> "$REPORT"
  elif [[ -n "$CLIENT_REMOTE_DIR" && "$KEEP_LOCK" == true ]]; then
    echo "Temporary client directory retained: $CLIENT_REMOTE_DIR" >> "$REPORT"
  fi
  if [[ "$DB_RESET_SAFE" == false && "$KEEP_LOCK" == false && "$RESET_RC" == 1 ]] &&
     grep -Fq 'MongoNetworkTimeoutError' "$RESULT_DIR/db-reset.log" &&
     verify_benchmark_reset >> "$RESULT_DIR/db-reset.log" 2>&1 &&
     record_queues &&
     (( ready == 0 && unacked == 0 && dead == 0 )); then
    DB_RESET_SAFE=true
    echo "Reset verified after timeout; restoring services. Failed run remains failed." >> "$REPORT"
  fi

  if [[ "$DB_RESET_SAFE" != true ]]; then
    KEEP_LOCK=true
    rc=1
    echo "ERROR: Database reset incomplete. Writers remain stopped." >> "$REPORT"
  elif [[ "$KEEP_LOCK" == false ]]; then
    if ! restore_stopped_services; then
      KEEP_LOCK=true
      rc=1
      echo "ERROR: Service recovery failed; benchmark lock retained." >> "$REPORT"
    fi
  fi
  if [[ "$LOCK_HELD" == true && "$KEEP_LOCK" == false ]]; then
    ssh_consumer 'rmdir /tmp/skitrak-benchmark.lock' || rc=1
  fi
  if (( rc != 0 )) && [[ ! -s "$RESULT_DIR/failure-reason.txt" ]]; then
    echo "Cleanup failed; check benchmark-errors.log" > "$RESULT_DIR/failure-reason.txt"
    echo "Overall result: FAIL during cleanup" >> "$REPORT"
  fi
  if (( rc != 0 )); then
    cat "$RESULT_DIR/failure-reason.txt"
    printf 'Report saved to %s\n' "$REPORT"
  fi
  exit "$rc"
}
trap cleanup EXIT
trap 'FAIL_REASON="Interrupted"; exit 130' INT
trap 'FAIL_REASON="Terminated"; exit 143' TERM

exec 2>> "$RESULT_DIR/benchmark-errors.log"
trap 'FAIL_REASON="${FAIL_REASON:-Command failed at line $LINENO}"' ERR
printf 'timestamp,ready,unacked,dlq\n' > "$QUEUE_CSV"
record_queues() {
  local status
  status=$(read_queues) || return 1
  read -r ready unacked dead largest <<< "$status"
  printf '%s,%s,%s,%s\n' "$(date +%Y-%m-%dT%H:%M:%S%z)" "$ready" "$unacked" "$dead" >> "$QUEUE_CSV"
}

for value in "$CLIENT_THREADS" "$CONSUMER_THREADS" \
             "$PREFETCH_COUNT" "$CHANNEL_POOL_SIZE" \
             "$BATCH_ACK_SIZE" "$DB_BATCH_SIZE" \
             "$DB_FLUSH_MS" "$DB_WRITER_THREADS" "$MONGO_MAX_POOL_SIZE" \
             "$TOTAL_SWIPES"; do
  [[ "$value" =~ ^[1-9][0-9]*$ ]] || {
    echo "Invalid numeric tuning parameter: $value" >&2
    exit 2
  }
done

[[ "$TARGET_RPS" =~ ^(0|[1-9][0-9]*)$ &&
   "$POST_RATE_LIMIT" =~ ^(0|[1-9][0-9]*)$ ]] || exit 2

[[ "$OVERLOAD_ENABLED" == true || "$OVERLOAD_ENABLED" == false ]] || exit 2
[[ "$OVERLOAD_GLOBAL_RPS" =~ ^[1-9][0-9]{0,9}$ ]] && (( OVERLOAD_GLOBAL_RPS <= 2147483647 )) || exit 2
[[ "$OVERLOAD_POLL_SECONDS" =~ ^[1-9][0-9]?$ ]] && (( OVERLOAD_POLL_SECONDS <= 30 )) || exit 2
if [[ "$OVERLOAD_ENABLED" == true ]]; then
  [[ -n "${OVERLOAD_METRICS_URL:-}" ]] || { echo "ERROR: OVERLOAD_METRICS_URL is missing" >&2; exit 2; }
  (( POST_RATE_LIMIT == 0 )) || { echo "ERROR: Disable fixed POST_RATE_LIMIT" >&2; exit 2; }
fi
(( TARGET_RPS <= 1000000000 && POST_RATE_LIMIT <= 1000000000 )) || exit 2

[[ "$DYNAMIC_SCALING" == true || "$DYNAMIC_SCALING" == false ]] || exit 2
[[ "$RESET_DB" == true || "$RESET_DB" == false ]] || exit 2

[[ "$REDIS_ENABLED" == true || "$REDIS_ENABLED" == false ]] || exit 2
[[ "$REDIS_PROJECTION_THREADS" =~ ^[0-9]+$ ]] && (( REDIS_PROJECTION_THREADS >= 1 && REDIS_PROJECTION_THREADS <= 16 )) || {
    echo "ERROR: REDIS_PROJECTION_THREADS must be 1-16" >&2; exit 2; }
[[ "$DEPLOY_REDIS" == true || "$DEPLOY_REDIS" == false ]] || exit 2

if [[ "$DEPLOY_REDIS" == true && "$REDIS_ENABLED" == false ]]; then
    echo "ERROR: DEPLOY_REDIS=true requires REDIS_ENABLED=true" >&2
    exit 2
fi

(( CONSUMER_THREADS >= 10 )) || exit 2
(( PREFETCH_COUNT <= 65535 )) || exit 2
(( TOTAL_SWIPES > 32000 )) || exit 2
(( CLIENT_THREADS <= TOTAL_SWIPES - 32000 )) || exit 2

if (( BATCH_ACK_SIZE > PREFETCH_COUNT || DB_BATCH_SIZE > 5000 || DB_BATCH_SIZE > 10 * PREFETCH_COUNT ||
      DB_FLUSH_MS > 1000 || DB_WRITER_THREADS > 16 || DB_WRITER_THREADS > MONGO_MAX_POOL_SIZE )); then
  echo "Invalid A3 batch/prefetch settings." >&2
  exit 2
fi
[[ "$EXPECTED" =~ ^[1-9][0-9]*$ ]] || { echo 'EXPECTED must be a positive integer' >&2; exit 2; }
[[ "$SAMPLE_SEC" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ "$MAX_DRAIN_SEC" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ "$ZERO_SAMPLES" =~ ^[1-9][0-9]*$ ]] || exit 2
[[ -r "$SSH_KEY" ]] || { echo "Cannot read SSH_KEY: $SSH_KEY" >&2; exit 2; }
mongo_uri >/dev/null


# Synchronize the Mac clock before recording timestamps or starting the test.
echo "Synchronizing Mac clock with time.apple.com..."
sudo -n sntp -sS time.apple.com || echo "Clock sync unavailable, checking offset only" >&2
sntp time.apple.com

MIN_MONGO_FREE_KIB=${MIN_MONGO_FREE_KIB:-1048576}
MONGO_DATA_PATH=${MONGO_DATA_PATH:-/var/lib/mongo}
[[ "$MIN_MONGO_FREE_KIB" =~ ^[1-9][0-9]*$ &&
   "$MONGO_DATA_PATH" =~ ^/[a-zA-Z0-9_./-]+$ ]] || fail_run "Invalid queue or disk threshold"
printf 'MIN_MONGO_FREE_KIB=%s\n' "$MIN_MONGO_FREE_KIB" >> "$RESULT_DIR/config.txt"
ssh_consumer 'mkdir /tmp/skitrak-benchmark.lock' || fail_run 'Cannot acquire cluster benchmark lock'
LOCK_HELD=true

# Preflight: avoid inadvertently mixing old data or old run's memory counters.
echo "Run ID: $RUN_ID"
echo "Saving artifacts: $RESULT_DIR"
monitor_preflight
if [[ "$CLIENT_LOCATION" == remote ]]; then
    echo "Checking remote client..."
    # Run this checkout's instrumented client without overwriting the remote working tree.
    CLIENT_REMOTE_DIR=$(ssh_client 'mktemp -d /tmp/skitrak-client.XXXXXXXX')
    [[ $CLIENT_REMOTE_DIR =~ ^/tmp/skitrak-client\.[a-zA-Z0-9]+$ ]] || fail_run "Invalid client directory"
    COPYFILE_DISABLE=1 tar -cf - pom.xml src/main | ssh_client "tar -xf - -C '$CLIENT_REMOTE_DIR'"

    ssh_client "
        command -v java || {
            echo 'ERROR: Java not installed' >&2
            exit 1
        }

        command -v mvn || {
            echo 'ERROR: Maven not installed' >&2
            exit 1
        }

        test -f '$CLIENT_REMOTE_DIR/pom.xml' || {
            echo 'ERROR: Client pom.xml missing' >&2
            exit 1
        }

        echo 'Remote client environment: PASS'
    " || fail_run "Remote client environment check failed"

    remote_ready=false
    for ((attempt=1; attempt<=5; attempt++)); do
        echo "ALB health check: attempt $attempt/5"
        if ssh_client "
            curl -fsS --connect-timeout 5 --max-time 10 \
                'http://$TARGET_HOST:$TARGET_PORT/ski-servlet/health'
        "; then
            echo
            remote_ready=true
            break
        fi

        echo "WARNING: Remote health check attempt $attempt failed"
        if (( attempt < 5 )); then
            sleep 3
        fi
    done

    [[ "$remote_ready" == true ]] ||
        fail_run "Remote client cannot reach target after 5 attempts"
    echo "Remote client preflight: PASS"
fi
if [[ "$RESET_DB" == false ]]; then
    ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'" || {
        echo 'ERROR: Consumer service is not running' >&2
        exit 1
    }
else
    ssh_consumer "sudo -n systemctl show '$SERVICE' -p LoadState --value | grep -qx loaded" || {
        echo 'ERROR: Consumer service is not loaded or cannot be queried' >&2
        exit 1
    }
fi
queue_status=$(read_queues)
read -r initial_ready initial_unacked initial_dead largest <<< "$queue_status"
if [[ "$OVERLOAD_ENABLED" == true ]]; then
  echo "Checking RabbitMQ metrics from ingest servers..."
  printf -v metrics_url_quoted '%q' "$OVERLOAD_METRICS_URL"
  for ip in "${SERVERS[@]}"; do
    metrics_file="$RESULT_DIR/metrics-preflight-$ip.txt"
    ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" "curl -fsS --max-time 5 $metrics_url_quoted" > "$metrics_file" ||
      fail_run "Metrics endpoint unreachable from $ip"

    awk '
      /^rabbitmq_detailed_queue_(messages_ready|messages_unacked|consumers)\{/ &&
      /[{,][[:space:]]*vhost="\/"/ && match($0, /[{,][[:space:]]*queue="resort\.(10|[1-9])"/) {
        q=substr($0, RSTART, RLENGTH)
        sub(/^.*queue=/, "", q)
        metric=$1
        sub(/\{.*/, "", metric)
        seen[metric SUBSEP q]=1
      }
      END {
        for (k in seen) n++
        exit(n != 30)
      }
    ' "$metrics_file" || fail_run "Incomplete RabbitMQ queue metrics from $ip"
    echo "Metrics preflight passed: $ip"
  done
fi
if [[ "$DEPLOY_REDIS" == true ]]; then
    echo "Preparing Redis infrastructure..."

    bash "$PROJECT_ROOT/load-tests/deployment/deploy-redis.sh" \
        | tee "$RESULT_DIR/redis-deploy.log"
fi

if [[ "$REDIS_ENABLED" == true ]]; then
    ssh "${SSH_OPTS[@]}" "$REDIS_SSH_HOST" "bash -s -- '$REDIS_PRIVATE_IP' '$REDIS_PORT'" <<'REDIS_CHECK' ||
set -eu
export REDISCLI_AUTH
REDISCLI_AUTH=$(cat "$HOME/skitrak-redis/password")
[[ "$(timeout 3 redis6-cli --raw -h "$1" -p "$2" PING)" == PONG ]]
REDIS_CHECK
        fail_run "Redis availability preflight failed before benchmark setup"
    for ip in "${SERVERS[@]}" "$EC2_IP"; do
        ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" "timeout 3 bash -c 'exec 3<>/dev/tcp/$REDIS_PRIVATE_IP/$REDIS_PORT'" ||
            fail_run "Cannot reach Redis at $REDIS_PRIVATE_IP:$REDIS_PORT from $ip"
    done
fi

if (( initial_ready != 0 || initial_unacked != 0 || initial_dead != 0 )); then
  echo "ERROR: queues not clean at start: ready=$initial_ready unacked=$initial_unacked dlq=$initial_dead" >&2
  echo 'Investigate existing messages; this script will not purge queues.' >&2
  exit 1
fi

if [[ "$RESET_DB" == true ]]; then
    echo "Checking MongoDB maintenance prerequisites..."

    ssh "${SSH_OPTS[@]}" "$MONGO_HOST" \
      'command -v flock >/dev/null &&
       command -v mongosh >/dev/null &&
       systemctl is-active --quiet mongod' || {
        fail_run 'MongoDB maintenance preflight failed'
    }

    echo "Stopping Consumer before database reset..."

  for ip in "${SERVERS[@]}"; do
    STOPPED_INGEST+=("$ip")
    ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" 'sudo -n systemctl stop skitrak-tomcat.service' || {
      KEEP_LOCK=true
      fail_run "Cannot confirm ingest stop: $ip"
    }
  done
  RESTART_NEEDED=1
  ssh_consumer "sudo -n systemctl stop '$SERVICE'" || {
    KEEP_LOCK=true
    fail_run 'Cannot confirm Consumer stop'
  }

  queue_status=$(read_queues)
  read -r ready unacked dead largest <<< "$queue_status"

  if (( ready != 0 || unacked != 0 || dead != 0 )); then
    echo "ERROR: Queues changed before reset." >&2
    exit 1
  fi

  DB_RESET_SAFE=false
  if reset_benchmark_db > "$RESULT_DIR/db-reset.log" 2>&1; then
    DB_RESET_SAFE=true
    cat "$RESULT_DIR/db-reset.log"
  else
    RESET_RC=$?
    cat "$RESULT_DIR/db-reset.log" >&2
    fail_run "Database reset failed (exit $RESET_RC)"
  fi
else
  verify_compact_db || fail_run "Compact MongoDB schema not ready"
fi
configure_benchmark_db

# Stage the files and drop-ins that systemd will use at the next start.
echo "Applying Consumer tuning parameters..."

consumer_tuning=(
  "CONSUMER_THREADS=$CONSUMER_THREADS" "PREFETCH_COUNT=$PREFETCH_COUNT"
  "DYNAMIC_SCALING=$DYNAMIC_SCALING" "BATCH_ACK_SIZE=$BATCH_ACK_SIZE" "DB_BATCH_SIZE=$DB_BATCH_SIZE"
  "DB_FLUSH_MS=$DB_FLUSH_MS" "DB_WRITER_THREADS=$DB_WRITER_THREADS" "EXPECTED_SWIPES=$EXPECTED"
  "REDIS_BUCKETS_ENABLED=$REDIS_ENABLED" "REDIS_PROJECTION_THREADS=$REDIS_PROJECTION_THREADS"
)
apply_tuning "$CONSUMER_HOST" "$SERVICE" "${consumer_tuning[@]}"

echo "Applying ingest server tuning parameters..."

ingest_tuning=(
  "OVERLOAD_ENABLED=$OVERLOAD_ENABLED" "OVERLOAD_GLOBAL_RPS=$OVERLOAD_GLOBAL_RPS"
  "OVERLOAD_POLL_SECONDS=$OVERLOAD_POLL_SECONDS" "OVERLOAD_INGEST_COUNT=${#SERVERS[@]}"
  "OVERLOAD_METRICS_URL=${OVERLOAD_METRICS_URL:-}"
  "CHANNEL_POOL_SIZE=$CHANNEL_POOL_SIZE" "POST_RATE_LIMIT=$POST_RATE_LIMIT" "REDIS_BUCKETS_ENABLED=$REDIS_ENABLED"
)
for IP in "${SERVERS[@]}"; do
  apply_tuning "$SSH_USER@$IP" "$INGEST_UNIT" "${ingest_tuning[@]}"

  ssh "${SSH_OPTS[@]}" "${SSH_USER}@${IP}" "sudo -n systemctl restart skitrak-tomcat.service"

  healthy=false
  for ((i=0; i<30; i++)); do
    if curl -fsS --max-time 5 "http://$IP:8080/ski-servlet/health" >/dev/null; then
      healthy=true
      break
    fi
    sleep 2
  done

  verify_tuning "$SSH_USER@$IP" "$INGEST_UNIT" "$IP" /opt/tomcat9/webapps/ski-servlet.war "${ingest_tuning[@]}"
  [[ "$healthy" == true ]] || {
    echo "ERROR: Server $IP is not healthy" >&2
    exit 1
  }
  if [[ "$REDIS_ENABLED" == true ]]; then
    status=$(curl -sS --head --max-time 5 -o /dev/null -w '%{http_code}' \
        "http://$IP:8080/ski-servlet/metrics?readiness=redis") || fail_run "Redis readiness request failed on $IP"
    [[ $status == 204 ]] || fail_run "Ingest Jedis readiness failed on $IP (HTTP $status)"
  fi
done

STOPPED_INGEST=()
RESTART_NEEDED=1

echo 'Restarting Consumer for a fresh measurement baseline...'

ssh_consumer "sudo -n systemctl restart '$SERVICE'" || {
    KEEP_LOCK=true
    fail_run 'Cannot confirm Consumer restart'
}

ssh_consumer "sudo -n systemctl is-active --quiet '$SERVICE'"

INVOCATION_ID=$(get_invocation_id)
[[ "$INVOCATION_ID" =~ ^[0-9a-fA-F]{32}$ ]] || {
  echo "ERROR: invalid Consumer InvocationID: $INVOCATION_ID" >&2; exit 1;
}
# Type=simple being active does not mean all ten consumers are registered.
startup_ready=false
startup_timeout=${CONSUMER_STARTUP_TIMEOUT_SEC:-60}
if [[ "$RESET_DB" == false ]]; then startup_timeout=${CONSUMER_STARTUP_TIMEOUT_SEC:-1800}; fi
[[ "$startup_timeout" =~ ^[1-9][0-9]*$ ]] || exit 2
for ((i=0; i<startup_timeout/2; i++)); do
  assert_same_invocation
  startup_logs=$(read_journal)
  if grep -q 'ConsumerPool started:' <<< "$startup_logs"; then
    startup_ready=true
    break
  fi
  sleep 2
done
if [[ "$startup_ready" != true ]]; then
  echo 'ERROR: Consumer startup not confirmed.' >&2
  exit 1
fi
record_queues
startup_line=$(grep 'ConsumerPool started:' <<< "$startup_logs" | tail -1)

echo "$startup_line"

if [[ "$startup_line" != *"maxThreads=$CONSUMER_THREADS,"* ||
      "$startup_line" != *"prefetch=$PREFETCH_COUNT,"* ||
      "$startup_line" != *"batchAckSize=$BATCH_ACK_SIZE" ||
      "$startup_line" != *"dynamicScaling=$DYNAMIC_SCALING,"* ]]; then
  echo "ERROR: Consumer tuning parameters do not match." >&2
  exit 1
fi

if ! grep -Fq "DB_WRITER_CONFIG batchSize=$DB_BATCH_SIZE flushMs=$DB_FLUSH_MS writerThreads=$DB_WRITER_THREADS" <<< "$startup_logs"; then
  echo 'ERROR: DB writer tuning parameters do not match.' >&2
  exit 1
fi
if [[ "$REDIS_ENABLED" == true ]] && ! grep -Fq "REDIS_PROJECTION_CONFIG threads=$REDIS_PROJECTION_THREADS" <<< "$startup_logs"; then
  echo 'ERROR: Redis projection thread count does not match.' >&2
  exit 1
fi
RESTART_NEEDED=0

verify_tuning "$CONSUMER_HOST" "$SERVICE" consumer /home/ec2-user/skitrak/ski-consumer-1.0-SNAPSHOT.jar \
  "${consumer_tuning[@]}"
grep -Fq "DB_WRITER_SAMPLE " <<< "$startup_logs" || fail_run "Consumer missing DB sampler"
mongo_before=$(count_day_one)
[[ "$mongo_before" =~ ^[0-9]+$ ]] || fail_run 'Invalid initial MongoDB count'
if [[ "$RESET_DB" == true && "$mongo_before" != 0 ]]; then fail_run 'Day 1 changed after reset'; fi
echo "MongoDB day 1 before load: $mongo_before" >> "$REPORT"
disk_sample() {
  local free
  free=$(ssh "${SSH_OPTS[@]}" "$MONGO_HOST" "set -o pipefail; df -Pk '$MONGO_DATA_PATH' | awk 'END {print \$4}'") || return 1
  [[ "$free" =~ ^[0-9]+$ ]] || return 1
  echo "$(date -u +%FT%TZ) mongo_free_KiB=$free ready=$ready unacked=$unacked dlq=$dead largest_resort_ready=$largest" >> "$RESOURCE"
  (( free >= MIN_MONGO_FREE_KIB ))
}
if [[ "$OVERLOAD_ENABLED" == true ]]; then
  echo 'Allowing pressure monitors to initialize...'
  sleep $((OVERLOAD_POLL_SECONDS * 3 + 2))
fi
disk_sample || fail_run 'MongoDB disk below threshold or unavailable'
record_queues || fail_run 'Pre-load queue check failed'
if (( ready != 0 || unacked != 0 || dead != 0 )); then
  fail_run 'Queues are not empty before launching client'
fi
producer_snapshot before || fail_run "Cannot read publisher counters, check deployed WAR"
start_monitoring
if [[ "$REDIS_ENABLED" == true ]]; then
  assert_same_invocation
  read_journal > "$CONSUMER_JOURNAL"
  verify_redis_readiness "$CONSUMER_JOURNAL"
fi
LOAD_STARTED=true
echo 'Launching benchmark client...'
METRICS_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
printf 'METRICS_START=%s\n' "$METRICS_START" >> "$RESULT_DIR/config.txt"


if [[ "$CLIENT_LOCATION" == remote ]]; then

    REMOTE_ATTEMPTED=true
    ssh_client "
        cd '$CLIENT_REMOTE_DIR' &&
        sudo -n systemd-run \
            --unit=skitrak-client-$RUN_ID \
            --uid='$SSH_USER' \
            --working-directory='$CLIENT_REMOTE_DIR' \
            --wait --pipe --collect \
            --setenv=TOTAL_SWIPES='$TOTAL_SWIPES' \
            --setenv=TARGET_RPS='$TARGET_RPS' \
            --setenv=TARGET_PORT='$TARGET_PORT' \
            --setenv=JAVA_TOOL_OPTIONS='-Xms512m -Xmx2g' \
            /usr/bin/mvn compile exec:java \
            -Dexec.mainClass=IngestPath \
            -Dexec.args='$TARGET_HOST $CLIENT_THREADS'
    " > "$CLIENT_LOG" 2>&1 &

else

    mvn compile exec:java \
        -Dexec.mainClass=IngestPath \
        -Dexec.args="$TARGET_HOST $CLIENT_THREADS" \
        > "$CLIENT_LOG" 2>&1 &

fi

CLIENT_PID=$!
previous_ready=$ready
growth=0
while kill -0 "$CLIENT_PID" 2>/dev/null; do
  kill -0 "$MONITOR_PID" 2>/dev/null || fail_run "MongoDB monitor exited early"
  record_queues || fail_run 'Queue monitoring failed'
  (( dead == 0 )) || fail_run "DLQ contains $dead messages"
  (( largest < READY_STOP )) || fail_run "Resort queue reached $largest ready messages"
  if (( ready > previous_ready )); then growth=$((growth+1)); else growth=0; fi
  if (( growth == 3 )); then echo "WARNING: ready depth increased for $growth samples ($ready)" | tee -a "$RESOURCE" >&2; fi
  previous_ready=$ready
  disk_sample || fail_run 'MongoDB disk below threshold or unavailable'
  assert_same_invocation || fail_run 'Consumer stopped or invocation changed'
  sleep "$SAMPLE_SEC"
done
client_rc=0
wait "$CLIENT_PID" || client_rc=$?
CLIENT_PID=''
printf 'CLIENT_EXIT_UTC=%s\n' "$(date -u +%FT%TZ)" >> "$RESULT_DIR/config.txt"
record_queues
(( dead == 0 )) || fail_run "DLQ contains $dead messages at client exit"
assert_same_invocation || fail_run 'Consumer stopped or invocation changed at client exit'
if (( client_rc != 0 )); then
  fail_run "Benchmark client exited with code $client_rc. See $CLIENT_LOG"
fi

# IngestPath is expected to run 2 phases (warmup and main).
# It currently prints 'Final successful requests: N, Final failed requests: M'
# and 'Total logical requests: N. Actual HTTP attempts: M'.
read -r http_success http_failed phase_count <<< "$(awk '
  /Final successful requests:/ {
    if (match($0, /Final successful requests: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); success+=v
    }
    if (match($0, /Final failed requests: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); failed+=v
    }
    count++
  }
  END { printf "%d %d %d\n",success,failed,count }
' "$CLIENT_LOG")"
read -r logical_total http_attempts attempt_phases <<< "$(awk '
  /Total logical requests:/ {
    if (match($0,/Total logical requests: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); logical+=v
    }
    if (match($0,/Actual HTTP attempts: [0-9]+/)) {
      v=substr($0,RSTART,RLENGTH); sub(/.*: /,"",v); attempts+=v
    }
    count++
  }
  END { printf "%d %d %d\n",logical,attempts,count }
' "$CLIENT_LOG")"

if (( phase_count != 2 || attempt_phases != 2 )); then
  echo 'ERROR: expected two IngestPath phase summaries (warmup and main).' >&2
  echo 'Check that IngestPath output format has not changed.' >&2
  exit 1
fi
if (( logical_total != EXPECTED )); then
  echo "ERROR: EXPECTED=$EXPECTED, client logical requests=$logical_total" >&2
  exit 1
fi

read -r http_429 http_503 overload_phases <<< "$(awk '
  /OVERLOAD_CLIENT_METRICS / {
    saw429=saw503=0
    for (i=1; i<=NF; i++) {
      if ($i ~ /^rateLimited429=[0-9]+$/) {
        split($i,a,"=")
        limited+=a[2]
        saw429=1
      }
      if ($i ~ /^unavailable503=[0-9]+$/) {
        split($i,a,"=")
        unavailable+=a[2]
        saw503=1
      }
    }
    if (saw429 && saw503) phases++
  }
  END { printf "%d %d %d\n", limited, unavailable, phases }
' "$CLIENT_LOG")"
if [[ "$OVERLOAD_ENABLED" == true ]] && (( overload_phases != 2 )); then
  fail_run "Missing overload client metrics; verify remote client version"
fi

# IngestPath writes these CSVs into its working directory.
# Archive immediately after the two phase summaries have been validated.
for csv in "${CLIENT_CSVS[@]}"; do

    if [[ "$CLIENT_LOCATION" == remote ]]; then

        scp "${SSH_OPTS[@]}" \
            "$SSH_USER@$EC7_IP:$CLIENT_REMOTE_DIR/$csv" \
            "$RESULT_DIR/$csv" || exit 1

    elif [[ -f "$csv" ]]; then

        cp "$csv" "$RESULT_DIR/$csv"

    else

        echo "WARNING: Client CSV not found: $csv" >&2

    fi

done

echo "Client complete: logical=$logical_total 201=$http_success failed=$http_failed attempts=$http_attempts"
echo 'Waiting for resort queues to drain (three consecutive zero samples by default)...'
zero_count=0
drain_start=$SECONDS
while (( SECONDS - drain_start <= MAX_DRAIN_SEC )); do
  record_queues || fail_run 'Queue monitoring failed while draining'
  if (( ready == 0 && unacked == 0 )); then
    zero_count=$((zero_count + 1))
  else
    zero_count=0
  fi
  if (( zero_count >= ZERO_SAMPLES )); then break; fi
  sleep "$SAMPLE_SEC"
done
if (( zero_count < ZERO_SAMPLES )); then
  echo 'ERROR: resort queues did not drain; Consumer will NOT be restarted.' >&2
  exit 1
fi

LOAD_STARTED=false

# Save the live summary before stopping the JVM. Shutdown logs are optional.
printf 'DRAIN_COMPLETE_UTC=%s\n' "$(date -u +%FT%TZ)" >> "$RESULT_DIR/config.txt"
echo 'Waiting for complete Consumer timing summary...'
summary_block=''
for ((i=0; i<12; i++)); do
  assert_same_invocation
  read_journal > "$CONSUMER_JOURNAL"
  summary_block=$(find_completed_summary < "$CONSUMER_JOURNAL")
  if [[ -n "$summary_block" ]]; then break; fi
  sleep 5
done
if [[ -z "$summary_block" ]]; then
  echo "ERROR: Complete summary for $EXPECTED events not found." >&2
  echo "Consumer state preserved. Journal: $CONSUMER_JOURNAL" >&2
  exit 1
fi
printf '%s\n' "$summary_block" > "$SUMMARY_FILE"
final_line=$(grep -E 'CONSUMER_(FINAL|INCOMPLETE)_STATS ' "$SUMMARY_FILE" | tail -1)
lag_line=$(grep 'CONSUMER_LAG_SUMMARY' "$SUMMARY_FILE" | tail -1 || true)
echo "$final_line"

extract_num() {
  local line="$1" key="$2"
  printf '%s\n' "$line" | sed -nE "s/.*(^|[[:space:]])${key}=([0-9]+).*/\\2/p"
}
consumer_received="$(extract_num "$final_line" received)"
consumer_consumed="$(extract_num "$final_line" consumed)"
consumer_processed="$(extract_num "$final_line" processed)"
aggregation_failures="$(extract_num "$final_line" aggregationFailures)"
batch_ack_line=$(grep 'BATCH_ACK_METRICS' "$SUMMARY_FILE" | tail -1)
db_write_line=$(grep 'DB_WRITE_METRICS' "$SUMMARY_FILE" | tail -1)

db_latency_line=$(grep 'CONSUMER_TIMING_DB_BATCH_WRITE' "$SUMMARY_FILE" | tail -1)
db_persisted="$(extract_num "$db_write_line" persistedDeliveries)"

[[ "$db_persisted" =~ ^[0-9]+$ ]] || exit 1

ack_calls="$(extract_num "$batch_ack_line" ackCalls)"
fallback_channels="$(extract_num "$batch_ack_line" fallbackChannels)"
multi_ack_calls="$(extract_num "$batch_ack_line" multiAckCalls)"
max_ack_batch="$(extract_num "$batch_ack_line" maxAckBatch)"
ack_failures="$(extract_num "$batch_ack_line" ackSendFailures)"
nack_calls="$(extract_num "$batch_ack_line" nackCalls)"
ack_generations="$(extract_num "$batch_ack_line" ackGenerations)"
connection_recoveries="$(extract_num "$batch_ack_line" connectionRecoveries)"
stale_deliveries="$(extract_num "$batch_ack_line" staleDeliveries)"
stale_completions="$(extract_num "$batch_ack_line" staleCompletions)"
ack_tracked="$(extract_num "$batch_ack_line" tracked)"
ack_peak="$(extract_num "$batch_ack_line" maxTrackedPerChannel)"
for value in "$multi_ack_calls" "$max_ack_batch" "$ack_failures" "$nack_calls" "$ack_generations" "$connection_recoveries" "$stale_deliveries" \
             "$stale_completions" "$ack_tracked" "$ack_peak"; do
  [[ "$value" =~ ^[0-9]+$ ]] || { echo "Missing new ACK metrics; deploy new consumer." >&2; exit 1; }
done

[[ "$ack_calls" =~ ^[0-9]+$ &&
   "$fallback_channels" =~ ^[0-9]+$ ]] || exit 1
[[ "$consumer_received" =~ ^[0-9]+$ && "$consumer_consumed" =~ ^[0-9]+$ && "$consumer_processed" =~ ^[0-9]+$ ]] || {
  echo "ERROR: unable to parse final stats: $final_line" >&2; exit 1;
}
aggregation_failures="${aggregation_failures:-UNKNOWN}"
queue_status=$(read_queues)
read -r final_ready final_unacked final_dead largest <<< "$queue_status"

# NOTE: Client success and consumer counts alone cannot prove
# losslessness under HTTP retries, duplicate deliveries,
# prior JVM state, concurrent external producers,
# or uncertain publisher confirms.
# Stable event IDs are supported, but durable aggregation
# idempotency and recovery still require validation.
mongo_after=$(count_day_one)
[[ "$mongo_after" =~ ^[0-9]+$ ]] || fail_run 'Invalid final MongoDB count'
mongo_delta=$((mongo_after - mongo_before))
mongo_run_docs=$mongo_after
if [[ "$RESET_DB" == false ]]; then
  # Stored timestamps come from ingest hosts; use the same synchronized UTC clock as the load.
  mongo_end=$(python3 -c 'from datetime import datetime,timedelta,timezone; print((datetime.now(timezone.utc)+timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"))')
  mongo_run_docs=$(count_day_one_window "$METRICS_START" "$mongo_end")
  [[ "$mongo_run_docs" =~ ^[0-9]+$ ]] || fail_run 'Invalid windowed MongoDB count'
fi
verdict='PASS_BASELINE'
reasons='Isolated no-retry baseline counts passed. See monitoring summary for publisher confirmations.'

if (( http_failed != 0 || http_success != EXPECTED || http_attempts < EXPECTED || consumer_received != EXPECTED
  || consumer_processed != EXPECTED || consumer_consumed != EXPECTED || db_persisted != EXPECTED || mongo_run_docs != EXPECTED || mongo_delta != EXPECTED || final_ready != 0
  || final_unacked != 0 || final_dead != 0 )) || [[ "$aggregation_failures" != '0' ]]; then

    verdict='INCONCLUSIVE_OR_FAIL'
    reasons='Count mismatch, DLQ, or aggregation errors; inspect logs.'

elif (( http_attempts > EXPECTED )); then

    verdict='PASS_WITH_RETRIES'
    reasons='Final count checks passed after HTTP retries. Event-level no-loss remains unverified.'

fi

if (( fallback_channels != 0 || ack_failures != 0 || nack_calls != 0 || ack_generations != 0 || connection_recoveries != 0 ||
      stale_deliveries != 0 || stale_completions != 0 || ack_tracked != 0 || ack_peak > PREFETCH_COUNT ||
      ack_calls < 1 || ack_calls > consumer_consumed || multi_ack_calls > ack_calls ||
      max_ack_batch < 1 || max_ack_batch > BATCH_ACK_SIZE ||
      ack_calls < (consumer_consumed + BATCH_ACK_SIZE - 1) / BATCH_ACK_SIZE ||
      (BATCH_ACK_SIZE == 1 && (ack_calls != consumer_consumed || multi_ack_calls != 0)) )); then
    verdict='INCONCLUSIVE_OR_FAIL'
    reasons="$reasons Invalid ACK metrics or fallback."
fi

# A correctness pass alone is not evidence that batching actually happened.
if (( BATCH_ACK_SIZE > 1 && (multi_ack_calls == 0 || max_ack_batch < 2 || ack_calls >= consumer_consumed) )); then
    verdict='INCONCLUSIVE_OR_FAIL'
    reasons="$reasons No effective multi-ACK observed."
fi

# Queue depth peak and average based on samples; see CSV for profile.
read -r peak_ready avg_ready peak_pending avg_pending <<< "$(awk -F, 'NR>1 {n++; s+=$2; if($2>max)max=$2; p=$2+$3; ps+=p; if(p>pmax)pmax=p} END {if(n)printf "%d %.2f %d %.2f\n",max,s/n,pmax,ps/n; else print "0 0 0 0"}' "$QUEUE_CSV")"
{
  echo "SkiTrak Assignment 3 Benchmark Report"
  echo "Run ID: $RUN_ID"
  echo "Consumer Invocation ID: $INVOCATION_ID"
  echo "Result: $verdict"
  echo "Note: $reasons"
  echo "Expected logical swipes (warmup + main): $EXPECTED"
  echo "Client HTTP 201: $http_success"
  echo "Client HTTP failed: $http_failed"
  echo "Client HTTP attempts: $http_attempts"
  echo "HTTP 429 attempts: $http_429"
  echo "HTTP 503 attempts: $http_503"
  echo "Overload protection enabled: $OVERLOAD_ENABLED"
  echo "Configured global admission RPS: $OVERLOAD_GLOBAL_RPS"
  echo "Client extra HTTP attempts: $((http_attempts - logical_total))"
  echo "Consumer received deliveries: $consumer_received"
  echo "Consumer acknowledged deliveries: $consumer_consumed"
  echo "MongoDB day 1 documents: before=$mongo_before after=$mongo_after delta=$mongo_delta scopedDocuments=$mongo_run_docs"
  if [[ "$RESET_DB" == false ]]; then echo "Day 1 UTC timestamp scope: [$METRICS_START, $mongo_end)"; fi
  echo "$db_write_line"
  echo "$db_latency_line"
  echo "Consumer ACK calls: $ack_calls"
  echo "Consumer fallback channels: $fallback_channels"
  echo "Multi-ACK calls: $multi_ack_calls; max ACK batch: $max_ack_batch"
  echo "ACK send failures: $ack_failures; NACK calls: $nack_calls; generation changes: $ack_generations; connection recoveries: $connection_recoveries"
  echo "ACK stale deliveries: $stale_deliveries; stale completions: $stale_completions"
  echo "ACK tracked at end: $ack_tracked; peak tracked per channel: $ack_peak"
  echo "Consumer unique processed events (JVM): $consumer_processed"
  echo "Aggregation failures: $aggregation_failures"
  echo "RabbitMQ final ready: $final_ready"
  echo "RabbitMQ final unacked: $final_unacked"
  echo "RabbitMQ final DLQ: $final_dead"
  echo "Sampled peak ready depth: $peak_ready"
  echo "Sampled mean ready depth: $avg_ready"
  echo "Sampled peak (ready + unacked): $peak_pending"
  echo "Sampled mean (ready + unacked): $avg_pending"
  echo "Other producer idle check: NOT AVAILABLE (requires isolated benchmark environment or ingestion gate)"
  echo "Consumer lag: ${lag_line:-NOT AVAILABLE}"
  echo "Queue depth CSV: $QUEUE_CSV"
  echo "Client log: ./raw/client.log"
  echo "Consumer journal: ./raw/consumer-journal.log"
  echo "Consumer summary: $SUMMARY_FILE"
} > "$REPORT"
printf 'Result: %s | HTTP 201=%s | failed=%s | final queue ready=%s unacked=%s dlq=%s\n' \
  "$verdict" "$http_success" "$http_failed" "$final_ready" "$final_unacked" "$final_dead"
printf 'Report saved to %s\n' "$REPORT"
if [[ "$verdict" != 'PASS_BASELINE' &&
      "$verdict" != 'PASS_WITH_RETRIES' ]]; then
  echo 'Benchmark validation failed; Consumer state preserved.' >&2
  exit 1
fi

# Recheck immediately before the destructive in-memory reset.
# All external producers must remain stopped throughout this operation.
assert_same_invocation
queue_status=$(read_queues)
read -r ready unacked dead largest <<< "$queue_status"
if (( ready != 0 || unacked != 0 || dead != 0 )); then
  echo 'ERROR: queues changed after summary; refusing reset.' >&2
  exit 1
fi


if [[ "${METRICS_ENABLED:-true}" == true ]]; then
    echo "Waiting for final leaderboard refresh..."
    leaderboard_ready=false
    for ((i=0; i<24; i++)); do
      assert_same_invocation
      read_journal > "$CONSUMER_JOURNAL"

      if grep -Eq "LEADERBOARD_REFRESH_COMPLETED version=${EXPECTED}$" "$CONSUMER_JOURNAL"; then
        leaderboard_ready=true
        break
      fi

      sleep 5
    done

    if [[ "$leaderboard_ready" != true ]]; then
      echo "ERROR: Final leaderboard refresh not confirmed." >&2
      exit 1
    fi
  METRICS_END="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  METRICS_END="$(python3 -c 'import sys, datetime as d; print((d.datetime.fromisoformat(sys.argv[1].replace("Z", "+00:00"))
      + d.timedelta(seconds=1)).isoformat().replace("+00:00", "Z"))' "$METRICS_END")"

  printf 'METRICS_END=%s\nQUERY_START_UTC=%s\n' "$METRICS_END" "$(date -u +%FT%TZ)" >> "$RESULT_DIR/config.txt"
  query_rc=0
  RESULT_DIR="$RESULT_DIR" TARGET_HOST="$TARGET_HOST" RUN_SNAPSHOT="$RUN_SNAPSHOT" REMOTE_QUERY_DIR="$CLIENT_REMOTE_DIR" \
    bash "$PROJECT_ROOT/load-tests/deployment/run-query-benchmark.sh" "$METRICS_START" "$METRICS_END" || query_rc=$?
  if [[ -f "$RESULT_DIR/query-status.txt" ]]; then
    cat "$RESULT_DIR/query-status.txt" >> "$REPORT"
  else
    echo "Query status unavailable" >> "$REPORT"
    query_rc=1
  fi
fi
finish_monitoring || fail_run 'Monitoring incomplete, see monitor.log and benchmark-errors.log'
verify_redis_readiness "$CONSUMER_JOURNAL"

assert_same_invocation

queue_status=$(read_queues)
read -r ready unacked dead largest <<< "$queue_status"

if (( ready != 0 || unacked != 0 || dead != 0 )); then
    echo "ERROR: queues changed before restart." >&2
    exit 1
fi

(( ${query_rc:-0} == 0 )) || fail_run 'Query stages failed; see query-status.txt'

echo 'Restarting Consumer...'
RESTART_NEEDED=1

ssh_consumer "sudo -n systemctl stop '$SERVICE'" || {
    KEEP_LOCK=true
    fail_run 'Cannot confirm Consumer stop'
}

# Include the graceful shutdown summary, preserving the live journal on read failure.
read_journal > "$CONSUMER_JOURNAL.tmp" && mv "$CONSUMER_JOURNAL.tmp" "$CONSUMER_JOURNAL"
if ! restore_stopped_services; then
    KEEP_LOCK=true
    fail_run 'Final Consumer recovery failed'
fi

RESTART_NEEDED=0

echo 'Consumer JVM restarted. Aggregator state reset.'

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

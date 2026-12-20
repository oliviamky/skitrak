# Queue recording, input validation, lock, clock sync, DB reset.
# Sourced by run-benchmark.sh (shares its variables); do not run directly.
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
# Confirm every host is reachable first (also records new host keys after an IP change).
bash "$PROJECT_ROOT/load-tests/deployment/ssh-all.sh" || fail_run 'SSH check failed for one or more instances (see ssh-all output above)'
for _ip in "${RABBIT_PRIVATE_IPS[@]}"; do
  [[ -n $_ip ]] || fail_run 'Every RabbitMQ broker needs a private IP: RABBIT_PRIVATE_IP, RABBIT2_PRIVATE_IP, RABBIT3_PRIVATE_IP'
done
[[ -z $EC11_IP || -n $EC10_IP ]] || fail_run 'EC11_IP is set but EC10_IP is not: brokers must be filled in order'
echo "RabbitMQ brokers: $RABBITMQ_HOSTS"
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


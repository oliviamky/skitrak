# Apply tuning, restart the consumer, verify its startup config.
# Sourced by run-benchmark.sh (shares its variables); do not run directly.
# Stage the files and drop-ins that systemd will use at the next start.
echo "Applying Consumer tuning parameters..."

consumer_tuning=(
  "CONSUMER_THREADS=$CONSUMER_THREADS" "PREFETCH_COUNT=$PREFETCH_COUNT"
  "DYNAMIC_SCALING=$DYNAMIC_SCALING" "BATCH_ACK_SIZE=$BATCH_ACK_SIZE" "DB_BATCH_SIZE=$DB_BATCH_SIZE"
  "DB_FLUSH_MS=$DB_FLUSH_MS" "DB_WRITER_THREADS=$DB_WRITER_THREADS" "EXPECTED_SWIPES=$EXPECTED"
  "REDIS_BUCKETS_ENABLED=$REDIS_ENABLED" "REDIS_PROJECTION_THREADS=$REDIS_PROJECTION_THREADS"
  "RABBITMQ_HOSTS=$RABBITMQ_HOSTS"
)
apply_tuning "$CONSUMER_HOST" "$SERVICE" "${consumer_tuning[@]}"

echo "Applying ingest server tuning parameters..."

ingest_tuning=(
  "OVERLOAD_ENABLED=$OVERLOAD_ENABLED" "OVERLOAD_GLOBAL_RPS=$OVERLOAD_GLOBAL_RPS"
  "OVERLOAD_POLL_SECONDS=$OVERLOAD_POLL_SECONDS" "OVERLOAD_INGEST_COUNT=${#SERVERS[@]}"
  "OVERLOAD_METRICS_URL=${OVERLOAD_METRICS_URL:-}"
  "CHANNEL_POOL_SIZE=$CHANNEL_POOL_SIZE" "POST_RATE_LIMIT=$POST_RATE_LIMIT" "REDIS_BUCKETS_ENABLED=$REDIS_ENABLED"
  "RABBITMQ_HOSTS=$RABBITMQ_HOSTS"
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

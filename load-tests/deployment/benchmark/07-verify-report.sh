# Read consumer summary, verify results, write report, restart consumer.
# Sourced by run-benchmark.sh (shares its variables); do not run directly.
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


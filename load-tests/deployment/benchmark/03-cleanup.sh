# Run state, fail_run, cleanup trap and service recovery.
# Sourced by run-benchmark.sh (shares its variables); do not run directly.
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

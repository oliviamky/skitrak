# Launch the client, wait for drain, archive client output.
# Sourced by run-benchmark.sh (shares its variables); do not run directly.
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


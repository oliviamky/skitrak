#!/usr/bin/env bash
# Sourced by run-benchmark.sh. Use one SSH session for the lifetime of the samplers.
MONITOR_DIR="$PROJECT_ROOT/monitoring"
MONITOR_REMOTE=''
MONITOR_PID=''
REDIS_MONITOR_PID=''
RABBIT_MONITOR_PID=''
MONITOR_STARTED=false
MONITOR_FINISHED=false
INGEST_UNIT=skitrak-tomcat.service
# Keep bootstrap credentials out of child process environments (including Maven).
export -n MONGO_MONITOR_URI

mongo_ssh() { ssh "${SSH_OPTS[@]}" "$MONGO_HOST" "$@"; }

monitor_credentials() {
    printf '%s\n' "${MONGO_MONITOR_URI:-}" ""
    if [[ "$MONGO_AUTH_ENABLED" == false ]]; then
        mongo_uri 127.0.0.1 "$MONGO_PORT"
    else
        printf '\n'
    fi
}

record_mongodb_storage() {
    local detected source=configuration
    detected=$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("dbPath") or "")' \
        < "$RESULT_DIR/monitor-preflight.json")
    if [[ -n $detected ]]; then
        [[ $detected =~ ^/[a-zA-Z0-9_./-]+$ ]] || fail_run "Unsupported MongoDB dbPath"
        MONGO_DATA_PATH=$detected
        source=getCmdLineOpts
    else
        echo "WARNING: Cannot confirm dbPath. Using configured $MONGO_DATA_PATH" >&2
    fi
    printf 'MONGO_DATA_PATH=%s\nMONGO_DATA_PATH_SOURCE=%s\n' "$MONGO_DATA_PATH" "$source" >> "$RESULT_DIR/config.txt"
    mongo_ssh 'lsblk -o NAME,TYPE,SIZE,FSTYPE,MOUNTPOINT' > "$RESULT_DIR/mongodb-lsblk.log"
    mongo_ssh "df -Pk '$MONGO_DATA_PATH' >/dev/null &&
        findmnt --json --target '$MONGO_DATA_PATH' -o SOURCE,TARGET,FSTYPE,MAJ:MIN" > "$RESULT_DIR/mongodb-filesystem.json"
    # Walk from the mount's device number through partitions and device-mapper aliases.
    local dev
    dev=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["filesystems"][0]["maj:min"])' \
        < "$RESULT_DIR/mongodb-filesystem.json")
    [[ $dev =~ ^[0-9]+:[0-9]+$ ]] || fail_run "Invalid MongoDB filesystem device"
    mongo_ssh "lsblk -snr -o KNAME,TYPE,SERIAL '/dev/block/$dev'" > "$RESULT_DIR/mongodb-device-chain.log"
    awk '$2=="disk" { found=1 } END { exit !found }' "$RESULT_DIR/mongodb-device-chain.log" ||
        fail_run "Cannot identify physical disks for MongoDB dbPath"
}

monitor_preflight() {
    local limit
    git -C "$PROJECT_ROOT" rev-parse HEAD > "$RESULT_DIR/git-sha.txt"
    git -C "$PROJECT_ROOT" status --short --untracked-files=normal > "$RESULT_DIR/git-status.txt"
    ssh_broker 'sudo -n rabbitmqctl -q list_queues -p / name effective_policy_definition arguments --formatter=json' \
        > "$RESULT_DIR/queue-policies.json"
    limit=$(python3 - "$RESULT_DIR/queue-policies.json" <<'PY'
import json, sys
def mapping(value):
    if isinstance(value, str):
        value = json.loads(value)
    if isinstance(value, list):
        # RabbitMQ 4.4 encodes AMQP table entries as [key, field type, value].
        return {entry[0]: entry[-1] for entry in value}
    return dict(value or {})
queues = {q["name"]:q for q in json.load(open(sys.argv[1]))}
limits = []
for i in range(1, 11):
    q = queues["resort." + str(i)]
    policy = mapping(q["effective_policy_definition"])
    args = mapping(q["arguments"])
    if policy.get("overflow") != "reject-publish" or args.get("x-overflow","reject-publish") != "reject-publish":
        sys.exit("Expected reject-publish for " + q["name"])
    limits.append(min(int(policy["max-length"]), int(args.get("x-max-length", policy["max-length"]))))
print(min(limits))
PY
    )
    READY_STOP=${READY_STOP:-$((limit * 9 / 10))}
    [[ $READY_STOP =~ ^[1-9][0-9]*$ ]] && (( READY_STOP < limit )) ||
        fail_run "READY_STOP must be positive and below effective resort max-length $limit"
    printf 'READY_STOP=%s\nRESORT_MAX_LENGTH=%s\nSAMPLE_SEC=%s\n' "$READY_STOP" "$limit" "$SAMPLE_SEC" >> "$RESULT_DIR/config.txt"

    MONITOR_REMOTE=$(mongo_ssh 'mktemp -d /tmp/skitrak-monitor.XXXXXXXX')
    [[ $MONITOR_REMOTE =~ ^/tmp/skitrak-monitor\.[a-zA-Z0-9]+$ ]] || fail_run "Invalid monitor directory"
    scp "${SSH_OPTS[@]}" "$MONITOR_DIR"/collect-{db-metrics,resources}.sh "$MONGO_HOST:$MONITOR_REMOTE/"
    monitor_credentials |
        mongo_ssh "cd '$MONITOR_REMOTE' && bash collect-resources.sh 0 '$MONGO_PORT' '$MONGO_DATA_PATH'" \
        > "$RESULT_DIR/monitor-preflight.json" || fail_run "MongoDB monitoring preflight failed, see benchmark-errors.log"
    record_mongodb_storage
}

# Runs on the Redis host. CPU seconds and failure counters are cumulative within a run_id.
redis_samples() {
    set -eo pipefail
    local port=$1 interval=$2 status
    REDISCLI_AUTH=$(cat "$HOME/skitrak-redis/password")
    export REDISCLI_AUTH
    echo 'timestamp,run_id,used_memory_bytes,used_memory_rss_bytes,maxmemory_bytes,cpu_user_seconds,cpu_sys_seconds,connected_clients,total_connections_received,evicted_keys,total_error_replies,failed_calls,rejected_calls'
    while :; do
        timeout 5 redis6-cli --raw -h 127.0.0.1 -p "$port" INFO all |
            awk -v ts="$(date -u +%FT%TZ)" -F: '
              { sub(/\r$/, "", $0); values[$1]=$2 }
              /^cmdstat_/ {
                n=split($2, stats, ",")
                for (i=1; i<=n; i++) {
                    split(stats[i], kv, "=")
                    if (kv[1]=="failed_calls") { failed+=kv[2]; hasFailed=1 }
                    if (kv[1]=="rejected_calls") { rejected+=kv[2]; hasRejected=1 }
                }
              }
              END {
                n=split("run_id used_memory used_memory_rss maxmemory used_cpu_user used_cpu_sys connected_clients total_connections_received evicted_keys total_error_replies", keys, " ")
                row=ts
                for (i=1; i<=n; i++) {
                    if (values[keys[i]]=="") exit 1
                    row=row "," values[keys[i]]
                }
                if (!hasFailed || !hasRejected) exit 1
                printf "%s,%d,%d\n",row,failed,rejected
              }' || return 1
        # A stop line or EOF closes this sampler. A timed-out read starts the next sample.
        if read -r -t "$interval"; then break; else status=$?; fi
        (( status > 128 )) || break
    done
}

start_redis_monitor() {
    local fifo="$RESULT_DIR/.redis-monitor-control" attempt
    mkfifo "$fifo"
    ssh "${SSH_OPTS[@]}" "$REDIS_SSH_HOST" "bash -c $(printf '%q' "$(declare -f redis_samples)
        redis_samples '$REDIS_PORT' '$SAMPLE_SEC'")" < "$fifo" > "$RESULT_DIR/redis-metrics.csv" &
    REDIS_MONITOR_PID=$!
    exec 8>"$fifo"
    unlink "$fifo"
    for ((attempt=0; attempt<20; attempt++)); do
        kill -0 "$REDIS_MONITOR_PID" 2>/dev/null || break
        if awk 'NR==2 {ok=1} END {exit !ok}' "$RESULT_DIR/redis-metrics.csv"; then return 0; fi
        sleep 1
    done
    fail_run "Redis sampler did not produce a complete sample"
}

# Run on the broker. The global delivery counters include pushed messages and redeliveries.
rabbit_samples() {
    set -o pipefail
    local host=$1 interval=$2 status metrics pid stat cpu disk
    local clock_ticks data_dir=/var/lib/rabbitmq device
    clock_ticks=$(getconf CLK_TCK)
    if sudo -n test -d /var/lib/docker/volumes/skitrak-rabbit-data/_data; then
        data_dir=/var/lib/docker/volumes/skitrak-rabbit-data/_data
    fi
    device=$(sudo -n findmnt -nro MAJ:MIN --target "$data_dir" 2>/dev/null) || device=''
    while :; do
        cpu=''
        pid=$(pgrep -xo beam.smp) || pid=''
        if [[ -n "$pid" ]] && read -r stat < "/proc/$pid/stat"; then
            cpu=$(awk -v ticks="$clock_ticks" '{printf "%.6f", ($12+$13)/ticks}' <<< "${stat##*) }")
        fi
        disk=$(awk -v device="$device" '$1 ":" $2 == device {
            printf "diskDevice=%s readOps=%s writeOps=%s readBytes=%.0f writeBytes=%.0f", $3,$4,$8,$6*512,$10*512
        }' /proc/diskstats)
        if metrics=$(curl -fsS --max-time 3 "http://$host:15692/metrics"); then
            awk -v ts="$(date +%s%3N)" -v cpu="$cpu" -v disk="$disk" '
                BEGIN {
                    names["rabbitmq_erlang_uptime_seconds"]="uptimeSeconds"
                    names["rabbitmq_process_resident_memory_bytes"]="rssBytes"
                    names["rabbitmq_global_messages_received_total"]="published"
                    names["rabbitmq_global_messages_delivered_consume_manual_ack_total"]="deliveredManual"
                    names["rabbitmq_global_messages_delivered_consume_auto_ack_total"]="deliveredAuto"
                }
                {
                    metric=$1; sub(/\{.*/, "", metric)
                    if (metric in names) values[names[metric]]+=$2
                }
                END {
                    if (length(values) == 0) exit
                    printf "RABBITMQ_RESOURCES ts=%s", ts
                    if (cpu != "") printf " cpuSeconds=%s", cpu
                    if (disk != "") printf " %s", disk
                    for (key in values) printf " %s=%.9f", key, values[key]
                    printf "\n"
                }' <<< "$metrics"
        fi
        if read -r -t "$interval"; then break; else status=$?; fi
        (( status > 128 )) || break
    done
}

start_rabbit_monitor() {
    local fifo="$RESULT_DIR/.rabbit-monitor-control"
    mkfifo "$fifo"
    ssh "${SSH_OPTS[@]}" "$RABBIT_HOST" "bash -c $(printf '%q' "$(declare -f rabbit_samples)
        rabbit_samples $(printf '%q' "${RABBIT_METRICS_HOST:-127.0.0.1}") '$SAMPLE_SEC'")" \
        < "$fifo" > "$RESULT_DIR/rabbitmq-resources.log" &
    RABBIT_MONITOR_PID=$!
    exec 7>"$fifo"
    unlink "$fifo"
}

start_monitoring() {
    local fifo="$RESULT_DIR/.monitor-control" attempt
    mkfifo "$fifo"
    MONITOR_STARTED=true
    # Keep stdin open until cleanup. EOF (including loss of SSH) triggers a final sample.
    ssh "${SSH_OPTS[@]}" "$MONGO_HOST" \
        "cd '$MONITOR_REMOTE' && bash collect-resources.sh '$SAMPLE_SEC' '$MONGO_PORT' '$MONGO_DATA_PATH'" \
        < "$fifo" > "$RESULT_DIR/monitor.log" 2>&1 &
    MONITOR_PID=$!
    exec 9>"$fifo"
    unlink "$fifo"
    monitor_credentials >&9
    if [[ $REDIS_ENABLED == true ]]; then start_redis_monitor; fi
    start_rabbit_monitor
    for ((attempt=0; attempt<SAMPLE_SEC+30; attempt++)); do
        kill -0 "$MONITOR_PID" 2>/dev/null || break
        # A header or one initial counter snapshot cannot establish a rate.
        if mongo_ssh "cd '$MONITOR_REMOTE' &&
                test -s mongodb-status.jsonl && test -s mongodb-resources.csv && test -s mongodb-disk-io.log &&
                awk 'NR >= 2 { ok=1; exit } END { exit !ok }' mongodb-status.jsonl &&
                awk -F, 'NR > 1 && \$2 != \"\" && \$4 != \"\" { ok=1; exit } END { exit !ok }' mongodb-resources.csv &&
                awk '/^Device/ { cols=NF; next } cols && NF == cols && \$2 ~ /^[0-9]/ { ok=1; exit }
                     END { exit !ok }' mongodb-disk-io.log"; then
            return 0
        fi
        sleep 1
    done
    fail_run "MongoDB samplers did not start, see monitor.log"
}

verify_tuning() {
    local host=$1 service=$2 name=$3 artifact=$4 setting
    # Compare only the expected keys with the actual running process, after all drop-ins.
    ssh "${SSH_OPTS[@]}" "$host" "sudo -n python3 - '$service' '$artifact'" \
        < "$MONITOR_DIR/verify-runtime.py" > "$RESULT_DIR/runtime-$name.txt" ||
        fail_run "Runtime verification failed for $name"
    while IFS= read -r setting; do
        grep -Fxq "$setting" "$RESULT_DIR/runtime-$name.txt" ||
            fail_run "Effective $name setting differs: ${setting%%=*}"
    done < "$RESULT_DIR/expected-$host.txt"
    grep -Fxq "MONGO_MAX_POOL_SIZE=$MONGO_MAX_POOL_SIZE" "$RESULT_DIR/runtime-$name.txt" ||
        fail_run "MongoDB pool limit differs on $name"
}

producer_snapshot() {
    local phase=$1 ip value failed=0
    for ip in "${SERVERS[@]}"; do
        value=$(ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" "
            set -eo pipefail
            id=\$(systemctl show '$INGEST_UNIT' -p InvocationID --value)
            curl -fsS --max-time 5 -D - -o /dev/null http://127.0.0.1:8080/ski-servlet/health |
                tr -d '\r' | awk -v id=\"\$id\" 'tolower(\$1)==\"x-skitrak-confirmed:\" {print id, \$2}'
            test \"\$id\" = \"\$(systemctl show '$INGEST_UNIT' -p InvocationID --value)\"
        ") || value=''
        if [[ $value =~ ^[a-fA-F0-9]{32}\ [0-9]+$ ]]; then
            printf '%s %s %s\n' "$phase" "$ip" "$value" >> "$RESULT_DIR/producer-snapshots.txt"
            if [[ $phase == before ]]; then
                # Packaged Tomcat writes to the journal. Forking units can also use catalina.out.
                ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" \
                    'if sudo -n test -f /opt/tomcat9/logs/catalina.out; then
                         sudo -n stat -Lc "%i %s" /opt/tomcat9/logs/catalina.out
                     else
                         printf "journal\n"
                     fi' \
                    > "$RESULT_DIR/ingest-log-offset-$ip.txt" || failed=1
            fi
        else
            echo "Missing publisher snapshot on $ip ($phase)" >&2
            failed=1
        fi
    done
    return "$failed"
}

finish_monitoring() {
    local failed=0 ip invocation file inode bytes
    [[ $MONITOR_FINISHED == false ]] || return 0
    if [[ -n $RABBIT_MONITOR_PID ]]; then
        (printf 'stop\n' >&7) 2>/dev/null || :
        exec 7>&-
        wait "$RABBIT_MONITOR_PID" || echo 'RabbitMQ resource sampler exited early.' >> "$REPORT"
        RABBIT_MONITOR_PID=''
    fi
    if [[ -n $REDIS_MONITOR_PID ]]; then
        (printf 'stop\n' >&8) 2>/dev/null || failed=1
        exec 8>&-
        wait "$REDIS_MONITOR_PID" || failed=1
        REDIS_MONITOR_PID=''
    fi
    if [[ -n $MONITOR_PID ]]; then
        # Signal explicitly too, in case a still-running client inherited the write end.
        (printf 'stop\n' >&9) 2>/dev/null || failed=1
        exec 9>&-
        wait "$MONITOR_PID" || failed=1
        MONITOR_PID=''
    fi
    if [[ $MONITOR_STARTED == true ]]; then
        if scp -q "${SSH_OPTS[@]}" "$MONGO_HOST:$MONITOR_REMOTE/mongodb-*" "$RESULT_DIR/"; then
            mongo_ssh "cd '$MONITOR_REMOTE' && rm -f mongodb-*.log mongodb-resources.csv mongodb-status.jsonl stop" || failed=1
        else
            echo "Partial monitor files retained at $MONITOR_REMOTE" >> "$REPORT"
            failed=1
        fi
        producer_snapshot after || failed=1
        for ip in "${SERVERS[@]}"; do
            invocation=$(awk -v ip="$ip" '$1=="before" && $2==ip {print $3}' "$RESULT_DIR/producer-snapshots.txt")
            [[ $invocation =~ ^[a-fA-F0-9]{32}$ ]] || { failed=1; continue; }
            ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" \
                "sudo -n journalctl --no-pager -o short-iso-precise _SYSTEMD_INVOCATION_ID=$invocation" \
                > "$RESULT_DIR/ingest-$ip.log" || failed=1
            if ! read -r inode bytes < "$RESULT_DIR/ingest-log-offset-$ip.txt"; then
                failed=1
            elif [[ "$inode" == journal && -z "$bytes" ]]; then
                continue
            elif [[ $inode =~ ^[0-9]+$ && $bytes =~ ^[0-9]+$ ]]; then
                ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" "
                    set -e
                    file=/opt/tomcat9/logs/catalina.out
                    test \"\$(sudo -n stat -Lc %i \"\$file\")\" = '$inode'
                    test \"\$(sudo -n stat -Lc %s \"\$file\")\" -ge '$bytes'
                    sudo -n tail -c +$((bytes + 1)) \"\$file\"
                    test \"\$(sudo -n stat -Lc %i \"\$file\")\" = '$inode'
                " > "$RESULT_DIR/ingest-catalina-$ip.log" || failed=1
            else
                failed=1
            fi
        done
        read_journal > "$CONSUMER_JOURNAL.tmp" && mv "$CONSUMER_JOURNAL.tmp" "$CONSUMER_JOURNAL" || failed=1
        for file in metrics-buckets metrics metrics-snapshot redis-warm redis-response metrics-redis; do
            if [[ -s $RESULT_DIR/$file.log ]]; then
                printf '\n--- %s.log ---\n' "$file" >> "$CLIENT_LOG"
                cat "$RESULT_DIR/$file.log" >> "$CLIENT_LOG" || failed=1
            fi
        done
        if [[ -f "$RESULT_DIR/query-status.txt" ]] && grep -Eq '^metrics(-[a-z]+)? PASS$' "$RESULT_DIR/query-status.txt"; then
            java -Djava.awt.headless=true "$MONITOR_DIR/ClientLogCapture.java" "$CLIENT_LOG" || failed=1
        fi
        python3 "$MONITOR_DIR/summarize-benchmark.py" "$RESULT_DIR" >> "$REPORT" || failed=1
    fi
    if [[ $MONITOR_REMOTE =~ ^/tmp/skitrak-monitor\.[a-zA-Z0-9]+$ ]]; then
        mongo_ssh "cd '$MONITOR_REMOTE' && rm -f collect-db-metrics.sh collect-resources.sh && rmdir '$MONITOR_REMOTE'" || failed=1
    fi
    MONITOR_FINISHED=true
    return "$failed"
}

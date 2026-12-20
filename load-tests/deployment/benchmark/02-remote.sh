# SSH helpers, consumer tuning, queue and journal readers.
# Sourced by run-benchmark.sh (shares its variables); do not run directly.
source "$PROJECT_ROOT/load-tests/deployment/monitor-benchmark.sh"

ssh_consumer() { ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" "$@"; }
ssh_broker() { rabbit_ssh "$@"; }   # every RabbitMQ broker, outputs concatenated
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


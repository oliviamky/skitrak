#!/usr/bin/env bash
# Explicit, offline cutover for existing benchmark data. No automatic service restart.
set -euo pipefail
if [[ "$#" != 2 || "$1" != --reset-day1 || "$2" != --backup-confirmed ]]; then
  echo 'Usage: bash deployment/prepare-compact-db.sh --reset-day1 --backup-confirmed' >&2
  echo 'Stop every external load generator and back up MongoDB first. This deletes day-1 benchmark data and invalidates analytics snapshots.' >&2
  exit 2
fi
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"
source "$PROJECT_ROOT/load-tests/deployment/mongodb-config.sh"
source "$PROJECT_ROOT/load-tests/deployment/deploy-mongodb.sh"
SSH_OPTS=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10)
SERVICE=skitrak-consumer.service
check_queues_empty() {
  ssh "${SSH_OPTS[@]}" "$RABBIT_HOST" 'sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged' | awk '
    $1 ~ /^resort\.(10|[1-9])(\.dlq)?$/ {
      if (seen[$1]++ || $2 !~ /^[0-9]+$/ || $3 !~ /^[0-9]+$/ || $2!=0 || $3!=0) bad=1
      if ($1 ~ /\.dlq$/) dlq++; else resorts++
    }
    END {exit(bad || resorts!=10 || dlq!=10)}'
}
ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" 'mkdir /tmp/skitrak-benchmark.lock' || {
  echo 'Benchmark lock already present; investigate before retrying.' >&2; exit 1;
}
# Keep the lock on failure. No trap starts old binaries against the new schema.
success=false
cleanup() {
  if [[ "$success" == true ]]; then
    ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" 'rmdir /tmp/skitrak-benchmark.lock'
  else
    echo 'Cutover incomplete; benchmark lock retained. Inspect services and data before manual recovery.' >&2
  fi
}
trap cleanup EXIT
check_queues_empty || { echo 'Queues/DLQs not empty; drain before cutover' >&2; exit 1; }
for ip in "${SERVERS[@]}"; do
  ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" 'sudo -n systemctl stop skitrak-tomcat.service && test "$(systemctl show -p ActiveState --value skitrak-tomcat.service)" = inactive'
done
# Recheck with ingress stopped before stopping consumer.
check_queues_empty || { echo 'Queues changed; investigate before cutover' >&2; exit 1; }
ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" "sudo -n systemctl stop '$SERVICE' && test \"\$(systemctl show -p ActiveState --value '$SERVICE')\" = inactive"
check_queues_empty
reset_benchmark_db
verify_benchmark_reset
success=true
echo 'COMPACT_SCHEMA_READY. All writers remain stopped. Deploy new Consumer and all server WARs before admitting traffic.'

#!/usr/bin/env bash
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"

action=${1:-show}
case "$action" in show|apply|remove) ;; *) echo 'Expected show, apply or remove' >&2; exit 2;; esac
case "${2:-test}" in
  test) interval=10; age=30 ;;
  normal) interval=300; age=600 ;;
  *) echo 'Expected test or normal' >&2; exit 2 ;;
esac

configure() {
  local host=$1 unit=$2 contents=$3 dir file
  dir="/etc/systemd/system/$unit.d"
  file="$dir/99-skitrak-resilience.conf"
  case "$action" in
    show) printf '%s %s\n%s\n' "$host" "$file" "$contents" ;;
    apply) printf '%s\n' "$contents" | ssh -i "$SSH_KEY" -o BatchMode=yes "$host" \
      "sudo -n mkdir -p '$dir' && sudo -n tee '$file' >/dev/null && sudo -n systemctl daemon-reload" ;;
    remove) ssh -i "$SSH_KEY" -o BatchMode=yes "$host" "sudo -n rm -f '$file' && sudo -n systemctl daemon-reload" ;;
  esac
}

configure "$CONSUMER_HOST" skitrak-consumer.service '[Unit]
StartLimitIntervalSec=0
[Service]
Restart=on-failure
RestartSec=5s'

for ip in "${SERVERS[@]}"; do
  configure "$SSH_USER@$ip" skitrak-tomcat.service "[Service]
StateDirectory=skitrak-snapshots
StateDirectoryMode=0700
Environment=\"SNAPSHOT_ENABLED=true\"
Environment=\"SNAPSHOT_NODE_ID=$ip\"
Environment=\"SNAPSHOT_REFRESH_SECONDS=$interval\"
Environment=\"SNAPSHOT_MAX_AGE_SECONDS=$age\"
Environment=\"FALLBACK_REDIS_TTL_SECONDS=$age\"
Environment=\"OVERLOAD_ENABLED=true\"
Environment=\"OVERLOAD_INGEST_COUNT=${#SERVERS[@]}\"
Environment=\"OVERLOAD_METRICS_URL=$OVERLOAD_METRICS_URL\""
done

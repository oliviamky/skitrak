#!/usr/bin/env bash
# Initializes or verifies the dedicated MongoDB monitor on EC5.
set -euo pipefail
directory="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$directory/cluster.env"
export -n MONGO_ADMIN_URI MONGO_MONITOR_URI
opts=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10)

if [[ ${1:-} == --create ]]; then
    if [[ -z "${MONGO_ADMIN_URI:-}" && -z "${MONGO_MONITOR_URI:-}" ]]; then
        printf 'MongoDB administrator URI (input hidden): ' >&2
        IFS= read -rs MONGO_ADMIN_URI </dev/tty
        printf '\n' >&2
    fi
elif [[ $# != 0 ]]; then
    echo "Usage: $0 [--create]" >&2
    exit 2
else
    unset MONGO_ADMIN_URI
fi
for credential in "${MONGO_MONITOR_URI:-}" "${MONGO_ADMIN_URI:-}"; do
    [[ $credential != *$'\n'* && $credential != *$'\r'* ]] || exit 2
done
remote=$(ssh "${opts[@]}" "$MONGO_HOST" 'mktemp -d /tmp/skitrak-monitor-setup.XXXXXXXX')
[[ $remote =~ ^/tmp/skitrak-monitor-setup\.[a-zA-Z0-9]+$ ]]
cleanup_monitor_setup() {
    ssh "${opts[@]}" "$MONGO_HOST" "rm -f '$remote/collector.sh' && rmdir '$remote'"
}
trap cleanup_monitor_setup EXIT
scp "${opts[@]}" "$PROJECT_ROOT/monitoring/collect-db-metrics.sh" "$MONGO_HOST:$remote/collector.sh"
printf '%s\n' "${MONGO_MONITOR_URI:-}" "${MONGO_ADMIN_URI:-}" "" |
    ssh "${opts[@]}" "$MONGO_HOST" "bash '$remote/collector.sh' 0 '$MONGO_PORT' setup"

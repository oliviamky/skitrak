#!/usr/bin/env bash
set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$directory/cluster.env"
: "${EC5_IP:?Set EC5_IP for MongoDB}" "${SSH_KEY:?Set SSH_KEY}"

bash "$directory/setup-data.sh" mongo
ssh_opts=(-n -i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10)
ssh "${ssh_opts[@]}" "$MONGO_HOST" 'sudo -n dnf install -y sysstat'

# Use the existing monitor installer and its saved credential when available.
if [[ -n ${MONGO_MONITOR_URI:-} ]] ||
    ssh "${ssh_opts[@]}" "$MONGO_HOST" 'test -s "$HOME/.skitrak-monitor.uri"'; then
    bash "$directory/setup-mongodb-monitor.sh"
else
    bootstrap_uri=${MONGO_ADMIN_URI:-}
    if [[ -z "$bootstrap_uri" ]]; then
        admin_password=$(ssh "${ssh_opts[@]}" "$MONGO_HOST" 'sudo -n cat /etc/skitrak-mongo-admin')
        bootstrap_uri="mongodb://skitrakAdmin:$admin_password@127.0.0.1:$MONGO_PORT/admin?authSource=admin"
        unset admin_password
    fi
    MONGO_ADMIN_URI="$bootstrap_uri" bash "$directory/setup-mongodb-monitor.sh" --create
fi

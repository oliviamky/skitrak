#!/usr/bin/env bash
# Sourced by the two first-install entry points.
source "$dir/cluster.env"
source "$dir/mongodb-config.sh"
: "${SSH_KEY:?}" "${RABBIT_PRIVATE_IP:?}" "${RABBITMQ_USER:?}" "${RABBITMQ_PASSWORD:?}"
[[ ${SINGLE_INGEST:-false} == true && $SSH_USER == ec2-user && $REDIS_ENABLED == true ]] || {
    echo 'Use the single-ingest Amazon Linux 2023 configuration with Redis enabled.' >&2; exit 2;
}
[[ $RABBIT_PRIVATE_IP =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]
[[ $RABBITMQ_USER =~ ^[a-zA-Z0-9_-]+$ && $RABBITMQ_PASSWORD =~ ^[a-zA-Z0-9]{24,}$ ]]
ssh_opts=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new)
install_app_env() {
    local destination=$1 unit=$2
    {
        printf 'RABBITMQ_USER=%s\nRABBITMQ_PASSWORD=%s\n' "$RABBITMQ_USER" "$RABBITMQ_PASSWORD"
        printf 'JAVA_TOOL_OPTIONS=-Drabbitmq.host=%s\nREDIS_BUCKETS_ENABLED=true\nOVERLOAD_INGEST_COUNT=1\n' "$RABBIT_PRIVATE_IP"
    } | ssh "${ssh_opts[@]}" "$destination" "sudo -n sh -c 'set -eu; umask 077; tmp=\$(mktemp /etc/skitrak-app.env.XXXXXX); cat > \"\$tmp\"; mv \"\$tmp\" /etc/skitrak-app.env; touch /etc/skitrak-mongodb.env; systemctl daemon-reload'"
    sync_mongodb_uri "$destination" "$unit"
}

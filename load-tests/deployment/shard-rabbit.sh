#!/usr/bin/env bash
# Turns the cluster into N independent RabbitMQ brokers (N = number of brokers set in cluster.local.env:
# EC4 plus EC10 / EC11). Resort i lives on broker (i-1) % N. This is sharding, not clustering: brokers don't talk to each other.
#
# Steps (each prints what it does; it only deletes queues that are EMPTY and ONLY after you type "yes"):
#   1. install/start RabbitMQ in Docker on every broker (safe to re-run; an existing broker is just started)
#   2. restart every ingest with RABBITMQ_HOSTS so it declares each queue on the broker that owns it
#   3. remove queues that no longer belong on a broker (e.g. resort.2 left on broker 1 after adding broker 2)
#   4. apply the queue policies (max-length, TTL, dead-letter) on each broker for its own queues
# Run it while NO benchmark is running. The consumer is started later by run-benchmark.sh with the same broker list.
set -euo pipefail
dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$dir/cluster.env"
: "${SSH_KEY:?Set SSH_KEY in cluster.local.env}"
SSH_OPTS=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

count=${#RABBIT_HOSTS[@]}
if (( count < 2 )); then echo "Only one broker is configured (set EC10_IP / RABBIT2_PRIVATE_IP in cluster.local.env)." >&2; exit 2; fi
for ip in "${RABBIT_PRIVATE_IPS[@]}"; do [[ -n $ip ]] || { echo "A broker has no private IP set (RABBIT2_PRIVATE_IP / RABBIT3_PRIVATE_IP)." >&2; exit 2; }; done
echo "Brokers ($count): $RABBITMQ_HOSTS"
read -r -p "Nothing may be running against RabbitMQ right now. Continue? (yes/no) " answer
[[ $answer == yes ]] || { echo "Cancelled."; exit 1; }

echo "== 1/4 install and start brokers"
# Same install block as setup-data.sh, but without its first-install preconditions. Safe to re-run: an existing container is only started.
: "${RABBITMQ_USER:?}" "${RABBITMQ_PASSWORD:?}"
for ((k=0; k<count; k++)); do
    echo "broker $((k+1)) ${RABBIT_HOSTS[k]}"
    printf 'RABBITMQ_DEFAULT_USER=%s\nRABBITMQ_DEFAULT_PASS=%s\n' "$RABBITMQ_USER" "$RABBITMQ_PASSWORD" |
        ssh "${SSH_OPTS[@]}" "${RABBIT_HOSTS[k]}" "sudo -n sh -c 'umask 077; cat > /etc/skitrak-rabbit.env'"
    ssh "${SSH_OPTS[@]}" "${RABBIT_HOSTS[k]}" sudo -n bash -s -- "${RABBIT_PRIVATE_IPS[k]}" <<'RABBIT'
set -euo pipefail
dnf install -y docker
systemctl enable --now docker
name=skitrak-rabbitmq
if ! docker container inspect "$name" >/dev/null 2>&1; then
    docker run -d --name "$name" --hostname "$name" --restart unless-stopped \
        --env-file /etc/skitrak-rabbit.env -v skitrak-rabbit-data:/var/lib/rabbitmq \
        -p "$1:5672:5672" -p "$1:15692:15692" rabbitmq:4.2
else
    docker start "$name" || true
fi
for i in {1..30}; do docker exec "$name" rabbitmq-diagnostics -q check_running && break; sleep 2; done
docker exec "$name" rabbitmq-diagnostics -q check_running
for cli in rabbitmqctl rabbitmq-plugins; do
    printf '#!/bin/sh\nexec /usr/bin/docker exec -i skitrak-rabbitmq %s "$@"\n' "$cli" >"/usr/local/bin/$cli"
    chmod 755 "/usr/local/bin/$cli"
done
docker exec "$name" rabbitmq-plugins enable rabbitmq_prometheus
RABBIT
done

echo "== 2/4 restart ingests with RABBITMQ_HOSTS (queues are declared on the owning broker)"
for ip in "${SERVERS[@]}"; do
    echo "ingest $ip"
    # The benchmark writes the same value into 90-tuning.conf every run; this file only makes it true before the first run.
    ssh "${SSH_OPTS[@]}" "$SSH_USER@$ip" "sudo -n mkdir -p /etc/systemd/system/skitrak-tomcat.service.d &&
        printf '[Service]\nEnvironment=\"RABBITMQ_HOSTS=$RABBITMQ_HOSTS\"\n' | sudo -n tee /etc/systemd/system/skitrak-tomcat.service.d/91-rabbit-brokers.conf >/dev/null &&
        sudo -n systemctl daemon-reload && sudo -n systemctl restart skitrak-tomcat &&
        curl --retry 15 --retry-delay 2 --retry-all-errors -fsS --max-time 5 http://127.0.0.1:8080/ski-servlet/health"
    echo
done

echo "== 3/4 find queues on the wrong broker"
for ((k=0; k<count; k++)); do
    # name ready unacked consumers of every resort queue / DLQ on broker k
    stale=$(ssh "${SSH_OPTS[@]}" "${RABBIT_HOSTS[k]}" "sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged consumers" </dev/null |
        awk -v k="$k" -v n="$count" '$1 ~ /^resort\.(10|[1-9])(\.dlq)?$/ { split($1, p, "."); if ((p[2]-1) % n != k) print }')
    [[ -n $stale ]] || { echo "broker $((k+1)): no stale queues"; continue; }
    echo "broker $((k+1)) has queues it no longer owns:"; echo "$stale"
    if awk '$2 != 0 || $3 != 0 || $4 != 0 {bad=1} END {exit !bad}' <<<"$stale"; then
        echo "Some are not empty or still have a consumer. Stop the consumer (sudo systemctl stop skitrak-consumer) and wait until they drain, then re-run this script." >&2
        exit 1
    fi
    read -r -p "Delete these EMPTY queues from broker $((k+1))? (yes/no) " answer
    if [[ $answer == yes ]]; then
        while read -r name _; do
            ssh "${SSH_OPTS[@]}" "${RABBIT_HOSTS[k]}" "sudo -n rabbitmqctl -q delete_queue '$name'" </dev/null
        done <<<"$stale"
    else
        echo "Skipped. run-benchmark's queue reader will refuse duplicate queue names until they are removed." >&2
    fi
done

echo "== 4/4 queue policies per broker"
for ((k=0; k<count; k++)); do
    echo "broker $((k+1)) (${RABBIT_PRIVATE_IPS[k]})"
    ssh "${SSH_OPTS[@]}" "${RABBIT_HOSTS[k]}" "bash -s -- $k $count" < "$dir/setup/setup-rabbitmq.sh"
done
echo "Done. Start your benchmark as usual; run-benchmark.sh passes RABBITMQ_HOSTS=$RABBITMQ_HOSTS to ingest and consumer."

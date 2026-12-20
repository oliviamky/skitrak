#!/usr/bin/env bash
# Set EC2_IP to the Consumer instance. It may also equal EC1_IP for colocation.
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
source "$dir/setup-app-env.sh"
: "${EC2_IP:?Set EC2_IP to the consumer host in cluster.local.env}"
ssh "${ssh_opts[@]}" "$CONSUMER_HOST" sudo -n bash -s <<'REMOTE'
set -euo pipefail
dnf install -y java-17-amazon-corretto-devel
install -d -o ec2-user -g ec2-user -m 750 /home/ec2-user/skitrak
cat >/etc/systemd/system/skitrak-consumer.service <<'UNIT'
[Unit]
Description=SkiTrak RabbitMQ consumer
Wants=network-online.target
After=network-online.target
[Service]
User=ec2-user
WorkingDirectory=/home/ec2-user/skitrak
EnvironmentFile=/etc/skitrak-app.env
EnvironmentFile=/etc/skitrak-mongodb.env
ExecStart=/usr/bin/java -jar /home/ec2-user/skitrak/ski-consumer-1.0-SNAPSHOT.jar
Restart=on-failure
RestartSec=5
[Install]
WantedBy=multi-user.target
UNIT
REMOTE
install_app_env "$CONSUMER_HOST" skitrak-consumer.service
bash "$dir/deploy-redis.sh"
bash "$dir/deploy-ec2.sh"
ssh "${ssh_opts[@]}" "$CONSUMER_HOST" 'sudo -n systemctl enable skitrak-consumer'
SSH_OPTS=("${ssh_opts[@]}")   # rabbit_ssh (cluster.env) reads SSH_OPTS
for attempt in {1..20}; do
    if rabbit_ssh 'sudo -n rabbitmqctl -q list_queues name consumers' |
        awk '$1 ~ /^resort\.(10|[1-9])$/ && $2 == 1 {n++} END {exit n != 10}'; then
        echo 'Consumer registered on all ten resort queues.'
        exit 0
    fi
    sleep 3
done
echo 'Timed out waiting for the ten consumer registrations.' >&2
exit 1

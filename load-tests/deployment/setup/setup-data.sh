#!/usr/bin/env bash
# First install on dedicated Amazon Linux 2023 hosts. Run on the controller.
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
source "$dir/cluster.env"
: "${SSH_KEY:?}" "${EC4_IP:?}" "${EC5_IP:?}" "${EC6_IP:?}" "${RABBIT_PRIVATE_IP:?}" "${REDIS_PRIVATE_IP:?}" "${MONGO_PRIVATE_IP:?}"
[[ ${SINGLE_INGEST:-false} == true && $MONGO_AUTH_ENABLED == true && $MONGO_DATABASE == skitrak && $MONGO_AUTH_SOURCE == skitrak && $MONGO_PORT == 27017 ]]
# These generated credentials travel on SSH stdin, never in a remote command.
[[ $MONGO_PASSWORD =~ ^[[:alnum:]]{24,}$ && $RABBITMQ_PASSWORD =~ ^[[:alnum:]]{24,}$ ]]
[[ $MONGO_USERNAME =~ ^[a-zA-Z0-9_-]+$ && $RABBITMQ_USER =~ ^[a-zA-Z0-9_-]+$ ]]
ssh_opts=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new)
remote() { ssh "${ssh_opts[@]}" "$@"; }
case "${1:-all}" in
mongo|all)
    scp "${ssh_opts[@]}" "$PROJECT_ROOT/database/schema.js" "$MONGO_HOST:skitrak-schema.js"
    printf 'MONGO_USERNAME=%s\nMONGO_PASSWORD=%s\n' "$MONGO_USERNAME" "$MONGO_PASSWORD" |
        remote "$MONGO_HOST" "sudo -n sh -c 'umask 077; cat > /etc/skitrak-mongo-app.env'"
    remote "$MONGO_HOST" sudo -n bash -s -- "$MONGO_PRIVATE_IP" <<'MONGO'
set -euo pipefail
private=$1
schema="$PWD/skitrak-schema.js"
cat >/etc/yum.repos.d/mongodb-org-8.0.repo <<'REPO'
[mongodb-org-8.0]
name=MongoDB 8.0 for Amazon Linux 2023
baseurl=https://repo.mongodb.org/yum/amazon/2023/mongodb-org/8.0/$basearch/
gpgcheck=1
enabled=1
gpgkey=https://pgp.mongodb.com/server-8.0.asc
REPO
dnf -y install mongodb-org-server mongodb-mongosh
if ! grep -q '^# SkiTrak AL2023' /etc/mongod.conf; then
    if systemctl is-active --quiet mongod || [[ -e /var/lib/mongo/WiredTiger ]]; then
        echo "Existing unmanaged MongoDB installation; leaving it intact." >&2
        exit 1
    fi
    cat >/etc/mongod.conf.skitrak <<EOF
# SkiTrak AL2023
storage:
  dbPath: /var/lib/mongo
systemLog:
  destination: file
  logAppend: true
  path: /var/log/mongodb/mongod.log
net:
  port: 27017
  bindIp: 127.0.0.1,$private
security:
  authorization: enabled
EOF
    mv /etc/mongod.conf.skitrak /etc/mongod.conf
fi
systemctl enable --now mongod
for i in {1..30}; do (echo >/dev/tcp/127.0.0.1/27017) 2>/dev/null && break; sleep 1; done
umask 077
[[ -s /etc/skitrak-mongo-admin ]] || openssl rand -hex 32 >/etc/skitrak-mongo-admin
set -a
source /etc/skitrak-mongo-app.env
set +a
export SKITRAK_SCHEMA="$schema"
mongosh --quiet --eval '
    const admin = db.getSiblingDB("admin");
    const pwd = require("fs").readFileSync("/etc/skitrak-mongo-admin","utf8").trim();
    try { admin.auth("skitrakAdmin",pwd); } catch (e) {
        admin.createUser({user:"skitrakAdmin",pwd,roles:["root"]});
        admin.auth("skitrakAdmin",pwd);
    }
    const app = db.getSiblingDB("skitrak");
    const user = process.env.MONGO_USERNAME;
    if (!app.getUser(user)) app.createUser({user,pwd:process.env.MONGO_PASSWORD,roles:["readWrite"]});
    load(process.env.SKITRAK_SCHEMA);
'
mongosh --quiet --eval 'const app=db.getSiblingDB("skitrak"); app.auth(process.env.MONGO_USERNAME,process.env.MONGO_PASSWORD); print(app.swipes.getIndexes().length + " swipe indexes")'
MONGO
    ;;
rabbit|redis) ;;
*) echo "Usage: $0 [all|mongo|rabbit|redis]" >&2; exit 2 ;;
esac
if [[ ${1:-all} == rabbit || ${1:-all} == all ]]; then
    for ((k=0; k<${#RABBIT_HOSTS[@]}; k++)); do   # every RabbitMQ broker
    printf 'RABBITMQ_DEFAULT_USER=%s\nRABBITMQ_DEFAULT_PASS=%s\n' "$RABBITMQ_USER" "$RABBITMQ_PASSWORD" |
        remote "${RABBIT_HOSTS[k]}" "sudo -n sh -c 'umask 077; cat > /etc/skitrak-rabbit.env'"
    remote "${RABBIT_HOSTS[k]}" sudo -n bash -s -- "${RABBIT_PRIVATE_IPS[k]}" <<'RABBIT'
set -euo pipefail
dnf install -y docker
systemctl enable --now docker
name=skitrak-rabbitmq
if ! docker container inspect "$name" >/dev/null 2>&1; then
    docker run -d --name "$name" --hostname "$name" --restart unless-stopped \
        --env-file /etc/skitrak-rabbit.env -v skitrak-rabbit-data:/var/lib/rabbitmq \
        -p "$1:5672:5672" -p "$1:15692:15692" rabbitmq:4.2
else
    docker start "$name"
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
fi
if [[ ${1:-all} == redis || ${1:-all} == all ]]; then
    remote "$REDIS_SSH_HOST" 'sudo -n dnf install -y redis6'
    bash "$dir/deploy-redis.sh"
fi

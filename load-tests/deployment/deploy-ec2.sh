#!/usr/bin/env bash
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"

source "$PROJECT_ROOT/load-tests/deployment/mongodb-config.sh"
source "$PROJECT_ROOT/load-tests/deployment/deploy-mongodb.sh"

KEY="$SSH_KEY"
PROJECT="$PROJECT_ROOT/consumer-v3"

SERVICE="skitrak-consumer.service"
REMOTE_DIR="/home/ec2-user/skitrak"
JAR_NAME="ski-consumer-1.0-SNAPSHOT.jar"

SSH_OPTS=(-i "$KEY"  -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10)

# Compact and legacy raw BSON are intentionally incompatible. Refuse a mixed rollout.
verify_compact_db || { echo "ERROR: prepare the compact MongoDB schema before deployment" >&2; exit 1; }

[[ -r "$KEY" ]] || { echo "ERROR: key not found: $KEY" >&2; exit 1; }
[[ -f "$PROJECT/pom.xml" ]] || { echo "ERROR: pom.xml not found: $PROJECT/pom.xml" >&2; exit 1; }

# Avoid wiping JVM aggregation state while any resort messages remain.
echo '[1/6] Checking RabbitMQ resort queues on EC4...'
queue_status=$(ssh "${SSH_OPTS[@]}" "$RABBIT_HOST" \
  'sudo -n rabbitmqctl -q list_queues name messages_ready messages_unacknowledged' \
  | awk '$1 ~ /^resort\.(10|[1-9])$/ { ready += $2; unacked += $3; n++ }
         END { if (n != 10) exit 1; print ready, unacked }') || {
  echo 'ERROR: RabbitMQ queue check failed. Deployment cancelled.' >&2; exit 1;
}
read -r ready unacked <<< "$queue_status"
echo "Queue ready=$ready unacked=$unacked"
if (( ready != 0 || unacked != 0 )); then
  echo 'ERROR: queue not drained; deployment cancelled to protect in-memory state.' >&2
  exit 1
fi
echo 'IMPORTANT: Make sure no HTTP producers are sending new messages during deployment.'

# Build locally; must produce executable JAR expected by systemd.
echo '[2/6] Building Consumer on Mac...'
mvn -f "$PROJECT/pom.xml" clean package -DskipTests
JAR="$PROJECT/target/$JAR_NAME"
[[ -s "$JAR" ]] || { echo "ERROR: JAR not found: $JAR" >&2; exit 1; }
if ! unzip -p "$JAR" META-INF/MANIFEST.MF | grep -Eq '^(Main-Class|Start-Class): '; then
  echo 'ERROR: JAR has no Main-Class/Start-Class manifest; check packaging.' >&2
  exit 1
fi

# Confirm EC2 expected service path before touching the running service.
echo '[3/6] Verifying EC2 service and JAR path...'
service_config=$(ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" \
  "sudo -n systemctl cat '$SERVICE'; test -d '$REMOTE_DIR'") || {
  echo 'ERROR: unable to read EC2 systemd service or remote directory.' >&2; exit 1;
}
if [[ "$service_config" != *"$REMOTE_DIR/$JAR_NAME"* ]]; then
  echo 'ERROR: service does not appear to reference expected JAR path.' >&2; exit 1;
fi

echo '[4/6] Uploading Consumer JAR...'
scp "${SSH_OPTS[@]}" "$JAR" "$CONSUMER_HOST:$REMOTE_DIR/$JAR_NAME.new"
echo 'Synchronizing MongoDB configuration...'
sync_mongodb_uri "$CONSUMER_HOST" "$SERVICE"

# Stop only after upload. Preserve backup for a coordinated schema rollback.
echo '[5/6] Restarting Consumer (fail closed on startup failure)...'
ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" "SERVICE='$SERVICE' REMOTE_DIR='$REMOTE_DIR' JAR_NAME='$JAR_NAME' bash -s" <<'REMOTE'
set -euo pipefail
jar="$REMOTE_DIR/$JAR_NAME"
new="$jar.new"
backup="$jar.backup"
[[ -s "$new" ]] || { echo 'Missing staged JAR' >&2; exit 1; }

sudo -n systemctl stop "$SERVICE"
if [[ -f "$jar" ]]; then cp -p "$jar" "$backup"; fi
mv -f "$new" "$jar"
if ! sudo -n systemctl start "$SERVICE" || \
   ! sudo -n systemctl is-active --quiet "$SERVICE"; then
  echo 'ERROR: new service failed. Service stopped; backup may use legacy BSON. Do not restart it without coordinated DB rollback.' >&2
  sudo -n systemctl stop "$SERVICE" || true
  exit 1
fi
sudo -n systemctl status "$SERVICE" --no-pager -l
REMOTE

# Observe startup logs; the old run's summary, if emitted, is in its prior journal invocation.
echo '[6/6] Recent Consumer logs...'
ssh "${SSH_OPTS[@]}" "$CONSUMER_HOST" \
  "sudo -n journalctl -u '$SERVICE' -n 35 --no-pager -o cat"
echo 'Deployment finished. JVM in-memory Aggregator state has been reset.'
echo 'For historical summaries: sudo journalctl -u skitrak-consumer.service --no-pager | grep -E "CONSUMER_FINAL_STATS|CONSUMER_TIMING"'

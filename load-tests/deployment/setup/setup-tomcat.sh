#!/usr/bin/env bash
# From the controller: setup-tomcat.sh installs the data services and ingest.
# --app-only prepares ingest using already-installed MongoDB, RabbitMQ and Redis.
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
source "$dir/setup-app-env.sh"
: "${EC1_IP:?}"
target="$SSH_USER@$EC1_IP"
case "${1:-all}" in
all) bash "$dir/setup-data.sh" mongo; bash "$dir/setup-data.sh" rabbit ;;
--app-only) ;;
*) echo "Usage: $0 [--app-only]" >&2; exit 2 ;;
esac
ssh "${ssh_opts[@]}" "$target" sudo -n bash -s <<'REMOTE'
set -euo pipefail
dnf install -y java-17-amazon-corretto-headless tomcat9
if systemctl is-active --quiet tomcat9; then
    echo "Port owner tomcat9.service is already active; inspect before installing a second unit." >&2
    exit 1
fi
if [[ ! -e /opt/tomcat9 ]]; then ln -s /usr/share/tomcat9 /opt/tomcat9; fi
[[ $(readlink -f /opt/tomcat9) == /usr/share/tomcat9 ]]
install -m 644 /usr/lib/systemd/system/tomcat9.service /etc/systemd/system/skitrak-tomcat.service
install -d /etc/systemd/system/skitrak-tomcat.service.d
cat >/etc/systemd/system/skitrak-tomcat.service.d/50-app.conf <<'UNIT'
[Service]
EnvironmentFile=/etc/skitrak-app.env
EnvironmentFile=/etc/skitrak-mongodb.env
UNIT
REMOTE
install_app_env "$target" skitrak-tomcat.service
mvn -q -f "$PROJECT_ROOT/server-v2/pom.xml" package -DskipTests
scp "${ssh_opts[@]}" "$PROJECT_ROOT/server-v2/target/server-v2-1.0-SNAPSHOT.war" "$target:server-v2-1.0-SNAPSHOT.war"
ssh "${ssh_opts[@]}" "$target" 'sudo -n install -m 644 server-v2-1.0-SNAPSHOT.war /opt/tomcat9/webapps/.ski-servlet.new && sudo -n mv /opt/tomcat9/webapps/.ski-servlet.new /opt/tomcat9/webapps/ski-servlet.war'
bash "$dir/setup-data.sh" redis
ssh "${ssh_opts[@]}" "$target" bash -s -- "$RABBIT_PRIVATE_IP" "$MONGO_PRIVATE_IP" <<'REMOTE'
set -euo pipefail
for endpoint in "$1/5672" "$2/27017"; do
    timeout 5 bash -c "exec 3<>/dev/tcp/$endpoint" || { echo "Cannot reach $endpoint" >&2; exit 1; }
done
sudo -n systemctl enable skitrak-tomcat
sudo -n systemctl restart skitrak-tomcat
curl --retry 15 --retry-delay 2 --retry-all-errors -fsS --max-time 5 http://127.0.0.1:8080/ski-servlet/health
REMOTE
for ((i=0; i<${#RABBIT_HOSTS[@]}; i++)); do
    ssh "${ssh_opts[@]}" "${RABBIT_HOSTS[i]}" "bash -s -- $i ${#RABBIT_HOSTS[@]}" < "$dir/setup-rabbitmq.sh"
done

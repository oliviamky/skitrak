#!/usr/bin/env bash
set -euo pipefail
set +x

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"
SSH_OPTS=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10)
REDIS_MAXMEMORY_MB="${REDIS_MAXMEMORY_MB:-4096}"
MIGRATE_LEGACY_REDIS="${MIGRATE_LEGACY_REDIS:-false}"
[[ $MIGRATE_LEGACY_REDIS == true || $MIGRATE_LEGACY_REDIS == false ]] || exit 2

[[ "${REDIS_ENABLED:-true}" == true ]] || { echo 'ERROR: Redis is disabled' >&2; exit 1; }
[[ -n "${REDIS_SSH_HOST:-}" && "${REDIS_PRIVATE_IP:-}" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo 'ERROR: Missing Redis destination' >&2; exit 1; }
for value in "$REDIS_PORT" "$REDIS_MAXMEMORY_MB" "$REDIS_TTL_MS" "$METADATA_TTL_MS" "$REDIS_FAILURE_COOLDOWN_MS"; do
    [[ "$value" =~ ^[1-9][0-9]{0,5}$ ]] || { echo 'ERROR: Invalid Redis numeric configuration' >&2; exit 1; }
done
(( REDIS_PORT <= 65535 && REDIS_MAXMEMORY_MB <= 262144 && REDIS_TTL_MS <= 60000 && METADATA_TTL_MS <= 1000 && REDIS_FAILURE_COOLDOWN_MS <= 60000 )) || { echo 'ERROR: Redis configuration out of range' >&2; exit 1; }
for IP in "${SERVERS[@]}"; do
    [[ -n "$IP" && "$IP" != "$EC5_IP" && "$IP" != "$EC6_IP" ]] || { echo 'ERROR: Invalid ingest server role' >&2; exit 1; }
done

echo 'Ensuring dedicated Redis is running on EC6...'
ssh "${SSH_OPTS[@]}" "$REDIS_SSH_HOST" bash -s -- "$REDIS_PRIVATE_IP" "$REDIS_PORT" "$REDIS_MAXMEMORY_MB" "$MIGRATE_LEGACY_REDIS" <<'REMOTE'
set -euo pipefail
host="$1"; port="$2"; memory="$3"; migrate="$4"
# Keep headroom for Redis overhead, OS and temporary union results.
ram_kib=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
(( memory * 1024 <= ram_kib * 75 / 100 )) || { echo 'ERROR: Redis maxmemory must leave at least 25% RAM headroom' >&2; exit 1; }
command -v redis6-server >/dev/null
command -v redis6-cli >/dev/null
command -v flock >/dev/null
if systemctl cat skitrak-tomcat.service >/dev/null 2>&1; then
    echo 'Ensuring Tomcat is stopped and disabled on EC6...'

    sudo -n systemctl disable --now skitrak-tomcat.service

    if systemctl is-active --quiet skitrak-tomcat.service; then
        echo 'ERROR: Failed to stop Tomcat on EC6' >&2
        exit 1
    fi

    echo 'EC6 Tomcat stopped and disabled.'
fi
umask 077
dir="$HOME/skitrak-redis"
mkdir -p "$dir"
chmod 700 "$dir"
exec 9>"$dir/deploy.lock"
flock -x 9

if [[ ! -s "$dir/password" ]]; then
    if [[ -n "$(ss -H -ltn "sport = :$port")" ]]; then
        echo 'ERROR: Redis port already occupied; refusing to take over.' >&2
        exit 1
    fi
    openssl rand -hex 32 > "$dir/password"
fi
chmod 600 "$dir/password"
password=$(cat "$dir/password")
[[ "$password" =~ ^[0-9a-f]{64}$ ]] || { echo 'ERROR: Invalid Redis password file' >&2; exit 1; }
ping_redis() {
    [[ "$(REDISCLI_AUTH="$password" timeout 3 redis6-cli -h "$host" -p "$port" PING 2>/dev/null)" == PONG ]]
}

unit=skitrak-redis.service
managed=false
if systemctl is-active --quiet "$unit"; then managed=true; fi
legacy=false
if [[ -n "$(ss -H -ltn "sport = :$port")" ]]; then
    ping_redis || { echo 'ERROR: Redis port occupied or authentication failed' >&2; exit 1; }
    server_pid=$(REDISCLI_AUTH="$password" redis6-cli -h "$host" -p "$port" --raw INFO server |
        awk -F: '$1=="process_id" {gsub(/\r/, "", $2); print $2}')
    if [[ $managed == true ]]; then
        [[ $server_pid == "$(systemctl show "$unit" -p MainPID --value)" ]] || exit 1
    else
        [[ -s "$dir/redis.pid" && $server_pid == "$(cat "$dir/redis.pid")" ]] ||
            { echo 'ERROR: Listener does not match the dedicated Redis PID' >&2; exit 1; }
        legacy=true
    fi
fi

tmp=$(mktemp "$dir/redis.conf.XXXXXXXX")
cat > "$tmp" <<EOF
bind 127.0.0.1 $host
port $port
protected-mode yes
requirepass $password
maxmemory ${memory}mb
maxmemory-policy noeviction
save ""
appendonly no
daemonize no
dir $dir
pidfile $dir/redis.pid
logfile ""
EOF
mv -f "$tmp" "$dir/redis.conf"

sudo -n tee "/etc/systemd/system/$unit" >/dev/null <<EOF
[Unit]
Description=SkiTrak Redis
Wants=network-online.target
After=network-online.target

[Service]
Type=simple
User=$(id -un)
ExecStart=$(command -v redis6-server) "$dir/redis.conf"
Restart=on-failure
RestartSec=2
UMask=0077

[Install]
WantedBy=multi-user.target
EOF
sudo -n systemctl daemon-reload
sudo -n systemctl enable "$unit"
if [[ $legacy == true ]]; then
    if [[ $migrate != true ]]; then
        echo "$unit is enabled for the next boot. The existing unmanaged Redis still serves traffic." >&2
        echo "MIGRATE_LEGACY_REDIS=true permits a maintenance cutover that clears the volatile cache. Restart the consumer afterward to rebuild." >&2
        exit 1
    fi
    # Only the authenticated instance whose PID we matched above may be stopped.
    REDISCLI_AUTH="$password" timeout 120 redis6-cli -h "$host" -p "$port" SHUTDOWN NOSAVE
    for ((i=0; i<50; i++)); do
        [[ -z "$(ss -H -ltn "sport = :$port")" ]] && break
        sleep 0.2
    done
    [[ -z "$(ss -H -ltn "sport = :$port")" ]] || { echo 'ERROR: Legacy Redis did not stop' >&2; exit 1; }
fi
sudo -n systemctl start "$unit"
for ((i=0; i<50; i++)); do
    if ping_redis; then break; fi
    sleep 0.2
done
systemctl is-active --quiet "$unit"
systemctl is-enabled --quiet "$unit"
if [[ $managed == true ]]; then
    [[ "$(REDISCLI_AUTH="$password" redis6-cli -h "$host" -p "$port" CONFIG SET maxmemory-policy noeviction)" == OK ]]
    [[ "$(REDISCLI_AUTH="$password" redis6-cli -h "$host" -p "$port" CONFIG SET maxmemory "$((memory * 1024 * 1024))")" == OK ]]
fi
ping_redis || { echo 'ERROR: Redis failed health check' >&2; exit 1; }
actual=$(REDISCLI_AUTH="$password" timeout 3 redis6-cli -h "$host" -p "$port" --raw CONFIG GET maxmemory | tail -n 1)
[[ "$actual" == "$((memory * 1024 * 1024))" ]] || { echo 'ERROR: Running Redis maxmemory differs; controlled restart required' >&2; exit 1; }
policy=$(REDISCLI_AUTH="$password" timeout 3 redis6-cli -h "$host" -p "$port" --raw CONFIG GET maxmemory-policy | tail -n 1)
[[ "$policy" == noeviction ]] || { echo 'ERROR: Redis eviction policy unsafe' >&2; exit 1; }
echo 'EC6 Redis: PONG, memory limit and noeviction verified'
REMOTE

# Never print credentials or put them in remote command arguments.
password=$(ssh "${SSH_OPTS[@]}" "$REDIS_SSH_HOST" 'cat "$HOME/skitrak-redis/password"')
[[ "$password" =~ ^[0-9a-f]{64}$ ]] || { echo 'ERROR: Invalid Redis credential' >&2; exit 1; }

targets=("${SERVERS[@]}")
services=()
for IP in "${SERVERS[@]}"; do services+=(skitrak-tomcat.service); done
if [[ -n "$EC2_IP" ]]; then
    targets+=("$EC2_IP")
    services+=(skitrak-consumer.service)
fi
for index in "${!targets[@]}"; do
    IP=${targets[index]}
    host="$SSH_USER@$IP"
    service=${services[index]}
    echo "Checking Redis TCP connectivity from $IP..."
    ssh "${SSH_OPTS[@]}" "$host" "timeout 3 bash -c 'exec 3<>/dev/tcp/$REDIS_PRIVATE_IP/$REDIS_PORT'" || { echo 'ERROR: Redis unreachable; check private routing and Security Group' >&2; exit 1; }

    # Root-only environment file; no secrets in the systemd drop-in itself.
    {
        printf 'REDIS_ENABLED=true\nREDIS_HOST=%s\nREDIS_PORT=%s\nREDIS_PASSWORD=%s\n' "$REDIS_PRIVATE_IP" "$REDIS_PORT" "$password"
        printf 'REDIS_TTL_MS=%s\nMETADATA_TTL_MS=%s\nREDIS_FAILURE_COOLDOWN_MS=%s\n' "$REDIS_TTL_MS" "$METADATA_TTL_MS" "$REDIS_FAILURE_COOLDOWN_MS"
    } | ssh "${SSH_OPTS[@]}" "$host" "sudo -n sh -c 'set -e; umask 077; tmp=\$(mktemp /etc/skitrak-redis.env.XXXXXX); cat > \"\$tmp\"; chmod 600 \"\$tmp\"; mv -f \"\$tmp\" /etc/skitrak-redis.env; mkdir -p /etc/systemd/system/$service.d; printf \"[Service]\\nEnvironmentFile=/etc/skitrak-redis.env\\n\" > /etc/systemd/system/$service.d/95-redis.conf; systemctl daemon-reload'"
    echo "Redis configuration prepared for $IP (next service restart activates it)."
done
unset password

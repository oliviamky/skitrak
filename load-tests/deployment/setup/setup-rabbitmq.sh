
#!/usr/bin/env bash
set -euo pipefail

POLICY_NAME="skitrak-resort-limits"
QUEUE_PATTERN='^resort\.(10|[1-9])$'
# Position of this broker when the resort queues are sharded (run once per broker: setup-rabbitmq.sh <index> <count>).
BROKER_INDEX="${1:-0}"; BROKER_COUNT="${2:-1}"
owns() { (( ($1 - 1) % BROKER_COUNT == BROKER_INDEX )); }

POLICY='{
  "message-ttl": 3600000,
  "max-length": 100000,
  "overflow": "reject-publish",
  "dead-letter-exchange": "skitrak.dl"
}'

if ! command -v rabbitmqctl >/dev/null 2>&1; then
    echo "ERROR: rabbitmqctl not found"
    exit 1
fi

# Keep the Docker-backed CLI from consuming this script when it is sent over SSH stdin.
rabbitmqctl() { sudo -n rabbitmqctl "$@" </dev/null; }

# Only change limits after the existing topology has drained.
queues=$(rabbitmqctl -q list_queues -p / name messages_ready messages_unacknowledged)
bindings=$(rabbitmqctl -q list_bindings -p / source_name destination_name routing_key)
for i in {1..10}; do
    owns "$i" || continue
    queue="resort.$i"
    for name in "$queue" "$queue.dlq"; do
        awk -v name="$name" '$1 == name && $2 == "0" && $3 == "0" {ok=1} END {exit !ok}' <<< "$queues" ||
            { echo "Missing or nonempty queue: $name" >&2; exit 1; }
    done
    awk -v q="$queue" '$1=="skitrak.exchange" && $2==q && $3==q {main=1}
        $1=="skitrak.dl" && $2==q ".dlq" && $3==q {dlq=1} END {exit !(main && dlq)}' <<< "$bindings" ||
        { echo "Missing binding for $queue" >&2; exit 1; }
done
rabbitmqctl -q list_operator_policies -p / --formatter=json | python3 -c '
import json, re, sys
for policy in json.load(sys.stdin):
    if policy["name"] == "skitrak-overload":
        if policy["pattern"] != sys.argv[1]:
            sys.exit("Existing skitrak-overload policy covers a different scope")
    elif policy["apply-to"] != "exchanges" and any(
        re.search(policy["pattern"], "resort." + str(i)) for i in range(1, 11)
    ):
        sys.exit("Conflicting operator policy: " + policy["name"])
' "$QUEUE_PATTERN"

rabbitmqctl -q list_policies -p / --formatter=json | python3 -c '
import json, re, sys

for policy in json.load(sys.stdin):
    if policy["name"] == "skitrak-resort-limits" or policy["apply-to"] == "exchanges":
        continue
    if any(re.search(policy["pattern"], "resort." + str(i)) for i in range(1, 11)):
        sys.exit("Conflicting ordinary policy: " + policy["name"])
'

echo "Configuring RabbitMQ resort queues..."

rabbitmqctl set_policy -p / \
    --apply-to queues \
    "$POLICY_NAME" \
    "$QUEUE_PATTERN" \
    "$POLICY"

echo "Configuring Leaderboard queue expiration..."

rabbitmqctl set_policy -p / \
    --apply-to queues \
    skitrak-leaderboard-expiry \
    '^leaderboard\.server[0-9]+$' \
    '{"expires":600000}'

# Effective numeric limits use the lower applicable policy or queue argument.
rabbitmqctl set_operator_policy -p / --priority 50 --apply-to queues \
    skitrak-overload "$QUEUE_PATTERN" '{"max-length":20000,"overflow":"reject-publish","message-ttl":3600000}'
sudo -n rabbitmq-plugins enable rabbitmq_prometheus </dev/null
rabbitmqctl list_operator_policies -p /

echo "Verifying RabbitMQ policy..."

rabbitmqctl list_policies -p /

echo "RabbitMQ policy configuration completed."

#!/usr/bin/env bash
set -eo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cluster.env"
: "${SSH_USER:?Set SSH_USER in the environment or cluster.local.env}" "${SSH_KEY:?Set SSH_KEY in the environment or cluster.local.env}"
if [[ ! -r "$SSH_KEY" ]]; then
    echo "Cannot read SSH key: $SSH_KEY" >&2
    exit 2
fi

ssh_opts=(-nT -i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes
          -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10
          -o ServerAliveInterval=10 -o ServerAliveCountMax=2)

failed=0
numbers=(1 2 3 4 5 6 7 8 9)
if [[ ${SINGLE_INGEST:-false} == true ]]; then
    numbers=(1 4 5 6)
    [[ -z "$EC2_IP" || "$EC2_IP" == "$EC1_IP" ]] || numbers+=(2)
fi
for number in "${numbers[@]}"; do
    variable="EC${number}_IP"
    ip="${!variable}"
    if [[ -z "$ip" ]]; then
        echo "EC$number: missing $variable in the environment or cluster.local.env" >&2
    elif ssh "${ssh_opts[@]}" "$SSH_USER@$ip" 'exit 0'; then
        echo "EC$number ($ip): OK"
        continue
    else
        echo "EC$number ($ip): SSH failed" >&2
    fi
    failed=$((failed + 1))
done

echo "$((${#numbers[@]} - failed))/${#numbers[@]} SSH connections succeeded"
[[ "$failed" -eq 0 ]]

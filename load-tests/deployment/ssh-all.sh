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
for number in {1..9}; do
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

echo "$((9 - failed))/9 SSH connections succeeded"
[[ "$failed" -eq 0 ]]

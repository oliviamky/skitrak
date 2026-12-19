#!/usr/bin/env bash
set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$directory/cluster.env"
: "${EC7_IP:?Set EC7_IP for the client}" "${SSH_KEY:?Set SSH_KEY}"

ssh -i "$SSH_KEY" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10 \
    -o StrictHostKeyChecking=accept-new "$CLIENT_SSH_HOST" 'bash -s' <<'REMOTE'
set -euo pipefail
sudo -n dnf install -y java-17-amazon-corretto-devel maven-amazon-corretto17
java -version
/usr/bin/mvn -version
REMOTE

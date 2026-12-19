#!/usr/bin/env bash
set -euo pipefail

directory=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

usage() {
    printf 'Usage: %s [all|ingest|consumer|mongodb|rabbitmq|redis|client]\n' "$0"
    printf '%s\n' 'The default is all. Configure host addresses in cluster.local.env first.'
}

if (( $# > 1 )); then
    usage >&2
    exit 2
fi

case "${1:-all}" in
    all)
        source "$directory/cluster.env"
        : "${EC1_IP:?Set EC1_IP for ingest}" "${EC2_IP:?Set EC2_IP for Consumer}"
        : "${EC4_IP:?Set EC4_IP for RabbitMQ}" "${EC5_IP:?Set EC5_IP for MongoDB}"
        : "${EC6_IP:?Set EC6_IP for Redis}" "${EC7_IP:?Set EC7_IP for the client}"

        bash "$directory/setup/mongodb.sh"
        bash "$directory/setup-data.sh" rabbit
        # Ingest setup provisions Redis, creates the queues and applies RabbitMQ policy.
        bash "$directory/setup-tomcat.sh" --app-only
        bash "$directory/setup-consumer.sh"
        bash "$directory/setup/client.sh"
        ;;
    ingest|tomcat) exec bash "$directory/setup-tomcat.sh" --app-only ;;
    consumer) exec bash "$directory/setup-consumer.sh" ;;
    mongodb|mongo) exec bash "$directory/setup/mongodb.sh" ;;
    rabbitmq|rabbit) exec bash "$directory/setup-data.sh" rabbit ;;
    redis) exec bash "$directory/setup-data.sh" redis ;;
    client) exec bash "$directory/setup/client.sh" ;;
    -h|--help) usage ;;
    *) usage >&2; exit 2 ;;
esac

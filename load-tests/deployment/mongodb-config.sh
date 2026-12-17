#!/usr/bin/env bash

# Build MongoDB connection URI
mongo_uri() {
    local host="${1:-$MONGO_PRIVATE_IP}"
    local port="${2:-$MONGO_PORT}"
    local pool="${MONGO_MAX_POOL_SIZE:-20}"
    local base

    [[ "$pool" =~ ^[1-9][0-9]*$ ]] || {
        echo "ERROR: Invalid MONGO_MAX_POOL_SIZE" >&2
        return 1
    }

    case "$MONGO_AUTH_ENABLED" in
        true)
            if [[ -z "${MONGO_USERNAME:-}" ||
                  -z "${MONGO_PASSWORD:-}" ]]; then
                echo "ERROR: Missing MongoDB credentials" >&2
                return 1
            fi

            base="mongodb://${MONGO_USERNAME}:${MONGO_PASSWORD}@${host}:${port}/${MONGO_DATABASE}?authSource=${MONGO_AUTH_SOURCE}"
            ;;

        false)
            base="mongodb://${host}:${port}/${MONGO_DATABASE}?"
            ;;

        *)
            echo "ERROR: Invalid MONGO_AUTH_ENABLED" >&2
            return 1
            ;;
    esac

    if [[ "$MONGO_AUTH_ENABLED" == true ]]; then
        base+='&'
    fi

    printf '%s\n' \
        "${base}maxPoolSize=${pool}&${MONGO_OPTIONS}"
}

# Update existing MongoDB environment file
sync_mongodb_uri() {
    local host="$1"
    local service="$2"
    local uri

    case "$service" in
        skitrak-tomcat.service|skitrak-consumer.service) ;;
        *) echo "ERROR: Invalid service" >&2; return 1 ;;
    esac

    uri=$(mongo_uri) || return 1

    if [[ "$uri" == *[[:space:]]* || "$uri" == *\\* ||
          "$uri" == *\"* || "$uri" == *\'* ]]; then
        echo "ERROR: MongoDB credentials must be URL-encoded" >&2
        return 1
    fi

    printf 'MONGODB_URI=%s\n' "$uri" |
        ssh -i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10 "$host" "
            set -e

            sudo -n test -f /etc/skitrak-mongodb.env

            sudo -n systemctl show '$service' -p EnvironmentFiles |
                grep -Fq '/etc/skitrak-mongodb.env '

            sudo -n test ! -e /etc/systemd/system/${service}.d/99-mongodb.conf

            sudo -n sh -c 'umask 077;
                cat > /etc/skitrak-mongodb.env.new &&
                chmod 600 /etc/skitrak-mongodb.env.new &&
                mv -f /etc/skitrak-mongodb.env.new /etc/skitrak-mongodb.env'
        "
}
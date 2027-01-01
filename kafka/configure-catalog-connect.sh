#!/usr/bin/env bash
set -euo pipefail

kafka_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
auth_dir="$kafka_dir/.auth"
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f "$kafka_dir/../compose.yml")
admin_config=/etc/kafka/auth/admin.properties

configure_cluster() (
    local cluster=$1 broker_prefix=$2 client_file=$3
    shift 3
    local broker="${broker_prefix}-1"
    local bootstrap="${broker}:29092,${broker_prefix}-2:29092,${broker_prefix}-3:29092"
    if [[ ! -s "$auth_dir/$client_file" || ! -s "$auth_dir/$cluster/catalog-connect.scram" ]]; then
        umask 077
        work_dir=$(mktemp -d "$auth_dir/.catalog-connect.XXXXXX")
        trap 'rm -rf -- "$work_dir"' EXIT
        password=$(openssl rand -hex 32)
        printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password" > "$work_dir/user.scram"
        cp "$kafka_dir/kafka-client.properties" "$work_dir/client.properties"
        cat >> "$work_dir/client.properties" <<PROPERTIES
bootstrap.servers=$bootstrap
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="catalog-connect" password="$password";
PROPERTIES
        chmod 644 "$work_dir/user.scram"
        mv -- "$work_dir/user.scram" "$auth_dir/$cluster/catalog-connect.scram"
        mv -- "$work_dir/client.properties" "$auth_dir/$client_file"
    fi

    if ! "${compose[@]}" exec -T "$broker" /opt/kafka/bin/kafka-configs.sh \
        --bootstrap-server "$broker:29092" --command-config "$admin_config" \
        --alter --entity-type users --entity-name catalog-connect \
        --add-config-file /etc/kafka/auth/catalog-connect.scram </dev/null > /dev/null 2>&1; then
        printf 'Не удалось зарегистрировать catalog-connect в кластере %s.\n' "$cluster" >&2
        exit 1
    fi

    local -a acls=("${compose[@]}" exec -T "$broker" /opt/kafka/bin/kafka-acls.sh
        --bootstrap-server "$broker:29092" --command-config "$admin_config"
        --add --allow-principal User:catalog-connect --operation Read)
    while (( $# )); do
        "${acls[@]}" --topic "$1" </dev/null
        "${acls[@]}" --group "connect-$2" </dev/null
        shift 2
    done
)

configure_cluster primary kafka catalog-connect.properties \
    shop.products.allowed products-file client.requests client-requests-file shop.products.blocklist blocklist-file
configure_cluster mirror mirror catalog-connect-mirror.properties client.recommendations recommendations-file

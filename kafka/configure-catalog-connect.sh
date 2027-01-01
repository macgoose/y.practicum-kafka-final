#!/usr/bin/env bash
set -euo pipefail

kafka_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
auth_dir="$kafka_dir/.auth"
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f "$kafka_dir/../compose.yml")
admin_config=/etc/kafka/auth/admin.properties

if [[ ! -s "$auth_dir/catalog-connect.properties" || ! -s "$auth_dir/primary/catalog-connect.scram" ]]; then
    umask 077
    work_dir=$(mktemp -d "$auth_dir/.catalog-connect.XXXXXX")
    trap 'rm -rf -- "$work_dir"' EXIT
    password=$(openssl rand -hex 32)
    printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password" > "$work_dir/user.scram"
    cp "$kafka_dir/kafka-client.properties" "$work_dir/client.properties"
    cat >> "$work_dir/client.properties" <<PROPERTIES
bootstrap.servers=kafka-1:29092,kafka-2:29092,kafka-3:29092
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="catalog-connect" password="$password";
PROPERTIES
    chmod 644 "$work_dir/user.scram"
    mv -- "$work_dir/user.scram" "$auth_dir/primary/catalog-connect.scram"
    mv -- "$work_dir/client.properties" "$auth_dir/catalog-connect.properties"
fi

if ! "${compose[@]}" exec -T kafka-1 /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server kafka-1:29092 --command-config "$admin_config" \
    --alter --entity-type users --entity-name catalog-connect \
    --add-config-file /etc/kafka/auth/catalog-connect.scram > /dev/null 2>&1; then
    printf 'Не удалось зарегистрировать catalog-connect в основном кластере.\n' >&2
    exit 1
fi

acls=("${compose[@]}" exec -T kafka-1 /opt/kafka/bin/kafka-acls.sh
    --bootstrap-server kafka-1:29092 --command-config "$admin_config")
"${acls[@]}" --add --allow-principal User:catalog-connect --operation Read --topic shop.products.allowed
"${acls[@]}" --add --allow-principal User:catalog-connect --operation Read --group connect-products-file

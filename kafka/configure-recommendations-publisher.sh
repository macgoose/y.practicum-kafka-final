#!/usr/bin/env bash
set -euo pipefail

kafka_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
auth_dir="$kafka_dir/.auth"
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f "$kafka_dir/../compose.yml")

if [[ ! -s "$auth_dir/recommendations-publisher.properties" ||
      ! -s "$auth_dir/mirror/recommendations-publisher.scram" ]]; then
    umask 077
    work_dir=$(mktemp -d "$auth_dir/.recommendations-publisher.XXXXXX")
    trap 'rm -rf -- "$work_dir"' EXIT
    password=$(openssl rand -hex 32)
    printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password" > "$work_dir/publisher.scram"
    cp "$kafka_dir/kafka-client.properties" "$work_dir/publisher.properties"
    cat >> "$work_dir/publisher.properties" <<PROPERTIES
bootstrap.servers=mirror-1:29092,mirror-2:29092,mirror-3:29092
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="recommendations-publisher" password="$password";
PROPERTIES
    chmod 644 "$work_dir/publisher.scram"
    mv -- "$work_dir/publisher.scram" "$auth_dir/mirror/recommendations-publisher.scram"
    mv -- "$work_dir/publisher.properties" "$auth_dir/recommendations-publisher.properties"
fi

if ! "${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server mirror-1:29092 --command-config /etc/kafka/auth/admin.properties \
    --alter --entity-type users --entity-name recommendations-publisher \
    --add-config-file /etc/kafka/auth/recommendations-publisher.scram > /dev/null 2>&1; then
    printf 'Не удалось зарегистрировать recommendations-publisher в зеркальном кластере.\n' >&2
    exit 1
fi

"${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server mirror-1:29092 --command-config /etc/kafka/auth/admin.properties \
    --add --allow-principal User:recommendations-publisher --operation Write --topic client.recommendations

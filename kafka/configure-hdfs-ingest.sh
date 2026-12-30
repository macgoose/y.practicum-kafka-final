#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
kafka_dir=$(cd -- "$script_dir" && pwd)
auth_dir="$kafka_dir/.auth"
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f "$kafka_dir/../compose.yml")

# Храним пароль клиента и файл регистрации вместе с остальными секретами Kafka.
if [[ ! -s "$auth_dir/hdfs-ingest.properties" || ! -s "$auth_dir/mirror/hdfs-ingest.scram" ]]; then
    umask 077
    work_dir=$(mktemp -d "$auth_dir/.hdfs-ingest.XXXXXX")
    trap 'rm -rf -- "$work_dir"' EXIT
    password=$(openssl rand -hex 32)

    printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password" > "$work_dir/hdfs-ingest.scram"
    cat > "$work_dir/hdfs-ingest.properties" <<PROPERTIES
bootstrap.servers=mirror-1:29092,mirror-2:29092,mirror-3:29092
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="hdfs-ingest" password="$password";
ssl.truststore.type=PEM
ssl.truststore.location=/etc/ingest/ca.crt
group.id=analytics-hdfs-ingest
auto.offset.reset=earliest
max.poll.records=200
PROPERTIES
    chmod 644 "$work_dir/hdfs-ingest.scram" "$work_dir/hdfs-ingest.properties"
    mv -- "$work_dir/hdfs-ingest.scram" "$auth_dir/mirror/hdfs-ingest.scram"
    mv -- "$work_dir/hdfs-ingest.properties" "$auth_dir/hdfs-ingest.properties"
fi

# Kafka CLI может вывести пароль при ошибке регистрации. Собственный текст безопаснее.
if ! "${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server mirror-1:29092 --command-config /etc/kafka/auth/admin.properties \
    --alter --entity-type users --entity-name hdfs-ingest \
    --add-config-file /etc/kafka/auth/hdfs-ingest.scram > /dev/null 2>&1; then
    printf 'Не удалось зарегистрировать hdfs-ingest в зеркальном кластере.\n' >&2
    exit 1
fi

mirror_acls=(
    "${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-acls.sh
    --bootstrap-server mirror-1:29092 --command-config /etc/kafka/auth/admin.properties
)
"${mirror_acls[@]}" --add --allow-principal User:hdfs-ingest --operation Read \
    --topic primary.shop.products.allowed.v2 --topic primary.client.requests.v2
"${mirror_acls[@]}" --add --allow-principal User:hdfs-ingest --operation Read \
    --group analytics-hdfs-ingest

#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
kafka_dir=$(cd -- "$script_dir" && pwd)
auth_dir="$kafka_dir/.auth"
# Повторный запуск оставляет действующие пароли в силе.
if [[ -f "$auth_dir/mirror-maker.properties" ]]; then
    printf 'Используем существующие учётные данные из %s\n' "$auth_dir"
    exit 0
fi

# Готовим файлы в закрытом каталоге. При выходе trap удалит незавершённый результат.
umask 077
work_dir=$(mktemp -d "$kafka_dir/.auth.XXXXXX")
trap 'rm -rf -- "$work_dir"' EXIT

# Создаём отдельные учётные данные для узлов, администратора и MirrorMaker каждого кластера.
for cluster in primary mirror; do
    cluster_dir="$work_dir/$cluster"
    mkdir "$cluster_dir"
    node_password=$(openssl rand -hex 32)
    admin_password=$(openssl rand -hex 32)
    mm2_password=$(openssl rand -hex 32)

    cat > "$cluster_dir/broker.jaas" <<JAAS
KafkaServer {
    org.apache.kafka.common.security.plain.PlainLoginModule required
    username="node-$cluster"
    password="$node_password"
    user_node-$cluster="$node_password"
    user_acl-admin="$admin_password";
};
JAAS

    # К общим TLS-настройкам дописываем параметры входа администратора.
    cp "$kafka_dir/kafka-client.properties" "$cluster_dir/admin.properties"
    cat >> "$cluster_dir/admin.properties" <<PROPERTIES
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="acl-admin" password="$admin_password";
PROPERTIES

    printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$mm2_password" \
        > "$cluster_dir/mirror-maker.scram"
    printf '%s.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="mirror-maker" password="%s";\n' \
        "$cluster" "$mm2_password" >> "$work_dir/mirror-maker.properties"
done

# Java-приложения подключаются к основному кластеру со своими SCRAM-учётками.
for user in shop-api client-api; do
    password=$(openssl rand -hex 32)
    printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "$password" > "$work_dir/primary/$user.scram"
    cat > "$work_dir/$user.properties" <<PROPERTIES
spring.kafka.security.protocol=SASL_SSL
spring.kafka.ssl.trust-store-type=PEM
spring.kafka.ssl.trust-store-location=file:./kafka/.tls/ca.crt
spring.kafka.properties.sasl.mechanism=SCRAM-SHA-512
spring.kafka.properties.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$user" password="$password";
PROPERTIES
done

# Контейнеры читают смонтированные файлы, а родительский каталог на хосте закрыт.
chmod 755 "$work_dir/primary" "$work_dir/mirror"
chmod 644 "$work_dir/primary/"* "$work_dir/mirror/"* "$work_dir/mirror-maker.properties"
mv -T -- "$work_dir" "$auth_dir"
printf 'Учётные данные созданы в %s\n' "$auth_dir"

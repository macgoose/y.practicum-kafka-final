#!/usr/bin/env bash
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
kafka_dir=$(cd -- "$script_dir" && pwd)

# По умолчанию используем Docker Compose. Для Podman передайте podman-compose.
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f "$kafka_dir/docker-compose.yml")
admin_config=/etc/kafka/auth/admin.properties

# Команды выполняются внутри контейнеров, где доступен файл администратора.
primary_users=(
    "${compose[@]}" exec -T kafka-1 /opt/kafka/bin/kafka-configs.sh
    --bootstrap-server kafka-1:29092 --command-config "$admin_config"
)
mirror_users=(
    "${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-configs.sh
    --bootstrap-server mirror-1:29092 --command-config "$admin_config"
)

# Сначала регистрируем SCRAM-учётки. Kafka CLI может вывести пароль при ошибке,
# поэтому скрываем его вывод и сообщаем, на какой учётке остановился скрипт.
for user in shop-api client-api mirror-maker schema-registry; do
    if ! "${primary_users[@]}" --alter --entity-type users --entity-name "$user" \
        --add-config-file "/etc/kafka/auth/$user.scram" > /dev/null 2>&1; then
        printf 'Не удалось зарегистрировать %s в основном кластере.\n' "$user" >&2
        exit 1
    fi
done

if ! "${mirror_users[@]}" --alter --entity-type users --entity-name mirror-maker \
    --add-config-file /etc/kafka/auth/mirror-maker.scram > /dev/null 2>&1; then
    printf 'Не удалось зарегистрировать mirror-maker в зеркальном кластере.\n' >&2
    exit 1
fi

primary_acls=(
    "${compose[@]}" exec -T kafka-1 /opt/kafka/bin/kafka-acls.sh
    --bootstrap-server kafka-1:29092 --command-config "$admin_config"
)
mirror_acls=(
    "${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-acls.sh
    --bootstrap-server mirror-1:29092 --command-config "$admin_config"
)

# Каждое приложение может писать в свой топик.
"${primary_acls[@]}" --add --allow-principal User:shop-api \
    --topic shop.products.raw --topic shop.products.raw.v2 --operation Write
"${primary_acls[@]}" --add --allow-principal User:client-api \
    --topic client.requests --topic client.requests.v2 --operation Write

# Registry хранит схемы в _schemas и использует свою группу.
"${primary_acls[@]}" --add --allow-principal User:schema-registry \
    --topic _schemas --operation Read --operation Write --operation DescribeConfigs
"${primary_acls[@]}" --add --allow-principal User:schema-registry \
    --group schema-registry --operation Read

# MirrorMaker читает исходные топики и управляет их копиями в зеркальном кластере.
"${primary_acls[@]}" --add --allow-principal User:mirror-maker \
    --topic shop.products.raw --topic shop.products.raw.v2 --topic shop.products.allowed \
    --topic client.requests --topic client.requests.v2 \
    --operation Read --operation DescribeConfigs

"${mirror_acls[@]}" --add --allow-principal User:mirror-maker \
    --topic primary.shop.products.raw --topic primary.shop.products.allowed \
    --topic primary.shop.products.raw.v2 --topic primary.client.requests --topic primary.client.requests.v2 \
    --topic primary.heartbeats \
    --operation Create --operation Write --operation Alter --operation DescribeConfigs --operation AlterConfigs

# Служебные топики Kafka Connect и группы MirrorMaker.
"${primary_acls[@]}" --add --allow-principal User:mirror-maker \
    --topic mm2-configs.mirror.internal --topic mm2-offsets.mirror.internal \
    --topic mm2-status.mirror.internal --topic mm2-offset-syncs.mirror.internal --topic heartbeats \
    --operation Create --operation Write --operation Read --operation DescribeConfigs
"${mirror_acls[@]}" --add --allow-principal User:mirror-maker \
    --topic mm2-configs.primary.internal --topic mm2-offsets.primary.internal \
    --topic mm2-status.primary.internal --topic heartbeats \
    --operation Create --operation Write --operation Read --operation DescribeConfigs

"${primary_acls[@]}" --add --allow-principal User:mirror-maker --group mirror-mm2 --operation Read
"${mirror_acls[@]}" --add --allow-principal User:mirror-maker --group primary-mm2 --operation Read

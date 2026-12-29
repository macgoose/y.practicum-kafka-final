#!/usr/bin/env bash
# Останавливаем скрипт при ошибке команды, неопределённой переменной или сбое в конвейере.
set -euo pipefail

script_dir=$(dirname -- "${BASH_SOURCE[0]}")
kafka_dir=$(cd -- "$script_dir" && pwd)

# По умолчанию используем Docker Compose. Для Podman передайте podman-compose.
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f "$kafka_dir/docker-compose.yml")
admin_config=/etc/kafka/auth/admin.properties

# Массив хранит команду и её аргументы отдельно. "${массив[@]}" раскрывает их без склеивания.
primary_topics=(
    "${compose[@]}" exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh
    --bootstrap-server kafka-1:29092
    --command-config "$admin_config"
)
mirror_topics=(
    "${compose[@]}" exec -T mirror-1 /opt/kafka/bin/kafka-topics.sh
    --bootstrap-server mirror-1:29092
    --command-config "$admin_config"
)

# Одинаковые настройки для всех топиков. Существующие топики пропускаем.
create_options=(
    --create --if-not-exists
    --partitions 1
    --replication-factor 3
    --config min.insync.replicas=2
)

# Товары и запросы поступают в основной кластер.
for topic in shop.products.raw shop.products.raw.v2 shop.products.allowed client.requests client.requests.v2; do
    "${primary_topics[@]}" "${create_options[@]}" --topic "$topic"
done

# Для списка запретов Kafka хранит актуальное состояние по ключу товара.
"${primary_topics[@]}" "${create_options[@]}" \
    --topic shop.products.blocklist \
    --config cleanup.policy=compact

# В служебном топике Registry хранит схемы и их версии.
"${primary_topics[@]}" "${create_options[@]}" \
    --topic _schemas \
    --config cleanup.policy=compact

# Готовые рекомендации публикуются в зеркальном кластере.
"${mirror_topics[@]}" "${create_options[@]}" --topic client.recommendations

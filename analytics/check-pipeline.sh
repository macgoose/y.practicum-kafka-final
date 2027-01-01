#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
if [[ "$#" -eq 0 ]]; then
    set -- docker compose
fi
compose=("$@" -f compose.yml)
hdfs=("${compose[@]}" exec -T namenode hdfs dfs)
registry_url=${SCHEMA_REGISTRY_URL:-http://localhost:8081}
run_id="smoke-$(date -u +%Y%m%dT%H%M%S)-$$"
output="/analytics/recommendations/$run_id"
client_jar=services/client-api/target/client-api-0.1.0-SNAPSHOT.jar
publisher_jar=services/recommendations-publisher/target/recommendations-publisher-0.1.0-SNAPSHOT.jar

for file in "$client_jar" "$publisher_jar" kafka/.auth/recommendations-publisher.properties; do
    if [[ ! -s "$file" ]]; then
        printf 'Отсутствует %s. Сначала запустите стенд через start.sh.\n' "$file" >&2
        exit 1
    fi
done

expected=$(jq -cn --arg run "$run_id" '["a", "b"] | map({
    user_id: ($run + "-" + .),
    product_ids: [($run + "-product-" + .)]
})')
schema_id=$(curl -fsS --max-time 10 "$registry_url/subjects/shop.products.raw-value/versions/latest" |
    jq -er '.id | numbers')

printf 'Тест %s. Публикация двух товаров на вход потокового фильтра.\n' "$run_id"
jq -r --arg timestamp "$(date -u +%FT%TZ)" '
    .[] | .product_ids[0] as $id | [
        $id,
        ({
            product_id: $id, name: ("Тестовый товар " + .user_id),
            description: "", price: {amount: 1, currency: "RUB"},
            category: "smoke-test", brand: "smoke-test", stock: {available: 1, reserved: 0},
            sku: $id, tags: [], images: [], specifications: {},
            created_at: $timestamp, updated_at: $timestamp, index: $id, store_id: "smoke-test"
        } | tojson)
    ] | @tsv
' <<< "$expected" |
    "${compose[@]}" run --rm --no-deps -T \
        -v "$PWD/kafka/.auth/primary/admin.properties:/etc/kafka/auth/admin.properties:ro" \
        -v "$PWD/kafka/.tls/ca.crt:/etc/kafka/tls/ca.crt:ro" \
        --entrypoint /usr/bin/kafka-json-schema-console-producer schema-registry \
        --bootstrap-server kafka-1:29092 --topic shop.products.raw \
        --producer.config /etc/kafka/auth/admin.properties --sync \
        --property schema.registry.url=http://schema-registry:8081 \
        --property "value.schema.id=$schema_id" --property auto.register=false \
        --property normalize.schemas=true --property json.fail.invalid.schema=true \
        --property parse.key=true --property key.serializer=org.apache.kafka.common.serialization.StringSerializer

client=(java -jar "$client_jar" --spring.config.additional-location=file:./kafka/.auth/client-api.properties)
for suffix in a b; do
    user_id="$run_id-$suffix"
    "${client[@]}" search "$user_id" "$user_id"
    "${client[@]}" recommendations "$user_id"
done

printf 'Ожидание записей из зеркальной Kafka в HDFS.\n'
inputs_arrived() {
    timeout 15s "${hdfs[@]}" -cat '/analytics/products-v2/partition-*/*.jsonl' 2>/dev/null |
        jq -es --argjson expected "$expected" '. as $rows | all($expected[];
            .product_ids[0] as $id | any($rows[];
                .topic == "primary.shop.products.allowed" and .payload.product_id == $id)
        )' >/dev/null &&
    timeout 15s "${hdfs[@]}" -cat '/analytics/client-requests/partition-*/*.jsonl' 2>/dev/null |
        jq -es --argjson expected "$expected" '. as $rows | all($expected[];
            .user_id as $id |
            any($rows[]; .topic == "primary.client.requests" and .payload.user_id == $id
                and .payload.type == "PRODUCT_SEARCH" and .payload.query == $id) and
            any($rows[]; .topic == "primary.client.requests" and .payload.user_id == $id
                and .payload.type == "RECOMMENDATIONS_REQUESTED")
        )' >/dev/null
}

deadline=$((SECONDS + 120))
until inputs_arrived; do
    if (( SECONDS >= deadline )); then
        printf 'HDFS не содержит все события теста %s. Проверьте product-filter, MirrorMaker и kafka-to-hdfs.\n' "$run_id" >&2
        exit 1
    fi
    sleep 3
done

"${compose[@]}" exec -T spark-master /opt/spark/bin/spark-sql \
    --master spark://spark-master:7077 --conf spark.driver.host=spark-master \
    --conf spark.cores.max=2 --conf spark.sql.shuffle.partitions=8 \
    --hivevar products_path=hdfs://namenode:8020/analytics/products-v2 \
    --hivevar requests_path=hdfs://namenode:8020/analytics/client-requests \
    --hivevar "output_path=hdfs://namenode:8020$output" --hivevar top_n=1 \
    -f /opt/analytics/recommendations.sql

"${hdfs[@]}" -test -e "$output/_SUCCESS"
check_recommendations='
    ($expected | map(.user_id)) as $users |
    map(select(.user_id as $user | $users | index($user))) |
    sort_by(.user_id) |
    if . == $expected then . else error("Неожиданные рекомендации: " + tojson) end
'
"${hdfs[@]}" -cat "$output/part-*" | jq -es --argjson expected "$expected" "$check_recommendations"

"${compose[@]}" --profile batch run --rm --no-deps -T recommendations-publisher "hdfs://namenode:8020$output"

"${compose[@]}" run --rm --no-deps -T \
    -v "$PWD/kafka/.auth/mirror/admin.properties:/etc/kafka/auth/admin.properties:ro" \
    -v "$PWD/kafka/.tls/ca.crt:/etc/kafka/tls/ca.crt:ro" \
    --entrypoint /usr/bin/kafka-json-schema-console-consumer schema-registry \
    --bootstrap-server mirror-1:29092 --topic client.recommendations \
    --consumer.config /etc/kafka/auth/admin.properties \
    --property schema.registry.url=http://schema-registry:8081 \
    --property print.key=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
    --from-beginning --timeout-ms 10000 |
    jq -Res --argjson expected "$expected" '
        ($expected | map(.user_id)) as $users |
        split("\n") | map(split("\t") | select(.[0] as $key | $users | index($key)) |
            .[0] as $key | (.[1] | fromjson) |
            if .user_id == $key then . else error("Ключ Kafka не совпадает с user_id: " + $key) end
        ) | '"$check_recommendations"

printf 'Маршрут Kafka → HDFS → Spark → client.recommendations проверен. Результат HDFS: %s\n' "$output"

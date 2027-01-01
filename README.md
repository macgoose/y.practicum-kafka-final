# Финальный проект Kafka

Аналитическая платформа для маркетплейса. Стенд принимает товары и клиентские запросы, фильтрует запрещённые товары и через Kafka Connect выгружает разрешённые товары в файл каталога. MirrorMaker копирует топики в зеркальную Kafka, откуда данные поступают в HDFS для расчёта рекомендаций в Spark.

## Технологии

- Java 21, Maven, Spring Boot, Spring for Apache Kafka, Kafka Streams и Jackson.
- Apache Kafka 4.1.1 в режиме KRaft, Kafka Connect, MirrorMaker 2, Confluent Schema Registry и JSON Schema.
- Apache Hadoop 3.4.2 (HDFS), Apache Spark 3.5.6 Standalone, Docker Compose и OpenSSL.

## Архитектура и логика

- [services/](services/) содержит Java-модули приложений, аналитики и конвертер каталога для Kafka Connect. Общий [pom.xml](services/pom.xml) собирает их командой `mvn -f services/pom.xml package`.
- [kafka/](kafka/) содержит схемы, настройки брокеров и MirrorMaker и скрипты подготовки учёток, топиков и ACL.
- [analytics/](analytics/) содержит настройки HDFS и пакетную задачу Spark SQL. В стенде один NameNode, один DataNode и один Spark worker.
- [compose.yml](compose.yml) связывает инфраструктуру в одном Compose-проекте. В обоих Kafka-кластерах по три узла KRaft. Приложения и MirrorMaker подключаются через `SASL_SSL` с SCRAM-учётками и ACL. Schema Registry хранит схемы в `_schemas` основного кластера, а потребители обоих кластеров используют один Registry.

| Кластер | Топик | Назначение |
| --- | --- | --- |
| Основной | `shop.products.raw` | SHOP API отправляет товары. Ключ — `product_id`. |
| Основной | `shop.products.allowed` | Выход фильтра для каталога и аналитики. Использует ту же JSON Schema товара. |
| Основной | `shop.products.blocklist` | Состояние списка запретов по ключу `product_id`. Топик с компакцией. |
| Основной | `client.requests` | CLIENT API отправляет запросы поиска и рекомендаций. |
| Зеркальный | `primary.shop.products.allowed`, `primary.client.requests` | MirrorMaker создаёт копии. Из них сервис выгрузки читает данные в HDFS. |
| Зеркальный | `client.recommendations` | Рекомендации из пакетного расчёта. Ключ — `user_id`. |

MirrorMaker также копирует `shop.products.raw`. Приложения загружают версию 1 JSON Schema перед отправкой, а Kafka хранит значение с идентификатором схемы. Схемы лежат в [kafka/schemas/](kafka/schemas/).

SHOP API читает массив товаров из файла. CLIENT API публикует событие и после подтверждения Kafka ищет товары или готовые рекомендации в локальном JSONL. Для поиска по выгрузке Kafka Connect передайте `--client.products-file=file:./catalog/data/products.jsonl`.

Сервис `kafka-to-hdfs` декодирует обе схемы, пишет файлы в `/analytics/products-v2` и `/analytics/client-requests` и коммитит смещения после записи. Строка JSONL содержит `topic`, `partition`, `offset` и `payload`. Для дедупликации в Spark используйте первые три поля.

## Запуск

Нужны JDK 21, Maven, Docker Compose, OpenSSL, curl и jq. Из корня репозитория запустите:

```bash
bash start.sh
```

Для Podman используйте `bash start.sh podman-compose`. Скрипт собирает модули, запускает инфраструктуру, готовит топики и права, регистрирует схемы и запускает фильтр товаров, Kafka Connect и выгрузку в HDFS. Локальные ключи и пароли находятся в игнорируемых Git каталогах `kafka/.tls/` и `kafka/.auth/`.

Запустите приложения в терминале:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094
java -jar services/shop-api/target/shop-api-0.1.0-SNAPSHOT.jar \
  --spring.config.additional-location=file:./kafka/.auth/shop-api.properties
java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar search user-42 "умные часы" \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar recommendations user-42 \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
```

Свой файл можно указать через `--shop.products-file=file:...`, `--client.products-file=file:...` или `--client.recommendations-file=file:...`. Другую зарегистрированную версию схемы выбирают через `--shop.schema-version=N` и `--client.schema-version=N`. Адрес Registry по умолчанию — `http://localhost:8081`, переопределяется через `SCHEMA_REGISTRY_URL`.

## Проверка

```bash
docker compose -f compose.yml ps
curl -fsS http://localhost:8081/subjects
docker compose -f compose.yml exec -T namenode hdfs dfs -ls -R /analytics
docker compose -f compose.yml exec -T mirror-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server mirror-1:29092 --command-config /etc/kafka/auth/admin.properties \
  --describe --group analytics-hdfs-ingest
```

После вызова CLIENT API появятся записи в `/analytics/client-requests`. При отсутствии новых сообщений отставание группы должно быть `0`. [HDFS](http://localhost:9870) показывает один живой DataNode, [Spark](http://localhost:8082) — один worker со статусом `ALIVE`.

Spark может проверить выгрузку запросов напрямую:

```bash
docker compose -f compose.yml exec -T spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 --conf spark.driver.host=spark-master \
  -e "CREATE TEMPORARY VIEW requests USING json OPTIONS (
        path 'hdfs://namenode:8020/analytics/client-requests', recursiveFileLookup 'true');
      SELECT COUNT(DISTINCT topic, partition, offset) AS request_count FROM requests;"
```

Для остановки используйте `docker compose -f compose.yml down`. Состояние Kafka и HDFS хранится в именованных томах.

Чтобы удалить данные Kafka, Schema Registry и HDFS этого проекта и заново инициализировать стенд под Podman, выполните:

```bash
podman-compose -f compose.yml --profile batch down --volumes &&
    bash start.sh podman-compose
```

## Пакетный расчёт рекомендаций

Spark рекурсивно читает JSONL из HDFS и дедуплицирует события по `(topic, partition, offset)`. Для товара берётся название из версии с самым поздним `updated_at`. Spark приводит запросы и названия к нижнему регистру, нормализует пробелы и ищет фразу как подстроку названия. Каждое совпадение даёт товару один балл за поисковое событие.

Для каждого пользователя с событием `RECOMMENDATIONS_REQUESTED` формируется одна строка JSONL с `user_id` и упорядоченным массивом `product_ids`. При равных баллах порядок задаёт `product_id`. Если у пользователя нет совпадений, используется общий топ. Если совпадений нет и в общем рейтинге, массив пуст.

После запуска стенда выполните команды из корня репозитория в Bash. Для Podman задайте `compose=(podman-compose -f compose.yml)`.

```bash
compose=(docker compose -f compose.yml)
hdfs=("${compose[@]}" exec -T namenode hdfs dfs)

run_recommendations() {
    "${compose[@]}" exec -T spark-master /opt/spark/bin/spark-sql \
        --master spark://spark-master:7077 --conf spark.driver.host=spark-master \
        --conf spark.cores.max=2 --conf spark.sql.shuffle.partitions=8 \
        --hivevar products_path="hdfs://namenode:8020$1/products-v2" \
        --hivevar requests_path="hdfs://namenode:8020$1/client-requests" \
        --hivevar output_path="hdfs://namenode:8020$2" --hivevar top_n="$3" \
        -f /opt/analytics/recommendations.sql
}

output="/analytics/recommendations/$(date -u +%Y%m%dT%H%M%S)-$$"
run_recommendations /analytics "$output" 10
"${hdfs[@]}" -test -e "$output/_SUCCESS" &&
    "${hdfs[@]}" -cat "$output/part-*"
```

Третий аргумент `run_recommendations` — положительный размер топа. Используйте отдельный выходной каталог для каждого запуска. Публикатор читает готовый каталог с маркером `_SUCCESS`.

### Проверка на тестовых товарах

В той же оболочке загрузите тестовые JSONL в отдельный каталог HDFS. В примере есть обновлённое название товара, дубликат Kafka offset, два пользователя с разными интересами, запрос по устаревшему названию и синтетический поиск без `user_id` для проверки общего рейтинга.

```bash
demo="/analytics/recommendations-demo-$(date -u +%Y%m%dT%H%M%S)-$$"
"${hdfs[@]}" -mkdir -p "$demo/products-v2/partition-0" "$demo/client-requests/partition-0" "$demo/output"
"${hdfs[@]}" -chown spark "$demo/output"
"${hdfs[@]}" -put - "$demo/products-v2/partition-0/products.jsonl" \
    < analytics/test-data/products/partition-0/products.jsonl
"${hdfs[@]}" -put - "$demo/client-requests/partition-0/requests.jsonl" \
    < analytics/test-data/requests/partition-0/requests.jsonl

run_recommendations "$demo" "$demo/output/result" 3
"${hdfs[@]}" -test -e "$demo/output/result/_SUCCESS" &&
    "${hdfs[@]}" -cat "$demo/output/result/part-*" | jq -sc 'sort_by(.user_id)[]'
```

Ожидаемый результат:

```jsonl
{"user_id":"user-100","product_ids":["200","400","100"]}
{"user_id":"user-17","product_ids":["300"]}
{"user_id":"user-42","product_ids":["200","400"]}
{"user_id":"user-99","product_ids":["200","400","100"]}
```

## Публикация рекомендаций в Kafka

`start.sh` регистрирует JSON Schema `client.recommendations-value` и даёт SCRAM-учётке `recommendations-publisher` право записи в зеркальный топик `client.recommendations`. На уже запущенном стенде их можно подготовить отдельно:

```bash
mvn -f services/pom.xml package
bash kafka/configure-recommendations-publisher.sh podman-compose
bash kafka/register-schemas.sh client.recommendations
```

Для Docker Compose опустите аргумент `podman-compose`. Опубликуйте готовый расчёт, используя переменные из предыдущих примеров. Для тестового расчёта задайте `output="$demo/output/result"`.

```bash
"${compose[@]}" --profile batch run --rm --no-deps recommendations-publisher "hdfs://namenode:8020$output"
```

Публикатор ждёт подтверждения Kafka для каждой строки. Повторный запуск для того же каталога может добавить записи с теми же ключами.

Для проверки прочитайте сообщения консольным потребителем Confluent. Ключ печатается перед JSON-значением через табуляцию. Например, тестовый расчёт даёт запись с ключом `user-42` и значением `{"user_id":"user-42","product_ids":["200","400"]}`. Для проверки пустых массивов повторите тестовый расчёт с пустым каталогом товаров и опубликуйте его отдельный результат.

```bash
"${compose[@]}" run --rm --no-deps \
    -v "$PWD/kafka/.auth/mirror/admin.properties:/etc/kafka/auth/admin.properties:ro" \
    -v "$PWD/kafka/.tls/ca.crt:/etc/kafka/tls/ca.crt:ro" \
    --entrypoint /usr/bin/kafka-json-schema-console-consumer schema-registry \
    --bootstrap-server mirror-1:29092 --topic client.recommendations \
    --consumer.config /etc/kafka/auth/admin.properties \
    --property schema.registry.url=http://schema-registry:8081 \
    --property print.key=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
    --from-beginning --timeout-ms 10000
```

## Сквозная проверка шага 3

Запустите стенд и тест из корня репозитория. Для Docker Compose выполните команды без аргумента `podman-compose`.

```bash
bash start.sh podman-compose
bash analytics/check-pipeline.sh podman-compose
```

Скрипт отправляет два тестовых товара со схемой товара в `shop.products.raw`. Фильтр пропускает их в `shop.products.allowed`. CLIENT API отправляет поисковые запросы и запросы рекомендаций от двух тестовых пользователей. У каждого запуска свои идентификаторы товаров и пользователей.

Далее скрипт ждёт записи из зеркальных топиков в HDFS, запускает Spark с размером топа 1 и проверяет, что каждый тестовый пользователь получил свой товар. Публикатор отправляет рассчитанный пакет в `client.recommendations`, после чего консольный потребитель декодирует значения и сверяет рекомендации и ключи Kafka. При успехе скрипт выводит путь к отдельному результату в HDFS. При ошибке он завершится с ненулевым кодом.

Запускайте тест на учебном стенде. Тестовые события остаются в Kafka и HDFS, а пакет Spark также включает рекомендации для пользователей из предыдущих запусков.

## Потоковая фильтрация товаров

`product-filter` читает `shop.products.raw` и проверяет ключ `product_id` по `GlobalKTable` из компактируемого топика `shop.products.blocklist`. При старте Kafka Streams восстанавливает список из топика. Разрешённые записи пересылаются в `shop.products.allowed` с исходным ключом и идентификатором схемы в значении. Изменения списка действуют после того, как фильтр применил их. Ранее опубликованные товары остаются в Kafka и HDFS.

Управление списком после запуска стенда. Для Docker Compose замените первую строку на `compose=(docker compose -f compose.yml)`.

```bash
compose=(podman-compose -f compose.yml)
blocklist=("${compose[@]}" --profile tools run --rm --no-deps -T blocklist-cli)
"${blocklist[@]}" block 12345
"${blocklist[@]}" list
"${blocklist[@]}" unblock 12345
```

`list` печатает текущие идентификаторы, по одному на строку. `unblock` записывает tombstone с ключом товара и значением `null`.

Для проверки на учебном стенде заблокируйте `12345` и перезапустите фильтр. Дождитесь перехода в `RUNNING` в логах, затем отправьте демонстрационные товары из SHOP API. Перед каждой отправкой запишите текущие конечные смещения обоих выходных топиков, чтобы проверять только новые сообщения.

```bash
"${blocklist[@]}" block 12345
"${compose[@]}" restart product-filter
"${compose[@]}" logs --tail 30 product-filter

for entry in 'kafka-1 shop.products.allowed' 'mirror-1 primary.shop.products.allowed'; do
    read -r broker topic <<< "$entry"
    "${compose[@]}" exec -T "$broker" /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server "$broker:29092" --command-config /etc/kafka/auth/admin.properties \
        --topic "$topic" --time latest
done

java -jar services/shop-api/target/shop-api-0.1.0-SNAPSHOT.jar \
    --spring.config.additional-location=file:./kafka/.auth/shop-api.properties
```

Для чтения с сохранённого смещения используйте команду ниже. Для зеркала подставьте `broker=mirror-1` и `topic=primary.shop.products.allowed`. В первой партии ожидается только ключ `12346`. Затем выполните `"${blocklist[@]}" unblock 12345` и повторите проверку с новыми смещениями. После применения tombstone при повторной отправке ожидаются оба ключа. Перезапуск после `unblock` позволяет проверить восстановление уже обновлённого списка.

```bash
broker=kafka-1
topic=shop.products.allowed
offset=0 # Подставьте сохранённое конечное смещение партиции 0 для этого топика.
"${compose[@]}" exec -T "$broker" /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server "$broker:29092" --consumer.config /etc/kafka/auth/admin.properties \
    --topic "$topic" --partition 0 --offset "$offset" --timeout-ms 10000 \
    --property print.key=true --property print.value=false
```

## Выгрузка каталога через Kafka Connect

Worker `catalog-connect` запускается через `start.sh`. Коннектор `products-file` читает `shop.products.allowed` основного кластера с отдельной SCRAM-учёткой. Конвертер получает схему из Schema Registry и передаёт `FileStreamSinkConnector` одну строку JSON на товар. Каталог `catalog/data/` сохраняется на хосте между запусками.

```bash
curl -fsS http://localhost:8083/connectors/products-file/status | jq
tail -n 10 catalog/data/products.jsonl | jq -c '{product_id, name}'
podman-compose -f compose.yml logs --tail 100 catalog-connect
```

У коннектора и его задачи ожидается статус `RUNNING`. Файл появляется после первой выгрузки. Он хранит историю записей. Повторная отправка товара или повторное чтение Kafka после сбоя может добавить ещё одну строку с тем же `product_id`.

Для проверки создайте два товара с уникальными идентификаторами. Команды для Docker Compose используют `compose=(docker compose -f compose.yml)`.

```bash
compose=(podman-compose -f compose.yml)
blocklist=("${compose[@]}" --profile tools run --rm --no-deps -T blocklist-cli)
test_id="catalog-$(date -u +%Y%m%dT%H%M%S)-$$"
demo_dir=$(mktemp -d)
jq --arg id "$test_id" 'to_entries | map(
    .key as $n | .value | .product_id = ($id + "-" + ($n | tostring)) |
    .name = .product_id
)' services/shop-api/src/main/resources/products.json > "$demo_dir/products.json"

"${blocklist[@]}" block "$test_id-0"
"${compose[@]}" restart product-filter
"${compose[@]}" logs --tail 30 product-filter
```

Когда фильтр снова перейдёт в `RUNNING`, отправьте товары. После появления разрешённого товара в файле проверьте, что поиск возвращает товар `-1` и пропускает заблокированный товар `-0`.

```bash
shop=(java -jar services/shop-api/target/shop-api-0.1.0-SNAPSHOT.jar
    --spring.config.additional-location=file:./kafka/.auth/shop-api.properties)
search=(java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar
    --spring.config.additional-location=file:./kafka/.auth/client-api.properties
    --client.products-file=file:./catalog/data/products.jsonl search "$test_id")

"${shop[@]}" "--shop.products-file=file:$demo_dir/products.json"
jq -c --arg id "$test_id" 'select(.product_id | startswith($id))' catalog/data/products.jsonl
"${search[@]}" "$test_id-1"
"${search[@]}" "$test_id-0" # Ожидается [].

"${blocklist[@]}" unblock "$test_id-0"
"${compose[@]}" restart product-filter
"${compose[@]}" logs --tail 30 product-filter
```

После перехода фильтра в `RUNNING` повторно отправьте только разблокированный товар. Дождитесь его появления в файле и повторите поиск.

```bash
jq '[.[0]]' "$demo_dir/products.json" > "$demo_dir/unblocked.json"
"${shop[@]}" "--shop.products-file=file:$demo_dir/unblocked.json"
jq -c --arg id "$test_id-0" 'select(.product_id == $id)' catalog/data/products.jsonl
"${search[@]}" "$test_id-0"
```

# Финальный проект Kafka

Аналитическая платформа для маркетплейса. Стенд принимает товары и клиентские запросы, фильтрует запрещённые товары и через Kafka Connect выгружает разрешённые товары в файл каталога. MirrorMaker копирует топики в зеркальную Kafka, откуда данные поступают в HDFS для расчёта рекомендаций в Spark.

## Технологии

- Java 21, Maven, Spring Boot, Spring for Apache Kafka, Kafka Streams и Jackson.
- Apache Kafka 4.1.1 в режиме KRaft, Kafka Connect, MirrorMaker 2, Confluent Schema Registry и JSON Schema.
- Apache Hadoop 3.4.2 (HDFS), Apache Spark 3.5.6 Standalone, Docker Compose и OpenSSL.

## Архитектура и логика

- [Пользовательские сценарии](user-flow.md) показывают поиск товаров и получение рекомендаций через CLIENT API.
- [Асинхронные системные потоки](system-flow.md) показывают наполнение каталога, сбор данных в HDFS, пакетный расчёт и публикацию рекомендаций.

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

MirrorMaker также копирует `shop.products.raw`. Приложения загружают версию json schema перед отправкой, а Kafka хранит значение с идентификатором схемы. Схемы лежат в [kafka/schemas/](kafka/schemas/).

SHOP API читает массив товаров из JSON-файла и публикует каждый товар в топик `shop.products.raw` основного кластера. CLIENT API публикует событие в `client.requests` и читает результат из файлов Kafka Connect. Поиск использует `catalog/data/products.jsonl`, а команда рекомендаций берёт последнюю строку для нужного `user_id` из `catalog/data/recommendations.jsonl`.

Сервис `kafka-to-hdfs` читает разрешённые товары и клиентские запросы из зеркальной Kafka. Он пишет товары в `/analytics/products-v2`, а запросы в `/analytics/client-requests`. Оба пути находятся в HDFS. Spark читает из них два набора данных с разными схемами. Сервис подтверждает смещения в Kafka после записи файлов.

## Запуск

Нужны JDK 21, Maven, Docker Compose, OpenSSL, curl и jq. Из корня репозитория запустите:

```bash
bash start.sh
```

Для Podman используйте `bash start.sh podman-compose`. Скрипт собирает модули, запускает инфраструктуру, готовит топики и права, регистрирует схемы и запускает фильтр товаров, Kafka Connect и выгрузку в HDFS. Локальные ключи и пароли находятся в игнорируемых Git каталогах `kafka/.tls/` и `kafka/.auth/`.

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

Проверьте, сколько клиентских событий записано в HDFS. Запрос Spark SQL считает уникальные события по `(topic, partition, offset)`.

```bash
docker compose -f compose.yml exec -T spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 --conf spark.driver.host=spark-master \
  -e "CREATE TEMPORARY VIEW requests USING json OPTIONS (
        path 'hdfs://namenode:8020/analytics/client-requests', recursiveFileLookup 'true');
      SELECT COUNT(DISTINCT topic, partition, offset) AS request_count FROM requests;"
```

## Сценарий получения рекомендаций

Выполняйте команды из корня репозитория в одной оболочке Bash.

1. [Запустите стенд](#запуск). Kafka, HDFS и фоновые сервисы должны работать до отправки товаров и запросов.
2. [Опубликуйте товары через SHOP API](#публикация-товаров). Дождитесь, пока разрешённые товары появятся в `catalog/data/products.jsonl`.
3. [Отправьте поиск и запрос рекомендаций через CLIENT API](#отправка-клиентских-запросов). Используйте одного пользователя для обеих команд. Первый вызов `recommendations` может вернуть `[]`.
4. [Проверьте появление файлов в HDFS](#проверка). Для расчёта нужны товары в `/analytics/products-v2` и клиентские события в `/analytics/client-requests`.
5. [Запустите расчёт в Spark](#пакетный-расчёт-рекомендаций). Команда выведет результат из HDFS после появления маркера `_SUCCESS`.
6. [Запустите публикатор](#публикация-рекомендаций-в-kafka). Он отправит результат в зеркальный топик `client.recommendations`.
7. [Проверьте рекомендации через CLIENT API](#проверка-рекомендаций-через-client-api) после того, как Kafka Connect выгрузит результат в `catalog/data/recommendations.jsonl`.

### Публикация товаров

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094
java -jar services/shop-api/target/shop-api-0.1.0-SNAPSHOT.jar \
  --spring.config.additional-location=file:./kafka/.auth/shop-api.properties
```

Свой JSON-файл товаров можно указать через `--shop.products-file=file:...`. Для другой зарегистрированной версии схемы используйте `--shop.schema-version=N`. Адрес Registry по умолчанию — `http://localhost:8081`, переопределяется через `SCHEMA_REGISTRY_URL`.

### Отправка клиентских запросов

```bash
java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar search user-42 "умные часы" \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar recommendations user-42 \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
```

Путь к файлу товаров для поиска можно переопределить через `--client.products-file=file:...`. Для другой зарегистрированной версии схемы используйте `--client.schema-version=N`.

## Пакетный расчёт рекомендаций

Spark рекурсивно читает JSONL из HDFS и дедуплицирует события по `(topic, partition, offset)`. Для товара берётся название из версии с самым поздним `updated_at`. Spark приводит запросы и названия к нижнему регистру, нормализует пробелы и ищет фразу как подстроку названия. Каждое совпадение даёт товару один балл за поисковое событие.

Для каждого пользователя с событием `RECOMMENDATIONS_REQUESTED` формируется одна строка JSONL с `user_id` и упорядоченным массивом `product_ids`. При равных баллах порядок задаёт `product_id`. Если у пользователя нет совпадений, используется общий топ. Если совпадений нет и в общем рейтинге, массив пуст.

Когда в HDFS появятся файлы с товарами и запросами, выполните команды ниже. Для Podman замените первую строку на `compose=(podman-compose -f compose.yml)`.

```bash
compose=(docker compose -f compose.yml)
hdfs=("${compose[@]}" exec -T namenode hdfs dfs)
output="/analytics/recommendations/$(date -u +%Y%m%dT%H%M%S)-$$"

"${compose[@]}" exec -T spark-master /opt/spark/bin/spark-sql \
    --master spark://spark-master:7077 --conf spark.driver.host=spark-master \
    --conf spark.cores.max=2 --conf spark.sql.shuffle.partitions=8 \
    --hivevar products_path=hdfs://namenode:8020/analytics/products-v2 \
    --hivevar requests_path=hdfs://namenode:8020/analytics/client-requests \
    --hivevar output_path="hdfs://namenode:8020$output" --hivevar top_n=10 \
    -f /opt/analytics/recommendations.sql

"${hdfs[@]}" -test -e "$output/_SUCCESS" && "${hdfs[@]}" -cat "$output/part-*"
```

Параметр `top_n` задаёт максимальное число товаров в рекомендациях. Публикатор читает готовый каталог с маркером `_SUCCESS`.

## Публикация рекомендаций в Kafka

`start.sh` регистрирует JSON Schema `client.recommendations-value` и даёт SCRAM-учётке `recommendations-publisher` право записи в зеркальный топик `client.recommendations`. На уже запущенном стенде их можно подготовить отдельно:

```bash
mvn -f services/pom.xml package
bash kafka/configure-recommendations-publisher.sh podman-compose
bash kafka/register-schemas.sh client.recommendations
```

Для Docker Compose опустите аргумент `podman-compose`. Опубликуйте готовый расчёт в той же оболочке, где заданы `compose` и `output`.

```bash
"${compose[@]}" --profile batch run --rm --no-deps recommendations-publisher "hdfs://namenode:8020$output"
```

Публикатор ждёт подтверждения Kafka для каждой строки. Повторный запуск для того же каталога может добавить записи с теми же ключами.

Для проверки прочитайте сообщения консольным потребителем Confluent. Ключ `user_id` печатается перед JSON-значением через табуляцию. Сравните `product_ids` в опубликованной записи с результатом Spark для того же пользователя.

```bash
sed 's|^ssl.truststore.location=.*|ssl.truststore.location=/etc/schema-registry/tls/ca.crt|' \
    kafka/.auth/mirror/admin.properties |
    "${compose[@]}" exec -T schema-registry /usr/bin/kafka-json-schema-console-consumer \
    --bootstrap-server mirror-1:29092 --topic client.recommendations \
    --consumer.config /dev/stdin \
    --property schema.registry.url=http://localhost:8081 \
    --property print.key=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer \
    --from-beginning --timeout-ms 10000
```

## Проверка рекомендаций через CLIENT API

Дождитесь, пока последняя строка для `user-42` в файле Kafka Connect совпадёт с результатом Spark для этого пользователя.

```bash
jq -c 'select(.user_id == "user-42")' catalog/data/recommendations.jsonl | tail -n 1
java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar recommendations user-42 \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
```

CLIENT API вернёт массив `product_ids` из этой строки. Если записи для пользователя ещё нет, он вернёт `[]`. Путь к файлу можно переопределить через `--client.recommendations-file=file:...`.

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

Worker `catalog-connect` запускается через `start.sh`. Четыре задачи `FileStreamSinkConnector` дописывают по строке JSON на сообщение. Рабочий каталог `catalog/data/` сохраняется на хосте между запусками.

| Коннектор | Кластер | Топик | Файл в `catalog/data/` |
| --- | --- | --- | --- |
| `products-file` | Основной | `shop.products.allowed` | `products.jsonl` |
| `client-requests-file` | Основной | `client.requests` | `client-requests.jsonl` |
| `blocklist-file` | Основной | `shop.products.blocklist` | `blocklist.jsonl` |
| `recommendations-file` | Зеркальный | `client.recommendations` | `recommendations.jsonl` |

Товары, запросы и рекомендации декодируются по схемам из Schema Registry. В выгрузке блокировок `product_id` берётся из ключа Kafka, а `blocked` равен `true` для блокировки и `false` для tombstone при разблокировке. При первом запуске коннектор читает доступные записи. Компакция топика блокировок может удалить старые события до их выгрузки.

```bash
curl -fsS 'http://localhost:8083/connectors?expand=status' |
    jq 'map_values(.status | {connector: .connector.state, tasks: [.tasks[].state]})'
tail -n 10 catalog/data/products.jsonl | jq -c '{product_id, name}'
podman-compose -f compose.yml logs --tail 100 catalog-connect
```

У каждого коннектора и его задачи ожидается статус `RUNNING`. Строки появляются по мере чтения сообщений. Повторная отправка сообщения или повторное чтение Kafka после сбоя может добавить ещё одну строку.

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
    search "$test_id")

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

## Остановка стенда

Для остановки используйте `docker compose -f compose.yml down`. Состояние Kafka и HDFS хранится в именованных томах.

Чтобы удалить данные Kafka, Schema Registry и HDFS этого проекта и заново инициализировать стенд под Podman, выполните:

```bash
podman-compose -f compose.yml --profile batch down --volumes &&
    bash start.sh podman-compose
```

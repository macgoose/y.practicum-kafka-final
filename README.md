# Финальный проект Kafka

Аналитическая платформа для маркетплейса. Текущая реализация включает два консольных источника данных и два Kafka-кластера.

## Технологии

- Java 21 и Maven для сборки приложений.
- Spring Boot, Spring for Apache Kafka и Jackson для конфигурации, отправки событий и обработки JSON.
- Apache Kafka 4.1.1 в режиме KRaft, MirrorMaker 2, Confluent Schema Registry, JSON Schema, Docker Compose и OpenSSL.

## Архитектура и логика

- **SHOP API** читает [JSON-массив товаров](shop-api/src/main/resources/products.json). Каждый товар отправляется отдельным сообщением в `shop.products.raw.v2` с ключом `product_id`. Приложение дожидается подтверждения для каждого сообщения.
- **CLIENT API** отправляет запрос в `client.requests.v2`. После подтверждения Kafka команда читает свой файл в формате JSON Lines и выводит JSON-массив результатов. При отсутствии совпадений возвращается `[]`.
  - `search` ищет подстроку в названии товара без учёта регистра в [файле каталога](client-api/src/main/resources/products.jsonl). В Kafka отправляется `PRODUCT_SEARCH` с полем `query` и ключом `request_id`.
  - `recommendations` возвращает `product_ids` из последней записи для указанного `user_id` в [файле рекомендаций](client-api/src/main/resources/recommendations.jsonl). В Kafka отправляется `RECOMMENDATIONS_REQUESTED` с ключом `user_id`.
- **Kafka** запущена через [Docker Compose](kafka/docker-compose.yml). В основном и зеркальном кластерах по три узла KRaft с отдельными томами. С хоста основной кластер доступен на `localhost:9092–9094`, зеркальный — на `localhost:9192–9194`. В сети Compose адреса имеют вид `kafka-1:29092` и `mirror-1:29092`.
- **TLS** защищает подключения приложений, обмен между брокерами и кворум KRaft. Сертификаты шести узлов подписывает локальный CA. Приложения и MirrorMaker 2 доверяют его публичному сертификату. Для приложений и MirrorMaker 2 включены `SASL_SSL` и `SCRAM-SHA-512`. Для внутренних соединений узлов и администрирования используется `PLAIN` внутри TLS.
- **MirrorMaker 2** копирует входные товары и клиентские запросы обоих форматов, а также `shop.products.allowed` из основного кластера в зеркальный. В [конфигурации](kafka/mirror-maker.properties) задано направление копирования. Копии получают префикс `primary.`.
- **Schema Registry** хранит версии схем в `_schemas` основного кластера. Продюсеры отправляют JSON с идентификатором зарегистрированной схемы и проверяют данные перед отправкой. Потребители обоих кластеров используют один Registry, поэтому идентификатор схемы работает и на зеркале. HTTP API Registry доступен на `localhost:8081` и как `schema-registry:8081` в сети Compose.

| Кластер | Топик | Назначение |
| --- | --- | --- |
| Основной | `shop.products.raw.v2` | Входные товары от SHOP API. Значение проверяется по [схеме товара](kafka/schemas/shop-products.json). |
| Основной | `shop.products.allowed` | Разрешённые товары для Kafka Connect и аналитики. |
| Основной | `shop.products.blocklist` | Состояние списка запретов по ключу `product_id`, с компакцией. |
| Основной | `client.requests.v2` | Запросы поиска и рекомендаций от CLIENT API. Оба варианта описаны в [схеме запроса](kafka/schemas/client-requests.json). |
| Зеркальный | `client.recommendations` | Результаты аналитики по ключу `user_id` для выгрузки в файл рекомендаций. |

Записи в прежних топиках `shop.products.raw` и `client.requests` остаются обычным JSON. Для новых данных используются топики `.v2`, чтобы каждый топик содержал один формат. Схемы регистрируются как `shop.products.raw.v2-value` и `client.requests.v2-value` с политикой совместимости `BACKWARD`.

На следующих этапах аналитика будет читать `primary.shop.products.allowed` и `primary.client.requests.v2`. Потребители записей со схемой будут декодировать их через Registry, а в файловые хранилища выгружать обычный JSON Lines. Kafka Connect будет выгружать разрешённые товары из `shop.products.allowed` в файл каталога.

### Доступ к Kafka

На обоих кластерах действует `StandardAuthorizer` с запретом доступа по умолчанию. SHOP API может писать в топики входных товаров, CLIENT API — в топики клиентских запросов. У Schema Registry есть отдельная SCRAM-учётка с доступом к `_schemas`. MirrorMaker 2 читает исходные топики и управляет их копиями и своими служебными ресурсами. Скрипт [configure-kafka-acls.sh](kafka/configure-kafka-acls.sh) регистрирует сервисные учётки и назначает эти права.

## Запуск

Нужны JDK 21, Maven, OpenSSL, curl, jq и Docker Compose. Выполняйте команды из корня репозитория. При использовании Podman замените `docker compose` на `podman-compose`.

### Кластеры и топики

```bash
bash kafka/generate-kafka-tls.sh
bash kafka/generate-kafka-auth.sh
bash kafka/generate-schema-registry-auth.sh
docker compose -f kafka/docker-compose.yml up -d kafka-1 kafka-2 kafka-3 mirror-1 mirror-2 mirror-3
```

Скрипты сохраняют сертификаты и ключи в `kafka/.tls/`, а учётные данные — в `kafka/.auth/`. Обе папки исключены из Git. Повторный запуск использует существующие файлы.

Проверьте, что у каждого кластера есть лидер и три узла в `CurrentVoters`:

```bash
for broker in kafka-1 mirror-1; do
  docker compose -f kafka/docker-compose.yml exec -T "$broker" /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server "$broker:29092" \
    --command-config /etc/kafka/auth/admin.properties describe --status
done
```

Создайте топики в обоих кластерах. Скрипт использует одну партицию, три реплики и две минимальные синхронные реплики на топик. Повторный запуск пропускает существующие топики.

```bash
bash kafka/create-topics.sh
bash kafka/configure-kafka-acls.sh
docker compose -f kafka/docker-compose.yml up -d mirror-maker schema-registry
```

Для Podman передайте `podman-compose` первым аргументом обоих скриптов. Топики с префиксом `primary.` в зеркальном кластере создаёт MirrorMaker 2.

### Схемы и приложения

После запуска Registry дождитесь ответа API и зарегистрируйте схемы:

```bash
curl -fsS http://localhost:8081/subjects
bash kafka/register-schemas.sh
```

По умолчанию приложения используют Registry на `http://localhost:8081`. При другом адресе задайте `SCHEMA_REGISTRY_URL`. Перед первой отправкой приложение загружает версию 1 схемы для своего топика через HTTP. Чтобы выбрать другую зарегистрированную версию, передайте `--shop.schema-version=N` или `--client.schema-version=N`. JSON-файлы схем из `kafka/schemas/` используются скриптом регистрации.

```bash
mvn -f shop-api/pom.xml clean package
mvn -f client-api/pom.xml clean package

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094
java -jar shop-api/target/shop-api-0.1.0-SNAPSHOT.jar \
  --spring.config.additional-location=file:./kafka/.auth/shop-api.properties
java -jar client-api/target/client-api-0.1.0-SNAPSHOT.jar search "умные часы" \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
java -jar client-api/target/client-api-0.1.0-SNAPSHOT.jar recommendations user-42 \
  --spring.config.additional-location=file:./kafka/.auth/client-api.properties
```

Примеры файлов включены в JAR. Для своих файлов передайте соответствующий параметр с префиксом `file:`. Для смены топика укажите `--shop.topic` или `--client.topic` и заранее зарегистрируйте соответствующую схему для нового топика.

| Параметр | Формат файла |
| --- | --- |
| `--shop.products-file=file:./data/products.json` | JSON-массив товаров |
| `--client.products-file=file:./data/products.jsonl` | Один товар на строку |
| `--client.recommendations-file=file:./data/recommendations.jsonl` | Один объект с `user_id` и `product_ids` на строку |

Для проверки зеркала после запуска приложений запросите метаданные `primary.client.requests.v2`:

```bash
docker compose -f kafka/docker-compose.yml exec -T mirror-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server mirror-1:29092 --command-config /etc/kafka/auth/admin.properties \
  --describe --topic primary.client.requests.v2
```

Для чтения значений `.v2` используйте `KafkaJsonSchemaDeserializer` с адресом того же Registry. Ключи по-прежнему читаются как строки.

Для остановки выполните `docker compose -f kafka/docker-compose.yml down`.

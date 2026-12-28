# Финальный проект Kafka

## Шаг 1. SHOP API

Консольное приложение на Java 21, Spring Boot и Spring for Apache Kafka. Один запуск читает JSON-массив товаров, публикует каждый товар отдельным сообщением и завершает работу. Ключ сообщения — `product_id`, значение — JSON-объект товара. Приложение ждёт подтверждения Kafka для каждого сообщения. При ошибке процесс завершается с ненулевым кодом, а уже подтверждённые записи остаются в топике.

### Запуск

Нужны JDK 21, Maven и запущенный Kafka-брокер. Для локальной проверки с одним брокером создайте топик командой из дистрибутива Kafka.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic shop.products.raw --partitions 1 --replication-factor 1
```

Соберите и запустите приложение из корня репозитория.

```bash
mvn -f shop-api/pom.xml package
java -jar shop-api/target/shop-api-0.1.0-SNAPSHOT.jar
```

По умолчанию приложение читает [products.json](shop-api/src/main/resources/products.json), включённый в JAR, и подключается к `localhost:9092`. Можно указать другой брокер, входной файл и топик.

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
  java -jar shop-api/target/shop-api-0.1.0-SNAPSHOT.jar \
  --shop.products-file=file:./products.json --shop.topic=shop.products.raw
```

Чтобы проверить ключи и значения отправленных сообщений, прочитайте топик.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic shop.products.raw --from-beginning --property print.key=true
```

## Шаг 1. CLIENT API

Консольное приложение на Java 21, Spring Boot и Spring for Apache Kafka. Каждая команда публикует событие в `client.requests` и после подтверждения Kafka выводит в терминал JSON-массив результатов. При отсутствии совпадений результатом будет `[]`.

### Запуск

Для локальной проверки с одним брокером создайте топик и соберите JAR из корня репозитория.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic client.requests --partitions 1 --replication-factor 1
mvn -f client-api/pom.xml package
java -jar client-api/target/client-api-0.1.0-SNAPSHOT.jar search "умные часы"
java -jar client-api/target/client-api-0.1.0-SNAPSHOT.jar recommendations user-42
```

По умолчанию брокер доступен по адресу `localhost:9092`, а приложение читает примеры, включённые в JAR. Для своих файлов используйте абсолютный или относительный путь с префиксом `file:`.

```bash
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
  java -jar client-api/target/client-api-0.1.0-SNAPSHOT.jar search "часы" \
  --client.products-file=file:./data/products.jsonl --client.topic=client.requests

java -jar client-api/target/client-api-0.1.0-SNAPSHOT.jar recommendations user-42 \
  --client.recommendations-file=file:./data/recommendations.jsonl
```

### Файлы и события

Оба файла используют JSON Lines в UTF-8. Каждая непустая строка содержит один JSON-объект.

- [products.jsonl](client-api/src/main/resources/products.jsonl) содержит товары. `search` ищет подстроку в поле `name` без учёта регистра и возвращает полные JSON-объекты. На шаге 5 этот файл будет заполняться отфильтрованными товарами через Kafka Connect.
- [recommendations.jsonl](client-api/src/main/resources/recommendations.jsonl) содержит объекты с полями `user_id` и `product_ids`. `recommendations` возвращает массив идентификаторов из последней строки для указанного пользователя. Этот файл будет пополняться результатами из топика рекомендаций.

Событие Kafka содержит `request_id`, `type` и `timestamp`. У события `PRODUCT_SEARCH` есть поле `query`, ключом сообщения служит `request_id`. У события `RECOMMENDATIONS_REQUESTED` поле `user_id` также служит ключом сообщения.

```bash
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic client.requests --from-beginning --property print.key=true
```

# Финальный проект Kafka

Аналитическая платформа для маркетплейса. Сейчас стенд принимает товары и клиентские запросы, зеркалирует Kafka-топики и выгружает данные из зеркала в HDFS. Spark готов к пакетной обработке.

## Технологии

- Java 21, Maven, Spring Boot, Spring for Apache Kafka и Jackson.
- Apache Kafka 4.1.1 в режиме KRaft, MirrorMaker 2, Confluent Schema Registry и JSON Schema.
- Apache Hadoop 3.4.2 (HDFS), Apache Spark 3.5.6 Standalone, Docker Compose и OpenSSL.

## Архитектура и логика

- [services/](services/) содержит Java-модули `shop-api`, `client-api` и `kafka-to-hdfs`. Общий [pom.xml](services/pom.xml) собирает их командой `mvn -f services/pom.xml package`.
- [kafka/](kafka/) содержит схемы, настройки брокеров и MirrorMaker и скрипты подготовки учёток, топиков и ACL.
- [analytics/](analytics/) содержит настройки HDFS. В стенде один NameNode, один DataNode и один Spark worker.
- [compose.yml](compose.yml) связывает инфраструктуру в одном Compose-проекте. В обоих Kafka-кластерах по три узла KRaft. Приложения и MirrorMaker подключаются через `SASL_SSL` с SCRAM-учётками и ACL. Schema Registry хранит схемы в `_schemas` основного кластера, а потребители обоих кластеров используют один Registry.

| Кластер | Топик | Назначение |
| --- | --- | --- |
| Основной | `shop.products.raw.v2` | SHOP API отправляет товары. Ключ — `product_id`. |
| Основной | `shop.products.allowed.v2` | Выход фильтра для каталога и аналитики. Использует ту же JSON Schema товара. |
| Основной | `shop.products.blocklist` | Состояние списка запретов по ключу `product_id`. Топик с компакцией. |
| Основной | `client.requests.v2` | CLIENT API отправляет запросы поиска и рекомендаций. |
| Зеркальный | `primary.shop.products.allowed.v2`, `primary.client.requests.v2` | MirrorMaker создаёт копии. Из них сервис выгрузки читает данные в HDFS. |
| Зеркальный | `client.recommendations` | Выход будущего расчёта рекомендаций. Ключ — `user_id`. |

MirrorMaker также копирует `shop.products.raw.v2`. JSON Schema записей `.v2` зарегистрирована в Registry. Приложения загружают версию 1 перед отправкой, а Kafka хранит значение с идентификатором схемы. Схемы лежат в [kafka/schemas/](kafka/schemas/).

SHOP API читает массив товаров из файла. CLIENT API публикует событие и после подтверждения Kafka ищет товары или готовые рекомендации в локальном JSONL. Пока используются демонстрационные файлы. Потоковый фильтр, выгрузка каталога через Kafka Connect и расчёт рекомендаций в Spark — следующие этапы.

Сервис `kafka-to-hdfs` декодирует обе схемы, пишет файлы в `/analytics/products-v2` и `/analytics/client-requests` и коммитит смещения после записи. Строка JSONL содержит `topic`, `partition`, `offset` и `payload`. Для дедупликации в Spark используйте первые три поля.

## Запуск

Нужны JDK 21, Maven, Docker Compose, OpenSSL, curl и jq. Из корня репозитория запустите:

```bash
bash start.sh
```

Для Podman используйте `bash start.sh podman-compose`. Скрипт собирает модули, запускает инфраструктуру, готовит топики и права, регистрирует схемы и запускает выгрузку. Локальные ключи и пароли находятся в игнорируемых Git каталогах `kafka/.tls/` и `kafka/.auth/`.

Запустите приложения в терминале:

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094
java -jar services/shop-api/target/shop-api-0.1.0-SNAPSHOT.jar \
  --spring.config.additional-location=file:./kafka/.auth/shop-api.properties
java -jar services/client-api/target/client-api-0.1.0-SNAPSHOT.jar search "умные часы" \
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

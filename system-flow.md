# Асинхронные системные потоки

## Наполнение каталога разрешёнными товарами

```mermaid
sequenceDiagram
    participant Shop as SHOP API
    participant Primary as Основная Kafka
    participant Filter as Фильтр товаров
    participant Connect as Kafka Connect
    participant Catalog as catalog/data/products.jsonl

    Shop->>Primary: Записать товар в shop.products.raw с ключом product_id
    Primary-->>Filter: Передать товар из shop.products.raw
    Filter->>Filter: Проверить product_id по состоянию shop.products.blocklist
    opt Товар разрешён
        Filter->>Primary: Записать товар в shop.products.allowed
        Primary-->>Connect: Передать товар из shop.products.allowed
        Connect->>Connect: Декодировать значение через Schema Registry
        Connect->>Catalog: Добавить строку JSON
    end
```

## Сбор данных для рекомендаций

CLIENT API записывает `PRODUCT_SEARCH` и `RECOMMENDATIONS_REQUESTED` в `client.requests` и дожидается подтверждения Kafka перед чтением каталога или готовых рекомендаций. Доставка этих событий и разрешённых товаров в HDFS идёт в фоне.

```mermaid
sequenceDiagram
    participant Primary as Основная Kafka
    participant MM as MirrorMaker
    participant Mirror as Зеркальная Kafka
    participant Ingest as kafka-to-hdfs
    participant HDFS

    Primary-->>MM: client.requests и shop.products.allowed
    MM->>Mirror: Записать копии с префиксом primary.
    Mirror-->>Ingest: primary.client.requests и primary.shop.products.allowed
    Ingest->>Ingest: Декодировать значения через Schema Registry
    Ingest->>HDFS: Записать JSONL в /analytics/client-requests и /analytics/products-v2
    HDFS-->>Ingest: Пакет записан
    Ingest->>Mirror: Зафиксировать смещения Kafka
```

## Пакетный расчёт и публикация рекомендаций

На стенде расчёт Spark и публикатор запускаются отдельными командами. Входные данные берутся из выгрузки HDFS, доступной на момент расчёта.

```mermaid
sequenceDiagram
    participant Spark
    participant HDFS
    participant Publisher as Публикатор рекомендаций
    participant Mirror as Зеркальная Kafka

    Spark->>HDFS: Прочитать JSONL с товарами и клиентскими событиями
    HDFS-->>Spark: Входные данные
    Spark->>Spark: Дедуплицировать события и выбрать актуальные версии товаров
    Spark->>Spark: Построить личный и общий топ по событиям PRODUCT_SEARCH
    Spark->>Spark: Выбрать пользователей с RECOMMENDATIONS_REQUESTED
    Spark->>Spark: Для каждого выбрать личный топ, общий топ или пустой массив
    Spark->>HDFS: Записать результат в JSONL и завершить расчёт с маркером _SUCCESS

    Publisher->>HDFS: Проверить _SUCCESS и прочитать готовый результат
    HDFS-->>Publisher: Записи с user_id и упорядоченным массивом product_ids
    loop Для каждой записи
        Publisher->>Mirror: Записать в client.recommendations с ключом user_id
        Mirror-->>Publisher: Подтвердить запись
    end
```

Kafka Connect выгружает записи из зеркального топика `client.recommendations` в `catalog/data/recommendations.jsonl`. После выгрузки запись доступна при следующем вызове `recommendations`. Команды поиска и получения рекомендаций приведены в [пользовательских сценариях](user-flow.md).

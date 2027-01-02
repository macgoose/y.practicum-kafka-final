# Пользовательские сценарии

После `./start.sh` стенд готов принимать команды.

## Отправка товаров

`./app products` отправляет встроенный пример, а `./app products ./products.json` читает указанный JSON-массив. CLI ждёт появления разрешённых версий в каталоге до 30 секунд. Если каталог отстаёт, команда сообщает об этом после подтверждения отправки в Kafka.

## Поиск и рекомендации

```mermaid
sequenceDiagram
    actor User as Пользователь
    participant App as CLI
    participant Client as CLIENT API
    participant System as Стенд

    User->>App: ./app search user-42 "умные часы"
    App->>Client: Поиск
    Client->>System: PRODUCT_SEARCH
    Client-->>User: Товары из каталога или []
    User->>App: ./app recommendations user-42
    App->>Client: Запрос рекомендаций
    Client->>System: RECOMMENDATIONS_REQUESTED с request_id
    alt Ответ получен
        System-->>Client: Выгрузка с теми же user_id и request_id
        Client-->>User: Идентификаторы товаров или []
    else Истекло время ожидания
        Client-->>User: Ошибка с request_id
    end
```

[Асинхронные системные потоки](system-flow.md) показывают, как обновляются каталог и рекомендации.

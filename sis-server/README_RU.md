# sis_service

Декларативная библиотека маршрутизации сообщений RabbitMQ на Rust.

Позволяет описывать правила маршрутизации в YAML и применять их к входящим сообщениям
на основе AMQP-свойств и JSON-тела с поддержкой rate limiting и модификаций.

[English version](./README_EN.md)

## Возможности

- **Декларативные правила** — описание условий и действий в YAML
- **19 операторов** — `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `contains`, `matches` (regex), `exists`, `in`, `not_in`, `starts_with`, `ends_with`, `is_empty`, `is_not_empty`, `len_eq`, `len_gt`, `len_lt`, `type_of`, `has_key`
- **Составные условия** — `all` и `any` для логических комбинаций
- **Доступ к полям** — `routing_key`, `exchange`, `headers.*`, `body.*` (JSON path)
- **Действия** — `ack`, `reject`, `requeue`, `drop`, `publish`/`republish` с модификацией заголовков, тела и свойств
- **Rate limiting** — лимит сообщений за интервал с группировкой по ключу
- **DLX/DLQ** — поддержка Dead Letter Exchange для отклонённых сообщений
- **Graceful shutdown** — корректная остановка потребителя
- **Feature flags** — используйте только то, что нужно

## Быстрый старт

```toml
[dependencies]
sis_service = { path = "sis-server" }
```

### Только rules engine (без RabbitMQ)

```rust
use sis_service::rules::{MessageBuilder, RulesEngine, DefaultAction, RulesEngineBuilder};

#[tokio::main]
async fn main() {
    let (engine, _default_action) = RulesEngineBuilder::new()
        .yaml(r#"
rules:
  - name: "spam_filter"
    condition:
      field: "headers.x-spam"
      operator: "eq"
      value: true
    action:
      type: "reject"
      requeue: false
"#).unwrap()
        .default_action(DefaultAction::Ack)
        .build_relaxed();

    let msg = MessageBuilder::new()
        .routing_key("incoming.email")
        .header("x-spam", true)
        .body_json(r#"{"from": "spammer@example.com"}"#)
        .build();

    if let Some(action) = engine.evaluate(&msg).await {
        println!("Сработало правило: {:?}", action);
        // => Сработало правило: Reject { requeue: false }
    }
}
```

### Полный сервис с RabbitMQ

```yaml
# config.yaml
rabbitmq:
  host: localhost
  port: 5672
  username: guest
  password: guest

consumer:
  queue: my_queue
  prefetch_count: 10
  dead_letter_exchange: dlx
  dead_letter_queue: dlq
```

```yaml
# rules.yaml
rules:
  - name: "spam"
    condition:
      field: "headers.x-spam"
      operator: "eq"
      value: true
    action:
      type: "reject"
      requeue: false

  - name: "republish_orders"
    condition:
      field: "body.type"
      operator: "eq"
      value: "order"
    action:
      type: "publish"
      exchange: ""
      routing_key: "orders.processed"
      modify:
        - type: "set_header"
          name: "x-processed-by"
          value: "sis-rules"
```

```rust
use sis_service::{RoutingService, ServiceConfig, rules::RulesEngineBuilder};

#[tokio::main]
async fn main() {
    let config = ServiceConfig::from_file("config.yaml").unwrap();

    let (engine, default_action) = RulesEngineBuilder::new()
        .yaml_file("rules.yaml").unwrap()
        .build_relaxed();

    let service = RoutingService::new(config, engine, default_action).await.unwrap();
    service.run().await.unwrap();
}
```

## Feature flags

| Feature | Описание | Зависимости |
|---------|----------|-------------|
| `default` | Полный набор (rabbitmq + yaml) | — |
| `rabbitmq` | Интеграция с RabbitMQ через amqprs | `amqprs`, `async-trait` |
| `yaml` | Загрузка правил из YAML | `serde_yaml` |
| `minimal` | Только rules engine + JSON | — |

```toml
[dependencies]
sis_service = { version = "0.1", default-features = false, features = ["minimal"] }
```

## Архитектура

Проект использует современную async-архитектуру:

```
main() [tokio::main]
│
├── Consumer task (tokio::spawn)     ← async, без блокировок
│   ├── Подключается к RabbitMQ через amqprs
│   ├── basic_consume с AsyncConsumer callback
│   ├── Отправляет ProcessRequest → process_tx (UnboundedSender)
│   └── Принимает ProcessAction ← action_rx (Receiver) → ack/nack/publish
│
├── Processor task (tokio::spawn)    ← async, без блокировок
│   ├── Принимает ProcessRequest из process_rx
│   ├── Конвертирует → MessageData
│   ├── Оценивает через Arc<RwLock<RulesEngine>>
│   ├── Отправляет UpdateStats → StatsActor (riker)
│   └── Отправляет ProcessAction → action_tx (Sender)
│
├── StatsActor [riker]               ← управляемый актор для статистики
│   └── Считает success/failure
│
└── Управление правилами
    ├── Arc<RwLock<RulesEngine>> — общий между main и Processor
    ├── Загрузка из файла при старте
    └── Hot-reload через сообщение rtLoadRules
```

### Ключевые решения

- **Неблокирующий consumer** — `AsyncConsumer::consume()` возвращается немедленно; ack/nack/publish обрабатывается отдельной задачей
- **Раздельные AMQP-каналы** — consume и publish используют разные каналы (1 и 2) для избежания конфликтов
- **Бинарный парсинг заголовков** — AMQP `FieldTable` парсится из бинарного формата (не из Display) для сохранения типов (bool vs string vs number)

## Формат правил

### Условия

```yaml
# Проверка поля
condition:
  field: "body.user.role"
  operator: "eq"
  value: "admin"

# Составное: все должны выполняться
condition:
  all:
    - field: "body.type"
      operator: "eq"
      value: "order"
    - field: "headers.x-priority"
      operator: "gt"
      value: 5

# Составное: хотя бы одно
condition:
  any:
    - field: "routing_key"
      operator: "starts_with"
      value: "urgent."
    - field: "headers.x-priority"
      operator: "gte"
      value: 8
```

### Действия

```yaml
# Подтвердить
action:
  type: "ack"

# Отклонить (в DLX если настроен)
action:
  type: "reject"
  requeue: false

# Вернуть в очередь
action:
  type: "requeue"

# Опубликовать с модификациями
action:
  type: "publish"
  exchange: "target_exchange"
  routing_key: "target_key"
  modify:
    - type: "set_header"
      name: "x-custom"
      value: "value"
    - type: "set_body"
      value: {"processed": true}
    - type: "set_property"
      name: "priority"
      value: 5
```

### Rate Limiting

```yaml
rules:
  - name: "rate_limited"
    condition:
      field: "body.type"
      operator: "eq"
      value: "notification"
    action:
      type: "ack"
    rate_limit:
      limit: 100
      per_seconds: 60
      key: "body.user_id"  # группировка по user_id
```

## Интеграционный тест

Проект включает расширенный интеграционный тест (`examples/simple_integration`):

| Сообщение | Сработавшее правило | Действие | Результат |
|-----------|---------------------|----------|-----------|
| Заказ (`type:order`) | `order_publish` | Publish → orders.processed | ✓ 1 сообщение |
| Спам (`x-spam:true`) | `spam_reject` | Reject | ✓ удалён |
| Приоритет (`x-priority:9`) | `high_priority` | Publish → priority.queue | ✓ 1 сообщение |
| События (×3, `type:event`) | `user_rate_limit` | Ack (rate limit: 3/60s) | ✓ все обработаны |
| Пустое тело (`{}`) | `drop_empty` | Drop | ✓ удалено |
| Уведомление (`type:notification`) | `notification_ack` | Ack | ✓ подтверждено |
| Статус (`type:status`) | `default_ack` | Ack | ✓ подтверждено |

Запуск теста:
```bash
cargo run --example simple_integration
```

## Тесты

```bash
cargo test
```

## Лицензия

MIT

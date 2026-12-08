# sis-service

[![Crates.io](https://img.shields.io/crates/v/sis-service.svg)](https://crates.io/crates/sis-service)
[![Documentation](https://docs.rs/sis-service/badge.svg)](https://docs.rs/sis-service)
[![CI](https://github.com/mamon-t/si-service/actions/workflows/ci.yml/badge.svg)](https://github.com/mamon-t/si-service/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Декларативная маршрутизация сообщений RabbitMQ на Rust.

Описывайте правила маршрутизации в YAML или JSON и применяйте их к входящим
сообщениям на основе AMQP-свойств и JSON-тела. Крейт содержит автономный движок
правил, интеграцию с RabbitMQ через `amqprs` и высокоуровневый `RoutingService`,
который связывает всё вместе.

**Docs:** [English version](README.md)

## Возможности

- **Декларативные правила** — условия и действия в YAML или JSON.
- **20 операторов** — сравнение, порядок, строки, коллекции, длина и типы.
- **Составные условия** — `all` (логическое И) и `any` (логическое ИЛИ), с любой вложенностью.
- **Доступ к полям** — `routing_key`, `exchange`, AMQP-свойства, `headers.*` и `body.*` (dot-path в JSON).
- **Действия** — `ack`, `reject`, `requeue`, `drop`, `publish` / `republish` с модификацией заголовков, тела и свойств.
- **Rate limiting** — лимиты на правило с необязательной группировкой по ключу.
- **Dead-letter обработка** — отклонённые и ошибочные сообщения могут уходить в DLX/DLQ.
- **Graceful shutdown** — корректная остановка потребителя.
- **Feature flags** — используйте полную интеграцию или только движок правил.

## Установка

```toml
[dependencies]
sis-service = "0.1"
```

Только движок правил (без RabbitMQ и YAML):

```toml
[dependencies]
sis-service = { version = "0.1", default-features = false, features = ["minimal"] }
```

Библиотечный крейт импортируется как `sis_service`.

## Быстрый старт

### Движок правил без RabbitMQ

```rust
use sis_service::rules::{DefaultAction, MessageBuilder, RulesEngineBuilder};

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
"#)
        .expect("valid rules")
        .default_action(DefaultAction::Ack)
        .build_relaxed();

    let msg = MessageBuilder::new()
        .routing_key("incoming.email")
        .header("x-spam", true)
        .body_json(r#"{"from": "spammer@example.com"}"#)
        .build();

    if let Some((rule_id, action)) = engine.evaluate(&msg).await {
        println!("Сработало правило {rule_id}: {action:?}");
        // => Сработало правило 0: Reject { requeue: false }
    }
}
```

### Полный сервис с RabbitMQ

```yaml
# config.yaml
rabbitmq:
  host: localhost
  port: 5672
  vhost: /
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
use sis_service::{RoutingService, ServiceConfig};
use sis_service::rules::RulesEngineBuilder;

#[tokio::main]
async fn main() -> sis_service::Result<()> {
    let config = ServiceConfig::from_file("config.yaml")?;
    let (engine, default_action) = RulesEngineBuilder::new()
        .yaml_file("rules.yaml")?
        .build()
        .map_err(|errors| {
            sis_service::SisError::Config(sis_service::ConfigError::Validation(
                format!("invalid rules: {errors:?}"),
            ))
        })?;

    RoutingService::new(config, engine, default_action)
        .await?
        .run()
        .await
}
```

## Feature flags

| Feature | По умолчанию | Описание | Дополнительные зависимости |
|---------|:------------:|----------|----------------------------|
| `rabbitmq` | да | Потребитель, публикатор и `RoutingService` | `amqprs`, `async-trait`, `amqp_serde`, `url` |
| `yaml` | да | Загрузка правил и конфигурации из YAML | `serde_yaml` |
| `json` | да | Загрузка правил из JSON | — |
| `minimal` | нет | Только движок правил и JSON | — |

`minimal` включает `json` и не тянет зависимости RabbitMQ и YAML.

## Формат правил

Файл правил — это отображение с единственным ключом `rules`, содержащим список правил:

```yaml
rules:
  - id: 1                     # необязательно, по умолчанию 0
    name: "orders"            # обязательно
    condition: { ... }        # обязательно
    action: { ... }           # обязательно
    rate_limit: { ... }       # необязательно
```

### Пути к полям

| Путь | Что возвращает |
|------|----------------|
| `body` | Всё JSON-тело |
| `body.<dot.path>` | Вложенное значение в JSON-теле |
| `headers.<name>` | AMQP-заголовок |
| `routing_key` | Routing key доставки |
| `exchange` | Исходный exchange |
| `content_type`, `content_encoding`, `correlation_id`, `reply_to`, `expiration`, `message_id`, `user_id`, `app_id` | Соответствующее строковое AMQP-свойство |
| `delivery_mode`, `priority`, `timestamp` | Соответствующее числовое AMQP-свойство |
| `type` | Свойство AMQP `message_type` |

Тело, не являющееся JSON, представляется как JSON-строка; JSON-тело
разбирается в `serde_json::Value`.

### Операторы

| Оператор | Описание |
|----------|----------|
| `eq` | Равно |
| `ne` | Не равно |
| `gt`, `gte`, `lt`, `lte` | Сравнение чисел / строк |
| `contains` | Строка содержит подстроку или массив содержит элемент |
| `matches` | Совпадение с регулярным выражением |
| `exists` | Поле присутствует (значение `null` тоже считается) |
| `in`, `not_in` | Значение есть / нет в списке |
| `starts_with`, `ends_with` | Префикс / суффикс строки |
| `is_empty`, `is_not_empty` | Пустая строка, массив, объект или `null` |
| `len_eq`, `len_gt`, `len_lt` | Сравнение длины строки или массива |
| `type_of` | Проверка JSON-типа: `string`, `number`, `boolean`, `array`, `object`, `null` |
| `has_key` | Проверка наличия ключа в объекте (например, `body.user`) |

Операторы, игнорирующие `value` (`exists`, `is_empty`, `is_not_empty`), могут его не указывать.

### Условия

```yaml
# Проверка одного поля
condition:
  field: "body.user.role"
  operator: "eq"
  value: "admin"

# Все подусловия должны выполняться
condition:
  all:
    - field: "body.type"
      operator: "eq"
      value: "order"
    - field: "headers.x-priority"
      operator: "gt"
      value: 5

# Достаточно одного подусловия
condition:
  any:
    - field: "routing_key"
      operator: "starts_with"
      value: "urgent."
    - field: "headers.x-priority"
      operator: "gte"
      value: 8
```

`all` и `any` могут быть вложены друг в друга произвольно.

### Действия

```yaml
# Подтвердить сообщение
action:
  type: "ack"

# Отклонить без requeue (уйдёт в DLX, если настроен)
action:
  type: "reject"
  requeue: false

# Вернуть в очередь
action:
  type: "requeue"

# Подтвердить и отбросить (на уровне AMQP то же, что ack)
action:
  type: "drop"

# Опубликовать изменённую копию, затем подтвердить оригинал
action:
  type: "publish"          # "republish" принимается как синоним
  exchange: "target_exchange"
  routing_key: "target_key"
  modify:
    - type: "set_header"
      name: "x-custom"
      value: "value"
    - type: "set_body"
      value: { "processed": true }
    - type: "set_property"
      name: "priority"
      value: 5
```

Если `routing_key` не указан в `publish`, используется routing key исходной
доставки. Изменённое сообщение стартует со свойств AMQP по умолчанию плюс
перечисленные в `modify` изменения.

### Rate limiting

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
      key: "body.user_id"   # необязательно: группировка счётчиков по полю
```

Если правило превысило лимит, оно пропускается и оценивается следующее правило.

### Валидация

`RulesEngineBuilder::build()` валидирует правила и возвращает
`Result<(RulesEngine, DefaultAction), Vec<RuleValidationError>>`.
`build_relaxed()` пропускает строгую валидацию. `RulesEngine::validate()`
возвращает найденные проблемы без ошибки.

## Конфигурация

`ServiceConfig::from_file` читает обе секции из одного YAML-документа.
`ConsumerConfig::from_file` умеет загружать только секцию `consumer`; каждый тип
конфигурации также реализует `serde::Deserialize` для собственной загрузки.

| Секция | Поле | По умолчанию |
|--------|------|--------------|
| `rabbitmq` | `host` | обязательно |
| | `port` | `5672` |
| | `vhost` | `/` |
| | `username` | `guest` |
| | `password` | `guest` |
| `consumer` | `queue` | обязательно |
| | `prefetch_count` | `10` |
| | `dead_letter_exchange` | нет |
| | `dead_letter_queue` | нет |

## Архитектура

```
sis-service
├── rules        RulesEngine, Rule, Condition, Action, MessageData, rate limiting
├── rabbitmq     RabbitMqConnection, RuleConsumer, Publisher, ActionExecutor, config
├── service      RoutingService и ServiceConfig (полная сборка)
└── error        SisError и типизированные варианты ошибок
```

- `RulesEngine` оценивает правила по порядку и возвращает первое совпадение.
- `RuleConsumer` объявляет очередь, принимает доставки и выполняет действия
  через `ActionExecutor`.
- `Publisher` публикует JSON-тела с AMQP-свойствами.
- `RoutingService` подключается, объявляет очередь и запускает потребителя одним вызовом.

Заголовки AMQP `FieldTable` декодируются из бинарного представления, поэтому
типы заголовков (boolean, number, string, timestamp) сохраняются.

## Примеры

| Пример | Запуск | Описание |
|--------|--------|----------|
| `examples/rules_only.rs` | `cargo run --example rules_only` | Движок правил без брокера |
| `examples/full_service.rs` | `cargo run --example full_service` | `RoutingService` с локальным RabbitMQ |

Workspace-член `demo/` — непубликуемое бинарное приложение с дополнительными
интеграционными сценариями. См. [`demo/README.md`](demo/README.md).

## Тестирование

```bash
cargo test --workspace --all-features
cargo clippy --workspace --all-features --all-targets -- -D warnings
```

## Лицензия

MIT — см. [LICENSE](LICENSE).

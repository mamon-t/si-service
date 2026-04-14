# sis_service

Declarative RabbitMQ message routing library for Rust.

Allows you to describe routing rules in YAML and apply them to incoming messages
based on AMQP properties and JSON body, with rate limiting and modifications support.

[Русская версия](./README_RU.md)

## Features

- **Declarative rules** — define conditions and actions in YAML
- **19 operators** — `eq`, `ne`, `gt`, `gte`, `lt`, `lte`, `contains`, `matches` (regex), `exists`, `in`, `not_in`, `starts_with`, `ends_with`, `is_empty`, `is_not_empty`, `len_eq`, `len_gt`, `len_lt`, `type_of`, `has_key`
- **Compound conditions** — `all` and `any` for logical combinations
- **Field access** — `routing_key`, `exchange`, `headers.*`, `body.*` (JSON path)
- **Actions** — `ack`, `reject`, `requeue`, `drop`, `publish`/`republish` with header, body, and property modifications
- **Rate limiting** — message limit per interval with key-based grouping
- **DLX/DLQ** — Dead Letter Exchange support for rejected messages
- **Graceful shutdown** — clean consumer termination
- **Feature flags** — use only what you need

## Quick Start

```toml
[dependencies]
sis_service = { path = "sis-server" }
```

### Rules Engine Only (no RabbitMQ)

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
        println!("Rule matched: {:?}", action);
        // => Rule matched: Reject { requeue: false }
    }
}
```

### Full Service with RabbitMQ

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

## Feature Flags

| Feature | Description | Dependencies |
|---------|-------------|--------------|
| `default` | Full set (rabbitmq + yaml) | — |
| `rabbitmq` | RabbitMQ integration via amqprs | `amqprs`, `async-trait` |
| `yaml` | YAML rules loading | `serde_yaml` |
| `minimal` | Rules engine + JSON only | — |

```toml
[dependencies]
sis_service = { version = "0.1", default-features = false, features = ["minimal"] }
```

## Architecture

The project uses a modern async architecture:

```
main() [tokio::main]
│
├── Consumer task (tokio::spawn)     ← async, non-blocking
│   ├── Connects to RabbitMQ via amqprs
│   ├── basic_consume with AsyncConsumer callback
│   ├── Sends ProcessRequest → process_tx (UnboundedSender)
│   └── Receives ProcessAction ← action_rx (Receiver) → ack/nack/publish
│
├── Processor task (tokio::spawn)    ← async, non-blocking
│   ├── Receives ProcessRequest from process_rx
│   ├── Converts → MessageData
│   ├── Evaluates via Arc<RwLock<RulesEngine>>
│   ├── Sends UpdateStats → StatsActor (riker)
│   └── Sends ProcessAction → action_tx (Sender)
│
├── StatsActor [riker]               ← managed actor for statistics
│   └── Counts success/failure
│
└── Rules Management
    ├── Arc<RwLock<RulesEngine>> — shared between main and Processor
    ├── Loaded from file at startup
    └── Hot-reload via rtLoadRules message
```

### Key Design Decisions

- **Non-blocking consumer** — `AsyncConsumer::consume()` returns immediately; ack/nack/publish is handled by a separate action handler task
- **Separate AMQP channels** — consume and publish use different channels (channel 1 and 2) to avoid conflicts
- **Binary header parsing** — AMQP `FieldTable` headers are parsed from binary format (not Display output) to preserve type information (bool vs string vs number)

## Rules Format

### Conditions

```yaml
# Field check
condition:
  field: "body.user.role"
  operator: "eq"
  value: "admin"

# Compound: all must match
condition:
  all:
    - field: "body.type"
      operator: "eq"
      value: "order"
    - field: "headers.x-priority"
      operator: "gt"
      value: 5

# Compound: any must match
condition:
  any:
    - field: "routing_key"
      operator: "starts_with"
      value: "urgent."
    - field: "headers.x-priority"
      operator: "gte"
      value: 8
```

### Actions

```yaml
# Acknowledge
action:
  type: "ack"

# Reject (to DLX if configured)
action:
  type: "reject"
  requeue: false

# Requeue
action:
  type: "requeue"

# Publish with modifications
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
      key: "body.user_id"  # group by user_id
```

## Integration Test

The project includes an extended integration test (`examples/simple_integration`) that covers:

| Message | Rule Matched | Action | Result |
|---------|-------------|--------|--------|
| Order (`type:order`) | `order_publish` | Publish → orders.processed | ✓ 1 message |
| Spam (`x-spam:true`) | `spam_reject` | Reject | ✓ deleted |
| High priority (`x-priority:9`) | `high_priority` | Publish → priority.queue | ✓ 1 message |
| Events (×3, `type:event`) | `user_rate_limit` | Ack (rate limit: 3/60s) | ✓ all processed |
| Empty body (`{}`) | `drop_empty` | Drop | ✓ deleted |
| Notification (`type:notification`) | `notification_ack` | Ack | ✓ acknowledged |
| Status (`type:status`) | `default_ack` | Ack | ✓ acknowledged |

Run the test:
```bash
cargo run --example simple_integration
```

## Tests

```bash
cargo test
```

## License

MIT

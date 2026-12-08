# sis-service

[![Crates.io](https://img.shields.io/crates/v/sis-service.svg)](https://crates.io/crates/sis-service)
[![Documentation](https://docs.rs/sis-service/badge.svg)](https://docs.rs/sis-service)
[![CI](https://github.com/mamon-t/si-service/actions/workflows/ci.yml/badge.svg)](https://github.com/mamon-t/si-service/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Declarative message routing for RabbitMQ, written in Rust.

Describe routing rules in YAML or JSON and apply them to incoming messages based
on AMQP properties and the JSON body. The crate ships a standalone rules engine,
an `amqprs`-based consumer/publisher integration, and a high-level
`RoutingService` that wires everything together.

**Docs:** [Русская версия](README_RU.md)

## Features

- **Declarative rules** — conditions and actions defined in YAML or JSON.
- **20 operators** — equality, ordering, string, collection, length and type checks.
- **Compound conditions** — `all` (logical AND) and `any` (logical OR), nestable.
- **Field access** — `routing_key`, `exchange`, AMQP properties, `headers.*` and `body.*` (dot-path into JSON).
- **Actions** — `ack`, `reject`, `requeue`, `drop`, `publish` / `republish` with header, body and property modifications.
- **Rate limiting** — per-rule message limits with optional grouping key.
- **Dead-letter handling** — rejected and failed messages can be routed to a DLX/DLQ.
- **Graceful shutdown** — the consumer stops cleanly on shutdown.
- **Feature flags** — use the full integration or only the rules engine.

## Installation

```toml
[dependencies]
sis-service = "0.1"
```

Rules engine only (no RabbitMQ, no YAML):

```toml
[dependencies]
sis-service = { version = "0.1", default-features = false, features = ["minimal"] }
```

The library crate is imported as `sis_service`.

## Quick start

### Rules engine without RabbitMQ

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
        println!("Rule {rule_id} matched: {action:?}");
        // => Rule 0 matched: Reject { requeue: false }
    }
}
```

### Full service with RabbitMQ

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

| Feature | Default | Description | Extra dependencies |
|---------|:-------:|-------------|--------------------|
| `rabbitmq` | yes | RabbitMQ consumer, publisher and `RoutingService` | `amqprs`, `async-trait`, `amqp_serde`, `url` |
| `yaml` | yes | Load rules and configuration from YAML | `serde_yaml` |
| `json` | yes | Load rules from JSON | — |
| `minimal` | no | Rules engine plus JSON only | — |

`minimal` enables `json`; it does not pull in RabbitMQ or YAML dependencies.

## Rules format

A rules file is a mapping with a single `rules` key holding a list of rules:

```yaml
rules:
  - id: 1                     # optional, defaults to 0
    name: "orders"            # required
    condition: { ... }        # required
    action: { ... }           # required
    rate_limit: { ... }       # optional
```

### Field paths

| Path | Resolves to |
|------|-------------|
| `body` | The whole JSON body |
| `body.<dot.path>` | A nested value inside the JSON body |
| `headers.<name>` | An AMQP header |
| `routing_key` | Delivery routing key |
| `exchange` | Source exchange |
| `content_type`, `content_encoding`, `correlation_id`, `reply_to`, `expiration`, `message_id`, `user_id`, `app_id` | Corresponding AMQP string property |
| `delivery_mode`, `priority`, `timestamp` | Corresponding numeric AMQP property |
| `type` | AMQP `message_type` property |

Non-JSON message bodies are exposed as a JSON string; JSON bodies are parsed into
`serde_json::Value`.

### Operators

| Operator | Description |
|----------|-------------|
| `eq` | Equal |
| `ne` | Not equal |
| `gt`, `gte`, `lt`, `lte` | Numeric / string ordering |
| `contains` | String contains substring or array contains element |
| `matches` | Regular-expression match |
| `exists` | Field is present (a `null` value still counts) |
| `in`, `not_in` | Value is / is not in a list |
| `starts_with`, `ends_with` | String prefix / suffix |
| `is_empty`, `is_not_empty` | Empty string, array, object or `null` |
| `len_eq`, `len_gt`, `len_lt` | String or array length comparison |
| `type_of` | JSON type check: `string`, `number`, `boolean`, `array`, `object`, `null` |
| `has_key` | Object key check for an object value (e.g. `body.user`) |

Operators that ignore `value` (`exists`, `is_empty`, `is_not_empty`) may omit it.

### Conditions

```yaml
# Single field check
condition:
  field: "body.user.role"
  operator: "eq"
  value: "admin"

# All sub-conditions must match
condition:
  all:
    - field: "body.type"
      operator: "eq"
      value: "order"
    - field: "headers.x-priority"
      operator: "gt"
      value: 5

# At least one sub-condition must match
condition:
  any:
    - field: "routing_key"
      operator: "starts_with"
      value: "urgent."
    - field: "headers.x-priority"
      operator: "gte"
      value: 8
```

`all` and `any` may be nested arbitrarily.

### Actions

```yaml
# Acknowledge the message
action:
  type: "ack"

# Reject without requeue (goes to DLX if configured)
action:
  type: "reject"
  requeue: false

# Requeue the message
action:
  type: "requeue"

# Acknowledge and discard (same wire behaviour as ack)
action:
  type: "drop"

# Publish a modified copy, then acknowledge the original
action:
  type: "publish"          # "republish" is accepted as an alias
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

If `routing_key` is omitted on `publish`, the original delivery routing key is
used. Modified messages start from default AMQP properties plus the changes
listed in `modify`.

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
      key: "body.user_id"   # optional: group counters by this field
```

When a rule is rate-limited, it is skipped and evaluation continues with the
next rule.

### Validation

`RulesEngineBuilder::build()` validates rules and returns
`Result<(RulesEngine, DefaultAction), Vec<RuleValidationError>>`.
`build_relaxed()` skips strict validation errors. `RulesEngine::validate()`
returns collected problems without failing.

## Configuration

`ServiceConfig::from_file` reads both sections from one YAML document.
`ConsumerConfig::from_file` can load just the `consumer` section; each config
type also implements `serde::Deserialize` for custom loading.

| Section | Field | Default |
|---------|-------|---------|
| `rabbitmq` | `host` | required |
| | `port` | `5672` |
| | `vhost` | `/` |
| | `username` | `guest` |
| | `password` | `guest` |
| `consumer` | `queue` | required |
| | `prefetch_count` | `10` |
| | `dead_letter_exchange` | none |
| | `dead_letter_queue` | none |

## Architecture

```
sis-service
├── rules        RulesEngine, Rule, Condition, Action, MessageData, rate limiting
├── rabbitmq     RabbitMqConnection, RuleConsumer, Publisher, ActionExecutor, config
├── service      RoutingService and ServiceConfig (full wiring)
└── error        SisError and typed error variants
```

- `RulesEngine` evaluates rules in order and returns the first match.
- `RuleConsumer` declares the queue, consumes deliveries and executes actions
  through `ActionExecutor`.
- `Publisher` publishes JSON bodies with AMQP properties.
- `RoutingService` connects, declares and runs the consumer in one call.

AMQP `FieldTable` headers are decoded from their binary representation, so
header types (boolean, number, string, timestamp) are preserved.

## Examples

| Example | Run | Description |
|---------|-----|-------------|
| `examples/rules_only.rs` | `cargo run --example rules_only` | Rules engine without a broker |
| `examples/full_service.rs` | `cargo run --example full_service` | `RoutingService` against a local RabbitMQ |

The `demo/` workspace member is a non-published binary application with
additional integration scenarios. See
[`demo/README.md`](demo/README.md).

## Testing

```bash
cargo test --workspace --all-features
cargo clippy --workspace --all-features --all-targets -- -D warnings
```

## License

MIT — see [LICENSE](LICENSE).

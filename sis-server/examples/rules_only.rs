//! Пример использования RulesEngine без RabbitMQ.
//!
//! Запуск: `cargo run --example rules_only`

use sis_service::rules::{DefaultAction, MessageBuilder, RulesEngine, RulesEngineBuilder};

#[tokio::main]
async fn main() {
    // Создаём правила через билдер
    let yaml = r#"
rules:
  - name: "spam_filter"
    condition:
      field: "headers.x-spam"
      operator: "eq"
      value: "true"
    action:
      type: "reject"
      requeue: false

  - name: "retry_limit"
    condition:
      field: "headers.x-retry-count"
      operator: "gt"
      value: 3
    action:
      type: "reject"
      requeue: false

  - name: "order_routing"
    condition:
      field: "body.type"
      operator: "eq"
      value: "order"
    action:
      type: "publish"
      exchange: "orders"
      routing_key: "orders.processed"
      modify:
        - type: "set_header"
          name: "x-processed-by"
          value: "sis-rules"
        - type: "set_property"
          name: "priority"
          value: 5

  - name: "default_ack"
    condition:
      field: "routing_key"
      operator: "starts_with"
      value: "events."
    action:
      type: "ack"
"#;

    let (engine, _default_action) = RulesEngineBuilder::new()
        .yaml(yaml)
        .unwrap()
        .default_action(DefaultAction::Ack)
        .build_relaxed();

    // Тестируем сообщение
    let msg = MessageBuilder::new()
        .routing_key("events.user.created")
        .exchange("main_exchange")
        .content_type("application/json")
        .header("x-spam", "false")
        .header("x-retry-count", "1")
        .body_json(r#"{"type": "user_event", "user_id": 42}"#)
        .build();

    match engine.evaluate(&msg).await {
        Some(action) => println!("Rule matched: {:?}", action),
        None => println!("No rules matched — default action would be applied"),
    }

    // Тестируем спам-сообщение
    let spam_msg = MessageBuilder::new()
        .routing_key("incoming.email")
        .header("x-spam", "true")
        .body_json(r#"{"from": "spammer@example.com"}"#)
        .build();

    match engine.evaluate(&spam_msg).await {
        Some(action) => println!("Spam detected: {:?}", action),
        None => println!("No rules matched"),
    }

    // Тестируем retry limit
    let retry_msg = MessageBuilder::new()
        .routing_key("orders.retry")
        .header("x-retry-count", "5")
        .body_json(r#"{"order_id": 123}"#)
        .build();

    match engine.evaluate(&retry_msg).await {
        Some(action) => println!("Retry limit hit: {:?}", action),
        None => println!("No rules matched"),
    }

    // Тестируем order_routing
    let order_msg = MessageBuilder::new()
        .routing_key("orders.incoming")
        .header("x-spam", "false")
        .body_json(r#"{"type": "order", "order_id": 999}"#)
        .build();

    match engine.evaluate(&order_msg).await {
        Some(action) => println!("Order matched: {:?}", action),
        None => println!("No rules matched"),
    }
}

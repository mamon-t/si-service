//! Полный интеграционный тест с расширенным набором правил.
//!
//! Запуск:
//!   cd demo && cargo run --example simple_integration

use std::time::Duration;

use amqp_serde::types::{FieldTable, FieldValue};
use amqprs::{
    callbacks::{DefaultChannelCallback, DefaultConnectionCallback},
    channel::{
        BasicAckArguments, BasicConsumeArguments, BasicGetArguments, BasicNackArguments,
        BasicPublishArguments, QueueDeclareArguments, QueuePurgeArguments,
    },
    connection::{Connection, OpenConnectionArguments},
    consumer::AsyncConsumer,
    BasicProperties, Deliver,
};
use async_trait::async_trait;
use sis_service::rules::{
    Action, AmqpProperties, DefaultAction, MessageData, RulesEngine, RulesEngineBuilder,
};
use std::sync::Arc;

const RULES_YAML: &str = r#"
rules:
  # 1. Спам — reject
  - name: "spam_reject"
    condition:
      field: "headers.x-spam"
      operator: "eq"
      value: true
    action:
      type: "reject"
      requeue: false

  # 2. Заказы → orders.processed
  - name: "order_publish"
    condition:
      field: "body.type"
      operator: "eq"
      value: "order"
    action:
      type: "publish"
      exchange: ""
      routing_key: "orders.processed"

  # 3. Высокий приоритет → priority.queue
  - name: "high_priority"
    condition:
      field: "headers.x-priority"
      operator: "gt"
      value: 5
    action:
      type: "publish"
      exchange: ""
      routing_key: "priority.queue"

  # 4. Rate limit — 3 события от одного пользователя за 60 сек
  - name: "user_rate_limit"
    condition:
      field: "body.type"
      operator: "eq"
      value: "event"
    rate_limit:
      limit: 3
      per_seconds: 60
      key: "body.user_id"
    action:
      type: "ack"

  # 5. Audit routing
  - name: "audit_log"
    condition:
      field: "routing_key"
      operator: "starts_with"
      value: "audit."
    action:
      type: "publish"
      exchange: ""
      routing_key: "audit.log"

  # 6. Пустые сообщения — drop
  - name: "drop_empty"
    condition:
      field: "body"
      operator: "is_empty"
    action:
      type: "drop"

  # 7. Уведомления — ack
  - name: "notification_ack"
    condition:
      field: "body.type"
      operator: "eq"
      value: "notification"
    action:
      type: "ack"

  # 8. Default — ack
  - name: "default_ack"
    condition:
      field: "body.type"
      operator: "exists"
    action:
      type: "ack"
"#;

struct MyConsumer {
    engine: Arc<tokio::sync::RwLock<RulesEngine>>,
}

#[async_trait]
impl AsyncConsumer for MyConsumer {
    async fn consume(
        &mut self,
        channel: &amqprs::channel::Channel,
        deliver: Deliver,
        props: BasicProperties,
        content: Vec<u8>,
    ) {
        let delivery_tag = deliver.delivery_tag();
        let body = serde_json::from_slice(&content).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&content).to_string())
        });

        // rtLoadRules — перезагрузка правил
        if props.message_type().as_ref().map(|s| s.as_str()) == Some("rtLoadRules") {
            let yaml = String::from_utf8_lossy(&content);
            match RulesEngine::from_yaml(&yaml) {
                Ok(new_engine) => {
                    *self.engine.write().await = new_engine;
                    eprintln!("[TEST] Rules reloaded!");
                    let _ = channel
                        .basic_ack(BasicAckArguments::new(delivery_tag, false))
                        .await;
                }
                Err(e) => {
                    eprintln!("[TEST] Rules reload error: {}", e);
                    let _ = channel
                        .basic_nack(BasicNackArguments::new(delivery_tag, false, false))
                        .await;
                }
            }
            return;
        }

        let amqp_props = AmqpProperties::from_amqp(&deliver, &props);
        let msg = MessageData {
            properties: amqp_props,
            body,
        };

        let engine = self.engine.read().await;
        match engine.evaluate(&msg).await {
            Some((rule_id, action)) => {
                eprintln!("[TEST] Rule {} matched: {:?}", rule_id, action);
                match action {
                    Action::Ack | Action::Drop => {
                        let _ = channel
                            .basic_ack(BasicAckArguments::new(delivery_tag, false))
                            .await;
                    }
                    Action::Reject { requeue } => {
                        let _ = channel
                            .basic_nack(BasicNackArguments::new(delivery_tag, false, *requeue))
                            .await;
                    }
                    Action::Requeue => {
                        let _ = channel
                            .basic_nack(BasicNackArguments::new(delivery_tag, false, true))
                            .await;
                    }
                    Action::Publish {
                        exchange,
                        routing_key,
                        modify: _,
                    }
                    | Action::Republish {
                        exchange,
                        routing_key,
                        modify: _,
                    } => {
                        let rk = routing_key.as_deref().unwrap_or("");
                        let payload = serde_json::to_vec(&msg.body).unwrap_or_default();
                        match channel
                            .basic_publish(
                                BasicProperties::default(),
                                payload,
                                BasicPublishArguments::new(exchange.as_str(), rk),
                            )
                            .await
                        {
                            Ok(_) => {
                                eprintln!("[TEST] Published to {}:{}", exchange, rk);
                                let _ = channel
                                    .basic_ack(BasicAckArguments::new(delivery_tag, false))
                                    .await;
                            }
                            Err(e) => {
                                eprintln!("[TEST] Publish error: {}", e);
                                let _ = channel
                                    .basic_nack(BasicNackArguments::new(delivery_tag, false, false))
                                    .await;
                            }
                        }
                    }
                }
            }
            None => {
                eprintln!("[TEST] No rules matched, acking");
                let _ = channel
                    .basic_ack(BasicAckArguments::new(delivery_tag, false))
                    .await;
            }
        }
    }
}

async fn send_message(
    ch: &amqprs::channel::Channel,
    queue: &str,
    body: &str,
    content_type: &str,
    msg_type: Option<&str>,
    headers: Option<Vec<(&str, &str)>>,
) {
    let mut props = BasicProperties::default();
    props.with_content_type(content_type);
    if let Some(mt) = msg_type {
        props.with_message_type(mt);
    }
    if let Some(hdrs) = headers {
        let mut ft = FieldTable::new();
        for (k, v) in hdrs {
            // Try to parse as number first, otherwise use string
            if let Ok(n) = v.parse::<i64>() {
                ft.insert(k.try_into().unwrap(), FieldValue::l(n));
            } else if v == "true" {
                ft.insert(k.try_into().unwrap(), FieldValue::t(true));
            } else if v == "false" {
                ft.insert(k.try_into().unwrap(), FieldValue::t(false));
            } else {
                ft.insert(k.try_into().unwrap(), FieldValue::S(v.try_into().unwrap()));
            }
        }
        props.with_headers(ft);
    }
    let _ = ch
        .basic_publish(
            props.finish(),
            body.as_bytes().to_vec(),
            BasicPublishArguments::new("", queue),
        )
        .await;
}

#[tokio::main]
async fn main() {
    println!("╔══════════════════════════════════════════════╗");
    println!("║  Расширенный интеграционный тест             ║");
    println!("╚══════════════════════════════════════════════╝\n");

    // 1. Подключение
    let args = OpenConnectionArguments::new("localhost", 5672, "guest", "guest");
    let conn = Connection::open(&args)
        .await
        .expect("Не удалось подключиться к RabbitMQ");
    conn.register_callback(DefaultConnectionCallback)
        .await
        .unwrap();
    let ch = conn
        .open_channel(None)
        .await
        .expect("Не удалось создать канал");
    ch.register_callback(DefaultChannelCallback).await.unwrap();
    println!("1. Подключение: OK");

    // 2. Инфраструктура
    let _ = ch
        .queue_declare(
            QueueDeclareArguments::default()
                .queue("test_integration".to_string())
                .durable(true)
                .finish(),
        )
        .await;
    let _ = ch
        .queue_declare(
            QueueDeclareArguments::default()
                .queue("orders.processed".to_string())
                .durable(true)
                .finish(),
        )
        .await;
    let _ = ch
        .queue_declare(
            QueueDeclareArguments::default()
                .queue("priority.queue".to_string())
                .durable(true)
                .finish(),
        )
        .await;

    for q in &["test_integration", "orders.processed", "priority.queue"] {
        let _ = ch.queue_purge(QueuePurgeArguments::new(q)).await;
    }
    println!("2. Очереди созданы: OK");

    // 3. Правила
    let (engine, _default_action) = RulesEngineBuilder::new()
        .yaml(RULES_YAML)
        .unwrap()
        .default_action(DefaultAction::Ack)
        .build_relaxed();
    let engine = Arc::new(tokio::sync::RwLock::new(engine));
    println!(
        "3. Правила загружены: {} rules\n",
        engine.read().await.rules().len()
    );

    // 4. Consumer
    let my_consumer = MyConsumer {
        engine: engine.clone(),
    };
    let consume_args = BasicConsumeArguments::new("test_integration", "simple_test");
    let tag = ch
        .basic_consume(my_consumer, consume_args)
        .await
        .expect("basic_consume failed");
    println!("4. Consumer зарегистрирован: tag='{}'\n", tag);

    // 5. Отправляем тестовые сообщения
    println!("5. Отправка сообщений:");

    // 5a. Заказ
    send_message(
        &ch,
        "test_integration",
        r#"{"type": "order", "order_id": 999, "amount": 1500}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [1/9] Заказ → orders.processed");

    // 5b. Спам
    send_message(
        &ch,
        "test_integration",
        r#"{"type": "email", "from": "spammer@bad.com"}"#,
        "application/json",
        None,
        Some(vec![("x-spam", "true")]),
    )
    .await;
    println!("   [2/9] Спам → reject");

    // 5c. Высокий приоритет
    send_message(
        &ch,
        "test_integration",
        r#"{"type": "alert", "severity": "critical"}"#,
        "application/json",
        None,
        Some(vec![("x-priority", "9")]),
    )
    .await;
    println!("   [3/9] Высокий приоритет → priority.queue");

    // 5d. Событие пользователя (rate limit test)
    send_message(
        &ch,
        "test_integration",
        r#"{"type": "event", "user_id": 42, "action": "click"}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [4/9] Событие #1 (user 42) → ack");

    send_message(
        &ch,
        "test_integration",
        r#"{"type": "event", "user_id": 42, "action": "view"}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [5/9] Событие #2 (user 42) → ack");

    send_message(
        &ch,
        "test_integration",
        r#"{"type": "event", "user_id": 42, "action": "purchase"}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [6/9] Событие #3 (user 42, лимит) → ack или nack (rate limit)");

    // 5e. Пустое сообщение
    send_message(
        &ch,
        "test_integration",
        r#"{}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [7/9] Пустое тело → drop");

    // 5f. Уведомление
    send_message(
        &ch,
        "test_integration",
        r#"{"type": "notification", "user_id": 42, "text": "Hello!"}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [8/9] Уведомление → ack");

    // 5g. Обычное сообщение (default_ack)
    send_message(
        &ch,
        "test_integration",
        r#"{"type": "status", "code": 200}"#,
        "application/json",
        None,
        None,
    )
    .await;
    println!("   [9/9] Статус (default rule) → ack");

    // 6. Ожидание
    println!("\n6. Ожидание обработки (5 сек)...");
    tokio::time::sleep(Duration::from_secs(5)).await;

    // 7. Результаты
    println!("\n╔══════════════════════════════════╗");
    println!("║          РЕЗУЛЬТАТЫ              ║");
    println!("╚══════════════════════════════════╝\n");

    async fn get_count(ch: &amqprs::channel::Channel, queue: &str) -> usize {
        let mut count = 0;
        while let Ok(Some(_)) = ch.basic_get(BasicGetArguments::new(queue)).await {
            count += 1;
        }
        count
    }

    let orders = get_count(&ch, "orders.processed").await;
    let priority = get_count(&ch, "priority.queue").await;
    let remaining = get_count(&ch, "test_integration").await;

    println!("  orders.processed: {} (ожидается 1 заказ)", orders);
    println!(
        "  priority.queue:   {} (ожидается 1 приоритетное)",
        priority
    );
    println!(
        "  test_integration: {} (должно быть 0 — все обработаны)",
        remaining
    );

    println!();
    let passed = orders >= 1 && priority >= 1 && remaining == 0;
    if passed {
        println!("  ╔═══════════════════════╗");
        println!("  ║  ✓ ТЕСТ ПРОЙДЕН!      ║");
        println!("  ╚═══════════════════════╝");
    } else {
        println!("  ⚠ Тест завершён с предупреждениями");
    }
}

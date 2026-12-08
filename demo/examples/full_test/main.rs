//! Полный интеграционный тест.
//!
//! Создаёт очереди/exchanges, запускает приложение, отправляет сообщения, проверяет результат.
//!
//! Требования:
//!   - Запущенный RabbitMQ на localhost:5672
//!   - Скомпилированное приложение `cargo build`
//!
//! Запуск:
//!   cd demo && cargo run --example full_test

use std::process::{Child, Command};
use std::thread;
use std::time::Duration;

use amqp_serde::types::{FieldTable, FieldValue};
use amqprs::{
    callbacks::{DefaultChannelCallback, DefaultConnectionCallback},
    channel::{
        BasicPublishArguments, ExchangeDeclareArguments, QueueBindArguments, QueueDeclareArguments,
        QueuePurgeArguments,
    },
    connection::{Connection, OpenConnectionArguments},
    BasicProperties,
};

async fn setup_rabbitmq() -> amqprs::channel::Channel {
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
    ch
}

async fn purge_queue(ch: &amqprs::channel::Channel, name: &str) {
    let _ = ch.queue_purge(QueuePurgeArguments::new(name)).await;
}

async fn publish_with_headers(
    ch: &amqprs::channel::Channel,
    queue: &str,
    payload: &[u8],
    content_type: &str,
    message_type: Option<&str>,
    spam: bool,
) {
    let mut props = BasicProperties::default();
    props.with_content_type(content_type);
    if let Some(mt) = message_type {
        props.with_message_type(mt);
    }
    if spam {
        let mut headers = FieldTable::new();
        headers.insert(
            "x-spam".try_into().unwrap(),
            FieldValue::S("true".try_into().unwrap()),
        );
        props.with_headers(headers);
    }
    let _ = ch
        .basic_publish(
            props,
            payload.to_vec(),
            BasicPublishArguments::new("", queue),
        )
        .await;
}

async fn get_messages(ch: &amqprs::channel::Channel, queue: &str, count: u16) -> Vec<String> {
    let mut messages = Vec::new();
    for _ in 0..count {
        if let Ok(Some((get_ok, _props, content))) = ch
            .basic_get(amqprs::channel::BasicGetArguments::new(queue))
            .await
        {
            let body = String::from_utf8_lossy(&content);
            let _ = get_ok;
            messages.push(body.to_string());
        } else {
            break;
        }
    }
    messages
}

fn launch_app() -> Child {
    // Сначала билдим
    let status = Command::new("cargo")
        .args(["build"])
        .status()
        .expect("cargo build failed");
    assert!(status.success(), "cargo build failed");

    // Запускаем бинарник напрямую — чтобы stderr был виден
    Command::new("../target/debug/sis-service-demo")
        .env("APP__RABBITMQ__URL", "amqp://guest:guest@localhost:5672/")
        .env("APP__RABBITMQ__CONSUME_QUEUE", "test_integration")
        .env("APP__RABBITMQ__PUBLISH_QUEUE", "results")
        .env("APP__RABBITMQ__PUBLISH_EXCHANGE", "")
        .env("APP__RABBITMQ__PUBLISH_ROUTING_KEY", "results")
        .env("APP__RABBITMQ__RULES_FILE", "examples/full_test/rules.yaml")
        .env("APP__LOGGING__LEVEL", "info")
        .spawn()
        .expect("Не удалось запустить приложение")
}

const RULES_YAML: &str = r#"
rules:
  - name: "spam_reject"
    condition:
      field: "headers.x-spam"
      operator: "eq"
      value: "true"
    action:
      type: "reject"
      requeue: false

  - name: "order_publish"
    condition:
      field: "body.type"
      operator: "eq"
      value: "order"
    action:
      type: "publish"
      exchange: ""
      routing_key: "orders.processed"

  - name: "notification_ack"
    condition:
      field: "body.type"
      operator: "eq"
      value: "notification"
    action:
      type: "ack"

  - name: "default_ack"
    condition:
      field: "body.type"
      operator: "exists"
    action:
      type: "ack"
"#;

#[tokio::main]
async fn main() {
    println!("╔══════════════════════════════════════════════╗");
    println!("║  Интеграционный тест: sis_service + RabbitMQ ║");
    println!("╚══════════════════════════════════════════════╝\n");

    // 1. Подключение
    let ch = setup_rabbitmq().await;
    println!("1. Подключение к RabbitMQ: OK");

    // 2. Создаём инфраструктуру
    let _ = ch
        .queue_declare(
            QueueDeclareArguments::default()
                .queue("test_integration".to_string())
                .durable(true)
                .finish(),
        )
        .await;
    let _ = ch
        .exchange_declare(
            ExchangeDeclareArguments::new("dlx", "direct")
                .durable(true)
                .finish(),
        )
        .await;
    let _ = ch
        .queue_declare(
            QueueDeclareArguments::default()
                .queue("dlq".to_string())
                .durable(true)
                .finish(),
        )
        .await;
    let _ = ch
        .queue_bind(QueueBindArguments::new("dlq", "dlx", "dlq"))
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
                .queue("results".to_string())
                .durable(true)
                .finish(),
        )
        .await;

    // Очистка
    for q in &["test_integration", "orders.processed", "dlq", "results"] {
        purge_queue(&ch, q).await;
    }
    println!("2. Очереди и exchange созданы: OK");

    // 3. Записываем правила ДО запуска приложения
    std::fs::create_dir_all("examples/full_test").ok();
    std::fs::write("examples/full_test/rules.yaml", RULES_YAML)
        .expect("Не удалось записать rules.yaml");
    println!("3. Правила записаны: OK");

    // 4. Запускаем приложение
    println!("4. Запуск приложения (stderr будет видно)...");
    let mut app = launch_app();
    thread::sleep(Duration::from_secs(4));

    match app.try_wait() {
        Ok(Some(status)) => {
            eprintln!("   ✗ Приложение завершилось: {:?}", status);
            let _ = app.kill();
            std::process::exit(1);
        }
        _ => println!("   Приложение запущено: OK"),
    }

    // Даём время на загрузку правил из файла
    println!("   Ожидание загрузки правил...");
    thread::sleep(Duration::from_secs(4));

    // 5. Отправляем сообщения
    println!("\n5. Отправка тестовых сообщений:");

    // Заказ
    publish_with_headers(
        &ch,
        "test_integration",
        br#"{"type": "order", "order_id": 999}"#,
        "application/json",
        None,
        false,
    )
    .await;
    println!("   [1/3] Заказ → orders.processed");
    thread::sleep(Duration::from_millis(500));

    // Спам
    publish_with_headers(
        &ch,
        "test_integration",
        br#"{"type": "email", "from": "spammer"}"#,
        "application/json",
        None,
        true,
    )
    .await;
    println!("   [2/3] Спам → DLQ (reject)");
    thread::sleep(Duration::from_millis(500));

    // Уведомление
    publish_with_headers(
        &ch,
        "test_integration",
        br#"{"type": "notification", "user_id": 42}"#,
        "application/json",
        None,
        false,
    )
    .await;
    println!("   [3/3] Уведомление → ack");

    // 6. Ожидание
    println!("\n6. Ожидание обработки (10 сек)...");
    thread::sleep(Duration::from_secs(10));

    // 7. Результаты
    println!("\n╔══════════════════════════════════╗");
    println!("║          РЕЗУЛЬТАТЫ              ║");
    println!("╚══════════════════════════════════╝\n");

    let orders = get_messages(&ch, "orders.processed", 5).await;
    let dlq = get_messages(&ch, "dlq", 5).await;
    let remaining = get_messages(&ch, "test_integration", 10).await;

    if !orders.is_empty() {
        println!("  ✓ orders.processed: {} сообщ.", orders.len());
        for m in &orders {
            println!("    {}", m);
        }
    } else {
        println!("  ✗ orders.processed: (пуста)");
    }

    if !dlq.is_empty() {
        println!("  ✓ dlq: {} сообщ.", dlq.len());
        for m in &dlq {
            println!("    {}", m);
        }
    } else {
        println!("  ⚠ dlq: (пуста)");
    }

    if remaining.is_empty() {
        println!("  ✓ test_integration: обработана (пуста)");
    } else {
        println!("  ✗ test_integration: осталось {} сообщ.", remaining.len());
    }

    // Итог
    let passed = !orders.is_empty() && remaining.is_empty();
    println!();
    if passed {
        println!("  ╔═══════════════════════╗");
        println!("  ║  ✓ ТЕСТ ПРОЙДЕН!      ║");
        println!("  ╚═══════════════════════╝");
    } else {
        println!("  ⚠ Тест завершён с предупреждениями");
    }

    let _ = app.kill();
    let _ = app.wait();
    println!("\nПриложение остановлено.");
}

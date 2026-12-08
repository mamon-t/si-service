//! Пример интеграции с RabbitMQ и rules engine.
//!
//! Этот пример:
//! 1. Загружает конфиг из examples/integration_test/config.yaml
//! 2. Запускает consumer с правилами из examples/integration_test/rules.yaml
//! 3. Отправляет тестовые сообщения для проверки каждого правила
//!
//! Запуск:
//!   cd demo && cargo run --example integration_test

use std::process::Command;
use std::thread;
use std::time::Duration;

/// Запускает демонстрационное приложение с нужным конфигом
fn run_app() -> std::process::Child {
    Command::new("cargo")
        .args(["run", "--"])
        .env("APP__RABBITMQ__URL", "amqp://guest:guest@localhost:5672/")
        .env("APP__RABBITMQ__CONSUME_QUEUE", "test_integration")
        .env("APP__RABBITMQ__PUBLISH_QUEUE", "results")
        .env("APP__RABBITMQ__PUBLISH_EXCHANGE", "")
        .env("APP__RABBITMQ__PUBLISH_ROUTING_KEY", "results")
        .env(
            "APP__RABBITMQ__RULES_FILE",
            "examples/integration_test/rules.yaml",
        )
        .env("APP__LOGGING__LEVEL", "debug")
        .spawn()
        .expect("Не удалось запустить приложение")
}

/// Отправляет сообщение через rabbitmqadmin
fn send_message(queue: &str, payload: &str, properties: Option<&str>) {
    let mut args = vec![
        "exec".to_string(),
        "rabbitmq".to_string(),
        "rabbitmqadmin".to_string(),
        "publish".to_string(),
        format!("routing_key={}", queue),
        format!("payload={}", payload),
    ];
    if let Some(props) = properties {
        args.push(format!("properties={}", props));
    }
    let _ = Command::new("docker").args(&args).output();
}

fn main() {
    println!("=== Интеграционный тест правил маршрутизации ===\n");

    // Шаг 1: Проверяем RabbitMQ
    println!("1. Проверяем подключение к RabbitMQ...");
    let out = Command::new("docker")
        .args(["exec", "rabbitmq", "rabbitmqctl", "status"])
        .output();
    if out.is_err() {
        eprintln!("   ✗ RabbitMQ не доступен. Запустите: docker start rabbitmq");
        std::process::exit(1);
    }
    println!("   ✓ RabbitMQ доступен\n");

    // Шаг 2: Запускаем приложение
    println!("2. Запускаем приложение...");
    let mut child = run_app();
    thread::sleep(Duration::from_secs(3));

    // Шаг 3: Отправляем правила
    let rules_yaml = r#"rules:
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
      modify:
        - type: "set_header"
          name: "x-processed-by"
          value: "sis-rules"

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
      type: "ack""#;

    println!("3. Отправляем правила (rtLoadRules)...");
    send_message(
        "test_integration",
        rules_yaml,
        Some(r#"{"type":"rtLoadRules","content_type":"text/yaml"}"#),
    );
    thread::sleep(Duration::from_millis(500));

    // Шаг 4: Отправляем тестовые сообщения
    println!("4. Отправляем спам-сообщение (должно быть reject → DLQ)...");
    send_message(
        "test_integration",
        r#"{"type": "email", "from": "spammer@example.com"}"#,
        Some(r#"{"headers":{"x-spam":"true"},"content_type":"application/json"}"#),
    );
    thread::sleep(Duration::from_millis(500));

    println!("5. Отправляем уведомление (должно быть ack)...");
    send_message(
        "test_integration",
        r#"{"type": "notification", "user_id": 42, "text": "Hello!"}"#,
        Some(r#"{"content_type":"application/json"}"#),
    );
    thread::sleep(Duration::from_millis(500));

    println!("6. Отправляем заказ (должен быть publish в orders.processed)...");
    send_message(
        "test_integration",
        r#"{"type": "order", "order_id": 999, "amount": 1500}"#,
        Some(r#"{"content_type":"application/json"}"#),
    );
    thread::sleep(Duration::from_millis(500));

    println!("7. Отправляем повторную загрузку правил (проверка reload)...");
    let new_rules = r#"rules:
  - name: "catch_all"
    condition:
      field: "body.type"
      operator: "exists"
    action:
      type: "ack""#;
    send_message(
        "test_integration",
        new_rules,
        Some(r#"{"type":"rtLoadRules","content_type":"text/yaml"}"#),
    );
    thread::sleep(Duration::from_millis(500));

    // Шаг 5: Ждём обработки
    println!("\n8. Ожидание обработки...");
    thread::sleep(Duration::from_secs(3));

    // Шаг 6: Проверяем результаты
    println!("\n=== Результаты ===\n");

    let queues = [
        ("orders.processed", "Заказы (ожидается 1 сообщение)"),
        ("dlq", "Dead Letter Queue (ожидается 1 spam)"),
        ("test_integration", "Основная очередь (должна быть пуста)"),
    ];

    let mut all_passed = true;

    for (queue, desc) in &queues {
        println!("--- {} ---", queue);
        println!("  {}", desc);

        let output = Command::new("docker")
            .args([
                "exec",
                "rabbitmq",
                "rabbitmqadmin",
                "get",
                "queue",
                queue,
                "count=10",
                "requeue=false",
            ])
            .output();

        match output {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                if stdout.trim().is_empty() {
                    println!("  (пуста)");
                    if *queue == "test_integration" {
                        println!("  ✓ Основная очередь обработана");
                    } else if *queue == "orders.processed" {
                        println!("  ⚠ Заказ не опубликован");
                        all_passed = false;
                    } else if *queue == "dlq" {
                        println!("  ⚠ Spam не отклонён");
                        all_passed = false;
                    }
                } else {
                    let lines: Vec<&str> = stdout.lines().collect();
                    println!("  Сообщений: {}", lines.len());
                    for line in &lines[..lines.len().min(3)] {
                        println!("  {}", line);
                    }
                    if *queue == "orders.processed" || *queue == "dlq" {
                        println!("  ✓ Правило сработало");
                    }
                }
            }
            Err(e) => println!("  ✗ Ошибка: {}", e),
        }
        println!();
    }

    // Итог
    println!("=== Итог ===");
    if all_passed {
        println!("✓ Интеграционный тест пройден!");
    } else {
        println!("⚠ Некоторые правила не сработали как ожидалось");
    }

    // Останавливаем приложение
    println!("\nОстановка приложения...");
    let _ = child.kill();
    let _ = child.wait();
}

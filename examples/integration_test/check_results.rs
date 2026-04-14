//! Интеграционный тест правил маршрутизации с RabbitMQ.
//!
//! Перед запуском выполните:
//!   bash examples/integration_test/setup_rabbitmq.sh
//!
//! Тест отправляет 5 сообщений:
//!   1. Правила для загрузки (rtLoadRules)
//!   2. Спам-сообщение → должно попасть в DLQ
//!   3. Обычное уведомление → должно быть ack-нуто
//!   4. Заказ → должен быть опубликован в orders.processed
//!   5. Повторная загрузка правил (проверка reload)
//!
//! После запуска проверьте:
//!   docker exec rabbitmq rabbitmqadmin get queue=dlq count=5
//!   docker exec rabbitmq rabbitmqadmin get queue=orders.processed count=5

use std::thread;
use std::time::Duration;

fn main() {
    println!("=== Интеграционный тест правил маршрутизации ===\n");

    // Ждём пока приложение обработает сообщения
    println!("Ожидание обработки сообщений...");
    thread::sleep(Duration::from_secs(8));

    println!("\n=== Результаты ===");

    // Проверяем очереди
    let queues = [
        ("orders.processed", "Заказы (должен быть 1 заказ)"),
        ("dlq", "Dead Letter Queue (должно быть 1 spam-сообщение)"),
        ("results", "Результаты публикации"),
        ("test_integration", "Основная очередь (должна быть пуста)"),
    ];

    for (queue, desc) in &queues {
        println!("\n--- {} ---", queue);
        println!("  {}", desc);
        let output = std::process::Command::new("docker")
            .args(["exec", "rabbitmq", "rabbitmqadmin", "get", "queue", queue, "count=5", "requeue=false"])
            .output();

        match output {
            Ok(out) => {
                let stdout = String::from_utf8_lossy(&out.stdout);
                let stderr = String::from_utf8_lossy(&out.stderr);
                if stdout.trim().is_empty() && !stderr.contains("Connection refused") {
                    println!("  (пуста)");
                } else {
                    for line in stdout.lines() {
                        println!("  {}", line);
                    }
                }
            }
            Err(e) => println!("  Ошибка: {}", e),
        }
    }

    println!("\n=== Статистика ===");
    let output = std::process::Command::new("docker")
        .args(["exec", "rabbitmq", "rabbitmqctl", "list_queues", "name", "messages"])
        .output();

    if let Ok(out) = output {
        println!("{}", String::from_utf8_lossy(&out.stdout));
    }
}

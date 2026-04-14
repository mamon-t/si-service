//! Полный пример использования RoutingService с RabbitMQ.
//!
//! Требуется запущенный RabbitMQ на localhost:5672.
//!
//! Конфигурация (config.yaml):
//! ```yaml
//! rabbitmq:
//!   host: localhost
//!   port: 5672
//!   vhost: /
//!   username: guest
//!   password: guest
//!
//! consumer:
//!   queue: my_queue
//!   prefetch_count: 10
//!   dead_letter_exchange: dlx
//!   dead_letter_queue: dlq
//! ```
//!
//! Правила (rules.yaml):
//! ```yaml
//! rules:
//!   - name: "spam"
//!     condition:
//!       field: "headers.x-spam"
//!       operator: "eq"
//!       value: "true"
//!     action:
//!       type: "reject"
//!       requeue: false
//!
//!   - name: "republish_orders"
//!     condition:
//!       field: "body.type"
//!       operator: "eq"
//!       value: "order"
//!     action:
//!       type: "publish"
//!       exchange: "processed_orders"
//!       routing_key: "orders.done"
//! ```
//!
//! Запуск: `cargo run --example full_service`

use sis_service::{rules::RulesEngineBuilder, RoutingService, ServiceConfig};

#[tokio::main]
async fn main() {
    // Загружаем конфигурацию
    let config = ServiceConfig::from_file("config.yaml")
        .expect("Failed to load config.yaml — create one first!");

    // Загружаем правила
    let (engine, default_action) = RulesEngineBuilder::new()
        .yaml_file("rules.yaml")
        .expect("Failed to load rules.yaml")
        .default_action(sis_service::rules::DefaultAction::Ack)
        .build_relaxed();

    println!("Configuration loaded. Starting RoutingService...");

    // Запускаем сервис
    let service = RoutingService::new(config, engine, default_action)
        .await
        .expect("Failed to create RoutingService");

    service.run().await.expect("RoutingService failed");
}

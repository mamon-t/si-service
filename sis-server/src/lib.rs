//! **sis_service** — библиотека декларативной маршрутизации сообщений RabbitMQ.
//!
//! Позволяет описывать правила маршрутизации в YAML и применять их к входящим
//! сообщениям на основе AMQP-свойств и JSON-тела.
//!
//! # Пример (только rules engine)
//! ```
//! use sis_service::rules::{RulesEngine, MessageData, AmqpProperties};
//!
//! #[tokio::main]
//! async fn main() {
//!     let yaml = r#"
//! rules:
//!   - name: "spam_filter"
//!     condition:
//!       field: "headers.x-spam"
//!       operator: "eq"
//!       value: "true"
//!     action:
//!       type: "reject"
//!       requeue: false
//! "#;
//!
//!     let engine = RulesEngine::from_yaml(yaml).unwrap();
//!
//!     let msg = MessageData {
//!         properties: AmqpProperties::default(),
//!         body: serde_json::json!({"order_id": 123}),
//!     };
//!
//!     if let Some((_rule_id, action)) = engine.evaluate(&msg).await {
//!         println!("Сработало правило (id={}): {:?}", _rule_id, action);
//!     }
//! }
//! ```

pub mod error;
pub mod rules;

#[cfg(feature = "rabbitmq")]
pub mod rabbitmq;

#[cfg(feature = "rabbitmq")]
pub mod service;

pub use error::{ActionError, ConfigError, ConnectError, ConsumerError, Result, SisError};
pub use rules::{
    Action, AmqpProperties, Condition, DefaultAction, MessageBuilder, MessageData, Modification,
    Operator, RateLimit, Rule, RuleValidationError, RulesEngine, RulesEngineBuilder,
};

#[cfg(feature = "rabbitmq")]
pub use rabbitmq::{
    ActionExecutor, ConsumerConfig, Publisher, RabbitMqConfig, RabbitMqConnection, RuleConsumer,
};

#[cfg(feature = "rabbitmq")]
pub use service::{RoutingService, ServiceConfig};

//! Модуль для работы с RabbitMQ на основе amqprs.

pub mod config;
pub mod connection;
pub mod consumer;
pub mod publisher;

pub use config::RabbitMqConfig;
pub use connection::RabbitMqConnection;
pub use consumer::{ActionExecutor, ConsumerConfig, RuleConsumer};
pub use publisher::Publisher;

//! RoutingService — высокоуровневый сервис, объединяющий подключение,
//! движок правил и потребитель в один готовый к запуску компонент.

use amqprs::channel::Channel;
use log::info;

use crate::error::Result;
use crate::rabbitmq::{
    ActionExecutor, ConsumerConfig, Publisher, RabbitMqConfig, RabbitMqConnection, RuleConsumer,
};
use crate::rules::{DefaultAction, RulesEngine};

/// Конфигурация всего сервиса (подключение + потребитель).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ServiceConfig {
    /// Конфигурация RabbitMQ.
    pub rabbitmq: RabbitMqConfig,
    /// Конфигурация потребителя.
    pub consumer: ConsumerConfig,
}

impl ServiceConfig {
    /// Загружает из единого YAML-файла.
    #[cfg(feature = "yaml")]
    pub fn from_file(path: &str) -> crate::error::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let config: Self = serde_yaml::from_str(&content)?;
        Ok(config)
    }
}

/// Высокоуровневый сервис маршрутизации сообщений.
///
/// # Пример
/// ```no_run
/// use sis_service::RoutingService;
/// use sis_service::rules::RulesEngineBuilder;
///
/// #[tokio::main]
/// async fn main() {
///     let config = sis_service::ServiceConfig::from_file("config.yaml").unwrap();
///     let (engine, default_action) = RulesEngineBuilder::new()
///         .yaml_file("rules.yaml").unwrap()
///         .build().unwrap();
///
///     let service = RoutingService::new(config, engine, default_action).await.unwrap();
///     service.run().await.unwrap();
/// }
/// ```
pub struct RoutingService {
    consumer: RuleConsumer,
    #[allow(dead_code)]
    connection: Option<RabbitMqConnection>,
}

impl RoutingService {
    /// Создаёт сервис из готовых компонентов.
    pub async fn new(
        service_config: ServiceConfig,
        engine: RulesEngine,
        default_action: DefaultAction,
    ) -> Result<Self> {
        // Подключаемся
        let conn = RabbitMqConnection::connect(&service_config.rabbitmq).await?;
        let channel = conn.create_channel().await?;

        // Создаём публикатор
        let publisher = Publisher::new(channel.clone());

        // Создаём executor
        let executor = ActionExecutor::new(
            publisher,
            service_config.consumer.dead_letter_exchange.clone(),
            service_config.consumer.dead_letter_queue.clone(),
        );

        // Создаём потребителя
        let consumer = RuleConsumer::new(
            engine,
            executor,
            channel,
            service_config.consumer,
            default_action,
        );

        Ok(Self {
            consumer,
            connection: Some(conn),
        })
    }

    /// Объявляет очередь и exchange, затем запускает потребление.
    pub async fn run(self) -> Result<()> {
        self.consumer.declare().await?;
        info!("RoutingService started");
        self.consumer.run().await
    }

    /// Возвращает канал для ручной публикации сообщений извне.
    pub fn channel(&self) -> &Channel {
        self.consumer.channel()
    }
}

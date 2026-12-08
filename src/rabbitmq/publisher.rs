//! Публикатор сообщений в RabbitMQ.

use crate::error::{ActionError, Result};
use amqprs::{
    channel::{BasicPublishArguments, Channel},
    BasicProperties,
};
use log::debug;
use serde_json::Value as JsonValue;

/// Публикатор сообщений.
#[derive(Clone)]
pub struct Publisher {
    channel: Channel,
}

impl Publisher {
    /// Создаёт публикатор с указанным каналом.
    pub fn new(channel: Channel) -> Self {
        Self { channel }
    }

    /// Публикует сообщение.
    pub async fn publish(
        &self,
        exchange: &str,
        routing_key: &str,
        body: &JsonValue,
        _properties: BasicProperties,
    ) -> Result<()> {
        let payload = serde_json::to_vec(body)
            .map_err(|e| ActionError::Publish(format!("JSON serialization failed: {}", e)))?;

        debug!(
            "Публикация в exchange='{}', routing_key='{}'",
            exchange, routing_key
        );

        self.channel
            .basic_publish(
                BasicProperties::default(), // props передаются отдельно? Нет, в amqprs properties = первый аргумент
                payload,
                BasicPublishArguments::new(exchange, routing_key),
            )
            .await
            .map_err(|e| ActionError::Publish(format!("Publish failed: {}", e)))?;

        Ok(())
    }

    /// Публикует с заданными свойствами.
    pub async fn publish_with_props(
        &self,
        exchange: &str,
        routing_key: &str,
        body: &JsonValue,
        mut properties: BasicProperties,
    ) -> Result<()> {
        let payload = serde_json::to_vec(body)
            .map_err(|e| ActionError::Publish(format!("JSON serialization failed: {}", e)))?;

        // Устанавливаем content_type если не задан
        if properties.content_type().is_none() {
            properties.with_content_type("application/json");
        }

        debug!(
            "Публикация в exchange='{}', routing_key='{}'",
            exchange, routing_key
        );

        self.channel
            .basic_publish(
                properties,
                payload,
                BasicPublishArguments::new(exchange, routing_key),
            )
            .await
            .map_err(|e| ActionError::Publish(format!("Publish failed: {}", e)))?;

        Ok(())
    }
}

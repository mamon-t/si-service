//! Rule-based потребитель сообщений RabbitMQ.

use amqprs::{
    channel::{
        BasicConsumeArguments, BasicQosArguments, Channel, ExchangeDeclareArguments,
        QueueDeclareArguments,
    },
    consumer::AsyncConsumer,
    BasicProperties, Deliver,
};
use async_trait::async_trait;
use log::{error, info, warn};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::error::{ActionError, ConsumerError, Result};
use crate::rabbitmq::publisher::Publisher;
use crate::rules::{Action, AmqpProperties, DefaultAction, MessageData, Modification, RulesEngine};

// ============================================================
// Конфигурация потребителя
// ============================================================

/// Конфигурация очереди для потребления.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerConfig {
    /// Имя очереди.
    pub queue: String,
    /// Prefetch count (QoS).
    #[serde(default = "default_prefetch")]
    pub prefetch_count: u16,
    /// Обменник для DLX (dead letter exchange).
    pub dead_letter_exchange: Option<String>,
    /// Очередь DLQ.
    pub dead_letter_queue: Option<String>,
}

fn default_prefetch() -> u16 {
    10
}

impl ConsumerConfig {
    /// Загружает из YAML-файла (секция `consumer`).
    #[cfg(feature = "yaml")]
    pub fn from_file(path: &str) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let doc: serde_yaml::Value = serde_yaml::from_str(&content)?;
        let consumer_val = doc
            .get("consumer")
            .ok_or_else(|| ConsumerError::Fetch("No 'consumer' section in config".to_string()))?;
        let config: Self = serde_yaml::from_value(consumer_val.clone())
            .map_err(|e| ConsumerError::Fetch(format!("Failed to parse consumer config: {}", e)))?;
        Ok(config)
    }
}

// ============================================================
// Action Executor
// ============================================================

/// Выполняет действия, возвращенные RulesEngine.
pub struct ActionExecutor {
    publisher: Publisher,
    dead_letter_exchange: Option<String>,
    dead_letter_queue: Option<String>,
}

impl ActionExecutor {
    pub fn new(
        publisher: Publisher,
        dead_letter_exchange: Option<String>,
        dead_letter_queue: Option<String>,
    ) -> Self {
        Self {
            publisher,
            dead_letter_exchange,
            dead_letter_queue,
        }
    }

    /// Выполняет действие над сообщением.
    pub async fn execute(
        &self,
        channel: &Channel,
        delivery_tag: u64,
        action: &Action,
        msg: &MessageData,
        original_delivery: &Deliver,
    ) -> Result<()> {
        match action {
            Action::Ack => {
                channel
                    .basic_ack(amqprs::channel::BasicAckArguments::new(delivery_tag, false))
                    .await
                    .map_err(|e| ActionError::Ack(format!("ACK failed: {}", e)))?;
                info!("Message {} acknowledged", delivery_tag);
            }

            Action::Reject { requeue } => {
                channel
                    .basic_nack(amqprs::channel::BasicNackArguments::new(
                        delivery_tag,
                        false,
                        *requeue,
                    ))
                    .await
                    .map_err(|e| ActionError::Reject(format!("NACK failed: {}", e)))?;
                info!("Message {} rejected (requeue={})", delivery_tag, requeue);
            }

            Action::Requeue => {
                channel
                    .basic_nack(amqprs::channel::BasicNackArguments::new(
                        delivery_tag,
                        false,
                        true,
                    ))
                    .await
                    .map_err(|e| ActionError::Reject(format!("Requeue failed: {}", e)))?;
                info!("Message {} requeued", delivery_tag);
            }

            Action::Drop => {
                channel
                    .basic_ack(amqprs::channel::BasicAckArguments::new(delivery_tag, false))
                    .await
                    .map_err(|e| ActionError::Ack(format!("Drop ACK failed: {}", e)))?;
                info!("Message {} dropped", delivery_tag);
            }

            Action::Publish {
                exchange,
                routing_key,
                modify,
            }
            | Action::Republish {
                exchange,
                routing_key,
                modify,
            } => {
                let mut new_body = msg.body.clone();
                let mut new_props = AmqpProperties::default();

                // Применяем модификации
                for m in modify {
                    match m {
                        Modification::SetHeader { name, value } => {
                            new_props.headers.insert(name.clone(), value.clone());
                        }
                        Modification::SetBody { value } => {
                            new_body = value.clone();
                        }
                        Modification::SetProperty { name, value } => {
                            apply_property(&mut new_props, name, value);
                        }
                    }
                }

                let rk = routing_key
                    .as_deref()
                    .unwrap_or(original_delivery.routing_key());
                let amqp_props = new_props.to_amqp();

                self.publisher
                    .publish_with_props(exchange, rk, &new_body, amqp_props)
                    .await?;

                // Подтверждаем исходное сообщение
                channel
                    .basic_ack(amqprs::channel::BasicAckArguments::new(delivery_tag, false))
                    .await
                    .map_err(|e| ActionError::Ack(format!("Post-publish ACK failed: {}", e)))?;
                info!(
                    "Message {} republished to {}:{}",
                    delivery_tag, exchange, rk
                );
            }
        }

        Ok(())
    }

    /// Отправляет сообщение в DLQ (при ошибке обработки).
    pub async fn send_to_dlq(
        &self,
        channel: &Channel,
        delivery_tag: u64,
        _msg: &MessageData,
        error_msg: &str,
    ) {
        if let (Some(_dlx), Some(_dlq)) = (&self.dead_letter_exchange, &self.dead_letter_queue) {
            info!("Sending message {} to DLQ: {}", delivery_tag, error_msg);
            // Можно опубликовать в DLX с дополнительной информацией об ошибке
            let _ = channel
                .basic_nack(amqprs::channel::BasicNackArguments::new(
                    delivery_tag,
                    false,
                    false,
                ))
                .await;
        } else {
            warn!(
                "Message {} processing failed, but no DLQ configured: {}",
                delivery_tag, error_msg
            );
            let _ = channel
                .basic_nack(amqprs::channel::BasicNackArguments::new(
                    delivery_tag,
                    false,
                    false,
                ))
                .await;
        }
    }
}

fn apply_property(props: &mut AmqpProperties, name: &str, value: &serde_json::Value) {
    match name {
        "content_type" => {
            if let Some(s) = value.as_str() {
                props.content_type = Some(s.to_string());
            }
        }
        "content_encoding" => {
            if let Some(s) = value.as_str() {
                props.content_encoding = Some(s.to_string());
            }
        }
        "delivery_mode" => {
            if let Some(n) = value.as_u64() {
                props.delivery_mode = Some(n as u8);
            }
        }
        "priority" => {
            if let Some(n) = value.as_u64() {
                props.priority = Some(n as u8);
            }
        }
        "correlation_id" => {
            if let Some(s) = value.as_str() {
                props.correlation_id = Some(s.to_string());
            }
        }
        "reply_to" => {
            if let Some(s) = value.as_str() {
                props.reply_to = Some(s.to_string());
            }
        }
        "message_id" => {
            if let Some(s) = value.as_str() {
                props.message_id = Some(s.to_string());
            }
        }
        "expiration" => {
            if let Some(s) = value.as_str() {
                props.expiration = Some(s.to_string());
            }
        }
        "type" => {
            if let Some(s) = value.as_str() {
                props.msg_type = Some(s.to_string());
            }
        }
        "user_id" => {
            if let Some(s) = value.as_str() {
                props.user_id = Some(s.to_string());
            }
        }
        "app_id" => {
            if let Some(s) = value.as_str() {
                props.app_id = Some(s.to_string());
            }
        }
        _ => {
            warn!(
                "Unknown property name '{}' in SetProperty modification",
                name
            );
        }
    }
}

// ============================================================
// RuleConsumer — основной потребитель с правилами
// ============================================================

/// Потребитель, который применяет правила маршрутизации к каждому сообщению.
pub struct RuleConsumer {
    engine: RulesEngine,
    executor: ActionExecutor,
    channel: Channel,
    queue: String,
    prefetch_count: u16,
    default_action: DefaultAction,
}

impl RuleConsumer {
    /// Создаёт новый RuleConsumer.
    pub fn new(
        engine: RulesEngine,
        executor: ActionExecutor,
        channel: Channel,
        config: ConsumerConfig,
        default_action: DefaultAction,
    ) -> Self {
        Self {
            engine,
            executor,
            channel,
            queue: config.queue,
            prefetch_count: config.prefetch_count,
            default_action,
        }
    }

    /// Объявляет очередь и exchange (опционально DLX).
    pub async fn declare(&self) -> Result<()> {
        // Объявляем очередь
        let mut queue_args = QueueDeclareArguments::default();
        queue_args.queue(self.queue.clone()).durable(true);

        // Если есть DLX, добавляем аргумент
        if let Some(ref dlx) = self.executor.dead_letter_exchange {
            let mut table = amqp_serde::types::FieldTable::new();
            let dlx_key: amqp_serde::types::ShortStr = "x-dead-letter-exchange".try_into().unwrap();
            let dlx_val = amqp_serde::types::FieldValue::S(dlx.clone().try_into().unwrap());
            table.insert(dlx_key, dlx_val);
            queue_args.arguments(table);
        }

        self.channel
            .queue_declare(queue_args.finish())
            .await
            .map_err(|e| ConsumerError::Fetch(format!("Failed to declare queue: {}", e)))?;

        // Объявляем DLX exchange если задан
        if let Some(ref dlx) = self.executor.dead_letter_exchange {
            self.channel
                .exchange_declare(
                    ExchangeDeclareArguments::new(dlx, "direct")
                        .durable(true)
                        .finish(),
                )
                .await
                .map_err(|e| {
                    ConsumerError::Fetch(format!("Failed to declare DLX exchange: {}", e))
                })?;
        }

        info!("Queue '{}' declared", self.queue);
        Ok(())
    }

    /// Запускает потребление сообщений.
    pub async fn run(self) -> Result<()> {
        // QoS
        self.channel
            .basic_qos(
                BasicQosArguments::default()
                    .prefetch_count(self.prefetch_count)
                    .finish(),
            )
            .await
            .map_err(|e| ConsumerError::Fetch(format!("Failed to set QoS: {}", e)))?;

        let consumer = MyRuleConsumerImpl {
            engine: Arc::new(self.engine),
            executor: Arc::new(self.executor),
            default_action: self.default_action,
            channel: self.channel.clone(),
        };

        let consume_args = BasicConsumeArguments::new(&self.queue, "rule_consumer");
        self.channel
            .basic_consume(consumer, consume_args)
            .await
            .map_err(|e| ConsumerError::Fetch(format!("Failed to start consumer: {}", e)))?;

        info!("RuleConsumer started on queue '{}'", self.queue);

        // Блокируем навечно — потребитель работает внутри amqprs
        // Для graceful shutdown нужен внешний механизм (tokio::signal)
        tokio::signal::ctrl_c()
            .await
            .map_err(|_e| ConsumerError::Shutdown)?;

        info!("RuleConsumer shutting down");
        Ok(())
    }

    /// Возвращает ссылку на канал.
    pub fn channel(&self) -> &Channel {
        &self.channel
    }
}

/// Внутренняя реализация AsyncConsumer для RuleConsumer.
struct MyRuleConsumerImpl {
    engine: Arc<RulesEngine>,
    executor: Arc<ActionExecutor>,
    default_action: DefaultAction,
    #[allow(dead_code)]
    channel: Channel,
}

#[async_trait]
impl AsyncConsumer for MyRuleConsumerImpl {
    async fn consume(
        &mut self,
        channel: &Channel,
        deliver: Deliver,
        props: BasicProperties,
        content: Vec<u8>,
    ) {
        let delivery_tag = deliver.delivery_tag();

        // Парсим тело в JSON
        let body: serde_json::Value = serde_json::from_slice(&content).unwrap_or_else(|_| {
            warn!("Failed to parse message body as JSON, using raw bytes as string");
            serde_json::Value::String(String::from_utf8_lossy(&content).to_string())
        });

        // Создаём MessageData
        let amqp_props = AmqpProperties::from_amqp(&deliver, &props);
        let msg = MessageData {
            properties: amqp_props,
            body,
        };

        // Оцениваем правила
        match self.engine.evaluate(&msg).await {
            Some((_rule_id, action)) => {
                log::info!("Rule matched for delivery {}: {:?}", delivery_tag, action);
                if let Err(e) = self
                    .executor
                    .execute(channel, delivery_tag, action, &msg, &deliver)
                    .await
                {
                    error!(
                        "Failed to execute action for delivery {}: {}",
                        delivery_tag, e
                    );
                    self.executor
                        .send_to_dlq(channel, delivery_tag, &msg, &e.to_string())
                        .await;
                }
            }
            None => {
                // Ни одно правило не сработало — применяем действие по умолчанию
                log::debug!(
                    "No rules matched for delivery {}, applying default action",
                    delivery_tag
                );
                let default_action = match &self.default_action {
                    DefaultAction::Ack => Action::Ack,
                    DefaultAction::Reject => Action::Reject { requeue: false },
                    DefaultAction::Requeue => Action::Requeue,
                };
                if let Err(e) = self
                    .executor
                    .execute(channel, delivery_tag, &default_action, &msg, &deliver)
                    .await
                {
                    error!(
                        "Failed to execute default action for delivery {}: {}",
                        delivery_tag, e
                    );
                    self.executor
                        .send_to_dlq(channel, delivery_tag, &msg, &e.to_string())
                        .await;
                }
            }
        }
    }
}

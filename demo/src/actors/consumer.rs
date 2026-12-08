//! Consumer task — простой подход из simple_integration: всё в одном async block.

use amqprs::{
    callbacks::{DefaultChannelCallback, DefaultConnectionCallback},
    channel::{
        BasicAckArguments, BasicConsumeArguments, BasicNackArguments, BasicPublishArguments,
        BasicQosArguments, QueueDeclareArguments,
    },
    connection::{Connection, OpenConnectionArguments},
    consumer::AsyncConsumer,
    BasicProperties, Deliver,
};
use async_trait::async_trait;
use log::{error, info};
use tokio::sync::mpsc;

use crate::actors::processor::{ProcessAction, ProcessRequest};

/// Запускает consumer task — полностью внутри одной async функции.
pub async fn run_consumer(
    rabbitmq_url: &str,
    queue_name: &str,
    process_tx: mpsc::UnboundedSender<ProcessRequest>,
    mut action_rx: mpsc::Receiver<ProcessAction>,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) {
    let url = match url::Url::parse(rabbitmq_url) {
        Ok(u) => u,
        Err(e) => {
            error!("Failed to parse RabbitMQ URL: {}", e);
            return;
        }
    };
    let host = url.host_str().unwrap_or("localhost");
    let port = url.port().unwrap_or(5672);
    let username = url.username();
    let password = url.password().unwrap_or("guest");

    let conn_args = OpenConnectionArguments::new(host, port, username, password);
    let connection = match Connection::open(&conn_args).await {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to connect: {}", e);
            return;
        }
    };
    let _ = connection
        .register_callback(DefaultConnectionCallback)
        .await;

    let consume_channel = match connection.open_channel(Some(1)).await {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to open consume channel: {}", e);
            return;
        }
    };
    let _ = consume_channel
        .register_callback(DefaultChannelCallback)
        .await;

    let publish_channel = match connection.open_channel(Some(2)).await {
        Ok(c) => c,
        Err(e) => {
            error!("Failed to open publish channel: {}", e);
            return;
        }
    };
    let _ = publish_channel
        .register_callback(DefaultChannelCallback)
        .await;

    let _ = consume_channel
        .queue_declare(
            QueueDeclareArguments::default()
                .queue(queue_name.to_owned())
                .durable(true)
                .finish(),
        )
        .await;

    let _ = consume_channel
        .basic_qos(BasicQosArguments::default().prefetch_count(1).finish())
        .await;

    info!("Consumer started on queue '{}'", queue_name);

    // Consumer
    let my_consumer = MyConsumer { process_tx };
    let consume_args = BasicConsumeArguments::new(queue_name, "main_consumer");
    match consume_channel
        .basic_consume(my_consumer, consume_args)
        .await
    {
        Ok(tag) => info!("Consumer tag: {}", tag),
        Err(e) => {
            error!("Failed to start consumer: {}", e);
            return;
        }
    }

    // Action handler
    let mut shutdown_rx_pinned = std::pin::pin!(shutdown_rx);
    loop {
        tokio::select! {
            _ = &mut shutdown_rx_pinned => {
                info!("Consumer shutting down");
                break;
            }
            action = action_rx.recv() => {
                let Some(action) = action else { break; };
                handle_action(&consume_channel, &publish_channel, action).await;
            }
        }
    }
}

struct MyConsumer {
    process_tx: mpsc::UnboundedSender<ProcessRequest>,
}

#[async_trait]
impl AsyncConsumer for MyConsumer {
    async fn consume(
        &mut self,
        _channel: &amqprs::channel::Channel,
        deliver: Deliver,
        props: BasicProperties,
        content: Vec<u8>,
    ) {
        let delivery_tag = deliver.delivery_tag();
        let request = ProcessRequest {
            content,
            msg_type: props.message_type().cloned(),
            content_type: props.content_type().cloned(),
            routing_key: deliver.routing_key().clone(),
            exchange: deliver.exchange().clone(),
            delivery_tag,
            headers: headers_to_map(&props),
        };

        if self.process_tx.send(request).is_err() {
            error!("[CONSUMER] process_tx failed");
        }
        // НЕМЕДЛЕННО возвращаем — action_handler выполнит ack/nack/publish
    }
}

async fn handle_action(
    consume_channel: &amqprs::channel::Channel,
    publish_channel: &amqprs::channel::Channel,
    action: ProcessAction,
) {
    match action {
        ProcessAction::Ack { delivery_tag } => {
            let _ = consume_channel
                .basic_ack(BasicAckArguments::new(delivery_tag, false))
                .await;
        }
        ProcessAction::Nack {
            delivery_tag,
            requeue,
        } => {
            let _ = consume_channel
                .basic_nack(BasicNackArguments::new(delivery_tag, false, requeue))
                .await;
        }
        ProcessAction::Publish {
            delivery_tag,
            exchange,
            routing_key,
            body,
        } => {
            match publish_channel
                .basic_publish(
                    BasicProperties::default(),
                    body,
                    BasicPublishArguments::new(&exchange, &routing_key),
                )
                .await
            {
                Ok(_) => {
                    info!("Published to {}:{}", exchange, routing_key);
                    let _ = consume_channel
                        .basic_ack(BasicAckArguments::new(delivery_tag, false))
                        .await;
                }
                Err(e) => {
                    error!("Publish error: {}", e);
                    let _ = consume_channel
                        .basic_nack(BasicNackArguments::new(delivery_tag, false, false))
                        .await;
                }
            }
        }
    }
}

/// Конвертирует заголовки из BasicProperties в HashMap<String, JsonValue>.
/// Использует бинарный AMQP формат для корректного извлечения типов.
fn headers_to_map(props: &BasicProperties) -> std::collections::HashMap<String, serde_json::Value> {
    let Some(ft) = props.headers() else {
        return std::collections::HashMap::new();
    };

    let bytes = match amqp_serde::to_bytes(ft) {
        Ok(b) => b,
        Err(_) => return std::collections::HashMap::new(),
    };

    let mut map = std::collections::HashMap::new();
    if bytes.len() < 4 {
        return map;
    }
    let mut pos = 4;

    while pos + 2 <= bytes.len() {
        let key_len = bytes[pos] as usize;
        pos += 1;
        if pos + key_len > bytes.len() {
            break;
        }
        let key = String::from_utf8_lossy(&bytes[pos..pos + key_len]).to_string();
        pos += key_len;
        if pos >= bytes.len() {
            break;
        }
        let field_type = bytes[pos] as char;
        pos += 1;

        let value = match field_type {
            't' => {
                if pos >= bytes.len() {
                    break;
                }
                let v = if bytes[pos] == 1 {
                    serde_json::Value::Bool(true)
                } else {
                    serde_json::Value::Bool(false)
                };
                pos += 1;
                v
            }
            'S' => {
                if pos + 4 > bytes.len() {
                    break;
                }
                let len = u32::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                ]) as usize;
                pos += 4;
                if pos + len > bytes.len() {
                    break;
                }
                let v = serde_json::Value::String(
                    String::from_utf8_lossy(&bytes[pos..pos + len]).to_string(),
                );
                pos += len;
                v
            }
            'l' => {
                if pos + 8 > bytes.len() {
                    break;
                }
                let v = i64::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                    bytes[pos + 4],
                    bytes[pos + 5],
                    bytes[pos + 6],
                    bytes[pos + 7],
                ]);
                pos += 8;
                serde_json::Value::Number(v.into())
            }
            'I' => {
                if pos + 4 > bytes.len() {
                    break;
                }
                let v = i32::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                ]);
                pos += 4;
                serde_json::Value::Number(v.into())
            }
            'V' => serde_json::Value::Null,
            _ => {
                // Skip unknown types - can't reliably skip without knowing size
                break;
            }
        };
        map.insert(key, value);
    }
    map
}

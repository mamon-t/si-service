//! Processor task — оценивает правила и принимает решения.

use log::{error, info};
use sis_service::rules::{Action, AmqpProperties, MessageData, RulesEngine};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Запрос на обработку сообщения.
pub struct ProcessRequest {
    pub content: Vec<u8>,
    pub msg_type: Option<String>,
    pub content_type: Option<String>,
    pub routing_key: String,
    pub exchange: String,
    pub delivery_tag: u64,
    pub headers: std::collections::HashMap<String, serde_json::Value>,
}

/// Действие для выполнения consumer'ом.
pub enum ProcessAction {
    Ack {
        delivery_tag: u64,
    },
    Nack {
        delivery_tag: u64,
        requeue: bool,
    },
    Publish {
        delivery_tag: u64,
        exchange: String,
        routing_key: String,
        body: Vec<u8>,
    },
}

/// Запускает processor task.
pub async fn run_processor(
    engine: Arc<tokio::sync::RwLock<RulesEngine>>,
    mut process_rx: mpsc::UnboundedReceiver<ProcessRequest>,
    action_tx: mpsc::Sender<ProcessAction>,
    stats_tx: Option<mpsc::UnboundedSender<i64>>,
) {
    let result = process_messages(engine, &mut process_rx, &action_tx, stats_tx).await;
    if let Err(e) = result {
        error!("Processor error: {}", e);
    }
}

async fn process_messages(
    engine: Arc<tokio::sync::RwLock<RulesEngine>>,
    process_rx: &mut mpsc::UnboundedReceiver<ProcessRequest>,
    action_tx: &mpsc::Sender<ProcessAction>,
    stats_tx: Option<mpsc::UnboundedSender<i64>>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    while let Some(request) = process_rx.recv().await {
        // rtLoadRules — перезагрузка правил
        if request.msg_type.as_deref() == Some("rtLoadRules") {
            let yaml = String::from_utf8_lossy(&request.content);
            match RulesEngine::from_yaml(&yaml) {
                Ok(new_engine) => {
                    *engine.write().await = new_engine;
                    info!("Rules reloaded via rtLoadRules");
                    let _ = action_tx
                        .send(ProcessAction::Ack {
                            delivery_tag: request.delivery_tag,
                        })
                        .await;
                    if let Some(tx) = &stats_tx {
                        let _ = tx.send(-1); // -1 = system event
                    }
                }
                Err(e) => {
                    error!("Failed to reload rules: {}", e);
                    let _ = action_tx
                        .send(ProcessAction::Nack {
                            delivery_tag: request.delivery_tag,
                            requeue: false,
                        })
                        .await;
                    if let Some(tx) = &stats_tx {
                        let _ = tx.send(-1); // -1 = system event
                    }
                }
            }
            continue;
        }

        // Парсим тело
        let body = serde_json::from_slice(&request.content).unwrap_or_else(|_| {
            serde_json::Value::String(String::from_utf8_lossy(&request.content).to_string())
        });

        // Строим MessageData
        let amqp_props = AmqpProperties {
            routing_key: request.routing_key.clone(),
            exchange: request.exchange.clone(),
            content_type: request.content_type.clone(),
            headers: request.headers.clone(),
            ..Default::default()
        };

        let msg = MessageData {
            properties: amqp_props,
            body,
        };

        // Оцениваем правила
        let eng = engine.read().await;
        match eng.evaluate(&msg).await {
            Some((rule_id, action)) => match action {
                Action::Ack | Action::Drop => {
                    let _ = action_tx
                        .send(ProcessAction::Ack {
                            delivery_tag: request.delivery_tag,
                        })
                        .await;
                    if let Some(tx) = &stats_tx {
                        let _ = tx.send(rule_id);
                    }
                }
                Action::Reject { requeue } => {
                    let _ = action_tx
                        .send(ProcessAction::Nack {
                            delivery_tag: request.delivery_tag,
                            requeue: *requeue,
                        })
                        .await;
                    if let Some(tx) = &stats_tx {
                        let _ = tx.send(rule_id);
                    }
                }
                Action::Requeue => {
                    let _ = action_tx
                        .send(ProcessAction::Nack {
                            delivery_tag: request.delivery_tag,
                            requeue: true,
                        })
                        .await;
                    if let Some(tx) = &stats_tx {
                        let _ = tx.send(rule_id);
                    }
                }
                Action::Publish {
                    exchange,
                    routing_key,
                    modify: _,
                }
                | Action::Republish {
                    exchange,
                    routing_key,
                    modify: _,
                } => {
                    let rk = routing_key.as_deref().unwrap_or("");
                    let payload = serde_json::to_vec(&msg.body).unwrap_or_else(|_| b"{}".to_vec());
                    let _ = action_tx
                        .send(ProcessAction::Publish {
                            delivery_tag: request.delivery_tag,
                            exchange: exchange.clone(),
                            routing_key: rk.to_string(),
                            body: payload,
                        })
                        .await;
                    if let Some(tx) = &stats_tx {
                        let _ = tx.send(rule_id);
                    }
                }
            },
            None => {
                // Нет правил — ack по умолчанию
                let _ = action_tx
                    .send(ProcessAction::Ack {
                        delivery_tag: request.delivery_tag,
                    })
                    .await;
                if let Some(tx) = &stats_tx {
                    let _ = tx.send(0);
                } // 0 = no rule matched
            }
        }
    }
    Ok(())
}

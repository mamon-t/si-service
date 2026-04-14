mod config;
mod actors;

use config::AppConfig;
use actors::stats::StatsActor;
use log::LevelFilter;
use anyhow::Result;
use sis_service::rules::{RulesEngineBuilder, DefaultAction};
use std::sync::Arc;
use riker::actors::{ActorSystem, ActorRefFactory, Tell};

fn setup_logging(config: &AppConfig) -> Result<()> {
    let level = match config.logging.level.as_str() {
        "debug" => LevelFilter::Debug,
        "info" => LevelFilter::Info,
        "warn" => LevelFilter::Warn,
        "error" => LevelFilter::Error,
        _ => LevelFilter::Info,
    };

    fern::Dispatch::new()
        .level(level)
        .chain(std::io::stdout())
        .apply()?;

    log::info!("Logging initialized at level {:?}", level);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let program_name = "my_rabbitmq_processor";
    let config = AppConfig::load(program_name)?;
    setup_logging(&config)?;

    let rabbitmq = &config.rabbitmq;

    // Создаём rules engine
    let (engine, _default_action) = if let Some(ref rules_file) = rabbitmq.rules_file {
        match std::fs::read_to_string(rules_file) {
            Ok(content) => RulesEngineBuilder::new()
                .yaml(&content)
                .map_err(|e| anyhow::anyhow!("YAML parse error: {}", e))?
                .default_action(DefaultAction::Ack)
                .build_relaxed(),
            Err(e) => {
                log::warn!("Rules file not found: {} — starting with empty rules", e);
                RulesEngineBuilder::new()
                    .default_action(DefaultAction::Ack)
                    .build_relaxed()
            }
        }
    } else {
        log::info!("No rules file configured — starting with empty rules");
        RulesEngineBuilder::new()
            .default_action(DefaultAction::Ack)
            .build_relaxed()
    };
    let engine = Arc::new(tokio::sync::RwLock::new(engine));
    log::info!("Rules engine initialized with {} rules", engine.read().await.rules().len());

    // Создаём riker actor system для статистики
    let sys = ActorSystem::new()?;
    let stats_actor = sys.actor_of::<StatsActor>("stats")
        .expect("Failed to create stats actor");

    // Каналы коммуникации
    let (process_tx, process_rx) = tokio::sync::mpsc::unbounded_channel::<actors::processor::ProcessRequest>();
    let (action_tx, action_rx) = tokio::sync::mpsc::channel::<actors::processor::ProcessAction>(10);
    let (stats_tx, mut stats_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

    // Stats relay — пересылка статистики из mpsc в riker actor
    let stats_actor_clone = stats_actor.clone();
    tokio::spawn(async move {
        while let Some(success) = stats_rx.recv().await {
            stats_actor_clone.tell(
                actors::stats::UpdateStats { success },
                None,
            );
        }
    });

    // Consumer task
    let rabbitmq_url = rabbitmq.url.clone();
    let queue = rabbitmq.consume_queue.clone();
    tokio::spawn(async move {
        actors::consumer::run_consumer(
            &rabbitmq_url, &queue, process_tx, action_rx, shutdown_rx,
        ).await;
    });

    // Processor task
    tokio::spawn(async move {
        actors::processor::run_processor(
            engine, process_rx, action_tx, Some(stats_tx),
        ).await;
    });

    log::info!("Service started");

    // Ждём Ctrl+C
    tokio::signal::ctrl_c().await?;
    log::info!("Shutting down...");

    // Graceful shutdown
    let _ = shutdown_tx.send(());
    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;

    // Логируем итоговую статистику
    stats_actor.tell(actors::stats::UpdateStats { success: true }, None); // trigger log

    log::info!("Service stopped");
    Ok(())
}

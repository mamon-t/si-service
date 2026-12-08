use anyhow::Result;
use serde::Deserialize;
use std::path::PathBuf;

#[derive(Debug, Deserialize, Clone)]
pub struct RabbitMQConfig {
    pub url: String,
    pub consume_queue: String,
    #[allow(dead_code)]
    pub publish_queue: String,
    #[allow(dead_code)]
    pub publish_exchange: Option<String>,
    #[allow(dead_code)]
    pub publish_routing_key: Option<String>,
    /// Путь к YAML-файлу с начальными правилами (опционально).
    pub rules_file: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct LoggingConfig {
    pub level: String,
    #[allow(dead_code)]
    pub file: Option<PathBuf>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct AppConfig {
    pub rabbitmq: RabbitMQConfig,
    pub logging: LoggingConfig,
}

impl AppConfig {
    pub fn load(program_name: &str) -> Result<Self> {
        let config_dir = format!("/etc/{}", program_name);
        let mut settings = config::Config::builder();

        // Собираем все .conf файлы в директории
        let pattern = format!("{}/*.conf", config_dir);
        for entry in glob::glob(&pattern)? {
            let path = entry?;
            settings = settings.add_source(config::File::from(path));
        }

        // Загружаем из переменных окружения
        settings = settings.add_source(config::Environment::with_prefix("APP").separator("__"));

        let config = settings.build()?;
        Ok(config.try_deserialize()?)
    }
}

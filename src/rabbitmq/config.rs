//! Конфигурация RabbitMQ.

use crate::error::{ConfigError, Result, SisError};
use serde::{Deserialize, Serialize};
use std::fs;

/// Конфигурация подключения к RabbitMQ.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RabbitMqConfig {
    /// Хост сервера.
    pub host: String,
    /// Порт (по умолчанию 5672).
    #[serde(default = "default_port")]
    pub port: u16,
    /// vhost (по умолчанию "/").
    #[serde(default = "default_vhost")]
    pub vhost: String,
    /// Имя пользователя.
    #[serde(default = "default_user")]
    pub username: String,
    /// Пароль.
    #[serde(default = "default_password")]
    pub password: String,
}

fn default_port() -> u16 {
    5672
}
fn default_vhost() -> String {
    "/".to_string()
}
fn default_user() -> String {
    "guest".to_string()
}
fn default_password() -> String {
    "guest".to_string()
}

impl RabbitMqConfig {
    /// Загрузка из YAML-файла.
    #[cfg(feature = "yaml")]
    pub fn from_file(path: &str) -> Result<Self> {
        let content = fs::read_to_string(path).map_err(|e| {
            SisError::Config(ConfigError::Load(format!(
                "Не удалось прочитать {}: {}",
                path, e
            )))
        })?;
        let config: Self = serde_yaml::from_str(&content)?;
        Ok(config)
    }

    /// Строка подключения AMQP URI.
    pub fn connection_string(&self) -> String {
        let vhost = if self.vhost.starts_with('/') {
            self.vhost.as_str()
        } else {
            &self.vhost
        };
        let vh = if vhost == "/" {
            "".to_string()
        } else {
            vhost.to_string()
        };
        format!(
            "amqp://{}:{}@{}:{}{}",
            self.username, self.password, self.host, self.port, vh,
        )
    }
}

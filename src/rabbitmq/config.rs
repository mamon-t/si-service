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
    ///
    /// Корневой vhost (`/`) кодируется пустым путём, как принято в AMQP URI.
    /// Для остальных vhost ведущий `/` добавляется, если он не указан.
    pub fn connection_string(&self) -> String {
        let vh = if self.vhost == "/" {
            String::new()
        } else if self.vhost.starts_with('/') {
            self.vhost.clone()
        } else {
            format!("/{}", self.vhost)
        };
        format!(
            "amqp://{}:{}@{}:{}{}",
            self.username, self.password, self.host, self.port, vh,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::RabbitMqConfig;

    fn config_with_vhost(vhost: &str) -> RabbitMqConfig {
        RabbitMqConfig {
            host: "localhost".to_string(),
            port: 5672,
            vhost: vhost.to_string(),
            username: "guest".to_string(),
            password: "guest".to_string(),
        }
    }

    #[test]
    fn connection_string_encodes_root_vhost_as_empty_path() {
        assert_eq!(
            config_with_vhost("/").connection_string(),
            "amqp://guest:guest@localhost:5672"
        );
    }

    #[test]
    fn connection_string_adds_leading_slash_to_vhost() {
        assert_eq!(
            config_with_vhost("myvhost").connection_string(),
            "amqp://guest:guest@localhost:5672/myvhost"
        );
    }

    #[test]
    fn connection_string_keeps_existing_leading_slash() {
        assert_eq!(
            config_with_vhost("/myvhost").connection_string(),
            "amqp://guest:guest@localhost:5672/myvhost"
        );
    }
}

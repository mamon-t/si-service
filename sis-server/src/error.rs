//! Модуль обработки ошибок библиотеки.

use thiserror::Error;

/// Ошибка подключения к RabbitMQ.
#[derive(Debug, Error)]
pub enum ConnectError {
    #[error("Не удалось подключиться к RabbitMQ: {0}")]
    Connection(String),

    #[error("Не удалось создать канал: {0}")]
    Channel(String),
}

/// Ошибка выполнения действия (ack/nack/publish).
#[derive(Debug, Error)]
pub enum ActionError {
    #[error("Ошибка подтверждения сообщения: {0}")]
    Ack(String),

    #[error("Ошибка отклонения сообщения: {0}")]
    Reject(String),

    #[error("Ошибка публикации сообщения: {0}")]
    Publish(String),

    #[error("Ошибка модификации сообщения: {0}")]
    Modification(String),
}

/// Ошибка потребителя.
#[derive(Debug, Error)]
pub enum ConsumerError {
    #[error("Ошибка получения сообщения: {0}")]
    Fetch(String),

    #[error("Ошибка десериализации тела сообщения: {0}")]
    Deserialize(String),

    #[error("Потребитель остановлен")]
    Shutdown,
}

/// Ошибка конфигурации.
#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("Ошибка загрузки конфигурации: {0}")]
    Load(String),

    #[error("Ошибка валидации конфигурации: {0}")]
    Validation(String),
}

/// Общая ошибка приложения.
#[derive(Debug, Error)]
pub enum SisError {
    #[error(transparent)]
    Connect(#[from] ConnectError),

    #[error(transparent)]
    Action(#[from] ActionError),

    #[error(transparent)]
    Consumer(#[from] ConsumerError),

    #[error(transparent)]
    Config(#[from] ConfigError),

    #[cfg(feature = "yaml")]
    #[error("Ошибка YAML: {0}")]
    Yaml(String),

    #[error("Ошибка JSON: {0}")]
    Json(String),

    #[error("Ошибка ввода-вывода: {0}")]
    Io(String),

    #[error("Неизвестная ошибка: {0}")]
    Unknown(String),
}

#[cfg(feature = "yaml")]
impl From<serde_yaml::Error> for SisError {
    fn from(e: serde_yaml::Error) -> Self {
        SisError::Yaml(e.to_string())
    }
}

impl From<serde_json::Error> for SisError {
    fn from(e: serde_json::Error) -> Self {
        SisError::Json(e.to_string())
    }
}

impl From<std::io::Error> for SisError {
    fn from(e: std::io::Error) -> Self {
        SisError::Io(e.to_string())
    }
}

pub type Result<T> = std::result::Result<T, SisError>;

//! Подключение к RabbitMQ.

use crate::error::{ConnectError, Result};
use crate::rabbitmq::config::RabbitMqConfig;
use amqprs::{
    callbacks::{DefaultChannelCallback, DefaultConnectionCallback},
    channel::Channel,
    connection::{Connection, OpenConnectionArguments},
};
use log::info;

/// Обёртка над подключением к RabbitMQ.
pub struct RabbitMqConnection {
    conn: Connection,
}

impl RabbitMqConnection {
    /// Подключиться к RabbitMQ.
    pub async fn connect(config: &RabbitMqConfig) -> Result<Self> {
        let url = config.connection_string();
        let parsed = url::Url::parse(&url)
            .map_err(|e| ConnectError::Connection(format!("Invalid URL '{}': {}", url, e)))?;

        let host = parsed.host_str().unwrap_or("localhost");
        let port = parsed.port().unwrap_or(5672);
        let username = parsed.username();
        let password = parsed.password().unwrap_or("guest");

        let mut args = OpenConnectionArguments::new(host, port, username, password);
        args.virtual_host(&config.vhost);
        let conn = Connection::open(&args)
            .await
            .map_err(|e| ConnectError::Connection(format!("Failed to connect: {}", e)))?;

        // Register callbacks
        conn.register_callback(DefaultConnectionCallback)
            .await
            .map_err(|e| {
                ConnectError::Connection(format!("Failed to register connection callback: {}", e))
            })?;

        info!("Connected to RabbitMQ at {}:{}", host, port);
        Ok(Self { conn })
    }

    /// Создать канал.
    pub async fn create_channel(&self) -> Result<Channel> {
        let channel = self
            .conn
            .open_channel(None)
            .await
            .map_err(|e| ConnectError::Channel(format!("Failed to create channel: {}", e)))?;

        channel
            .register_callback(DefaultChannelCallback)
            .await
            .map_err(|e| {
                ConnectError::Channel(format!("Failed to register channel callback: {}", e))
            })?;

        Ok(channel)
    }

    /// Закрыть подключение.
    pub async fn close(self) -> Result<()> {
        self.conn
            .close()
            .await
            .map_err(|e| ConnectError::Connection(format!("Failed to close connection: {}", e)))?;
        Ok(())
    }
}

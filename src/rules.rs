//! Модуль для маршрутизации сообщений RabbitMQ на основе правил.
//!
//! Позволяет задавать правила, анализирующие AMQP атрибуты и JSON-тело сообщения,
//! и выполнять действия (подтверждение, отклонение, перепубликацию) с учётом
//! ограничений частоты.
//!
//! # Пример использования
//! ```
//! use sis_service::rules::{RulesEngine, Rule, Condition, Action, AmqpProperties, MessageData};
//!
//! let yaml = r#"
//! rules:
//!   - name: "Отбрасывание спама"
//!     condition:
//!       field: "headers.x-spam"
//!       operator: "eq"
//!       value: "true"
//!     action:
//!       type: "reject"
//!       requeue: false
//! "#;
//!
//! let engine = RulesEngine::from_yaml(yaml).unwrap();
//! // Затем для каждого сообщения: engine.evaluate(&message).await;
//! ```

use dashmap::DashMap;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

// ============================================================
// Конвертация из amqprs
// ============================================================

#[cfg(feature = "rabbitmq")]
use amqprs::{BasicProperties, Deliver};

#[cfg(feature = "rabbitmq")]
impl AmqpProperties {
    /// Создаёт `AmqpProperties` из `amqprs::Deliver` и `amqprs::BasicProperties`.
    pub fn from_amqp(deliver: &Deliver, props: &BasicProperties) -> Self {
        let headers = props
            .headers()
            .map(|ft| {
                // Сериализуем FieldTable в бинарный AMQP формат
                if let Ok(bytes) = amqp_serde::to_bytes(ft) {
                    // Парсим бинарный формат FieldTable
                    parse_fieldtable_binary(&bytes)
                } else {
                    HashMap::new()
                }
            })
            .unwrap_or_default();

        AmqpProperties {
            routing_key: deliver.routing_key().clone(),
            exchange: deliver.exchange().clone(),
            content_type: props.content_type().cloned(),
            content_encoding: props.content_encoding().cloned(),
            delivery_mode: props.delivery_mode(),
            priority: props.priority(),
            correlation_id: props.correlation_id().cloned(),
            reply_to: props.reply_to().cloned(),
            expiration: props.expiration().cloned(),
            message_id: props.message_id().cloned(),
            timestamp: props.timestamp().map(|t| t as i64),
            msg_type: props.message_type().cloned(),
            user_id: props.user_id().cloned(),
            app_id: props.app_id().cloned(),
            headers,
        }
    }

    /// Преобразует обратно в `amqprs::BasicProperties`.
    pub fn to_amqp(&self) -> BasicProperties {
        let mut props = BasicProperties::default();

        if let Some(ref v) = self.content_type {
            props.with_content_type(v);
        }
        if let Some(ref v) = self.content_encoding {
            props.with_content_encoding(v);
        }
        if let Some(ref v) = self.correlation_id {
            props.with_correlation_id(v);
        }
        if let Some(ref v) = self.reply_to {
            props.with_reply_to(v);
        }
        if let Some(ref v) = self.expiration {
            props.with_expiration(v);
        }
        if let Some(ref v) = self.message_id {
            props.with_message_id(v);
        }
        if let Some(v) = self.timestamp {
            props.with_timestamp(v as u64);
        }
        if let Some(ref v) = self.msg_type {
            props.with_message_type(v);
        }
        if let Some(ref v) = self.user_id {
            props.with_user_id(v);
        }
        if let Some(ref v) = self.app_id {
            props.with_app_id(v);
        }
        if let Some(v) = self.delivery_mode {
            props.with_delivery_mode(v);
        }
        if let Some(v) = self.priority {
            props.with_priority(v);
        }
        if !self.headers.is_empty() {
            let ft = hashmap_to_field_table(&self.headers);
            props.with_headers(ft);
        }

        props.finish()
    }
}

/// Парсит бинарный формат AMQP 0-9-1 FieldTable.
#[cfg(feature = "rabbitmq")]
fn parse_fieldtable_binary(bytes: &[u8]) -> HashMap<String, JsonValue> {
    let mut map = HashMap::new();
    if bytes.len() < 4 {
        return map;
    }
    let mut pos = 4; // skip table-size (4 bytes big-endian)

    while pos + 2 <= bytes.len() {
        // need at least key_len(1) + field_type(1)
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
                // boolean
                if pos >= bytes.len() {
                    break;
                }
                let v = if bytes[pos] == 1 {
                    JsonValue::Bool(true)
                } else {
                    JsonValue::Bool(false)
                };
                pos += 1;
                v
            }
            'b' => {
                // signed byte
                if pos >= bytes.len() {
                    break;
                }
                let v = JsonValue::Number((bytes[pos] as i8).into());
                pos += 1;
                v
            }
            'B' => {
                // unsigned byte
                if pos >= bytes.len() {
                    break;
                }
                let v = JsonValue::Number((bytes[pos]).into());
                pos += 1;
                v
            }
            's' => {
                // short (signed 16-bit big-endian)
                if pos + 2 > bytes.len() {
                    break;
                }
                let v = i16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
                pos += 2;
                JsonValue::Number(v.into())
            }
            'u' => {
                // unsigned short (16-bit big-endian)
                if pos + 2 > bytes.len() {
                    break;
                }
                let v = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]);
                pos += 2;
                JsonValue::Number(v.into())
            }
            'I' => {
                // int (signed 32-bit big-endian)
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
                JsonValue::Number(v.into())
            }
            'i' => {
                // unsigned int (32-bit big-endian)
                if pos + 4 > bytes.len() {
                    break;
                }
                let v = u32::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                ]);
                pos += 4;
                JsonValue::Number(v.into())
            }
            'l' => {
                // long-long (signed 64-bit big-endian)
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
                JsonValue::Number(v.into())
            }
            'f' => {
                // float (32-bit big-endian)
                if pos + 4 > bytes.len() {
                    break;
                }
                let v = f32::from_be_bytes([
                    bytes[pos],
                    bytes[pos + 1],
                    bytes[pos + 2],
                    bytes[pos + 3],
                ]);
                pos += 4;
                serde_json::Number::from_f64(v as f64)
                    .map(JsonValue::Number)
                    .unwrap_or(JsonValue::Null)
            }
            'd' => {
                // double (64-bit big-endian)
                if pos + 8 > bytes.len() {
                    break;
                }
                let v = f64::from_be_bytes([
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
                serde_json::Number::from_f64(v)
                    .map(JsonValue::Number)
                    .unwrap_or(JsonValue::Null)
            }
            'S' => {
                // long-string (4-byte length + content)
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
                let v =
                    JsonValue::String(String::from_utf8_lossy(&bytes[pos..pos + len]).to_string());
                pos += len;
                v
            }
            'T' => {
                // timestamp (64-bit big-endian)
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
                JsonValue::Number(v.into())
            }
            'V' => {
                // void
                JsonValue::Null
            }
            _ => {
                // Unknown type - can't skip reliably
                break;
            }
        };
        map.insert(key, value);
    }
    map
}

/// Конвертирует HashMap<String, JsonValue> обратно в FieldTable.
#[cfg(feature = "rabbitmq")]
fn hashmap_to_field_table(map: &HashMap<String, JsonValue>) -> amqp_serde::types::FieldTable {
    let mut ft = amqp_serde::types::FieldTable::new();
    for (k, v) in map {
        let key: amqp_serde::types::ShortStr = match k.clone().try_into() {
            Ok(s) => s,
            Err(_) => continue,
        };
        let fv = json_to_field_value(v);
        ft.insert(key, fv);
    }
    ft
}

#[cfg(feature = "rabbitmq")]
fn json_to_field_value(v: &JsonValue) -> amqp_serde::types::FieldValue {
    use amqp_serde::types::FieldValue as FV;
    match v {
        JsonValue::Null => FV::V,
        JsonValue::Bool(b) => FV::t(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                FV::l(i)
            } else if let Some(f) = n.as_f64() {
                FV::d(f)
            } else {
                FV::V
            }
        }
        JsonValue::String(s) => match s.clone().try_into() {
            Ok(ls) => FV::S(ls),
            Err(_) => FV::V,
        },
        JsonValue::Array(arr) => {
            let values: Vec<_> = arr.iter().map(json_to_field_value).collect();
            match values.try_into() {
                Ok(fa) => FV::A(fa),
                Err(_) => FV::V,
            }
        }
        JsonValue::Object(obj) => {
            let map: HashMap<String, JsonValue> =
                obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            FV::F(hashmap_to_field_table(&map))
        }
    }
}

// ============================================================
// Типы для условий
// ============================================================

/// Операторы сравнения для условий.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operator {
    /// Равенство.
    Eq,
    /// Неравенство.
    Ne,
    /// Больше.
    Gt,
    /// Больше или равно.
    Gte,
    /// Меньше.
    Lt,
    /// Меньше или равно.
    Lte,
    /// Содержит подстроку / элемент.
    Contains,
    /// Совпадение с регулярным выражением.
    Matches,
    /// Поле существует.
    Exists,
    /// Значение в списке.
    In,
    /// Значение не в списке.
    NotIn,
    /// Начинается с.
    StartsWith,
    /// Заканчивается на.
    EndsWith,
    /// Поле пустое (пустая строка, пустой объект, пустой массив, null).
    IsEmpty,
    /// Поле не пустое.
    IsNotEmpty,
    /// Длина строки/массива равна значению.
    LenEq,
    /// Длина строки/массива больше значения.
    LenGt,
    /// Длина строки/массива меньше значения.
    LenLt,
    /// Тип поля совпадает (string, number, boolean, array, object, null).
    TypeOf,
    /// Ключ присутствует в объекте (для body.*) или поле headers содержит ключ.
    HasKey,
}

/// Условие, которое может быть атомарным или составным.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Condition {
    /// Атомарное условие: проверка поля.
    Field {
        /// Путь к полю в формате "routing_key", "headers.x-retry", "body.user.id"
        field: String,
        operator: Operator,
        /// Значение для сравнения. Тип определяется автоматически.
        value: Option<serde_json::Value>,
    },
    /// Все вложенные условия должны выполняться.
    All {
        /// Список условий, объединённых логическим И.
        all: Vec<Condition>,
    },
    /// Хотя бы одно вложенное условие должно выполняться.
    Any {
        /// Список условий, объединённых логическим ИЛИ.
        any: Vec<Condition>,
    },
}

// ============================================================
// Типы для действий
// ============================================================

/// Изменение, применяемое к сообщению перед публикацией.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Modification {
    /// Установить заголовок AMQP.
    SetHeader {
        name: String,
        value: serde_json::Value,
    },
    /// Заменить тело сообщения (JSON строка или объект).
    SetBody { value: serde_json::Value },
    /// Установить свойство AMQP (например, priority, delivery_mode).
    SetProperty {
        name: String,
        value: serde_json::Value,
    },
}

/// Действие, выполняемое при срабатывании правила.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Action {
    /// Подтвердить сообщение (удалить из очереди).
    Ack,
    /// Отклонить сообщение.
    Reject {
        /// Вернуть в очередь (true) или отправить в DLX (false).
        requeue: bool,
    },
    /// Опубликовать в другой обменник.
    Publish {
        exchange: String,
        routing_key: Option<String>,
        #[serde(default)]
        modify: Vec<Modification>,
    },
    /// Синоним для publish.
    Republish {
        exchange: String,
        routing_key: Option<String>,
        #[serde(default)]
        modify: Vec<Modification>,
    },
    /// Вернуть сообщение в текущую очередь (nack с requeue).
    Requeue,
    /// Подтвердить и ничего не делать.
    Drop,
}

// ============================================================
// Ограничение частоты
// ============================================================

/// Ограничение частоты обработки сообщений для правила.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimit {
    /// Максимальное количество сообщений за интервал.
    pub limit: u32,
    /// Длина интервала в секундах.
    pub per_seconds: u64,
    /// Опциональное поле, по которому группируются счётчики (например, "body.user_id").
    pub key: Option<String>,
}

// ============================================================
// Правило
// ============================================================

/// Правило маршрутизации.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Rule {
    /// Уникальный идентификатор правила (автогенерация если не указан).
    #[serde(default)]
    pub id: Option<i64>,
    /// Человекочитаемое имя.
    pub name: String,
    /// Условие, определяющее, применяется ли правило.
    pub condition: Condition,
    /// Действие, выполняемое при срабатывании.
    pub action: Action,
    /// Опциональное ограничение частоты.
    #[serde(default)]
    pub rate_limit: Option<RateLimit>,
}

// ============================================================
// Представление сообщения для оценки
// ============================================================

/// Структура, представляющая сообщение из RabbitMQ.
/// Содержит AMQP свойства и JSON-тело.
#[derive(Debug, Clone)]
pub struct MessageData {
    /// Свойства AMQP 0-9-1.
    pub properties: AmqpProperties,
    /// Тело сообщения, разобранное как JSON.
    pub body: JsonValue,
}

/// Свойства AMQP 0-9-1.
#[derive(Debug, Clone, Default)]
pub struct AmqpProperties {
    pub routing_key: String,
    pub exchange: String,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub delivery_mode: Option<u8>,
    pub priority: Option<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    pub expiration: Option<String>,
    pub message_id: Option<String>,
    pub timestamp: Option<i64>,
    pub msg_type: Option<String>,
    pub user_id: Option<String>,
    pub app_id: Option<String>,
    /// Заголовки (headers) как произвольные значения.
    pub headers: HashMap<String, JsonValue>,
}

impl MessageData {
    /// Получить значение по точечному пути.
    /// Поддерживаются префиксы "body." для доступа к JSON, иначе ищется в свойствах.
    pub fn get_field(&self, path: &str) -> Option<JsonValue> {
        // Special case: "body" returns the entire body
        if path == "body" {
            return Some(self.body.clone());
        }
        if let Some(body_path) = path.strip_prefix("body.") {
            return self.get_json_value(body_path);
        }
        // ищем в AMQP свойствах
        self.get_amqp_value(path)
    }

    fn get_json_value(&self, path: &str) -> Option<JsonValue> {
        let mut current = &self.body;
        for part in path.split('.') {
            match current {
                JsonValue::Object(map) => {
                    current = map.get(part)?;
                }
                _ => return None,
            }
        }
        Some(current.clone())
    }

    fn get_amqp_value(&self, path: &str) -> Option<JsonValue> {
        // Обрабатываем специальные поля и headers
        match path {
            "routing_key" => Some(JsonValue::String(self.properties.routing_key.clone())),
            "exchange" => Some(JsonValue::String(self.properties.exchange.clone())),
            "content_type" => self
                .properties
                .content_type
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "content_encoding" => self
                .properties
                .content_encoding
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "delivery_mode" => self
                .properties
                .delivery_mode
                .map(|v| JsonValue::Number(v.into())),
            "priority" => self
                .properties
                .priority
                .map(|v| JsonValue::Number(v.into())),
            "correlation_id" => self
                .properties
                .correlation_id
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "reply_to" => self
                .properties
                .reply_to
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "expiration" => self
                .properties
                .expiration
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "message_id" => self
                .properties
                .message_id
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "timestamp" => self
                .properties
                .timestamp
                .map(|v| JsonValue::Number(v.into())),
            "type" => self
                .properties
                .msg_type
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "user_id" => self
                .properties
                .user_id
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            "app_id" => self
                .properties
                .app_id
                .as_ref()
                .map(|s| JsonValue::String(s.clone())),
            _ => {
                if let Some(header) = path.strip_prefix("headers.") {
                    self.properties.headers.get(header).cloned()
                } else {
                    None
                }
            }
        }
    }
}

// ============================================================
// MessageBuilder — удобный конструктор MessageData
// ============================================================

/// Строитель для удобного создания `MessageData`.
///
/// # Пример
/// ```
/// use sis_service::rules::MessageBuilder;
///
/// let msg = MessageBuilder::new()
///     .routing_key("orders.created")
///     .exchange("events")
///     .content_type("application/json")
///     .header("x-priority", "high")
///     .body_json(r#"{"order_id": 42}"#)
///     .build();
/// ```
pub struct MessageBuilder {
    properties: AmqpProperties,
    body: JsonValue,
}

impl MessageBuilder {
    /// Создаёт новый пустой билдер.
    pub fn new() -> Self {
        Self {
            properties: AmqpProperties::default(),
            body: JsonValue::Null,
        }
    }

    /// Устанавливает routing key.
    pub fn routing_key(&mut self, key: &str) -> &mut Self {
        self.properties.routing_key = key.to_string();
        self
    }

    /// Устанавливает exchange.
    pub fn exchange(&mut self, exchange: &str) -> &mut Self {
        self.properties.exchange = exchange.to_string();
        self
    }

    /// Устанавливает content type.
    pub fn content_type(&mut self, ct: &str) -> &mut Self {
        self.properties.content_type = Some(ct.to_string());
        self
    }

    /// Устанавливает content encoding.
    pub fn content_encoding(&mut self, ce: &str) -> &mut Self {
        self.properties.content_encoding = Some(ce.to_string());
        self
    }

    /// Устанавливает delivery mode.
    pub fn delivery_mode(&mut self, mode: u8) -> &mut Self {
        self.properties.delivery_mode = Some(mode);
        self
    }

    /// Устанавливает priority.
    pub fn priority(&mut self, priority: u8) -> &mut Self {
        self.properties.priority = Some(priority);
        self
    }

    /// Устанавливает correlation id.
    pub fn correlation_id(&mut self, id: &str) -> &mut Self {
        self.properties.correlation_id = Some(id.to_string());
        self
    }

    /// Устанавливает reply_to.
    pub fn reply_to(&mut self, reply_to: &str) -> &mut Self {
        self.properties.reply_to = Some(reply_to.to_string());
        self
    }

    /// Устанавливает expiration.
    pub fn expiration(&mut self, exp: &str) -> &mut Self {
        self.properties.expiration = Some(exp.to_string());
        self
    }

    /// Устанавливает message id.
    pub fn message_id(&mut self, id: &str) -> &mut Self {
        self.properties.message_id = Some(id.to_string());
        self
    }

    /// Устанавливает timestamp.
    pub fn timestamp(&mut self, ts: i64) -> &mut Self {
        self.properties.timestamp = Some(ts);
        self
    }

    /// Устанавливает message type.
    pub fn msg_type(&mut self, msg_type: &str) -> &mut Self {
        self.properties.msg_type = Some(msg_type.to_string());
        self
    }

    /// Устанавливает user id.
    pub fn user_id(&mut self, user_id: &str) -> &mut Self {
        self.properties.user_id = Some(user_id.to_string());
        self
    }

    /// Устанавливает app id.
    pub fn app_id(&mut self, app_id: &str) -> &mut Self {
        self.properties.app_id = Some(app_id.to_string());
        self
    }

    /// Добавляет заголовок (header).
    pub fn header(&mut self, name: &str, value: impl Into<JsonValue>) -> &mut Self {
        self.properties
            .headers
            .insert(name.to_string(), value.into());
        self
    }

    /// Устанавливает все заголовки из HashMap.
    pub fn headers(&mut self, headers: HashMap<String, JsonValue>) -> &mut Self {
        self.properties.headers = headers;
        self
    }

    /// Устанавливает тело из JSON-строки.
    pub fn body_json(&mut self, json: &str) -> &mut Self {
        self.body = serde_json::from_str(json).unwrap_or(JsonValue::Null);
        self
    }

    /// Устанавливает тело из `JsonValue`.
    pub fn body_value(&mut self, value: JsonValue) -> &mut Self {
        self.body = value;
        self
    }

    /// Устанавливает AMQP свойства из `amqprs::BasicProperties`.
    #[cfg(feature = "rabbitmq")]
    pub fn amqp_props(&mut self, props: &BasicProperties) -> &mut Self {
        if let Some(v) = props.content_type() {
            self.properties.content_type = Some(v.to_string());
        }
        if let Some(v) = props.content_encoding() {
            self.properties.content_encoding = Some(v.to_string());
        }
        if let Some(v) = props.delivery_mode() {
            self.properties.delivery_mode = Some(v);
        }
        if let Some(v) = props.priority() {
            self.properties.priority = Some(v);
        }
        if let Some(v) = props.correlation_id() {
            self.properties.correlation_id = Some(v.to_string());
        }
        if let Some(v) = props.reply_to() {
            self.properties.reply_to = Some(v.to_string());
        }
        if let Some(v) = props.expiration() {
            self.properties.expiration = Some(v.to_string());
        }
        if let Some(v) = props.message_id() {
            self.properties.message_id = Some(v.to_string());
        }
        if let Some(v) = props.timestamp() {
            self.properties.timestamp = Some(v as i64);
        }
        if let Some(v) = props.message_type() {
            self.properties.msg_type = Some(v.to_string());
        }
        if let Some(v) = props.user_id() {
            self.properties.user_id = Some(v.to_string());
        }
        if let Some(v) = props.app_id() {
            self.properties.app_id = Some(v.to_string());
        }
        self
    }

    /// Создаёт `MessageData`.
    pub fn build(&self) -> MessageData {
        MessageData {
            properties: self.properties.clone(),
            body: self.body.clone(),
        }
    }
}

impl Default for MessageBuilder {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================
// Оценка условий
// ============================================================

/// Оценить атомарное условие.
fn evaluate_field_condition(
    field: &str,
    op: &Operator,
    value: &Option<JsonValue>,
    msg: &MessageData,
) -> bool {
    let field_value = msg.get_field(field);
    match op {
        Operator::Exists => field_value.is_some(),

        // Операторы, не требующие value
        Operator::IsEmpty => match field_value {
            Some(JsonValue::Null) => true,
            Some(JsonValue::String(s)) => s.is_empty(),
            Some(JsonValue::Array(arr)) => arr.is_empty(),
            Some(JsonValue::Object(obj)) => obj.is_empty(),
            None => true,
            _ => false,
        },
        Operator::IsNotEmpty => !evaluate_field_condition(field, &Operator::IsEmpty, &None, msg),

        // Операторы, требующие поле
        _ => {
            let Some(val) = field_value else { return false };

            match op {
                // Требуют value
                Operator::Eq => value.as_ref().is_some_and(|target| eq(&val, target)),
                Operator::Ne => value.as_ref().is_some_and(|target| !eq(&val, target)),
                Operator::Gt => value
                    .as_ref()
                    .is_some_and(|target| numeric_compare(&val, target, |a, b| a > b)),
                Operator::Gte => value
                    .as_ref()
                    .is_some_and(|target| numeric_compare(&val, target, |a, b| a >= b)),
                Operator::Lt => value
                    .as_ref()
                    .is_some_and(|target| numeric_compare(&val, target, |a, b| a < b)),
                Operator::Lte => value
                    .as_ref()
                    .is_some_and(|target| numeric_compare(&val, target, |a, b| a <= b)),
                Operator::Contains => value.as_ref().is_some_and(|target| contains(&val, target)),
                Operator::Matches => value
                    .as_ref()
                    .is_some_and(|target| matches_regex(&val, target)),
                Operator::In => value.as_ref().is_some_and(|target| in_list(&val, target)),
                Operator::NotIn => value.as_ref().is_some_and(|target| !in_list(&val, target)),
                Operator::StartsWith => value
                    .as_ref()
                    .is_some_and(|target| starts_with(&val, target)),
                Operator::EndsWith => value.as_ref().is_some_and(|target| ends_with(&val, target)),

                // Длина
                Operator::LenEq | Operator::LenGt | Operator::LenLt => {
                    let Some(target) = value else { return false };
                    let Some(len) = json_len(&val) else {
                        return false;
                    };
                    let Some(target_len) = target.as_u64().map(|n| n as usize) else {
                        return false;
                    };
                    match op {
                        Operator::LenEq => len == target_len,
                        Operator::LenGt => len > target_len,
                        Operator::LenLt => len < target_len,
                        _ => unreachable!(),
                    }
                }

                // Тип
                Operator::TypeOf => {
                    let Some(JsonValue::String(expected_type)) = value else {
                        return false;
                    };
                    let actual_type = json_type_name(&val);
                    actual_type == expected_type
                }

                // Ключ
                Operator::HasKey => {
                    let Some(JsonValue::String(key)) = value else {
                        return false;
                    };
                    match val {
                        JsonValue::Object(map) => map.contains_key(key.as_str()),
                        _ => false,
                    }
                }

                // Уже обработано выше
                Operator::Exists | Operator::IsEmpty | Operator::IsNotEmpty => unreachable!(),
            }
        }
    }
}

fn eq(a: &JsonValue, b: &JsonValue) -> bool {
    // Сравниваем значения с учётом типов
    match (a, b) {
        (JsonValue::Number(n1), JsonValue::Number(n2)) => n1 == n2,
        (JsonValue::String(s1), JsonValue::String(s2)) => s1 == s2,
        (JsonValue::Bool(b1), JsonValue::Bool(b2)) => b1 == b2,
        (JsonValue::Null, JsonValue::Null) => true,
        _ => false,
    }
}

fn numeric_compare<F>(a: &JsonValue, b: &JsonValue, cmp: F) -> bool
where
    F: Fn(f64, f64) -> bool,
{
    match (a.as_f64(), b.as_f64()) {
        (Some(na), Some(nb)) => cmp(na, nb),
        _ => false,
    }
}

fn contains(a: &JsonValue, b: &JsonValue) -> bool {
    match (a, b) {
        (JsonValue::String(s), JsonValue::String(sub)) => s.contains(sub),
        _ => false,
    }
}

fn matches_regex(a: &JsonValue, pattern: &JsonValue) -> bool {
    match (a.as_str(), pattern.as_str()) {
        (Some(s), Some(pat)) => {
            if let Ok(re) = Regex::new(pat) {
                re.is_match(s)
            } else {
                false
            }
        }
        _ => false,
    }
}

fn in_list(a: &JsonValue, list: &JsonValue) -> bool {
    if let JsonValue::Array(arr) = list {
        arr.iter().any(|item| eq(a, item))
    } else {
        false
    }
}

fn starts_with(a: &JsonValue, prefix: &JsonValue) -> bool {
    match (a.as_str(), prefix.as_str()) {
        (Some(s), Some(p)) => s.starts_with(p),
        _ => false,
    }
}

fn ends_with(a: &JsonValue, suffix: &JsonValue) -> bool {
    match (a.as_str(), suffix.as_str()) {
        (Some(s), Some(p)) => s.ends_with(p),
        _ => false,
    }
}

/// Возвращает длину JSON-значения (для строк, массивов, объектов).
fn json_len(val: &JsonValue) -> Option<usize> {
    match val {
        JsonValue::String(s) => Some(s.len()),
        JsonValue::Array(arr) => Some(arr.len()),
        JsonValue::Object(obj) => Some(obj.len()),
        _ => None,
    }
}

/// Возвращает имя типа JSON-значения.
fn json_type_name(val: &JsonValue) -> &'static str {
    match val {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

/// Рекурсивно оценивает условие.
pub fn evaluate_condition(cond: &Condition, msg: &MessageData) -> bool {
    match cond {
        Condition::Field {
            field,
            operator,
            value,
        } => evaluate_field_condition(field, operator, value, msg),
        Condition::All { all } => all.iter().all(|c| evaluate_condition(c, msg)),
        Condition::Any { any } => any.iter().any(|c| evaluate_condition(c, msg)),
    }
}

// ============================================================
// Rate limiting
// ============================================================

/// Внутренняя структура для хранения счётчиков rate limit.
#[derive(Clone)]
struct RateLimiterInner {
    limit: u32,
    per_seconds: u64,
    #[allow(dead_code)]
    key_expr: Option<String>,
    counters: Arc<DashMap<String, Arc<Mutex<Vec<Instant>>>>>,
}

impl RateLimiterInner {
    fn new(limit: u32, per_seconds: u64, key_expr: Option<String>) -> Self {
        Self {
            limit,
            per_seconds,
            key_expr,
            counters: Arc::new(DashMap::new()),
        }
    }

    async fn check_and_record(&self, key: String) -> bool {
        let now = Instant::now();
        let cutoff = now - Duration::from_secs(self.per_seconds);

        let list = self
            .counters
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(Vec::new())))
            .clone();

        let mut guard = list.lock().await;
        guard.retain(|&ts| ts > cutoff);
        if (guard.len() as u32) < self.limit {
            guard.push(now);
            true
        } else {
            false
        }
    }

    async fn check(&self, key: String) -> bool {
        let now = Instant::now();
        let cutoff = now - Duration::from_secs(self.per_seconds);
        if let Some(list) = self.counters.get(&key) {
            let guard = list.lock().await;
            let count = guard.iter().filter(|&&ts| ts > cutoff).count();
            (count as u32) < self.limit
        } else {
            true
        }
    }
}

/// Ограничитель частоты, применяемый к правилу.
#[derive(Clone)]
pub struct RateLimiter {
    inner: RateLimiterInner,
    key_expr: Option<String>,
}

impl RateLimiter {
    pub fn new(limit: u32, per_seconds: u64, key_expr: Option<String>) -> Self {
        Self {
            inner: RateLimiterInner::new(limit, per_seconds, key_expr.clone()),
            key_expr,
        }
    }

    /// Проверяет, можно ли обработать сообщение, и если да, увеличивает счётчик.
    pub async fn try_consume(&self, msg: &MessageData) -> bool {
        let key = self.extract_key(msg);
        self.inner.check_and_record(key).await
    }

    /// Только проверка без записи.
    pub async fn check(&self, msg: &MessageData) -> bool {
        let key = self.extract_key(msg);
        self.inner.check(key).await
    }

    fn extract_key(&self, msg: &MessageData) -> String {
        if let Some(expr) = &self.key_expr {
            msg.get_field(expr)
                .map(|v| v.to_string())
                .unwrap_or_else(|| "default".to_string())
        } else {
            "default".to_string()
        }
    }
}

// ============================================================
// Движок правил
// ============================================================

/// Движок, управляющий набором правил и их ограничениями частоты.
#[derive(Clone)]
pub struct RulesEngine {
    rules: Vec<Rule>,
    rate_limiters: Vec<Option<RateLimiter>>,
}

impl RulesEngine {
    /// Создаёт новый движок из списка правил.
    pub fn new(rules: Vec<Rule>) -> Self {
        let rate_limiters = rules
            .iter()
            .map(|rule| {
                rule.rate_limit
                    .as_ref()
                    .map(|rl| RateLimiter::new(rl.limit, rl.per_seconds, rl.key.clone()))
            })
            .collect();
        Self {
            rules,
            rate_limiters,
        }
    }

    #[cfg(feature = "json")]
    /// Загружает правила из JSON строки.
    ///
    /// # Формат
    /// ```json
    /// {
    ///   "rules": [
    ///     {
    ///       "name": "test",
    ///       "condition": { "field": "body.type", "operator": "eq", "value": "order" },
    ///       "action": { "type": "ack" }
    ///     }
    ///   ]
    /// }
    /// ```
    ///
    /// # Errors
    /// Возвращает ошибку, если строка не является валидным JSON или не
    /// соответствует структуре `{ "rules": [...] }`.
    pub fn from_json(json_str: &str) -> Result<Self, serde_json::Error> {
        #[derive(Deserialize)]
        struct RulesWrapper {
            rules: Vec<Rule>,
        }
        let wrapper: RulesWrapper = serde_json::from_str(json_str)?;
        Ok(Self::new(wrapper.rules))
    }

    // #[cfg(feature = "json")]
    // /// Сериализует правила в JSON строку.
    // pub fn to_json(&self) -> Result<String, serde_json::Error> {
    //     #[derive(Serialize)]
    //     struct RulesWrapper {
    //         rules: Vec<Rule>,
    //     }
    //     let wrapper = RulesWrapper {
    //         rules: self.rules.clone(),
    //     };
    //     serde_json::to_string_pretty(&wrapper)
    // }

    /// Оценивает сообщение и возвращает первое подходящее действие с ID правила.
    /// Если ни одно правило не сработало, возвращает None.
    pub async fn evaluate(&self, msg: &MessageData) -> Option<(i64, &Action)> {
        for (rule, limiter_opt) in self.rules.iter().zip(self.rate_limiters.iter()) {
            if !evaluate_condition(&rule.condition, msg) {
                continue;
            }
            if let Some(limiter) = limiter_opt {
                if !limiter.try_consume(msg).await {
                    continue;
                }
            }
            let rule_id = rule.id.unwrap_or(0);
            return Some((rule_id, &rule.action));
        }
        None
    }

    /// Возвращает список правил.
    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// Валидирует все правила и возвращает список ошибок.
    /// Если список пуст — правила корректны.
    pub fn validate(&self) -> Vec<RuleValidationError> {
        let mut errors = Vec::new();
        for rule in &self.rules {
            if let Some(errs) = rule.validate() {
                errors.extend(errs);
            }
        }
        errors
    }

    /// Валидирует и возвращает `Result`.
    pub fn validate_strict(&self) -> Result<(), Vec<RuleValidationError>> {
        let errors = self.validate();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }
}

// ============================================================
// Валидация правил
// ============================================================

/// Ошибка валидации правила.
#[derive(Debug, Clone)]
pub struct RuleValidationError {
    /// Имя правила, в котором обнаружена ошибка.
    pub rule_name: String,
    /// Описание ошибки.
    pub message: String,
}

impl std::fmt::Display for RuleValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Rule '{}': {}", self.rule_name, self.message)
    }
}

impl Rule {
    /// Валидирует одно правило.
    fn validate(&self) -> Option<Vec<RuleValidationError>> {
        let mut errors = Vec::new();

        // Проверка имени
        if self.name.trim().is_empty() {
            errors.push(RuleValidationError {
                rule_name: "(unnamed)".to_string(),
                message: "Rule name cannot be empty".to_string(),
            });
        }

        // Проверка условий
        validate_condition(&self.condition, &self.name, &mut errors);

        // Проверка действий
        validate_action(&self.action, &self.name, &mut errors);

        // Проверка rate limit
        if let Some(ref rl) = self.rate_limit {
            if rl.limit == 0 {
                errors.push(RuleValidationError {
                    rule_name: self.name.clone(),
                    message: "Rate limit must be greater than 0".to_string(),
                });
            }
            if rl.per_seconds == 0 {
                errors.push(RuleValidationError {
                    rule_name: self.name.clone(),
                    message: "Rate limit per_seconds must be greater than 0".to_string(),
                });
            }
        }

        if errors.is_empty() {
            None
        } else {
            Some(errors)
        }
    }
}

fn validate_condition(cond: &Condition, rule_name: &str, errors: &mut Vec<RuleValidationError>) {
    match cond {
        Condition::Field {
            field,
            operator,
            value,
        } => {
            if field.trim().is_empty() {
                errors.push(RuleValidationError {
                    rule_name: rule_name.to_string(),
                    message: "Condition field cannot be empty".to_string(),
                });
            }
            // Проверка regex-паттерна
            if matches!(operator, Operator::Matches) {
                if let Some(JsonValue::String(pat)) = value {
                    if Regex::new(pat).is_err() {
                        errors.push(RuleValidationError {
                            rule_name: rule_name.to_string(),
                            message: format!("Invalid regex pattern '{}'", pat),
                        });
                    }
                } else {
                    errors.push(RuleValidationError {
                        rule_name: rule_name.to_string(),
                        message: "Regex 'matches' requires a string value".to_string(),
                    });
                }
            }
            // Проверка наличия value для операторов, которые его требуют
            let no_value_needed = matches!(
                operator,
                Operator::Exists | Operator::IsEmpty | Operator::IsNotEmpty
            );
            if !no_value_needed && value.is_none() {
                errors.push(RuleValidationError {
                    rule_name: rule_name.to_string(),
                    message: format!("Operator '{:?}' requires a value", operator),
                });
            }
        }
        Condition::All { all } => {
            if all.is_empty() {
                errors.push(RuleValidationError {
                    rule_name: rule_name.to_string(),
                    message: "All condition must have at least one sub-condition".to_string(),
                });
            } else {
                for c in all {
                    validate_condition(c, rule_name, errors);
                }
            }
        }
        Condition::Any { any } => {
            if any.is_empty() {
                errors.push(RuleValidationError {
                    rule_name: rule_name.to_string(),
                    message: "Any condition must have at least one sub-condition".to_string(),
                });
            } else {
                for c in any {
                    validate_condition(c, rule_name, errors);
                }
            }
        }
    }
}

fn validate_action(action: &Action, rule_name: &str, errors: &mut Vec<RuleValidationError>) {
    match action {
        Action::Publish {
            exchange, modify, ..
        }
        | Action::Republish {
            exchange, modify, ..
        } => {
            if exchange.trim().is_empty() {
                errors.push(RuleValidationError {
                    rule_name: rule_name.to_string(),
                    message: "Publish exchange cannot be empty".to_string(),
                });
            }
            // Валидация модификаций
            for m in modify {
                match m {
                    Modification::SetHeader { name, .. } => {
                        if name.trim().is_empty() {
                            errors.push(RuleValidationError {
                                rule_name: rule_name.to_string(),
                                message: "SetHeader name cannot be empty".to_string(),
                            });
                        }
                    }
                    Modification::SetProperty { name, .. } => {
                        if name.trim().is_empty() {
                            errors.push(RuleValidationError {
                                rule_name: rule_name.to_string(),
                                message: "SetProperty name cannot be empty".to_string(),
                            });
                        }
                    }
                    Modification::SetBody { .. } => {}
                }
            }
        }
        _ => {}
    }
}

// ============================================================
// RulesEngineBuilder
// ============================================================

/// Что делать с сообщениями, не подошедшими ни под одно правило.
#[derive(Debug, Clone)]
pub enum DefaultAction {
    /// Подтвердить (ack).
    Ack,
    /// Отклонить без requeue (отправить в DLX если настроен).
    Reject,
    /// Вернуть в очередь (requeue).
    Requeue,
}

/// Билдер для пошаговой настройки `RulesEngine`.
///
/// # Пример
/// ```
/// use sis_service::rules::{
///     Action, Condition, DefaultAction, Operator, Rule, RulesEngineBuilder,
/// };
///
/// let (engine, _default_action) = RulesEngineBuilder::new()
///     .rule(Rule {
///         id: None,
///         name: "spam_filter".to_string(),
///         condition: Condition::Field {
///             field: "headers.x-spam".to_string(),
///             operator: Operator::Eq,
///             value: Some(serde_json::json!("true")),
///         },
///         action: Action::Reject { requeue: false },
///         rate_limit: None,
///     })
///     .default_action(DefaultAction::Ack)
///     .build()
///     .expect("valid rules");
/// assert_eq!(engine.rules().len(), 1);
/// ```
pub struct RulesEngineBuilder {
    rules: Vec<Rule>,
    default_action: DefaultAction,
    strict_validation: bool,
}

impl RulesEngineBuilder {
    /// Создаёт новый пустой билдер.
    pub fn new() -> Self {
        Self {
            rules: Vec::new(),
            default_action: DefaultAction::Ack,
            strict_validation: false,
        }
    }

    /// Добавляет одно правило.
    pub fn rule(mut self, rule: Rule) -> Self {
        self.rules.push(rule);
        self
    }

    /// Добавляет несколько правил из итератора.
    pub fn rules<I>(mut self, rules: I) -> Self
    where
        I: IntoIterator<Item = Rule>,
    {
        self.rules.extend(rules);
        self
    }

    /// Загружает правила из YAML-строки (добавляет к существующим).
    #[cfg(feature = "yaml")]
    pub fn yaml(mut self, yaml: &str) -> std::result::Result<Self, serde_yaml::Error> {
        #[derive(Deserialize)]
        struct RulesWrapper {
            rules: Vec<Rule>,
        }
        let wrapper: RulesWrapper = serde_yaml::from_str(yaml)?;
        self.rules.extend(wrapper.rules);
        Ok(self)
    }

    /// Загружает правила из YAML-файла.
    #[cfg(feature = "yaml")]
    pub fn yaml_file(mut self, path: &str) -> std::result::Result<Self, crate::error::SisError> {
        let content = std::fs::read_to_string(path)?;
        self = self.yaml(&content)?;
        Ok(self)
    }

    #[cfg(feature = "json")]
    /// Загружает правила из JSON-строки (добавляет к существующим).
    pub fn json(mut self, json_str: &str) -> std::result::Result<Self, crate::error::SisError> {
        #[derive(Deserialize)]
        struct RulesWrapper {
            rules: Vec<Rule>,
        }
        let wrapper: RulesWrapper = serde_json::from_str(json_str)?;
        self.rules.extend(wrapper.rules);
        Ok(self)
    }

    #[cfg(feature = "json")]
    /// Загружает правила из JSON-файла.
    pub fn json_file(mut self, path: &str) -> Result<Self, crate::error::SisError> {
        let content = std::fs::read_to_string(path)?;
        self = self.json(&content)?;
        Ok(self)
    }

    /// Устанавливает действие по умолчанию для сообщений без совпадений.
    pub fn default_action(mut self, action: DefaultAction) -> Self {
        self.default_action = action;
        self
    }

    /// Включает строгую валидацию — при `build()` будет ошибка если правила невалидны.
    pub fn strict(mut self) -> Self {
        self.strict_validation = true;
        self
    }

    /// Создаёт `RulesEngine` и возвращает вместе с `DefaultAction`.
    pub fn build(
        self,
    ) -> std::result::Result<(RulesEngine, DefaultAction), Vec<RuleValidationError>> {
        let engine = RulesEngine::new(self.rules);

        if self.strict_validation {
            engine.validate_strict()?;
        }

        Ok((engine, self.default_action))
    }

    /// Создаёт `RulesEngine` без строгой валидации (предупреждения логируются).
    pub fn build_relaxed(self) -> (RulesEngine, DefaultAction) {
        let engine = RulesEngine::new(self.rules);
        let errors = engine.validate();
        if !errors.is_empty() {
            for err in &errors {
                log::warn!("Rule validation warning: {}", err);
            }
        }
        (engine, self.default_action)
    }
}

impl Default for RulesEngineBuilder {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================
// Десериализация из YAML
// ============================================================

impl RulesEngine {
    /// Загружает правила из YAML строки.
    #[cfg(feature = "yaml")]
    pub fn from_yaml(yaml: &str) -> std::result::Result<Self, serde_yaml::Error> {
        #[derive(Deserialize)]
        struct RulesWrapper {
            rules: Vec<Rule>,
        }
        let wrapper: RulesWrapper = serde_yaml::from_str(yaml)?;
        Ok(Self::new(wrapper.rules))
    }

    /// Сериализует правила в YAML строку.
    #[cfg(feature = "yaml")]
    pub fn to_yaml(&self) -> std::result::Result<String, serde_yaml::Error> {
        #[derive(Serialize)]
        struct RulesWrapper {
            rules: Vec<Rule>,
        }
        let wrapper = RulesWrapper {
            rules: self.rules.clone(),
        };
        serde_yaml::to_string(&wrapper)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_condition_eq() {
        let msg = MessageData {
            properties: AmqpProperties::default(),
            body: serde_json::json!({"user": {"id": 42}}),
        };
        let cond = Condition::Field {
            field: "body.user.id".to_string(),
            operator: Operator::Eq,
            value: Some(JsonValue::Number(42.into())),
        };
        assert!(evaluate_condition(&cond, &msg));
    }

    #[test]
    fn test_condition_all_any() {
        let msg = MessageData {
            properties: AmqpProperties::default(),
            body: serde_json::json!({"user": {"id": 42, "role": "admin"}}),
        };

        // all: оба условия должны выполняться
        let cond_all = Condition::All {
            all: vec![
                Condition::Field {
                    field: "body.user.id".to_string(),
                    operator: Operator::Eq,
                    value: Some(JsonValue::Number(42.into())),
                },
                Condition::Field {
                    field: "body.user.role".to_string(),
                    operator: Operator::Eq,
                    value: Some(JsonValue::String("admin".to_string())),
                },
            ],
        };
        assert!(evaluate_condition(&cond_all, &msg));

        // any: хотя бы одно
        let cond_any = Condition::Any {
            any: vec![
                Condition::Field {
                    field: "body.user.id".to_string(),
                    operator: Operator::Eq,
                    value: Some(JsonValue::Number(999.into())),
                },
                Condition::Field {
                    field: "body.user.role".to_string(),
                    operator: Operator::Eq,
                    value: Some(JsonValue::String("admin".to_string())),
                },
            ],
        };
        assert!(evaluate_condition(&cond_any, &msg));
    }

    #[tokio::test]
    async fn test_rate_limit() {
        let limiter = RateLimiter::new(1, 60, None);
        let msg = MessageData {
            properties: AmqpProperties::default(),
            body: JsonValue::Null,
        };
        assert!(limiter.try_consume(&msg).await);
        assert!(!limiter.try_consume(&msg).await);
    }

    // ===== Тесты всех операторов =====

    fn test_msg(body: serde_json::Value) -> MessageData {
        MessageData {
            properties: AmqpProperties::default(),
            body,
        }
    }

    fn field_cond(field: &str, op: Operator, value: Option<JsonValue>) -> Condition {
        Condition::Field {
            field: field.to_string(),
            operator: op,
            value,
        }
    }

    fn eval(body: serde_json::Value, cond: Condition) -> bool {
        evaluate_condition(&cond, &test_msg(body))
    }

    #[test]
    fn test_op_eq() {
        assert!(eval(
            json!({"x": 5}),
            field_cond("body.x", Operator::Eq, Some(json!(5)))
        ));
        assert!(!eval(
            json!({"x": 5}),
            field_cond("body.x", Operator::Eq, Some(json!(6)))
        ));
        assert!(eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::Eq, Some(json!("hello")))
        ));
    }

    #[test]
    fn test_op_ne() {
        assert!(eval(
            json!({"x": 5}),
            field_cond("body.x", Operator::Ne, Some(json!(6)))
        ));
        assert!(!eval(
            json!({"x": 5}),
            field_cond("body.x", Operator::Ne, Some(json!(5)))
        ));
    }

    #[test]
    fn test_op_comparison() {
        assert!(eval(
            json!({"x": 10}),
            field_cond("body.x", Operator::Gt, Some(json!(5)))
        ));
        assert!(eval(
            json!({"x": 10}),
            field_cond("body.x", Operator::Gte, Some(json!(10)))
        ));
        assert!(eval(
            json!({"x": 3}),
            field_cond("body.x", Operator::Lt, Some(json!(5)))
        ));
        assert!(eval(
            json!({"x": 5}),
            field_cond("body.x", Operator::Lte, Some(json!(5)))
        ));
        assert!(!eval(
            json!({"x": 10}),
            field_cond("body.x", Operator::Lt, Some(json!(5)))
        ));
    }

    #[test]
    fn test_op_contains() {
        assert!(eval(
            json!({"x": "hello world"}),
            field_cond("body.x", Operator::Contains, Some(json!("world")))
        ));
        assert!(!eval(
            json!({"x": "hello world"}),
            field_cond("body.x", Operator::Contains, Some(json!("foo")))
        ));
    }

    #[test]
    fn test_op_matches() {
        assert!(eval(
            json!({"x": "abc123def"}),
            field_cond("body.x", Operator::Matches, Some(json!(r"\d+")))
        ));
        assert!(!eval(
            json!({"x": "abcdef"}),
            field_cond("body.x", Operator::Matches, Some(json!(r"^\d+$")))
        ));
    }

    #[test]
    fn test_op_exists() {
        assert!(eval(
            json!({"x": 1}),
            field_cond("body.x", Operator::Exists, None)
        ));
        assert!(!eval(
            json!({"y": 1}),
            field_cond("body.x", Operator::Exists, None)
        ));
    }

    #[test]
    fn test_op_in_not_in() {
        assert!(eval(
            json!({"x": "b"}),
            field_cond("body.x", Operator::In, Some(json!(["a", "b", "c"])))
        ));
        assert!(!eval(
            json!({"x": "d"}),
            field_cond("body.x", Operator::In, Some(json!(["a", "b", "c"])))
        ));
        assert!(eval(
            json!({"x": "d"}),
            field_cond("body.x", Operator::NotIn, Some(json!(["a", "b", "c"])))
        ));
        assert!(!eval(
            json!({"x": "b"}),
            field_cond("body.x", Operator::NotIn, Some(json!(["a", "b", "c"])))
        ));
    }

    #[test]
    fn test_op_starts_ends_with() {
        assert!(eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::StartsWith, Some(json!("he")))
        ));
        assert!(!eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::StartsWith, Some(json!("lo")))
        ));
        assert!(eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::EndsWith, Some(json!("lo")))
        ));
        assert!(!eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::EndsWith, Some(json!("he")))
        ));
    }

    #[test]
    fn test_op_is_empty() {
        assert!(eval(
            json!({"x": ""}),
            field_cond("body.x", Operator::IsEmpty, None)
        ));
        assert!(eval(
            json!({"x": []}),
            field_cond("body.x", Operator::IsEmpty, None)
        ));
        assert!(eval(
            json!({"x": {}}),
            field_cond("body.x", Operator::IsEmpty, None)
        ));
        assert!(eval(
            json!({"x": null}),
            field_cond("body.x", Operator::IsEmpty, None)
        ));
        assert!(!eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::IsEmpty, None)
        ));
        assert!(!eval(
            json!({"x": [1]}),
            field_cond("body.x", Operator::IsEmpty, None)
        ));
    }

    #[test]
    fn test_op_is_not_empty() {
        assert!(eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::IsNotEmpty, None)
        ));
        assert!(!eval(
            json!({"x": ""}),
            field_cond("body.x", Operator::IsNotEmpty, None)
        ));
    }

    #[test]
    fn test_op_len_eq_gt_lt() {
        assert!(eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::LenEq, Some(json!(5)))
        ));
        assert!(!eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::LenEq, Some(json!(3)))
        ));
        assert!(eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::LenGt, Some(json!(3)))
        ));
        assert!(!eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::LenGt, Some(json!(5)))
        ));
        assert!(eval(
            json!({"x": "hi"}),
            field_cond("body.x", Operator::LenLt, Some(json!(5)))
        ));
        assert!(!eval(
            json!({"x": "hello"}),
            field_cond("body.x", Operator::LenLt, Some(json!(5)))
        ));
        // массивы
        assert!(eval(
            json!({"x": [1,2,3]}),
            field_cond("body.x", Operator::LenEq, Some(json!(3)))
        ));
    }

    #[test]
    fn test_op_type_of() {
        assert!(eval(
            json!({"x": "hi"}),
            field_cond("body.x", Operator::TypeOf, Some(json!("string")))
        ));
        assert!(eval(
            json!({"x": 42}),
            field_cond("body.x", Operator::TypeOf, Some(json!("number")))
        ));
        assert!(eval(
            json!({"x": true}),
            field_cond("body.x", Operator::TypeOf, Some(json!("boolean")))
        ));
        assert!(eval(
            json!({"x": null}),
            field_cond("body.x", Operator::TypeOf, Some(json!("null")))
        ));
        assert!(eval(
            json!({"x": [1]}),
            field_cond("body.x", Operator::TypeOf, Some(json!("array")))
        ));
        assert!(eval(
            json!({"x": {}}),
            field_cond("body.x", Operator::TypeOf, Some(json!("object")))
        ));
        assert!(!eval(
            json!({"x": "hi"}),
            field_cond("body.x", Operator::TypeOf, Some(json!("number")))
        ));
    }

    #[test]
    fn test_op_has_key() {
        assert!(eval(
            json!({"x": {"foo": 1}}),
            field_cond("body.x", Operator::HasKey, Some(json!("foo")))
        ));
        assert!(!eval(
            json!({"x": {"foo": 1}}),
            field_cond("body.x", Operator::HasKey, Some(json!("bar")))
        ));
    }

    // ===== Тесты валидации =====

    #[test]
    fn test_validation_empty_name() {
        let rule = Rule {
            id: None,
            name: "".to_string(),
            condition: field_cond("body.x", Operator::Eq, Some(json!(1))),
            action: Action::Ack,
            rate_limit: None,
        };
        let engine = RulesEngine::new(vec![rule]);
        let errors = engine.validate();
        assert!(!errors.is_empty());
        assert!(errors.iter().any(|e| e.message.contains("empty")));
    }

    #[test]
    fn test_validation_invalid_regex() {
        let rule = Rule {
            id: None,
            name: "bad_regex".to_string(),
            condition: field_cond("body.x", Operator::Matches, Some(json!("[invalid"))),
            action: Action::Ack,
            rate_limit: None,
        };
        let engine = RulesEngine::new(vec![rule]);
        let errors = engine.validate();
        assert!(!errors.is_empty());
        assert!(errors.iter().any(|e| e.message.contains("regex")));
    }

    #[test]
    fn test_validation_missing_value() {
        let rule = Rule {
            id: None,
            name: "no_value".to_string(),
            condition: field_cond("body.x", Operator::Eq, None),
            action: Action::Ack,
            rate_limit: None,
        };
        let engine = RulesEngine::new(vec![rule]);
        let errors = engine.validate();
        assert!(!errors.is_empty());
    }

    #[test]
    fn test_validation_zero_rate_limit() {
        let rule = Rule {
            id: None,
            name: "zero_rl".to_string(),
            condition: field_cond("body.x", Operator::Eq, Some(json!(1))),
            action: Action::Ack,
            rate_limit: Some(RateLimit {
                limit: 0,
                per_seconds: 60,
                key: None,
            }),
        };
        let engine = RulesEngine::new(vec![rule]);
        let errors = engine.validate();
        assert!(!errors.is_empty());
        assert!(errors.iter().any(|e| e.message.contains("Rate limit")));
    }

    #[test]
    fn test_validation_valid_rules() {
        let rule = Rule {
            id: None,
            name: "valid".to_string(),
            condition: field_cond("body.x", Operator::Gt, Some(json!(5))),
            action: Action::Ack,
            rate_limit: None,
        };
        let engine = RulesEngine::new(vec![rule]);
        let errors = engine.validate();
        assert!(errors.is_empty());
    }

    // ===== Тесты MessageBuilder =====

    #[test]
    fn test_message_builder() {
        let msg = MessageBuilder::new()
            .routing_key("test.key")
            .exchange("my_ex")
            .content_type("application/json")
            .header("x-custom", "value")
            .body_json(r#"{"id": 42}"#)
            .build();

        assert_eq!(msg.properties.routing_key, "test.key");
        assert_eq!(msg.properties.exchange, "my_ex");
        assert_eq!(
            msg.properties.content_type,
            Some("application/json".to_string())
        );
        assert_eq!(
            msg.properties.headers.get("x-custom"),
            Some(&json!("value"))
        );
        assert_eq!(msg.body.get("id").and_then(|v| v.as_i64()), Some(42));
    }

    #[cfg(feature = "rabbitmq")]
    #[test]
    fn test_amqp_props_conversion() {
        let mut props = AmqpProperties {
            routing_key: "test.queue".to_string(),
            exchange: "my_exchange".to_string(),
            content_type: Some("application/json".to_string()),
            ..Default::default()
        };
        props.headers.insert(
            "x-custom".to_string(),
            JsonValue::String("value".to_string()),
        );

        let amqp = props.to_amqp();
        assert_eq!(amqp.content_type(), Some(&"application/json".to_string()));
        assert!(amqp.headers().is_some());
    }
    #[cfg(feature = "yaml")]
    #[test]
    fn test_rules_engine_yaml_roundtrip() {
        let yaml = r#"
rules:
  - name: "test"
    condition:
      field: "body.type"
      operator: "eq"
      value: "order"
    action:
      type: "ack"
"#;
        let engine = RulesEngine::from_yaml(yaml).unwrap();
        let out_yaml = engine.to_yaml().unwrap();
        let engine2 = RulesEngine::from_yaml(&out_yaml).unwrap();
        assert_eq!(engine.rules().len(), engine2.rules().len());
    }
    #[cfg(feature = "json")]
    #[test]
    fn test_rules_engine_from_json_loads_rules() {
        let json_rules = r#"
{
  "rules": [
    {
      "id": 101,
      "name": "json_order_ack",
      "condition": { "field": "body.type", "operator": "eq", "value": "order" },
      "action": { "type": "ack" }
    }
  ]
}
"#;

        let engine = RulesEngine::from_json(json_rules).expect("valid JSON rules");
        assert_eq!(engine.rules().len(), 1);
        assert_eq!(engine.rules()[0].name, "json_order_ack");
        assert_eq!(engine.rules()[0].id, Some(101));
    }

    #[cfg(feature = "json")]
    #[test]
    fn test_rules_engine_from_json_returns_error_on_invalid_json() {
        assert!(RulesEngine::from_json("{ not valid json").is_err());
        assert!(RulesEngine::from_json(r#"{"rules": "wrong shape"}"#).is_err());
    }

    #[cfg(feature = "json")]
    #[tokio::test]
    async fn test_rules_engine_from_json_evaluates_loaded_rule() {
        let json_rules = r#"
{
  "rules": [
    {
      "id": 777,
      "name": "json_type_match",
      "condition": { "field": "body.type", "operator": "eq", "value": "order" },
      "action": { "type": "ack" }
    }
  ]
}
"#;

        let engine = RulesEngine::from_json(json_rules).expect("valid JSON rules");
        let msg = MessageData {
            properties: AmqpProperties::default(),
            body: json!({ "type": "order", "order_id": 42 }),
        };

        let matched = engine.evaluate(&msg).await;
        assert!(matched.is_some());
        let (rule_id, action) = matched.unwrap();
        assert_eq!(rule_id, 777);
        assert!(matches!(action, Action::Ack));
    }

    #[cfg(feature = "json")]
    #[tokio::test]
    async fn test_rules_engine_builder_json_loads_and_evaluates() {
        let json_rules = r#"
{
  "rules": [
    {
      "id": 202,
      "name": "json_builder_rule",
      "condition": { "field": "body.kind", "operator": "eq", "value": "event" },
      "action": { "type": "ack" }
    }
  ]
}
"#;

        let (engine, _default_action) = RulesEngineBuilder::new()
            .json(json_rules)
            .unwrap()
            .build_relaxed();

        assert_eq!(engine.rules().len(), 1);
        assert_eq!(engine.rules()[0].name, "json_builder_rule");

        let msg = MessageData {
            properties: AmqpProperties::default(),
            body: json!({ "kind": "event" }),
        };
        let matched = engine.evaluate(&msg).await;
        assert!(matched.is_some());
        assert_eq!(matched.unwrap().0, 202);
    }

    #[cfg(feature = "yaml")]
    #[test]
    fn test_compound_condition_yaml() {
        let yaml = r#"
rules:
  - name: compound
    condition:
      all:
        - field: "body.type"
          operator: "eq"
          value: "order"
        - any:
            - field: "headers.x-priority"
              operator: "gte"
              value: 8
            - field: "routing_key"
              operator: "starts_with"
              value: "urgent."
    action:
      type: "ack"
"#;
        let engine = RulesEngine::from_yaml(yaml).expect("compound YAML must deserialize");
        match &engine.rules()[0].condition {
            Condition::All { all } => {
                assert_eq!(all.len(), 2);
                assert!(matches!(all[1], Condition::Any { ref any } if any.len() == 2));
            }
            other => panic!("expected all-condition, got {other:?}"),
        }
    }

    #[cfg(feature = "json")]
    #[test]
    fn test_compound_condition_json() {
        let json_rules = r#"
{
  "rules": [
    {
      "name": "compound",
      "condition": {
        "any": [
          { "field": "body.type", "operator": "eq", "value": "order" },
          { "field": "headers.x-priority", "operator": "gte", "value": 8 }
        ]
      },
      "action": { "type": "ack" }
    }
  ]
}
"#;
        let engine = RulesEngine::from_json(json_rules).expect("valid JSON rules");
        match &engine.rules()[0].condition {
            Condition::Any { any } => assert_eq!(any.len(), 2),
            other => panic!("expected any-condition, got {other:?}"),
        }
    }
}

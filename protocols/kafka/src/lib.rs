//! Apache Kafka module for pub: `kafka://` and, for TLS, `kafkas://` / `kafka+ssl://`. Kafka 4.0
//! and newer (KRaft). Sends (produce), receives and browses (reads partitions from an offset,
//! without a consumer group), and `ping` (cluster details).

pub mod protocol;
pub mod records;
pub mod sasl;
pub mod session;
pub mod wire;

use pub_core::module::MessageCapabilities;
use pub_core::{
    Context, Endpoint, Field, Module, Result, SchemeInfo, Session, Setting, SettingType, Verb,
};

pub use session::KafkaSession;

pub struct KafkaModule;

const SCHEMES: &[SchemeInfo] = &[
    SchemeInfo {
        scheme: "kafka",
        default_port: 9092,
        tls: false,
        websocket: None,
    },
    SchemeInfo {
        scheme: "kafkas",
        default_port: 9093,
        tls: true,
        websocket: None,
    },
    SchemeInfo {
        scheme: "kafka+ssl",
        default_port: 9093,
        tls: true,
        websocket: None,
    },
];

const fn setting(
    key: &'static str,
    ty: SettingType,
    default: Option<&'static str>,
    help: &'static str,
) -> Setting {
    Setting {
        key,
        ty,
        default,
        help,
    }
}

const SETTINGS: &[Setting] = &[
    // Not `key`: that's the TLS client key file.
    setting(
        "record-key",
        SettingType::Text,
        None,
        "record key for messages without their own (-H 'key: ...'): same key, same partition, in order",
    ),
    setting(
        "map-group-id-to-key",
        SettingType::Bool,
        Some("true"),
        "use a message's group-id as its key when it has none (JMS message groups become partitioning)",
    ),
    setting(
        "partition",
        SettingType::Count,
        None,
        "send to, or read, this partition (default: send by the key's hash, as Java does, or one at random; read all)",
    ),
    setting(
        "offset",
        SettingType::Text,
        None,
        "where reading starts: earliest, latest, an offset, or -N for the last N (default: recv latest, browse earliest)",
    ),
    setting(
        "acks",
        SettingType::OneOf(&["all", "1", "0", "-1"]),
        Some("all"),
        "all: every in-sync replica has it; 1: the leader has it; 0: no acknowledgement",
    ),
    setting(
        "request-timeout",
        SettingType::Duration,
        Some("30s"),
        "how long the broker may take to acknowledge a send",
    ),
    setting(
        "compression",
        SettingType::OneOf(&["none", "gzip", "zstd"]),
        Some("none"),
        "compress sent record batches (received ones are read as they come: none, gzip or zstd)",
    ),
    setting(
        "client-id",
        SettingType::Text,
        Some("pub"),
        "Kafka client.id: the name in broker logs and quotas",
    ),
    setting(
        "sasl-mechanism",
        SettingType::OneOf(&["auto", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]),
        Some("auto"),
        "with a user and password: auto prefers SCRAM-SHA-512, then SCRAM-SHA-256, then PLAIN (over TLS only)",
    ),
];

/// Fields a send can carry: the key, and metadata as headers (see `session::HEADER_FIELDS`);
/// `group-id` too while it maps to the key. Fields that change delivery (priority, ttl,
/// persistent, delivery-delay) aren't: Kafka wouldn't honour them.
const FIELDS: &[Field] = &[
    Field::Key,
    Field::ContentType,
    Field::CorrelationId,
    Field::ReplyTo,
    Field::Type,
    Field::GroupSeq,
];
const FIELDS_WITH_GROUP: &[Field] = &[
    Field::Key,
    Field::ContentType,
    Field::CorrelationId,
    Field::ReplyTo,
    Field::Type,
    Field::GroupSeq,
    Field::GroupId,
];

impl Module for KafkaModule {
    fn name(&self) -> &'static str {
        "kafka"
    }

    fn description(&self) -> &'static str {
        "Apache Kafka 4.0+"
    }

    fn schemes(&self) -> &'static [SchemeInfo] {
        SCHEMES
    }

    fn verbs(&self) -> &'static [Verb] {
        &[Verb::Send, Verb::Receive, Verb::Browse, Verb::Ping]
    }

    fn settings(&self) -> &'static [Setting] {
        SETTINGS
    }

    /// Topics aren't paths: `kafka://broker/orders` is the topic `orders`.
    fn destination_name(&self, ep: &Endpoint) -> Option<String> {
        match ep.path.strip_prefix('/').unwrap_or(&ep.path) {
            "" => ep.prop("destination").map(str::to_string),
            topic => Some(topic.to_string()),
        }
    }

    fn message_fields(&self) -> &'static [Field] {
        FIELDS_WITH_GROUP
    }

    fn message_capabilities(&self, ep: &Endpoint) -> MessageCapabilities {
        let map = ep.prop_bool("map-group-id-to-key", true).unwrap_or(true);
        MessageCapabilities {
            fields: if map { FIELDS_WITH_GROUP } else { FIELDS },
            properties: true,
            typed_properties: false,
            reserved_property_names: &[],
            text_bodies: false,
            label: None,
        }
    }

    fn connect(&self, ep: &Endpoint, ctx: &Context) -> Result<Box<dyn Session>> {
        Ok(Box::new(KafkaSession::connect(ep, ctx)?))
    }
}

pub fn module() -> Box<dyn Module> {
    Box::new(KafkaModule)
}

#[cfg(feature = "mock")]
pub mod mock;

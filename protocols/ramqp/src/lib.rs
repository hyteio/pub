//! AMQP 0-9-1 module for pub — "ramqp", RabbitMQ's AMQP 0.9.1 (`ramqp://`,
//! `ramqps://`): RabbitMQ, LavinMQ and other 0-9-1 brokers.
//!
//! Written from the AMQP 0-9-1 specification with RabbitMQ's errata (field
//! table types) and extensions (publisher confirms, `basic.nack`,
//! `authentication_failure_close`, `connection.blocked`).
//!
//! - [`wire`]: field encodings, tables and packed bits
//! - [`codec`]: frames, methods and content properties
//! - [`message`]: destinations and the mapping to pub's message model
//! - [`session`]: login, tuning, heartbeats; send, receive, transactions, move, destinations

pub mod codec;
pub mod message;
pub mod session;
mod url;
pub mod wire;

#[cfg(feature = "mock")]
pub mod mock;

use pub_core::aliases::{AliasValue, InertSetting, SettingAlias};
use pub_core::{
    Context, Endpoint, Field, Module, Result, SchemeInfo, Session, Setting, SettingType, Verb,
};

pub use session::RamqpSession;

pub struct RamqpModule;

const SCHEMES: &[SchemeInfo] = &[
    SchemeInfo {
        scheme: "ramqp",
        default_port: 5672,
        tls: false,
        websocket: None,
    },
    SchemeInfo {
        scheme: "ramqps",
        default_port: 5671,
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
    setting(
        "vhost",
        SettingType::Text,
        Some("/"),
        "the virtual host, unless the URL path names it (see url-format)",
    ),
    setting(
        "url-format",
        SettingType::OneOf(&["default", "legacy", "strict"]),
        Some("default"),
        "how the URL path reads: default = /vhost and a destination (/queue/NAME, ...), both optional; legacy = the destination alone, as before 1.2; strict = RabbitMQ's URI spec, the vhost alone",
    ),
    setting(
        "heartbeat",
        SettingType::Duration,
        Some("60s"),
        "heartbeat interval asked for (the smaller of ours and the broker's); 0 = the broker's",
    ),
    setting(
        "confirms",
        SettingType::Bool,
        Some("true"),
        "publisher confirms: each send waits for the broker to take the message",
    ),
    setting(
        "mandatory",
        SettingType::Bool,
        None,
        "a message nothing can route is an error (default: for queues yes, for exchanges no)",
    ),
    setting(
        "prefetch",
        SettingType::Count,
        Some("1000"),
        "basic.qos prefetch count for receiving (1-65535)",
    ),
    setting(
        "prefetch-follows-count",
        SettingType::Bool,
        Some("true"),
        "prefetch only as many messages as -n asks for",
    ),
    setting(
        "sasl-mechanisms",
        SettingType::Text,
        None,
        "SASL mechanisms in order of preference (PLAIN, ANONYMOUS, EXTERNAL); default: EXTERNAL with a client certificate, PLAIN with a user, else ANONYMOUS",
    ),
    setting(
        "exchange-type",
        SettingType::OneOf(&["direct", "fanout", "topic", "headers"]),
        Some("topic"),
        "the type of exchange `pub dest create .../exchange/NAME` declares",
    ),
    setting(
        "queue-type",
        SettingType::OneOf(&["classic", "quorum", "stream"]),
        None,
        "x-queue-type for queues pub declares (dest create, durable subscriptions)",
    ),
    setting(
        "connection-name",
        SettingType::Text,
        None,
        "a name for the connection in RabbitMQ's management UI",
    ),
    setting(
        "verify",
        SettingType::OneOf(&["verify_peer", "verify_none"]),
        Some("verify_peer"),
        "accepted from RabbitMQ URIs: verify_peer is what pub does; verify_none is refused (use insecure)",
    ),
];

/// Fields basic properties carry.
const SEND_FIELDS: &[Field] = &[
    Field::CorrelationId,
    Field::ReplyTo,
    Field::Type,
    Field::Priority,
    Field::Persistent,
    Field::Ttl,
    Field::ContentType,
];

impl Module for RamqpModule {
    fn name(&self) -> &'static str {
        "ramqp"
    }

    fn description(&self) -> &'static str {
        "RabbitMQ AMQP 0-9-1 (RabbitMQ, LavinMQ)"
    }

    fn schemes(&self) -> &'static [SchemeInfo] {
        SCHEMES
    }

    fn verbs(&self) -> &'static [Verb] {
        &[
            Verb::Send,
            Verb::Receive,
            Verb::Unsubscribe,
            Verb::Move,
            Verb::Destinations,
            Verb::Ping,
            Verb::Connections,
        ]
    }

    fn settings(&self) -> &'static [Setting] {
        SETTINGS
    }

    fn message_fields(&self) -> &'static [Field] {
        SEND_FIELDS
    }

    fn typed_properties(&self) -> bool {
        true
    }

    fn text_bodies(&self) -> bool {
        true
    }

    fn durable_subscriptions(&self) -> bool {
        true
    }

    fn transactions(&self) -> bool {
        true
    }

    /// The vhost and destination, as `url-format` reads them; see [`url`].
    fn read_url(&self, ep: &mut Endpoint) -> Result<()> {
        url::apply(ep)
    }

    fn destination_name(&self, ep: &Endpoint) -> Option<String> {
        url::destination(ep)
    }

    fn no_destination_hint(&self, ep: &Endpoint) -> Option<String> {
        url::no_destination_hint(ep)
    }

    /// RabbitMQ's own URI query parameters
    /// (<https://www.rabbitmq.com/docs/uri-query-parameters>). `heartbeat` is pub's name too.
    fn setting_aliases(&self) -> &'static [SettingAlias] {
        const fn same(alias: &'static str, targets: &'static [&'static str]) -> SettingAlias {
            SettingAlias {
                alias,
                targets,
                value: AliasValue::Same,
            }
        }
        const ALIASES: &[SettingAlias] = &[
            SettingAlias {
                alias: "connection_timeout",
                targets: &["connect-timeout"],
                value: AliasValue::Millis,
            },
            same("auth_mechanism", &["sasl-mechanisms"]),
            same("cacertfile", &["ca-file"]),
            same("certfile", &["cert"]),
            same("keyfile", &["key"]),
            same("server_name_indication", &["server-name"]),
        ];
        ALIASES
    }

    fn inert_settings(&self) -> &'static [InertSetting] {
        &[InertSetting {
            pattern: "channel_max",
            reason: "pub uses one channel",
        }]
    }

    fn connect(&self, ep: &Endpoint, ctx: &Context) -> Result<Box<dyn Session>> {
        Ok(Box::new(RamqpSession::connect(ep, ctx)?))
    }
}

pub fn module() -> Box<dyn Module> {
    Box::new(RamqpModule)
}

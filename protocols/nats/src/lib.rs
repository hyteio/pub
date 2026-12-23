//! NATS module for pub: `nats://`, and `natss://` / `nats+tls://` for TLS. Core NATS publish and
//! subscribe, and JetStream ([`jetstream`]): acknowledged sends, pull consumers, browsing streams,
//! durable consumers and listing streams.
//!
//! NATS clients also write `tls://host` for TLS; pub doesn't, since `tls://` would claim every
//! TLS URL for NATS.

pub mod codec;
pub mod jetstream;
pub mod mapping;
pub mod nkeys;
pub mod session;

use pub_core::endpoint::Source;
use pub_core::{
    Context, Endpoint, Field, Module, Result, SchemeInfo, Session, Setting, SettingType, Verb,
};

pub use codec::{Frame, NatsCodec};
pub use session::NatsSession;

pub struct NatsModule;

/// NATS over WebSockets: no subprotocol, any path. The server never upgrades to TLS inside a
/// WebSocket: `nats+wss` is TLS from the start.
const WEBSOCKET: pub_core::ws::WsInfo = pub_core::ws::WsInfo {
    subprotocols: &[],
    default_path: "/",
    text: false,
};

const SCHEMES: &[SchemeInfo] = &[
    SchemeInfo {
        scheme: "nats",
        default_port: 4222,
        tls: false,
        websocket: None,
    },
    SchemeInfo {
        scheme: "natss",
        default_port: 4222,
        tls: true,
        websocket: None,
    },
    SchemeInfo {
        scheme: "nats+tls",
        default_port: 4222,
        tls: true,
        websocket: None,
    },
    SchemeInfo {
        scheme: "nats+ws",
        default_port: 80,
        tls: false,
        websocket: Some(WEBSOCKET),
    },
    SchemeInfo {
        scheme: "nats+wss",
        default_port: 443,
        tls: true,
        websocket: Some(WEBSOCKET),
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
        "client-name",
        SettingType::Text,
        None,
        "client name shown in the server's monitoring",
    ),
    setting(
        "echo",
        SettingType::Bool,
        Some("true"),
        "receive messages this connection publishes",
    ),
    setting(
        "queue-group",
        SettingType::Text,
        None,
        "receive as part of a queue group: each message goes to one member",
    ),
    setting(
        "ping-interval",
        SettingType::Duration,
        Some("2m"),
        "PING the server after this much quiet while receiving (0 = never)",
    ),
    setting(
        "max-pings-out",
        SettingType::Count,
        Some("2"),
        "unanswered PINGs before the connection is presumed dead",
    ),
    setting(
        "jetstream",
        SettingType::OneOf(&["auto", "on", "off"]),
        Some("auto"),
        "auto = send and recv use JetStream when a stream captures the subject; on = always (fail without one); off = core NATS only",
    ),
    setting(
        "stream",
        SettingType::Text,
        None,
        "the JetStream stream to use; default: the one capturing the subject",
    ),
    setting(
        "deliver",
        SettingType::OneOf(&["all", "new", "last", "last-per-subject"]),
        None,
        "where a JetStream consumer starts (default: recv new, browse all; a durable consumer only when pub creates it)",
    ),
    setting(
        "start-sequence",
        SettingType::Count,
        None,
        "start a JetStream consumer at this stream sequence",
    ),
    setting(
        "start-time",
        SettingType::Text,
        None,
        "start a JetStream consumer at this time: RFC 3339 (2026-11-29T10:00:00Z) or how long ago (1h)",
    ),
    setting(
        "ack-wait",
        SettingType::Duration,
        Some("30s"),
        "JetStream redelivers a message recv didn't acknowledge within this",
    ),
    setting(
        "js-domain",
        SettingType::Text,
        None,
        "JetStream domain (leaf nodes, hubs): uses $JS.<domain>.API",
    ),
    setting(
        "js-api-prefix",
        SettingType::Text,
        None,
        "JetStream API prefix for an imported account (default $JS.API)",
    ),
    setting(
        "tls-first",
        SettingType::Bool,
        Some("false"),
        "start TLS before the server's INFO, for servers with handshake_first",
    ),
    setting(
        "token",
        SettingType::Secret,
        None,
        "auth token (also nats://TOKEN@host); prefer token-file or token-env",
    ),
    setting(
        "token-file",
        SettingType::Path,
        None,
        "file holding the auth token; must be yours and mode 0400 (see core.config.secret-file-*)",
    ),
    setting(
        "token-env",
        SettingType::Text,
        None,
        "name of an environment variable holding the auth token",
    ),
    setting(
        "nkey-seed-file",
        SettingType::Path,
        None,
        "file holding a user NKEY seed (SU...) to sign the server's challenge",
    ),
    setting(
        "creds-file",
        SettingType::Path,
        None,
        "user credentials file (user JWT and NKEY seed, as nsc writes them)",
    ),
];

impl Module for NatsModule {
    fn name(&self) -> &'static str {
        "nats"
    }

    fn description(&self) -> &'static str {
        "NATS (core and JetStream)"
    }

    fn schemes(&self) -> &'static [SchemeInfo] {
        SCHEMES
    }

    fn verbs(&self) -> &'static [Verb] {
        &[
            Verb::Send,
            Verb::Receive,
            Verb::Browse,
            Verb::Unsubscribe,
            Verb::Destinations,
            Verb::Ping,
            Verb::Connections,
        ]
    }

    fn settings(&self) -> &'static [Setting] {
        SETTINGS
    }

    /// `nats://TOKEN@host` carries a token, not a user: move it to the `token` setting, so it's
    /// masked like any secret and never shown as a user name.
    fn prepare_endpoint(&self, ep: &mut Endpoint) -> Result<()> {
        if let (Some(token), None) = (&ep.explicit_username, &ep.explicit_password) {
            let token = token.clone();
            ep.props.insert("token".into(), token.clone());
            ep.sources.insert("token".into(), Source::Url);
            ep.names.insert("token".into(), "token".into());
            ep.target = ep.target.replacen(&format!("{token}@"), "****@", 1);
            ep.explicit_username = None;
            ep.username = ep.prop("user").or(ep.prop("username")).map(str::to_string);
        }
        Ok(())
    }

    /// Subjects aren't paths: `nats://host/orders.new` is the subject `orders.new`. With a
    /// `stream` and no subject, a JetStream verb reads the whole stream.
    fn destination_name(&self, ep: &Endpoint) -> Option<String> {
        match ep.path.strip_prefix('/').unwrap_or(&ep.path) {
            "" => ep
                .prop("destination")
                .map(str::to_string)
                .or_else(|| ep.prop("stream").map(|_| String::new())),
            subject => Some(subject.to_string()),
        }
    }

    /// `--durable NAME` is a JetStream durable consumer.
    fn durable_subscriptions(&self) -> bool {
        true
    }

    fn message_fields(&self) -> &'static [Field] {
        mapping::SEND_FIELDS
    }

    fn reserved_property_names(&self) -> &'static [&'static str] {
        mapping::RESERVED
    }

    fn protocol_headers(&self) -> &'static [&'static str] {
        mapping::PROTOCOL_HEADERS
    }

    fn connect(&self, ep: &Endpoint, ctx: &Context) -> Result<Box<dyn Session>> {
        Ok(Box::new(NatsSession::connect(ep, ctx)?))
    }
}

pub fn module() -> Box<dyn Module> {
    Box::new(NatsModule)
}

#[cfg(feature = "mock")]
pub mod mock;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects_and_tokens_from_urls() {
        let mut ep = Endpoint::parse("nats://s3cr3t@h/orders.new?echo=false").unwrap();
        NatsModule.prepare_endpoint(&mut ep).unwrap();
        assert_eq!(ep.prop("token"), Some("s3cr3t"));
        assert_eq!(ep.username, None);
        assert!(!ep.target.contains("s3cr3t"), "{}", ep.target);
        assert!(!ep.display_url().contains("s3cr3t"));
        assert_eq!(
            NatsModule.destination_name(&ep).as_deref(),
            Some("orders.new")
        );

        // user:password stays a user and password.
        let mut ep = Endpoint::parse("nats://app:pw@h/orders.>").unwrap();
        NatsModule.prepare_endpoint(&mut ep).unwrap();
        assert_eq!(ep.prop("token"), None);
        assert_eq!(ep.username.as_deref(), Some("app"));
        assert_eq!(
            NatsModule.destination_name(&ep).as_deref(),
            Some("orders.>")
        );
    }
}

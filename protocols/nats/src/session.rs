//! The NATS conversation: INFO, (TLS), CONNECT, PING/PONG; PUB/HPUB; SUB, MSG/HMSG, UNSUB.
//!
//! TLS: the server greets in plain text, and its `INFO` says whether TLS is required; the client
//! then starts TLS on the same socket. `natss://` and `nats+tls://` (or `tls = true`) insist on
//! TLS; `tls-first` is for servers configured with `handshake_first`, which expect TLS at once.
//!
//! Logins, the first that applies: `creds-file` (user JWT + NKEY), `nkey-seed-file`, a token
//! (`token`, `token-file`, `token-env`, or a URL userinfo without a password:
//! `nats://TOKEN@host`), then user and password.
//!
//! Core NATS has no acknowledgements: a received message is delivered at most once. Each send
//! ends with a PING/PONG round trip, so errors (a refused subject) are reported for it.

use std::time::{Duration, Instant};

use anyhow::Context as _;
use serde_json::{Map, Value, json};

use pub_core::config::expand_path;
use pub_core::secrets::read_secret_file;
use pub_core::{
    Connection, Context, Destination, Endpoint, Message, ReceiveOptions, Result, Session,
    bail_kind, err,
};

use crate::codec::{Frame, NatsCodec, Publish, decode_headers, encode_headers};
use crate::mapping;
use crate::nkeys::{NKey, parse_creds};

pub struct NatsSession {
    conn: Connection<NatsCodec>,
    info: Map<String, Value>,
    max_payload: Option<usize>,
    headers: bool,
    tls: bool,
    queue_group: Option<String>,
    next_sid: u64,
    /// Send a PING after this much quiet while waiting for messages.
    ping_every: Option<Duration>,
    max_pings_out: u32,
    pings_out: u32,
    last_sent: Instant,
}

/// How pub proves who it is: the CONNECT fields.
enum Login {
    None,
    UserPassword(String, String),
    Token(String),
    NKey(NKey),
    Jwt(String, NKey),
}

fn login(ep: &Endpoint) -> Result<Login> {
    let secret = |key: &str| -> Result<Option<String>> {
        Ok(match ep.prop(key) {
            Some(f) => Some(read_secret_file(&expand_path(f), key, &ep.files.secret)?),
            None => None,
        })
    };
    if let Some(text) = secret("creds-file")? {
        let (jwt, seed) = parse_creds(&text).context("creds-file")?;
        return Ok(Login::Jwt(
            jwt,
            NKey::from_seed(&seed).context("creds-file")?,
        ));
    }
    if let Some(seed) = secret("nkey-seed-file")? {
        return Ok(Login::NKey(
            NKey::from_seed(&seed).context("nkey-seed-file")?,
        ));
    }
    let token = match (
        ep.prop("token"),
        secret("token-file")?,
        ep.prop("token-env"),
    ) {
        (Some(t), _, _) => Some(t.to_string()),
        (None, Some(t), _) => Some(t),
        (None, None, Some(var)) => Some(
            std::env::var(var)
                .map_err(|_| err!(Config, "token-env: environment variable {var} is not set"))?,
        ),
        _ => None,
    };
    if let Some(t) = token {
        return Ok(Login::Token(t));
    }
    Ok(match (&ep.username, &ep.password) {
        (Some(u), Some(p)) => Login::UserPassword(u.clone(), p.clone()),
        // nats://TOKEN@host: NATS reads a lone userinfo as a token.
        (Some(t), None) => Login::Token(t.clone()),
        _ => Login::None,
    })
}

fn info_bool(info: &Map<String, Value>, key: &str) -> bool {
    info.get(key).and_then(Value::as_bool).unwrap_or(false)
}

impl NatsSession {
    pub fn connect(ep: &Endpoint, ctx: &Context) -> Result<Self> {
        let login = login(ep)?;
        let mut trace = ctx.trace.clone();
        for secret in [ep.password.as_deref(), ep.prop("token")]
            .into_iter()
            .flatten()
        {
            trace = trace.redacting(secret);
        }
        if let Login::Token(t) = &login {
            trace = trace.redacting(t);
        }
        let want_tls = ctx.scheme.tls || ep.prop_bool("tls", false)?;
        let tls_first = ep.prop_bool("tls-first", false)?;

        // Over WebSockets, TLS is the WebSocket's (nats+wss), from the start: the server never
        // upgrades inside one.
        let websocket = ctx.scheme.websocket.is_some();
        let mut conn = if websocket {
            Connection::open(ep, &ctx.scheme, trace, NatsCodec::default())?
        } else {
            Connection::open_plain(ep, &ctx.scheme, trace, NatsCodec::default())?
        };
        conn.codec.max_frame = conn.limits().max_frame_size;
        if tls_first && !websocket {
            conn = conn.start_tls(ep)?;
        }
        let info = match conn
            .recv_reply("INFO")
            .context("waiting for the server's INFO")?
        {
            Frame::Info(json) => serde_json::from_str::<Map<String, Value>>(&json)
                .map_err(|e| err!(Protocol, "the server's INFO isn't a JSON object: {e}"))?,
            other => bail_kind!(Protocol, "expected INFO, got {}", other.name()),
        };
        if !tls_first && !websocket {
            let required = info_bool(&info, "tls_required");
            let offered = required || info_bool(&info, "tls_available");
            if want_tls && !offered {
                bail_kind!(
                    Tls,
                    "the server doesn't offer TLS; use nats:// for a plain connection"
                );
            }
            if required || want_tls {
                conn = conn.start_tls(ep)?;
            }
        }
        let tls = conn.stream().is_tls();
        let headers = info_bool(&info, "headers");
        let nonce = info.get("nonce").and_then(Value::as_str);

        let mut connect = json!({
            "verbose": false,
            "pedantic": false,
            "tls_required": tls,
            "lang": "pub",
            "version": env!("CARGO_PKG_VERSION"),
            "protocol": 1,
            "echo": ep.prop_bool("echo", true)?,
            "headers": headers,
            "no_responders": headers,
        });
        let fields = connect.as_object_mut().unwrap();
        if let Some(name) = ep.prop("client-name") {
            fields.insert("name".into(), json!(name));
        }
        let signed = |key: &NKey| -> Result<String> {
            let Some(nonce) = nonce else {
                bail_kind!(
                    Protocol,
                    "the server sent no nonce to sign, so NKEY and JWT logins can't work"
                );
            };
            Ok(key.sign(nonce.as_bytes()))
        };
        match &login {
            Login::None => {}
            Login::UserPassword(u, p) => {
                fields.insert("user".into(), json!(u));
                fields.insert("pass".into(), json!(p));
            }
            Login::Token(t) => {
                fields.insert("auth_token".into(), json!(t));
            }
            Login::NKey(k) => {
                fields.insert("nkey".into(), json!(k.public_key()));
                fields.insert("sig".into(), json!(signed(k)?));
            }
            Login::Jwt(jwt, k) => {
                fields.insert("jwt".into(), json!(jwt));
                fields.insert("sig".into(), json!(signed(k)?));
            }
        }
        conn.send(&Frame::Connect(connect.to_string()))?;
        conn.send(&Frame::Ping)?;

        let mut session = NatsSession {
            conn,
            max_payload: info
                .get("max_payload")
                .and_then(Value::as_u64)
                .map(|n| n as usize),
            info,
            headers,
            tls,
            queue_group: ep.prop("queue-group").map(str::to_string),
            next_sid: 0,
            ping_every: match ep.prop_duration("ping-interval")? {
                None => Some(Duration::from_secs(120)),
                Some(d) if d.is_zero() => None,
                Some(d) => Some(d),
            },
            max_pings_out: ep
                .prop("max-pings-out")
                .map(|v| {
                    v.parse()
                        .map_err(|_| err!(Config, "max-pings-out must be a number, got '{v}'"))
                })
                .transpose()?
                .unwrap_or(2),
            pings_out: 0,
            last_sent: Instant::now(),
        };
        session
            .await_pong(session.conn.reply_deadline())
            .context("waiting for the server to accept CONNECT")?;
        let version = session
            .info
            .get("version")
            .and_then(Value::as_str)
            .unwrap_or("?");
        session.conn.trace().info(format_args!(
            "NATS session established (server {version}{})",
            if session.tls { ", TLS" } else { "" }
        ));
        Ok(session)
    }

    fn send(&mut self, f: &Frame) -> Result<()> {
        self.conn.send(f)?;
        self.last_sent = Instant::now();
        Ok(())
    }

    /// The next frame from the server, answering its PINGs, until `deadline`.
    fn next_frame(&mut self, deadline: Option<Instant>) -> Result<Option<Frame>> {
        loop {
            match self.conn.recv_until(deadline)? {
                Some(Frame::Ping) => self.send(&Frame::Pong)?,
                // INFO updates (cluster changes) and +OK (verbose mode) need nothing.
                Some(Frame::Info(_) | Frame::Ok) => {}
                other => return Ok(other),
            }
        }
    }

    /// Wait for the PONG to our PING, failing on `-ERR`.
    fn await_pong(&mut self, deadline: Option<Instant>) -> Result<()> {
        loop {
            match self.next_frame(deadline)? {
                Some(Frame::Pong) => return Ok(()),
                Some(Frame::Err(e)) => return Err(server_error(&e)),
                Some(_) => {}
                None => bail_kind!(Timeout, "no PONG from the server (receive-timeout)"),
            }
        }
    }

    fn subject<'a>(&self, destination: &'a Destination) -> Result<&'a str> {
        let s = destination.name.as_str();
        if s.is_empty() {
            bail_kind!(
                Usage,
                "no subject: give it as the URL path (nats://host/orders.new) or --dest"
            );
        }
        Ok(s)
    }
}

/// A server `-ERR` as an error of the right kind.
fn server_error(e: &str) -> anyhow::Error {
    let lower = e.to_ascii_lowercase();
    if lower.contains("authorization") || lower.contains("authentication") {
        err!(Auth, "login refused by the server: {e}")
    } else if lower.contains("permissions violation") {
        err!(Protocol, "refused by the server: {e}")
    } else {
        err!(Protocol, "server error: {e}")
    }
}

impl Session for NatsSession {
    fn info(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for key in [
            "server_name",
            "server_id",
            "version",
            "proto",
            "cluster",
            "max_payload",
            "headers",
            "jetstream",
            "auth_required",
            "client_id",
        ] {
            match self.info.get(key) {
                Some(Value::String(s)) => out.push((key.to_string(), s.clone())),
                Some(Value::Null) | None => {}
                Some(v) => out.push((key.to_string(), v.to_string())),
            }
        }
        out.push(("tls".into(), self.tls.to_string()));
        if let Some(Value::Array(urls)) = self.info.get("connect_urls")
            && !urls.is_empty()
        {
            let urls: Vec<String> = urls
                .iter()
                .map(|u| u.as_str().map_or_else(|| u.to_string(), str::to_string))
                .collect();
            out.push(("connect_urls".into(), urls.join(", ")));
        }
        out
    }

    fn send(&mut self, destination: &Destination, msg: &Message) -> Result<()> {
        let subject = self.subject(destination)?.to_string();
        if subject.contains(['*', '>']) {
            bail_kind!(
                Usage,
                "wildcards (*, >) are for receiving; '{subject}' isn't a subject you can send to"
            );
        }
        let (reply, mut headers) = mapping::outgoing(msg);
        headers.extend(destination.options.iter().cloned());
        let headers = if headers.is_empty() {
            None
        } else if !self.headers {
            bail_kind!(
                Unsupported,
                "this NATS server doesn't support headers (NATS 2.2+), so the message's fields and properties can't be sent"
            );
        } else {
            Some(encode_headers(&headers)?)
        };
        let size = headers.as_ref().map_or(0, Vec::len) + msg.body.len();
        if let Some(max) = self.max_payload
            && size > max
        {
            bail_kind!(
                Usage,
                "the message is {size} bytes; the server's max_payload is {max}"
            );
        }
        self.send(&Frame::Pub(Publish {
            subject,
            reply,
            headers,
            payload: msg.body.clone(),
        }))?;
        // Core NATS doesn't acknowledge a publish; a PING/PONG round trip surfaces any -ERR.
        self.send(&Frame::Ping)?;
        let deadline = self.conn.reply_deadline();
        self.await_pong(deadline)
    }

    fn receive(
        &mut self,
        destination: &Destination,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
    ) -> Result<usize> {
        if opts.selector.is_some() {
            bail_kind!(Unsupported, "NATS has no message selectors");
        }
        let subject = self.subject(destination)?.to_string();
        self.next_sid += 1;
        let sid = self.next_sid.to_string();
        self.send(&Frame::Sub {
            subject: subject.clone(),
            queue: self.queue_group.clone(),
            sid: sid.clone(),
        })?;
        // The PONG confirms the server has the subscription (or refuses it with -ERR).
        self.send(&Frame::Ping)?;
        let deadline = self.conn.reply_deadline();
        self.await_pong(deadline)?;
        self.conn.trace().info(format_args!(
            "subscribed to {subject}{}",
            self.queue_group
                .as_ref()
                .map(|q| format!(" (queue group {q})"))
                .unwrap_or_default()
        ));

        let deadline = opts.timeout.map(|t| Instant::now() + t);
        let mut idle_until = opts.idle.map(|d| Instant::now() + d);
        let mut received = 0;
        while opts.count.is_none_or(|c| received < c) {
            let ping_at = self.ping_every.map(|e| self.last_sent + e);
            let wake = [deadline, idle_until, ping_at].into_iter().flatten().min();
            let frame = self.next_frame(wake)?;
            let now = Instant::now();
            match frame {
                Some(Frame::Msg(d)) if d.sid == sid => {
                    let (status, headers) = match &d.headers {
                        Some(block) => decode_headers(block)?,
                        None => (None, Vec::new()),
                    };
                    sink(mapping::incoming(d, status, headers))?;
                    received += 1;
                    idle_until = opts.idle.map(|d| Instant::now() + d);
                }
                Some(Frame::Pong) => self.pings_out = 0,
                Some(Frame::Err(e)) => return Err(server_error(&e)),
                Some(_) => {}
                None => {
                    if deadline.is_some_and(|d| now >= d) || idle_until.is_some_and(|d| now >= d) {
                        break;
                    }
                    if ping_at.is_some_and(|t| now >= t) {
                        if self.pings_out >= self.max_pings_out {
                            bail_kind!(
                                Timeout,
                                "the server didn't answer {} PINGs; connection presumed dead",
                                self.pings_out
                            );
                        }
                        self.pings_out += 1;
                        self.send(&Frame::Ping)?;
                    }
                }
            }
        }
        self.send(&Frame::Unsub { sid, max: None })?;
        Ok(received)
    }

    fn close(&mut self) -> Result<()> {
        // NATS has no goodbye: flush what's pending, then close the socket.
        self.conn.shutdown();
        Ok(())
    }
}

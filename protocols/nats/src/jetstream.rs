//! JetStream over a NATS connection: its API is request and reply on `$JS.API.>` subjects with
//! JSON bodies, so it needs only an inbox for the replies.
//!
//! - `send`: publish with a reply inbox; the stream answers with a PubAck (`{"stream","seq"}`).
//! - `recv`: a pull consumer (ephemeral, or durable with `--durable NAME`), `MSG.NEXT` batches,
//!   each message acked (`+ACK`) once the sink has it: at least once.
//! - `browse`: an ephemeral pull consumer that acks nothing, fetching with `no_wait` until nothing
//!   is left (or the stream's last sequence when browsing started).
//! - `unsubscribe NAME`: deletes the durable consumer; `dest list` lists the streams.
//!
//! With `jetstream = auto` (the default) send and recv use JetStream when a stream captures the
//! subject (`STREAM.NAMES`), core NATS otherwise.

use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use pub_core::{
    Destination, Endpoint, ErrorKind, Field, Message, ReceiveOptions, Result, bail_kind, err,
    error::kind_of,
};

use crate::codec::{Frame, Publish, decode_headers, encode_headers};
use crate::mapping;
use crate::session::NatsSession;

/// Messages asked for per pull.
const MAX_BATCH: usize = 256;
/// The longest a single pull waits before it's renewed.
const MAX_PULL_WAIT: Duration = Duration::from_secs(30);
/// How long the server keeps an ephemeral consumer pub stopped using (if pub dies).
const EPHEMERAL_INACTIVE: Duration = Duration::from_secs(30);
/// `err_code`s pub tells apart.
const STREAM_NOT_FOUND: u64 = 10059;
const CONSUMER_NOT_FOUND: u64 = 10014;
const NOT_ENABLED_FOR_ACCOUNT: u64 = 10039;
const NOT_ENABLED: u64 = 10076;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Auto,
    On,
    Off,
}

/// JetStream settings for a session.
pub struct JsConfig {
    pub mode: Mode,
    /// `$JS.API`, `$JS.<domain>.API`, or `js-api-prefix`.
    pub api: String,
    /// A domain or prefix was set: ask even if this server's INFO doesn't say `jetstream`.
    pub remote: bool,
    pub stream: Option<String>,
    pub deliver: Option<String>,
    pub start_sequence: Option<u64>,
    pub start_time: Option<String>,
    pub ack_wait: Duration,
}

impl JsConfig {
    pub fn from_endpoint(ep: &Endpoint) -> Result<Self> {
        let mode = match ep.prop("jetstream").unwrap_or("auto") {
            "auto" => Mode::Auto,
            "on" | "true" => Mode::On,
            "off" | "false" => Mode::Off,
            other => bail_kind!(Config, "jetstream must be auto, on or off, got '{other}'"),
        };
        let (api, remote) = match (ep.prop("js-domain"), ep.prop("js-api-prefix")) {
            (Some(_), Some(_)) => {
                bail_kind!(Config, "set js-domain or js-api-prefix, not both")
            }
            (Some(d), None) => {
                token("js-domain", d)?;
                (format!("$JS.{d}.API"), true)
            }
            (None, Some(p)) => (p.trim_end_matches('.').to_string(), true),
            (None, None) => ("$JS.API".to_string(), false),
        };
        if let Some(s) = ep.prop("stream") {
            token("stream", s)?;
        }
        let deliver = ep.prop("deliver").map(|d| d.to_ascii_lowercase());
        if let Some(d) = &deliver
            && !["all", "new", "last", "last-per-subject"].contains(&d.as_str())
        {
            bail_kind!(
                Config,
                "deliver must be all, new, last or last-per-subject, got '{d}' (or set start-sequence or start-time)"
            );
        }
        let start_sequence = ep
            .prop("start-sequence")
            .map(|v| match v.parse::<u64>() {
                Ok(n) if n > 0 => Ok(n),
                _ => Err(err!(
                    Config,
                    "start-sequence must be a stream sequence (1 or more), got '{v}'"
                )),
            })
            .transpose()?;
        let start_time = ep.prop("start-time").map(start_time).transpose()?;
        if [
            deliver.is_some(),
            start_sequence.is_some(),
            start_time.is_some(),
        ]
        .iter()
        .filter(|b| **b)
        .count()
            > 1
        {
            bail_kind!(
                Config,
                "deliver, start-sequence and start-time each say where to start: set one"
            );
        }
        Ok(JsConfig {
            mode,
            api,
            remote,
            stream: ep.prop("stream").map(str::to_string),
            deliver,
            start_sequence,
            start_time,
            ack_wait: ep
                .prop_duration("ack-wait")?
                .unwrap_or(Duration::from_secs(30)),
        })
    }
}

/// Stream and consumer names are single subject tokens.
fn token(what: &str, name: &str) -> Result<()> {
    if name.is_empty() || name.contains(['.', '*', '>', ' ', '\t', '\r', '\n']) {
        bail_kind!(
            Config,
            "{what} '{name}' must be one name, without dots, spaces or wildcards"
        );
    }
    Ok(())
}

/// `start-time`: an RFC 3339 time, or a duration meaning that long ago (`1h`).
fn start_time(v: &str) -> Result<String> {
    if let Some(ago) = pub_core::endpoint::parse_duration(v) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        return Ok(rfc3339(now.saturating_sub(ago)));
    }
    let b = v.as_bytes();
    if b.len() >= 20 && b[4] == b'-' && b[7] == b'-' && (b[10] == b'T' || b[10] == b't') {
        return Ok(v.to_string());
    }
    bail_kind!(
        Config,
        "start-time must be an RFC 3339 time (2026-11-29T10:00:00Z) or how long ago (1h), got '{v}'"
    )
}

/// UTC, to the second: `2026-11-29T10:00:00Z`.
pub fn rfc3339(since_epoch: Duration) -> String {
    let secs = since_epoch.as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// A JetStream API error: `{"error":{"code","err_code","description"}}`.
#[derive(Debug, Clone)]
pub struct ApiError {
    pub code: u64,
    pub err_code: u64,
    pub description: String,
}

impl ApiError {
    fn into_error(self, what: &str) -> anyhow::Error {
        let text = format!(
            "JetStream {what}: {} (err_code {})",
            self.description, self.err_code
        );
        match (self.code, self.err_code) {
            (_, NOT_ENABLED_FOR_ACCOUNT | NOT_ENABLED) | (503, _) => {
                err!(Unsupported, "{text}")
            }
            (401 | 403, _) => err!(Auth, "{text}"),
            (404, _) | (_, STREAM_NOT_FOUND | CONSUMER_NOT_FOUND) => err!(Usage, "{text}"),
            (400, _) => err!(Usage, "{text}"),
            _ => err!(Protocol, "{text}"),
        }
    }
}

fn api_error(v: &Value) -> Option<ApiError> {
    let e = v.get("error")?;
    Some(ApiError {
        code: e.get("code").and_then(Value::as_u64).unwrap_or(0),
        err_code: e.get("err_code").and_then(Value::as_u64).unwrap_or(0),
        description: e
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("unknown error")
            .to_string(),
    })
}

/// What a JetStream message's ack subject says about it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Meta {
    pub stream: String,
    pub consumer: String,
    pub delivered: u64,
    pub stream_seq: u64,
    pub consumer_seq: u64,
    /// Nanoseconds since the epoch.
    pub timestamp: u64,
    pub pending: u64,
}

/// `$JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>`, or the newer form
/// with a domain and account hash before the stream (and a token after).
pub fn parse_ack_subject(reply: &str) -> Option<Meta> {
    let t: Vec<&str> = reply.split('.').collect();
    if t.len() < 9 || t[0] != "$JS" || t[1] != "ACK" {
        return None;
    }
    let at = if t.len() == 9 {
        2
    } else if t.len() >= 11 {
        4
    } else {
        return None;
    };
    let n = |i: usize| t.get(at + i).and_then(|s| s.parse::<u64>().ok());
    Some(Meta {
        stream: t[at].to_string(),
        consumer: t[at + 1].to_string(),
        delivered: n(2)?,
        stream_seq: n(3)?,
        consumer_seq: n(4)?,
        timestamp: n(5)?,
        pending: n(6)?,
    })
}

/// A JetStream message: pub's message plus where it sits in the stream.
pub fn incoming(d: crate::codec::Delivery, headers: Vec<(String, String)>, meta: &Meta) -> Message {
    let mut msg = mapping::incoming(d, None, headers);
    // The reply subject is the ack subject, not the publisher's reply-to (JetStream keeps none).
    msg.fields.remove(&Field::ReplyTo);
    msg.fields
        .entry(Field::MessageId)
        .or_insert_with(|| format!("{}@{}", meta.stream, meta.stream_seq));
    msg.fields
        .insert(Field::Timestamp, (meta.timestamp / 1_000_000).to_string());
    msg.fields
        .insert(Field::Redelivered, (meta.delivered > 1).to_string());
    msg.fields
        .insert(Field::DeliveryCount, meta.delivered.to_string());
    msg.protocol.push(("stream".into(), meta.stream.clone()));
    msg.protocol
        .push(("sequence".into(), meta.stream_seq.to_string()));
    msg
}

/// A reply to a request: its status line (`503 No Responders`), headers and body.
pub struct Reply {
    pub status: Option<String>,
    pub payload: Vec<u8>,
}

/// The session's inbox: one wildcard subscription for every request's reply.
pub struct Inbox {
    pub prefix: String,
    pub sid: String,
    pub next: u64,
}

/// Per-session JetStream state.
pub struct JsState {
    pub config: JsConfig,
    pub inbox: Option<Inbox>,
    /// Subject → the stream capturing it (None: none does), as looked up.
    pub streams: HashMap<String, Option<String>>,
}

/// 22 random characters, like a NUID.
fn random_token() -> String {
    use ring::rand::{SecureRandom, SystemRandom};
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut bytes = [0u8; 22];
    let _ = SystemRandom::new().fill(&mut bytes);
    bytes
        .iter()
        .map(|b| ALPHABET[*b as usize % ALPHABET.len()] as char)
        .collect()
}

fn nanos(d: Duration) -> u64 {
    d.as_nanos().min(u128::from(u64::MAX)) as u64
}

/// Which consumer to read with.
enum Reader<'a> {
    Receive { durable: Option<&'a str> },
    Browse,
}

impl NatsSession {
    fn api(&self, op: &str) -> String {
        format!("{}.{op}", self.js.config.api)
    }

    /// The inbox subscription, made on first use; returns a fresh reply subject under it.
    fn reply_subject(&mut self) -> Result<String> {
        if self.js.inbox.is_none() {
            let prefix = format!("_INBOX.{}", random_token());
            let sid = self.new_sid();
            self.send(&Frame::Sub {
                subject: format!("{prefix}.*"),
                queue: None,
                sid: sid.clone(),
            })?;
            self.js.inbox = Some(Inbox {
                prefix,
                sid,
                next: 0,
            });
        }
        let inbox = self.js.inbox.as_mut().unwrap();
        inbox.next += 1;
        Ok(format!("{}.{}", inbox.prefix, inbox.next))
    }

    /// Publish to `subject` and wait for the one reply.
    fn request(
        &mut self,
        subject: &str,
        headers: Option<Vec<u8>>,
        payload: Vec<u8>,
    ) -> Result<Reply> {
        let reply = self.reply_subject()?;
        self.send(&Frame::Pub(Publish {
            subject: subject.to_string(),
            reply: Some(reply.clone()),
            headers,
            payload,
        }))?;
        let sid = self.js.inbox.as_ref().unwrap().sid.clone();
        let deadline = self.conn.reply_deadline();
        loop {
            match self.next_frame(deadline)? {
                Some(Frame::Msg(d)) if d.sid == sid && d.subject == reply => {
                    let status = match &d.headers {
                        Some(block) => decode_headers(block)?.0,
                        None => None,
                    };
                    return Ok(Reply {
                        status,
                        payload: d.payload,
                    });
                }
                Some(Frame::Err(e)) => return Err(crate::session::server_error(&e)),
                Some(Frame::Pong) => self.pings_out = 0,
                Some(_) => {}
                None => bail_kind!(Timeout, "no reply to {subject} within the receive-timeout"),
            }
        }
    }

    /// Call the JetStream API: `Ok(Err(..))` is the API's own error.
    fn api_call(&mut self, op: &str, body: Value) -> Result<std::result::Result<Value, ApiError>> {
        let subject = self.api(op);
        let reply = self.request(&subject, None, body.to_string().into_bytes())?;
        if let Some(status) = &reply.status
            && status.starts_with("503")
        {
            bail_kind!(
                Unsupported,
                "JetStream isn't available here: nothing answers {subject} (is JetStream enabled for this account{}?)",
                if self.js.config.remote {
                    ", and the domain or API prefix right"
                } else {
                    ""
                }
            );
        }
        let v: Value = serde_json::from_slice(&reply.payload)
            .map_err(|e| err!(Protocol, "JetStream's reply to {subject} isn't JSON: {e}"))?;
        Ok(match api_error(&v) {
            Some(e) => Err(e),
            None => Ok(v),
        })
    }

    /// Like [`api_call`](Self::api_call), with the API's errors as errors.
    fn api_ok(&mut self, op: &str, body: Value, what: &str) -> Result<Value> {
        self.api_call(op, body)?.map_err(|e| e.into_error(what))
    }

    /// Whether to ask the JetStream API at all, for `auto`.
    fn might_have_jetstream(&self) -> bool {
        self.headers
            && (self.js.config.remote
                || self.info.get("jetstream").and_then(Value::as_bool) == Some(true))
    }

    /// The stream to use for `subject`: the `stream` setting, or the one capturing the subject.
    /// `required`: JetStream must be used (browse, --durable, jetstream=on); otherwise `None`
    /// means core NATS.
    fn stream_for(&mut self, subject: &str, required: bool) -> Result<Option<String>> {
        let required = required || self.js.config.mode == Mode::On;
        if required && self.js.config.mode == Mode::Off {
            bail_kind!(
                Usage,
                "jetstream=off, but browse, --durable and unsub need JetStream"
            );
        }
        if let Some(s) = &self.js.config.stream {
            return Ok(Some(s.clone()));
        }
        if !required && (self.js.config.mode == Mode::Off || !self.might_have_jetstream()) {
            return Ok(None);
        }
        if subject.is_empty() {
            bail_kind!(
                Usage,
                "no subject or stream: give the subject in the URL (nats://host/orders.new) or the stream (?stream=ORDERS)"
            );
        }
        if let Some(found) = self.js.streams.get(subject) {
            return Ok(found.clone());
        }
        let found = match self.api_call("STREAM.NAMES", json!({"subject": subject, "offset": 0})) {
            Ok(Ok(v)) => {
                let names: Vec<String> = v
                    .get("streams")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|s| s.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                match names.as_slice() {
                    [] => None,
                    [one] => Some(one.clone()),
                    many => bail_kind!(
                        Usage,
                        "'{subject}' is in streams {}: choose one with stream=NAME",
                        many.join(", ")
                    ),
                }
            }
            Ok(Err(e)) if !required => {
                self.conn
                    .trace()
                    .debug(|| format!("JetStream lookup: {}; using core NATS", e.description));
                None
            }
            Ok(Err(e)) => return Err(e.into_error("stream lookup")),
            Err(e) if !required && auto_fallback(&e) => {
                self.conn
                    .trace()
                    .debug(|| format!("JetStream lookup failed ({e:#}); using core NATS"));
                None
            }
            Err(e) => return Err(e),
        };
        if found.is_none() && required {
            bail_kind!(
                Usage,
                "no JetStream stream captures '{subject}' (create one, or name it with stream=NAME)"
            );
        }
        self.js.streams.insert(subject.to_string(), found.clone());
        Ok(found)
    }

    /// `send` through JetStream, when a stream captures the subject. Returns false for core NATS.
    pub(crate) fn js_send(
        &mut self,
        subject: &str,
        msg: &Message,
        headers: Option<Vec<u8>>,
    ) -> Result<bool> {
        let Some(stream) = self.stream_for(subject, false)? else {
            return Ok(false);
        };
        if msg.field(Field::ReplyTo).is_some() {
            bail_kind!(
                Usage,
                "stream {stream} captures '{subject}', and JetStream doesn't store reply subjects; send with jetstream=off to publish it with core NATS (live subscribers see the reply-to, the stream doesn't)"
            );
        }
        let reply = self.request(subject, headers, msg.body.clone())?;
        if let Some(status) = &reply.status
            && status.starts_with("503")
        {
            bail_kind!(
                Usage,
                "no stream stored the message: nothing captures '{subject}' any more"
            );
        }
        let v: Value = serde_json::from_slice(&reply.payload)
            .map_err(|e| err!(Protocol, "the stream's acknowledgement isn't JSON: {e}"))?;
        if let Some(e) = api_error(&v) {
            return Err(e.into_error("publish"));
        }
        let stored = v.get("stream").and_then(Value::as_str).unwrap_or(&stream);
        let seq = v.get("seq").and_then(Value::as_u64).unwrap_or(0);
        if v.get("duplicate").and_then(Value::as_bool) == Some(true) {
            self.conn.trace().warn(format_args!(
                "stream {stored} already has this Nats-Msg-Id (sequence {seq}): not stored again"
            ));
        } else {
            self.conn
                .trace()
                .info(format_args!("stored in stream {stored}, sequence {seq}"));
        }
        Ok(true)
    }

    /// `recv` through JetStream: Some(count), or None for core NATS.
    pub(crate) fn js_receive(
        &mut self,
        subject: &str,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
    ) -> Result<Option<usize>> {
        let durable = opts.subscription.as_deref();
        if let Some(d) = durable {
            token("--durable", d)?;
        }
        // Queue groups are core NATS's: in auto, they keep recv there.
        if self.queue_group.is_some()
            && durable.is_none()
            && self.js.config.mode == Mode::Auto
            && self.js.config.stream.is_none()
        {
            return Ok(None);
        }
        let Some(stream) = self.stream_for(subject, durable.is_some())? else {
            return Ok(None);
        };
        if self.queue_group.is_some() {
            bail_kind!(
                Usage,
                "queue-group is for core NATS; with JetStream, several recvs share a --durable consumer instead"
            );
        }
        self.read(&stream, subject, opts, sink, Reader::Receive { durable })
            .map(Some)
    }

    pub(crate) fn js_browse(
        &mut self,
        subject: &str,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
    ) -> Result<usize> {
        let stream = self
            .stream_for(subject, true)?
            .expect("required streams are found or refused");
        self.read(&stream, subject, opts, sink, Reader::Browse)
    }

    fn consumer_config(&self, subject: &str, browse: bool, ack: bool) -> Value {
        let c = &self.js.config;
        let mut cfg = json!({
            "deliver_policy": match (c.deliver.as_deref(), c.start_sequence, &c.start_time) {
                (_, Some(_), _) => "by_start_sequence",
                (_, _, Some(_)) => "by_start_time",
                (Some("last-per-subject"), ..) => "last_per_subject",
                (Some(d), ..) => d,
                (None, ..) if browse => "all",
                (None, ..) => "new",
            },
            "ack_policy": if ack { "explicit" } else { "none" },
            "replay_policy": "instant",
        });
        let o = cfg.as_object_mut().unwrap();
        if let Some(n) = c.start_sequence {
            o.insert("opt_start_seq".into(), json!(n));
        }
        if let Some(t) = &c.start_time {
            o.insert("opt_start_time".into(), json!(t));
        }
        if ack {
            o.insert("ack_wait".into(), json!(nanos(c.ack_wait)));
        }
        if !subject.is_empty() {
            o.insert("filter_subject".into(), json!(subject));
        }
        cfg
    }

    /// The consumer to read with: `(name, ephemeral, acks)`.
    fn consumer(
        &mut self,
        stream: &str,
        subject: &str,
        reader: &Reader,
        ack: bool,
    ) -> Result<(String, bool, bool)> {
        match reader {
            Reader::Receive {
                durable: Some(name),
            } => {
                match self.api_call(&format!("CONSUMER.INFO.{stream}.{name}"), json!({}))? {
                    Ok(info) => {
                        let cfg = info.get("config").cloned().unwrap_or_default();
                        if cfg.get("deliver_subject").and_then(Value::as_str).is_some() {
                            bail_kind!(
                                Unsupported,
                                "consumer {name} on stream {stream} is a push consumer; pub reads with pull consumers (choose another --durable name)"
                            );
                        }
                        let filter = cfg
                            .get("filter_subject")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if !subject.is_empty() && filter != subject {
                            self.conn.trace().warn(format_args!(
                                "consumer {name} filters '{}', not '{subject}': reading what it filters",
                                if filter.is_empty() { ">" } else { filter }
                            ));
                        }
                        let acks = cfg.get("ack_policy").and_then(Value::as_str) != Some("none");
                        self.conn.trace().info(format_args!(
                            "reading stream {stream} with durable consumer {name}"
                        ));
                        // --no-ack leaves them for redelivery.
                        Ok((name.to_string(), false, acks && ack))
                    }
                    Err(e) if e.err_code == CONSUMER_NOT_FOUND => {
                        // Durable consumers always want acks; --no-ack just doesn't send them.
                        let mut cfg = self.consumer_config(subject, false, true);
                        cfg["durable_name"] = json!(name);
                        self.api_ok(
                            &format!("CONSUMER.CREATE.{stream}.{name}"),
                            json!({"stream_name": stream, "config": cfg}),
                            "creating the consumer",
                        )?;
                        self.conn.trace().info(format_args!(
                            "created durable consumer {name} on stream {stream}"
                        ));
                        Ok((name.to_string(), false, ack))
                    }
                    Err(e) => Err(e.into_error("consumer info")),
                }
            }
            _ => {
                let browse = matches!(reader, Reader::Browse);
                let ack = ack && !browse;
                let mut cfg = self.consumer_config(subject, browse, ack);
                cfg["inactive_threshold"] = json!(nanos(EPHEMERAL_INACTIVE));
                cfg["mem_storage"] = json!(true);
                cfg["num_replicas"] = json!(1);
                let info = self.api_ok(
                    &format!("CONSUMER.CREATE.{stream}"),
                    json!({"stream_name": stream, "config": cfg}),
                    "creating a consumer",
                )?;
                let name = info
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or_else(|| err!(Protocol, "JetStream created a consumer with no name"))?
                    .to_string();
                self.conn.trace().info(format_args!(
                    "reading stream {stream}{}",
                    if subject.is_empty() {
                        String::new()
                    } else {
                        format!(" ({subject})")
                    }
                ));
                Ok((name, true, ack))
            }
        }
    }

    fn read(
        &mut self,
        stream: &str,
        subject: &str,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
        reader: Reader,
    ) -> Result<usize> {
        let browse = matches!(reader, Reader::Browse);
        // Browse stops at the stream's end as it was when browsing started.
        let end = if browse {
            let info = self.api_ok(&format!("STREAM.INFO.{stream}"), json!({}), "stream info")?;
            let state = info.get("state").cloned().unwrap_or_default();
            let n = |k: &str| state.get(k).and_then(Value::as_u64).unwrap_or(0);
            if n("messages") == 0 {
                return Ok(0);
            }
            Some(n("last_seq"))
        } else {
            None
        };
        let (consumer, ephemeral, ack) = self.consumer(stream, subject, &reader, opts.ack)?;
        let result = self.pull(stream, &consumer, opts, sink, browse, ack, end);
        if ephemeral {
            // The server drops it after a while anyway; don't let a failure here hide `result`.
            if let Err(e) =
                self.api_call(&format!("CONSUMER.DELETE.{stream}.{consumer}"), json!({}))
            {
                self.conn
                    .trace()
                    .debug(|| format!("deleting consumer {consumer}: {e:#}"));
            }
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn pull(
        &mut self,
        stream: &str,
        consumer: &str,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
        browse: bool,
        ack: bool,
        end: Option<u64>,
    ) -> Result<usize> {
        let inbox = format!("_INBOX.{}", random_token());
        let sid = self.new_sid();
        self.send(&Frame::Sub {
            subject: inbox.clone(),
            queue: None,
            sid: sid.clone(),
        })?;
        let next = self.api(&format!("CONSUMER.MSG.NEXT.{stream}.{consumer}"));
        let deadline = opts.timeout.map(|t| Instant::now() + t);
        let mut received = 0;
        // Messages still owed by the outstanding pull, and when it expires.
        let mut owed = 0;
        let mut pull_ends: Option<Instant> = None;
        let mut done = false;
        while !done && opts.count.is_none_or(|c| received < c) {
            let now = Instant::now();
            if owed == 0 || pull_ends.is_some_and(|t| now >= t) {
                let batch = opts
                    .count
                    .map_or(MAX_BATCH, |c| (c - received).min(MAX_BATCH));
                let request = if browse {
                    json!({"batch": batch, "no_wait": true})
                } else {
                    let wait = deadline
                        .map_or(MAX_PULL_WAIT, |d| d.saturating_duration_since(now))
                        .min(MAX_PULL_WAIT);
                    if wait < Duration::from_millis(10) {
                        break;
                    }
                    pull_ends = Some(now + wait + Duration::from_secs(1));
                    json!({"batch": batch, "expires": nanos(wait)})
                };
                self.send(&Frame::Pub(Publish {
                    subject: next.clone(),
                    reply: Some(inbox.clone()),
                    headers: None,
                    payload: request.to_string().into_bytes(),
                }))?;
                owed = batch;
            }
            let ping_at = self.ping_every.map(|e| self.last_sent + e);
            let wake = [deadline, pull_ends, ping_at].into_iter().flatten().min();
            let frame = self.next_frame(wake)?;
            let now = Instant::now();
            match frame {
                Some(Frame::Msg(d)) if d.sid == sid => {
                    let (status, headers) = match &d.headers {
                        Some(block) => decode_headers(block)?,
                        None => (None, Vec::new()),
                    };
                    if let Some(status) = status {
                        let code = status.split_whitespace().next().unwrap_or("");
                        match code {
                            // Idle heartbeat.
                            "100" => {}
                            // No messages (no_wait), or the pull expired: browse is done,
                            // recv asks again.
                            "404" | "408" => {
                                owed = 0;
                                done = browse;
                            }
                            "409" if status.to_ascii_lowercase().contains("leadership") => {
                                owed = 0;
                            }
                            _ => bail_kind!(Protocol, "JetStream consumer {consumer}: {status}"),
                        }
                        continue;
                    }
                    let Some(meta) = d.reply.as_deref().and_then(parse_ack_subject) else {
                        bail_kind!(
                            Protocol,
                            "a JetStream message without its ack subject (reply '{}')",
                            d.reply.as_deref().unwrap_or("")
                        );
                    };
                    let ack_to = d.reply.clone();
                    owed = owed.saturating_sub(1);
                    let msg = incoming(d, headers, &meta);
                    sink(msg)?;
                    received += 1;
                    if ack && let Some(to) = ack_to {
                        self.send(&Frame::Pub(Publish {
                            subject: to,
                            reply: None,
                            headers: None,
                            payload: b"+ACK".to_vec(),
                        }))?;
                    }
                    if browse && (meta.pending == 0 || end.is_some_and(|e| meta.stream_seq >= e)) {
                        done = true;
                    }
                }
                Some(Frame::Pong) => self.pings_out = 0,
                Some(Frame::Err(e)) => return Err(crate::session::server_error(&e)),
                Some(_) => {}
                None => {
                    if deadline.is_some_and(|d| now >= d) {
                        break;
                    }
                    if ping_at.is_some_and(|t| now >= t) {
                        self.ping_or_fail()?;
                    }
                }
            }
        }
        self.send(&Frame::Unsub { sid, max: None })?;
        // The PONG means the server has every ack.
        self.send(&Frame::Ping)?;
        let deadline = self.conn.reply_deadline();
        self.await_pong(deadline)?;
        Ok(received)
    }

    pub(crate) fn js_unsubscribe(&mut self, destination: &Destination, name: &str) -> Result<()> {
        token("durable name", name)?;
        let stream = self
            .stream_for(&destination.name, true)?
            .expect("required streams are found or refused");
        match self.api_call(&format!("CONSUMER.DELETE.{stream}.{name}"), json!({}))? {
            Ok(_) => {
                self.conn.trace().info(format_args!(
                    "deleted durable consumer {name} on stream {stream}"
                ));
                Ok(())
            }
            Err(e) if e.err_code == CONSUMER_NOT_FOUND => {
                bail_kind!(Usage, "stream {stream} has no consumer named {name}")
            }
            Err(e) => Err(e.into_error("deleting the consumer")),
        }
    }

    /// `stream://NAME subjects=a,b messages=N bytes=N`, sorted; KV buckets and object stores
    /// (`KV_*`, `OBJ_*`) only with `internal`.
    pub(crate) fn js_streams(&mut self, internal: bool) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut offset = 0u64;
        loop {
            let page = self.api_ok("STREAM.LIST", json!({"offset": offset}), "listing streams")?;
            let streams = page
                .get("streams")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            for s in &streams {
                let cfg = s.get("config").cloned().unwrap_or_default();
                let Some(name) = cfg.get("name").and_then(Value::as_str) else {
                    continue;
                };
                if !internal && (name.starts_with("KV_") || name.starts_with("OBJ_")) {
                    continue;
                }
                let subjects: Vec<&str> = cfg
                    .get("subjects")
                    .and_then(Value::as_array)
                    .map(|a| a.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                let state = s.get("state").cloned().unwrap_or_default();
                let n = |k: &str| state.get(k).and_then(Value::as_u64).unwrap_or(0);
                out.push(format!(
                    "stream://{name} subjects={} messages={} bytes={}",
                    if subjects.is_empty() {
                        "-".to_string()
                    } else {
                        subjects.join(",")
                    },
                    n("messages"),
                    n("bytes")
                ));
            }
            offset += streams.len() as u64;
            let total = page.get("total").and_then(Value::as_u64).unwrap_or(0);
            if streams.is_empty() || offset >= total {
                break;
            }
        }
        out.sort();
        Ok(out)
    }

    /// For `ping`: the account's JetStream usage, if there is JetStream.
    pub(crate) fn js_info(&mut self) -> Vec<(String, String)> {
        if self.js.config.mode == Mode::Off || !self.might_have_jetstream() {
            return Vec::new();
        }
        match self.api_call("INFO", json!({})) {
            Ok(Ok(v)) => {
                let mut out = Vec::new();
                if let Some(d) = v.get("domain").and_then(Value::as_str) {
                    out.push(("jetstream_domain".into(), d.to_string()));
                }
                for k in ["streams", "consumers", "memory", "storage"] {
                    if let Some(n) = v.get(k).and_then(Value::as_u64) {
                        out.push((format!("jetstream_{k}"), n.to_string()));
                    }
                }
                out
            }
            Ok(Err(e)) => vec![("jetstream_error".into(), e.description)],
            Err(e) => vec![("jetstream_error".into(), format!("{e:#}"))],
        }
    }

    /// Encode headers for a publish (shared with core send).
    pub(crate) fn header_block(&self, headers: &[(String, String)]) -> Result<Option<Vec<u8>>> {
        if headers.is_empty() {
            Ok(None)
        } else if !self.headers {
            bail_kind!(
                Unsupported,
                "this NATS server doesn't support headers (NATS 2.2+), so the message's fields and properties can't be sent"
            );
        } else {
            Ok(Some(encode_headers(headers)?))
        }
    }
}

/// In `auto`, failures that mean "no JetStream for us" rather than a broken connection.
fn auto_fallback(e: &anyhow::Error) -> bool {
    matches!(
        kind_of(e),
        Some(ErrorKind::Unsupported | ErrorKind::Timeout | ErrorKind::Auth)
    ) || format!("{e:#}").contains("Permissions Violation")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_subjects() {
        let m = parse_ack_subject("$JS.ACK.ORDERS.c1.2.15.7.1700000000123456789.4").unwrap();
        assert_eq!(
            m,
            Meta {
                stream: "ORDERS".into(),
                consumer: "c1".into(),
                delivered: 2,
                stream_seq: 15,
                consumer_seq: 7,
                timestamp: 1_700_000_000_123_456_789,
                pending: 4,
            }
        );
        let v2 = parse_ack_subject("$JS.ACK.hub.ACCHASH.ORDERS.c1.1.3.3.1700000000000000000.0.tok")
            .unwrap();
        assert_eq!(v2.stream, "ORDERS");
        assert_eq!(v2.stream_seq, 3);
        assert_eq!(v2.pending, 0);
        assert!(parse_ack_subject("_INBOX.x.1").is_none());
        assert!(parse_ack_subject("$JS.ACK.ORDERS.c1.x.1.1.1.0").is_none());
    }

    #[test]
    fn times() {
        assert_eq!(rfc3339(Duration::ZERO), "1970-01-01T00:00:00Z");
        assert_eq!(
            rfc3339(Duration::from_secs(1_764_410_400)),
            "2025-11-29T10:00:00Z"
        );
        assert_eq!(
            rfc3339(Duration::from_secs(951_782_400)),
            "2000-02-29T00:00:00Z"
        );
        assert!(start_time("2026-11-29T10:00:00Z").is_ok());
        assert!(start_time("1h").unwrap().ends_with('Z'));
        assert!(start_time("yesterday").is_err());
    }

    #[test]
    fn settings() {
        let cfg = |url: &str| JsConfig::from_endpoint(&Endpoint::parse(url).unwrap());
        let c = cfg("nats://h/x").unwrap();
        assert_eq!(c.mode, Mode::Auto);
        assert_eq!(c.api, "$JS.API");
        assert_eq!(cfg("nats://h/x?js-domain=hub").unwrap().api, "$JS.hub.API");
        assert!(cfg("nats://h/x?js-domain=a&js-api-prefix=b").is_err());
        assert!(cfg("nats://h/x?deliver=last&start-sequence=4").is_err());
        assert!(cfg("nats://h/x?deliver=sometimes").is_err());
        assert!(cfg("nats://h/x?start-sequence=0").is_err());
        assert!(cfg("nats://h/x?stream=A.B").is_err());
        assert_eq!(cfg("nats://h/x?jetstream=on").unwrap().mode, Mode::On);
    }
}

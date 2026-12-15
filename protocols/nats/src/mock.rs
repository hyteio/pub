//! A tiny in-process NATS server for tests (feature `mock`): INFO, CONNECT with each kind of
//! login (an NKEY's signature is checked), PING/PONG, SUB/UNSUB with wildcards and queue groups,
//! PUB/HPUB routing, `echo`, no-responders replies, subjects it refuses to publish to, and a
//! small JetStream (streams, PubAcks with duplicate detection, pull consumers with acks and
//! redelivery, the API calls pub makes). No TLS (the real-server interop tests cover it).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde_json::{Map, Value, json};

use pub_core::transport::Stream;
use pub_core::{Codec, Connection, Trace};

use crate::codec::{Delivery, Frame, NatsCodec, decode_headers};
use crate::nkeys::decode_public_key;

pub const NONCE: &str = "mock-nonce-1234";

#[derive(Debug, Clone, Default)]
pub enum MockAuth {
    #[default]
    None,
    Token(String),
    User(String, String),
    /// The user's public key (`U...`); the client must sign [`NONCE`] with its seed.
    NKey(String),
    /// A JWT the client must present, signed by the NKEY whose public key is given.
    Jwt(String, String),
}

#[derive(Debug, Clone)]
pub struct MockConfig {
    pub auth: MockAuth,
    /// `headers` in INFO.
    pub headers: bool,
    pub max_payload: usize,
    /// Subjects publishing to is refused (`-ERR 'Permissions Violation ...'`).
    pub deny_publish: Vec<String>,
    /// JetStream on (`jetstream: true` in INFO, and the API answers).
    pub jetstream: bool,
    /// The API answers on `$JS.<domain>.API` too.
    pub js_domain: Option<String>,
}

impl Default for MockConfig {
    fn default() -> Self {
        MockConfig {
            auth: MockAuth::None,
            headers: true,
            max_payload: 1024 * 1024,
            deny_publish: Vec::new(),
            jetstream: false,
            js_domain: None,
        }
    }
}

struct Sub {
    conn: u64,
    sid: String,
    subject: String,
    queue: Option<String>,
}

#[derive(Default)]
struct State {
    subs: Vec<Sub>,
    writers: HashMap<u64, Arc<Mutex<TcpStream>>>,
    /// Connections that set `echo: false`.
    no_echo: Vec<u64>,
    /// Every frame received from clients, in order.
    log: Vec<Frame>,
    /// Each client's CONNECT object.
    connects: Vec<Map<String, Value>>,
    next_conn: u64,
    /// Next member to serve, per queue group (servers spread a group's messages).
    turn: HashMap<String, usize>,
    js: Js,
}

/// A stored message.
#[derive(Debug, Clone)]
pub struct Stored {
    pub seq: u64,
    pub subject: String,
    pub headers: Option<Vec<u8>>,
    pub payload: Vec<u8>,
    /// Nanoseconds since the epoch.
    pub ts: u64,
}

#[derive(Default)]
struct JsStream {
    name: String,
    subjects: Vec<String>,
    msgs: Vec<Stored>,
    last_seq: u64,
    ids: HashSet<String>,
}

struct Consumer {
    stream: String,
    name: String,
    durable: bool,
    config: Value,
    filter: Option<String>,
    explicit: bool,
    ack_wait: Duration,
    /// Next stream sequence to deliver.
    cursor: u64,
    /// last_per_subject: the sequences at or below `cursor_limit` it delivers.
    only: Option<(u64, HashSet<u64>)>,
    consumer_seq: u64,
    /// Unacked: stream sequence -> (redeliver at, times delivered).
    unacked: BTreeMap<u64, (Instant, u64)>,
}

struct Pull {
    conn: u64,
    stream: String,
    consumer: String,
    reply: String,
    batch: usize,
    expires: Option<Instant>,
    no_wait: bool,
}

#[derive(Default)]
struct Js {
    streams: Vec<JsStream>,
    consumers: Vec<Consumer>,
    pulls: Vec<Pull>,
    next_ephemeral: u64,
    acks: usize,
    /// Every consumer config created, in order.
    created: Vec<Value>,
}

impl JsStream {
    fn captures(&self, subject: &str) -> bool {
        self.subjects.iter().any(|f| matches(f, subject))
    }
}

pub struct MockServer {
    pub addr: SocketAddr,
    state: Arc<Mutex<State>>,
}

impl MockServer {
    pub fn start(cfg: MockConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(State::default()));
        // Expire pulls, redeliver unacked messages.
        let ticker = Arc::downgrade(&state);
        thread::spawn(move || {
            while let Some(st) = ticker.upgrade() {
                serve_pulls(&mut st.lock().unwrap());
                drop(st);
                thread::sleep(Duration::from_millis(20));
            }
        });
        let st = state.clone();
        thread::spawn(move || {
            for tcp in listener.incoming().flatten() {
                let st = st.clone();
                let cfg = cfg.clone();
                thread::spawn(move || {
                    let _ = serve(tcp, st, cfg);
                });
            }
        });
        MockServer { addr, state }
    }

    /// `nats://127.0.0.1:PORT` + `path`.
    pub fn url(&self, path: &str) -> String {
        format!("nats://{}{path}", self.addr)
    }

    /// Frames clients sent, in order.
    pub fn log(&self) -> Vec<Frame> {
        self.state.lock().unwrap().log.clone()
    }

    /// The CONNECT objects clients sent.
    pub fn connects(&self) -> Vec<Map<String, Value>> {
        self.state.lock().unwrap().connects.clone()
    }

    /// Create a JetStream stream capturing `subjects`.
    pub fn add_stream(&self, name: &str, subjects: &[&str]) {
        self.state.lock().unwrap().js.streams.push(JsStream {
            name: name.into(),
            subjects: subjects.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        });
    }

    /// A stream's messages.
    pub fn stream_messages(&self, name: &str) -> Vec<Stored> {
        let st = self.state.lock().unwrap();
        st.js
            .streams
            .iter()
            .find(|s| s.name == name)
            .map(|s| s.msgs.clone())
            .unwrap_or_default()
    }

    /// Consumers: (stream, name, durable).
    pub fn consumers(&self) -> Vec<(String, String, bool)> {
        let st = self.state.lock().unwrap();
        st.js
            .consumers
            .iter()
            .map(|c| (c.stream.clone(), c.name.clone(), c.durable))
            .collect()
    }

    /// The configs of every consumer created, in order.
    pub fn consumer_configs(&self) -> Vec<Value> {
        self.state.lock().unwrap().js.created.clone()
    }

    /// Acks received.
    pub fn acks(&self) -> usize {
        self.state.lock().unwrap().js.acks
    }

    /// Unacked messages of a consumer.
    pub fn unacked(&self, stream: &str, consumer: &str) -> usize {
        let st = self.state.lock().unwrap();
        st.js
            .consumers
            .iter()
            .find(|c| c.stream == stream && c.name == consumer)
            .map_or(0, |c| c.unacked.len())
    }

    /// Current subscriptions: (subject, queue group).
    pub fn subscriptions(&self) -> Vec<(String, Option<String>)> {
        let st = self.state.lock().unwrap();
        st.subs
            .iter()
            .map(|s| (s.subject.clone(), s.queue.clone()))
            .collect()
    }
}

/// NATS subject matching: `*` is one token, `>` the rest (at least one).
pub fn matches(filter: &str, subject: &str) -> bool {
    let mut f = filter.split('.');
    let mut s = subject.split('.');
    loop {
        match (f.next(), s.next()) {
            (Some(">"), Some(_)) => return true,
            (Some("*"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

fn write(w: &Arc<Mutex<TcpStream>>, f: &Frame) -> std::io::Result<()> {
    let mut out = Vec::new();
    NatsCodec::default()
        .encode(f, &mut out)
        .map_err(|e| std::io::Error::other(e.to_string()))?;
    w.lock().unwrap().write_all(&out)
}

fn authorized(cfg: &MockConfig, c: &Map<String, Value>) -> bool {
    let s = |k: &str| c.get(k).and_then(Value::as_str);
    let signed_by = |public: &str| {
        let Some(sig) = s("sig") else { return false };
        let Ok(sig) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(sig) else {
            return false;
        };
        let Ok(raw) = decode_public_key(public) else {
            return false;
        };
        UnparsedPublicKey::new(&ED25519, raw)
            .verify(NONCE.as_bytes(), &sig)
            .is_ok()
    };
    match &cfg.auth {
        MockAuth::None => true,
        MockAuth::Token(t) => s("auth_token") == Some(t),
        MockAuth::User(u, p) => s("user") == Some(u) && s("pass") == Some(p),
        MockAuth::NKey(public) => s("nkey") == Some(public) && signed_by(public),
        MockAuth::Jwt(jwt, public) => s("jwt") == Some(jwt) && signed_by(public),
    }
}

fn serve(tcp: TcpStream, st: Arc<Mutex<State>>, cfg: MockConfig) -> pub_core::Result<()> {
    let writer = Arc::new(Mutex::new(tcp.try_clone()?));
    let id = {
        let mut s = st.lock().unwrap();
        s.next_conn += 1;
        let id = s.next_conn;
        s.writers.insert(id, writer.clone());
        id
    };
    let needs_nonce = matches!(cfg.auth, MockAuth::NKey(_) | MockAuth::Jwt(..));
    let mut info = json!({
        "server_id": "MOCK",
        "server_name": "mock",
        "version": "2.10.0",
        "proto": 1,
        "headers": cfg.headers,
        "max_payload": cfg.max_payload,
        "auth_required": !matches!(cfg.auth, MockAuth::None),
        "jetstream": cfg.jetstream,
    });
    if needs_nonce {
        info["nonce"] = json!(NONCE);
    }
    write(&writer, &Frame::Info(info.to_string()))?;
    let mut conn = Connection::new(Stream::Plain(tcp), NatsCodec::default(), Trace::default());
    let result = (|| -> pub_core::Result<()> {
        loop {
            let Some(frame) = conn.recv(None)? else {
                continue;
            };
            st.lock().unwrap().log.push(frame.clone());
            match frame {
                Frame::Connect(json) => {
                    let c: Map<String, Value> = serde_json::from_str(&json).unwrap_or_default();
                    let ok = authorized(&cfg, &c);
                    {
                        let mut s = st.lock().unwrap();
                        if c.get("echo") == Some(&Value::Bool(false)) {
                            s.no_echo.push(id);
                        }
                        s.connects.push(c);
                    }
                    if !ok {
                        write(&writer, &Frame::Err("Authorization Violation".into()))?;
                        return Ok(());
                    }
                }
                Frame::Ping => write(&writer, &Frame::Pong)?,
                Frame::Sub {
                    subject,
                    queue,
                    sid,
                } => st.lock().unwrap().subs.push(Sub {
                    conn: id,
                    sid,
                    subject,
                    queue,
                }),
                Frame::Unsub { sid, .. } => st
                    .lock()
                    .unwrap()
                    .subs
                    .retain(|s| !(s.conn == id && s.sid == sid)),
                Frame::Pub(p) => {
                    if cfg.deny_publish.iter().any(|d| matches(d, &p.subject)) {
                        write(
                            &writer,
                            &Frame::Err(format!(
                                "Permissions Violation for Publish to \"{}\"",
                                p.subject
                            )),
                        )?;
                        continue;
                    }
                    let mut s = st.lock().unwrap();
                    if let Some(op) = api_op(&cfg, &p.subject) {
                        let reply = jetstream_api(&mut s, id, &op, &p.payload, p.reply.as_deref());
                        if let (Some(r), Some(body)) = (&p.reply, reply) {
                            route(&mut s, 0, r, None, None, body.to_string().into_bytes());
                        }
                        serve_pulls(&mut s);
                        continue;
                    }
                    if cfg.jetstream && p.subject.starts_with("$JS.ACK.") {
                        ack(&mut s, &p.subject);
                        continue;
                    }
                    let delivered = route(
                        &mut s,
                        id,
                        &p.subject,
                        p.reply.clone(),
                        p.headers.clone(),
                        p.payload.clone(),
                    );
                    let stored = if cfg.jetstream {
                        store(&mut s, &p.subject, p.headers.clone(), p.payload.clone())
                    } else {
                        None
                    };
                    match (stored, &p.reply) {
                        (Some(ack), Some(r)) => {
                            route(&mut s, 0, r, None, None, ack.to_string().into_bytes());
                        }
                        (None, Some(r)) if delivered == 0 && cfg.headers => {
                            route(&mut s, 0, r, None, Some(status("503")), Vec::new());
                        }
                        _ => {}
                    }
                    serve_pulls(&mut s);
                }
                _ => {}
            }
        }
    })();
    let mut s = st.lock().unwrap();
    s.subs.retain(|x| x.conn != id);
    s.writers.remove(&id);
    result
}

/// Deliver a message to every matching subscriber (and one member of each queue group); returns
/// how many got it. `from` 0 is the server itself.
fn route(
    s: &mut State,
    from: u64,
    subject: &str,
    reply: Option<String>,
    headers: Option<Vec<u8>>,
    payload: Vec<u8>,
) -> usize {
    let candidates: Vec<usize> = (0..s.subs.len())
        .filter(|&i| matches(&s.subs[i].subject, subject))
        .filter(|&i| !(s.subs[i].conn == from && s.no_echo.contains(&from)))
        .collect();
    let mut chosen = Vec::new();
    let mut groups: Vec<String> = Vec::new();
    for &i in &candidates {
        match s.subs[i].queue.clone() {
            None => chosen.push(i),
            Some(q) if !groups.contains(&q) => groups.push(q),
            Some(_) => {}
        }
    }
    for q in groups {
        let members: Vec<usize> = candidates
            .iter()
            .copied()
            .filter(|&i| s.subs[i].queue.as_deref() == Some(q.as_str()))
            .collect();
        let turn = s.turn.entry(q).or_insert(0);
        chosen.push(members[*turn % members.len()]);
        *turn += 1;
    }
    for &i in &chosen {
        let sub = &s.subs[i];
        if let Some(w) = s.writers.get(&sub.conn) {
            let _ = write(
                w,
                &Frame::Msg(Delivery {
                    subject: subject.to_string(),
                    sid: sub.sid.clone(),
                    reply: reply.clone(),
                    headers: headers.clone(),
                    payload: payload.clone(),
                }),
            );
        }
    }
    chosen.len()
}

/// A status-only header block (`NATS/1.0 404 No Messages`).
fn status(line: &str) -> Vec<u8> {
    format!("NATS/1.0 {line}\r\n\r\n").into_bytes()
}

fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

/// `$JS.API.X` (or `$JS.<domain>.API.X`) -> `X`, when JetStream is on.
fn api_op(cfg: &MockConfig, subject: &str) -> Option<String> {
    if !cfg.jetstream {
        return None;
    }
    if let Some(op) = subject.strip_prefix("$JS.API.") {
        return Some(op.to_string());
    }
    let d = cfg.js_domain.as_deref()?;
    subject
        .strip_prefix(&format!("$JS.{d}.API."))
        .map(str::to_string)
}

fn api_err(code: u64, err_code: u64, description: &str) -> Value {
    json!({"error": {"code": code, "err_code": err_code, "description": description}})
}

fn stream_info(st: &JsStream) -> Value {
    json!({
        "config": {"name": st.name, "subjects": st.subjects},
        "state": {
            "messages": st.msgs.len(),
            "bytes": st.msgs.iter().map(|m| m.payload.len()).sum::<usize>(),
            "first_seq": st.msgs.first().map_or(0, |m| m.seq),
            "last_seq": st.last_seq,
        },
    })
}

fn consumer_info(c: &Consumer) -> Value {
    json!({"stream_name": c.stream, "name": c.name, "config": c.config})
}

/// Answer a JetStream API request; `None`: no reply (MSG.NEXT answers with messages).
fn jetstream_api(
    s: &mut State,
    conn: u64,
    op: &str,
    payload: &[u8],
    reply: Option<&str>,
) -> Option<Value> {
    let body: Value = serde_json::from_slice(payload).unwrap_or(json!({}));
    let parts: Vec<&str> = op.split('.').collect();
    let js = &mut s.js;
    let stream_idx = |js: &Js, name: &str| js.streams.iter().position(|x| x.name == name);
    Some(match parts.as_slice() {
        ["INFO"] => json!({
            "memory": 0,
            "storage": js.streams.iter().flat_map(|x| &x.msgs).map(|m| m.payload.len()).sum::<usize>(),
            "streams": js.streams.len(),
            "consumers": js.consumers.len(),
        }),
        ["STREAM", "NAMES"] => {
            let subject = body.get("subject").and_then(Value::as_str);
            let names: Vec<&str> = js
                .streams
                .iter()
                .filter(|x| {
                    subject.is_none_or(|sub| {
                        x.subjects
                            .iter()
                            .any(|f| matches(f, sub) || matches(sub, f))
                    })
                })
                .map(|x| x.name.as_str())
                .collect();
            json!({"total": names.len(), "offset": 0, "limit": 1024, "streams": if names.is_empty() { Value::Null } else { json!(names) }})
        }
        ["STREAM", "LIST"] => {
            // Two a page, to exercise paging.
            let offset = body.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let page: Vec<Value> = js
                .streams
                .iter()
                .skip(offset)
                .take(2)
                .map(stream_info)
                .collect();
            json!({"total": js.streams.len(), "offset": offset, "limit": 2, "streams": page})
        }
        ["STREAM", "INFO", name] => match stream_idx(js, name) {
            Some(i) => stream_info(&js.streams[i]),
            None => api_err(404, 10059, "stream not found"),
        },
        ["CONSUMER", "INFO", stream, name] => {
            match js
                .consumers
                .iter()
                .find(|c| c.stream == *stream && c.name == *name)
            {
                Some(c) => consumer_info(c),
                None if stream_idx(js, stream).is_none() => api_err(404, 10059, "stream not found"),
                None => api_err(404, 10014, "consumer not found"),
            }
        }
        ["CONSUMER", "DELETE", stream, name] => {
            let before = js.consumers.len();
            js.consumers
                .retain(|c| !(c.stream == *stream && c.name == *name));
            if js.consumers.len() < before {
                json!({"success": true})
            } else {
                api_err(404, 10014, "consumer not found")
            }
        }
        ["CONSUMER", "CREATE", stream, rest @ ..] => {
            let Some(si) = stream_idx(js, stream) else {
                return Some(api_err(404, 10059, "stream not found"));
            };
            let cfg = body.get("config").cloned().unwrap_or(json!({}));
            js.created.push(cfg.clone());
            let durable = cfg.get("durable_name").and_then(Value::as_str);
            let name = match (rest, durable) {
                ([n, ..], _) => n.to_string(),
                ([], Some(d)) => d.to_string(),
                ([], None) => {
                    js.next_ephemeral += 1;
                    format!("eph{}", js.next_ephemeral)
                }
            };
            if let Some(c) = js
                .consumers
                .iter()
                .find(|c| c.stream == *stream && c.name == name)
            {
                return Some(consumer_info(c));
            }
            let st = &js.streams[si];
            let policy = cfg
                .get("deliver_policy")
                .and_then(Value::as_str)
                .unwrap_or("all");
            let filter = cfg
                .get("filter_subject")
                .and_then(Value::as_str)
                .map(str::to_string);
            let first = st.msgs.first().map_or(st.last_seq + 1, |m| m.seq);
            let mut only = None;
            let cursor = match policy {
                "new" => st.last_seq + 1,
                "last" => st
                    .msgs
                    .iter()
                    .rev()
                    .find(|m| filter.as_deref().is_none_or(|f| matches(f, &m.subject)))
                    .map_or(st.last_seq + 1, |m| m.seq),
                "by_start_sequence" => cfg
                    .get("opt_start_seq")
                    .and_then(Value::as_u64)
                    .unwrap_or(1),
                "last_per_subject" => {
                    let mut last: HashMap<&str, u64> = HashMap::new();
                    for m in &st.msgs {
                        last.insert(&m.subject, m.seq);
                    }
                    only = Some((st.last_seq, last.values().copied().collect()));
                    first
                }
                _ => first,
            };
            let c = Consumer {
                stream: stream.to_string(),
                name: name.clone(),
                durable: durable.is_some(),
                explicit: cfg.get("ack_policy").and_then(Value::as_str) == Some("explicit"),
                ack_wait: Duration::from_nanos(
                    cfg.get("ack_wait")
                        .and_then(Value::as_u64)
                        .unwrap_or(30_000_000_000),
                ),
                config: cfg,
                filter,
                cursor,
                only,
                consumer_seq: 0,
                unacked: BTreeMap::new(),
            };
            let info = consumer_info(&c);
            js.consumers.push(c);
            info
        }
        ["CONSUMER", "MSG", "NEXT", stream, name] => {
            let reply = reply?;
            if !js
                .consumers
                .iter()
                .any(|c| c.stream == *stream && c.name == *name)
            {
                return Some(api_err(404, 10014, "consumer not found"));
            }
            let batch = body.get("batch").and_then(Value::as_u64).unwrap_or(1) as usize;
            js.pulls.push(Pull {
                conn,
                stream: stream.to_string(),
                consumer: name.to_string(),
                reply: reply.to_string(),
                batch,
                expires: body
                    .get("expires")
                    .and_then(Value::as_u64)
                    .map(|ns| Instant::now() + Duration::from_nanos(ns)),
                no_wait: body.get("no_wait").and_then(Value::as_bool) == Some(true),
            });
            return None;
        }
        _ => api_err(400, 10003, &format!("unknown API {op}")),
    })
}

/// Store a publish in the stream capturing it: the PubAck, or None when no stream does.
fn store(
    s: &mut State,
    subject: &str,
    headers: Option<Vec<u8>>,
    payload: Vec<u8>,
) -> Option<Value> {
    let st = s.js.streams.iter_mut().find(|x| x.captures(subject))?;
    let id = headers
        .as_deref()
        .and_then(|h| decode_headers(h).ok())
        .and_then(|(_, hs)| hs.into_iter().find(|(k, _)| k == "Nats-Msg-Id"))
        .map(|(_, v)| v);
    if let Some(id) = &id
        && !st.ids.insert(id.clone())
    {
        return Some(json!({"stream": st.name, "seq": st.last_seq, "duplicate": true}));
    }
    st.last_seq += 1;
    st.msgs.push(Stored {
        seq: st.last_seq,
        subject: subject.to_string(),
        headers,
        payload,
        ts: now_nanos(),
    });
    Some(json!({"stream": st.name, "seq": st.last_seq}))
}

fn ack(s: &mut State, subject: &str) {
    let Some(meta) = crate::jetstream::parse_ack_subject(subject) else {
        return;
    };
    s.js.acks += 1;
    if let Some(c) =
        s.js.consumers
            .iter_mut()
            .find(|c| c.stream == meta.stream && c.name == meta.consumer)
    {
        c.unacked.remove(&meta.stream_seq);
    }
}

/// Hand waiting pulls what their consumers have: redeliveries first, then new messages.
fn serve_pulls(s: &mut State) {
    let now = Instant::now();
    // (connection, the pull's inbox, what goes there)
    let mut out: Vec<(u64, String, Delivery)> = Vec::new();
    let status_for = |pull: &Pull, line: &str| {
        (
            pull.conn,
            pull.reply.clone(),
            Delivery {
                subject: pull.reply.clone(),
                headers: Some(status(line)),
                ..Default::default()
            },
        )
    };
    let js = &mut s.js;
    let mut finished = Vec::new();
    for (pi, pull) in js.pulls.iter_mut().enumerate() {
        let Some(c) = js
            .consumers
            .iter_mut()
            .find(|c| c.stream == pull.stream && c.name == pull.consumer)
        else {
            finished.push(pi);
            out.push(status_for(pull, "409 Consumer Deleted"));
            continue;
        };
        let Some(st) = js.streams.iter().find(|x| x.name == c.stream) else {
            continue;
        };
        let wanted = |c: &Consumer, m: &Stored| {
            c.filter.as_deref().is_none_or(|f| matches(f, &m.subject))
                && c.only
                    .as_ref()
                    .is_none_or(|(limit, set)| m.seq > *limit || set.contains(&m.seq))
        };
        while pull.batch > 0 {
            let due = c
                .unacked
                .iter()
                .find(|(_, (at, _))| *at <= now)
                .map(|(seq, (_, n))| (*seq, *n));
            let (m, delivered) = if let Some((seq, n)) = due {
                match st.msgs.iter().find(|m| m.seq == seq) {
                    Some(m) => (m, n + 1),
                    None => {
                        c.unacked.remove(&seq);
                        continue;
                    }
                }
            } else {
                match st.msgs.iter().find(|m| m.seq >= c.cursor && wanted(c, m)) {
                    Some(m) => {
                        c.cursor = m.seq + 1;
                        (m, 1)
                    }
                    None => break,
                }
            };
            c.consumer_seq += 1;
            if c.explicit {
                c.unacked.insert(m.seq, (now + c.ack_wait, delivered));
            }
            let pending = st
                .msgs
                .iter()
                .filter(|x| x.seq >= c.cursor && wanted(c, x))
                .count();
            let reply = format!(
                "$JS.ACK.{}.{}.{delivered}.{}.{}.{}.{pending}",
                c.stream, c.name, m.seq, c.consumer_seq, m.ts
            );
            out.push((
                pull.conn,
                pull.reply.clone(),
                Delivery {
                    subject: m.subject.clone(),
                    sid: String::new(),
                    reply: Some(reply),
                    headers: m.headers.clone(),
                    payload: m.payload.clone(),
                },
            ));
            pull.batch -= 1;
        }
        if pull.batch == 0 {
            finished.push(pi);
        } else if pull.no_wait {
            finished.push(pi);
            out.push(status_for(pull, "404 No Messages"));
        } else if pull.expires.is_some_and(|t| t <= now) {
            finished.push(pi);
            out.push(status_for(pull, "408 Request Timeout"));
        }
    }
    for pi in finished.into_iter().rev() {
        js.pulls.remove(pi);
    }
    // Messages go to the pull's inbox subscription, with their own subject and the ack reply.
    for (conn, inbox, d) in out {
        let sids: Vec<String> = s
            .subs
            .iter()
            .filter(|x| x.conn == conn && matches(&x.subject, &inbox))
            .map(|x| x.sid.clone())
            .collect();
        if let Some(w) = s.writers.get(&conn) {
            for sid in sids {
                let _ = write(w, &Frame::Msg(Delivery { sid, ..d.clone() }));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn subject_wildcards() {
        assert!(matches("orders.new", "orders.new"));
        assert!(matches("orders.*", "orders.new"));
        assert!(!matches("orders.*", "orders.new.eu"));
        assert!(matches("orders.>", "orders.new.eu"));
        assert!(!matches("orders.>", "orders"));
        assert!(!matches("orders.new", "orders.old"));
    }
}

//! A tiny in-process NATS server for tests (feature `mock`): INFO, CONNECT with each kind of
//! login (an NKEY's signature is checked), PING/PONG, SUB/UNSUB with wildcards and queue groups,
//! PUB/HPUB routing, `echo`, and subjects it refuses to publish to. No TLS (the real-server
//! interop tests cover it).

use std::collections::HashMap;
use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use base64::Engine as _;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde_json::{Map, Value, json};

use pub_core::transport::Stream;
use pub_core::{Codec, Connection, Trace};

use crate::codec::{Delivery, Frame, NatsCodec};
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
}

impl Default for MockConfig {
    fn default() -> Self {
        MockConfig {
            auth: MockAuth::None,
            headers: true,
            max_payload: 1024 * 1024,
            deny_publish: Vec::new(),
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
                    let candidates: Vec<usize> = (0..s.subs.len())
                        .filter(|&i| matches(&s.subs[i].subject, &p.subject))
                        .filter(|&i| !(s.subs[i].conn == id && s.no_echo.contains(&id)))
                        .collect();
                    // Every plain subscriber, and one member of each queue group, in turn.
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
                    for i in chosen {
                        let sub = &s.subs[i];
                        if let Some(w) = s.writers.get(&sub.conn) {
                            let _ = write(
                                w,
                                &Frame::Msg(Delivery {
                                    subject: p.subject.clone(),
                                    sid: sub.sid.clone(),
                                    reply: p.reply.clone(),
                                    headers: p.headers.clone(),
                                    payload: p.payload.clone(),
                                }),
                            );
                        }
                    }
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

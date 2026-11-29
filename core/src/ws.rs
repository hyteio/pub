//! WebSocket transport (RFC 6455): a protocol's bytes carried in WebSocket messages, for brokers
//! and gateways that expose MQTT, STOMP, NATS or AMQP over `ws://` / `wss://` (often on port 443,
//! through firewalls that block the protocols' own ports).
//!
//! [`WsStream`] wraps a plain or TLS stream and is itself a byte stream (`Read`/`Write`), so
//! codecs don't know it's there:
//! - each `flush()` sends what was written since as one message, and
//!   [`Connection::send`](crate::Connection::send) flushes once per protocol frame, so every
//!   STOMP/MQTT/AMQP/NATS frame is one WebSocket message (STOMP-over-WebSocket servers expect that);
//! - reading returns the payload of data frames as it arrives (a message split over several
//!   frames, or a frame over several reads, doesn't matter to a byte stream), answers pings, and
//!   reports the server's close;
//! - frames from the client are masked, as the RFC requires. No extensions (no compression).
//!
//! [`upgrade`] does the HTTP/1.1 upgrade handshake: `GET {ws-path}`, the module's subprotocols,
//! `ws-origin` and `ws-authorization` (or `-file`, `-env`). [`Bridge`] is the server side, for
//! tests: it puts a WebSocket front on any TCP server (a module's mock broker).

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use ring::rand::{SecureRandom, SystemRandom};

use crate::config::expand_path;
use crate::endpoint::Endpoint;
use crate::error::Result;
use crate::secrets::read_secret_file;
use crate::sniff;
use crate::trace::Trace;
use crate::transport::{SocketOptions, Stream, describe_timeout};
use crate::{bail_kind, err};

/// What a scheme carried over WebSockets needs: the subprotocols to offer (in order of
/// preference; empty for none), the path when `ws-path` isn't set, and whether to send text
/// frames (when the bytes are UTF-8) rather than binary ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WsInfo {
    pub subprotocols: &'static [&'static str],
    pub default_path: &'static str,
    pub text: bool,
}

const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;
/// The most an upgrade response's headers may take.
const MAX_HANDSHAKE: usize = 16 * 1024;

const OP_CONTINUATION: u8 = 0;
const OP_TEXT: u8 = 1;
const OP_BINARY: u8 = 2;
const OP_CLOSE: u8 = 8;
const OP_PING: u8 = 9;
const OP_PONG: u8 = 10;

/// `Sec-WebSocket-Accept` for a key: base64(SHA-1(key + GUID)).
pub fn accept_key(key: &str) -> String {
    let d = ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        format!("{key}{GUID}").as_bytes(),
    );
    B64.encode(d.as_ref())
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut b = [0u8; N];
    SystemRandom::new()
        .fill(&mut b)
        .map_err(|_| io::Error::other("no random numbers for WebSocket masking"))?;
    Ok(b)
}

/// One frame's bytes: FIN, opcode, length, (mask key and masked payload for a client).
fn encode_frame(opcode: u8, fin: bool, payload: &[u8], mask: Option<[u8; 4]>) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 14);
    out.push(if fin { 0x80 } else { 0 } | opcode);
    let m = if mask.is_some() { 0x80 } else { 0 };
    match payload.len() {
        n if n < 126 => out.push(m | n as u8),
        n if n <= u16::MAX as usize => {
            out.push(m | 126);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        n => {
            out.push(m | 127);
            out.extend_from_slice(&(n as u64).to_be_bytes());
        }
    }
    match mask {
        Some(key) => {
            out.extend_from_slice(&key);
            out.extend(payload.iter().enumerate().map(|(i, b)| b ^ key[i % 4]));
        }
        None => out.extend_from_slice(payload),
    }
    out
}

struct Head {
    opcode: u8,
    len: u64,
    mask: Option<[u8; 4]>,
    size: usize,
}

/// A frame header at the front of `buf`, or `None` if it isn't all there yet.
fn parse_head(buf: &[u8]) -> io::Result<Option<Head>> {
    let bad = |what: &str| io::Error::new(io::ErrorKind::InvalidData, format!("WebSocket: {what}"));
    if buf.len() < 2 {
        return Ok(None);
    }
    if buf[0] & 0x70 != 0 {
        return Err(bad("the server used an extension pub didn't ask for"));
    }
    let (fin, opcode) = (buf[0] & 0x80 != 0, buf[0] & 0x0f);
    let masked = buf[1] & 0x80 != 0;
    let (len, mut size) = match buf[1] & 0x7f {
        126 => match buf.get(2..4) {
            Some(b) => (u16::from_be_bytes([b[0], b[1]]) as u64, 4),
            None => return Ok(None),
        },
        127 => match buf.get(2..10) {
            Some(b) => (u64::from_be_bytes(b.try_into().unwrap()), 10),
            None => return Ok(None),
        },
        n => (n as u64, 2),
    };
    let mask = if masked {
        let Some(k) = buf.get(size..size + 4) else {
            return Ok(None);
        };
        size += 4;
        Some([k[0], k[1], k[2], k[3]])
    } else {
        None
    };
    match opcode {
        OP_CONTINUATION | OP_TEXT | OP_BINARY => {}
        OP_CLOSE | OP_PING | OP_PONG => {
            if !fin || len > 125 {
                return Err(bad("a malformed control frame"));
            }
        }
        other => return Err(bad(&format!("unknown frame type {other}"))),
    }
    Ok(Some(Head {
        opcode,
        len,
        mask,
        size,
    }))
}

fn close_text(payload: &[u8]) -> String {
    let Some(code) = payload.get(..2).map(|c| u16::from_be_bytes([c[0], c[1]])) else {
        return "no code".into();
    };
    let reason = String::from_utf8_lossy(&payload[2..]);
    let name = match code {
        1000 => "normal",
        1001 => "going away",
        1002 => "protocol error",
        1003 => "unsupported data",
        1007 => "invalid data",
        1008 => "policy violation",
        1009 => "message too big",
        1011 => "server error",
        _ => "",
    };
    match (name, reason.is_empty()) {
        ("", true) => format!("{code}"),
        ("", false) => format!("{code}: {reason}"),
        (n, true) => format!("{code} {n}"),
        (n, false) => format!("{code} {n}: {reason}"),
    }
}

/// A byte stream over WebSocket messages (see the module docs).
pub struct WsStream {
    inner: Stream,
    /// The client masks what it sends; the server side ([`Bridge`]) doesn't.
    client: bool,
    text: bool,
    /// Received bytes not yet parsed.
    rbuf: Vec<u8>,
    /// Payload bytes left in the data frame being read, and its mask.
    remaining: u64,
    mask: Option<[u8; 4]>,
    mask_pos: usize,
    /// Written since the last flush: the next message.
    wbuf: Vec<u8>,
    closed: Option<io::Error>,
    /// Server side: the type of each message received (`OP_TEXT` / `OP_BINARY`), for tests.
    started: Vec<u8>,
}

impl WsStream {
    fn new(inner: Stream, client: bool, text: bool, rbuf: Vec<u8>) -> Self {
        WsStream {
            inner,
            client,
            text,
            rbuf,
            remaining: 0,
            mask: None,
            mask_pos: 0,
            wbuf: Vec::new(),
            closed: None,
            started: Vec::new(),
        }
    }

    pub fn inner(&self) -> &Stream {
        &self.inner
    }

    fn send_frame(&mut self, opcode: u8, fin: bool, payload: &[u8]) -> io::Result<()> {
        let mask = if self.client { Some(random()?) } else { None };
        self.inner
            .write_all(&encode_frame(opcode, fin, payload, mask))?;
        self.inner.flush()
    }

    fn unmask(&mut self, data: &mut [u8]) {
        if let Some(k) = self.mask {
            for b in data {
                *b ^= k[self.mask_pos % 4];
                self.mask_pos += 1;
            }
        }
    }

    /// Best-effort close: a close frame, then the underlying stream's shutdown.
    pub fn shutdown(&mut self) {
        if self.closed.is_none() {
            let _ = self.send_frame(OP_CLOSE, true, &1000u16.to_be_bytes());
        }
        self.inner.shutdown();
    }
}

impl Read for WsStream {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.remaining > 0 {
                let want = (out.len() as u64).min(self.remaining) as usize;
                let n = if self.rbuf.is_empty() {
                    match self.inner.read(&mut out[..want])? {
                        0 => return Ok(0),
                        n => n,
                    }
                } else {
                    let n = want.min(self.rbuf.len());
                    out[..n].copy_from_slice(&self.rbuf[..n]);
                    self.rbuf.drain(..n);
                    n
                };
                self.remaining -= n as u64;
                self.unmask(&mut out[..n]);
                return Ok(n);
            }
            if let Some(e) = &self.closed {
                return Err(io::Error::new(e.kind(), e.to_string()));
            }
            let head = match parse_head(&self.rbuf)? {
                Some(h) => h,
                None => {
                    let mut tmp = [0u8; 4096];
                    match self.inner.read(&mut tmp)? {
                        0 => return Ok(0),
                        n => {
                            self.rbuf.extend_from_slice(&tmp[..n]);
                            continue;
                        }
                    }
                }
            };
            if !self.client && head.mask.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "WebSocket: an unmasked frame from a client",
                ));
            }
            match head.opcode {
                OP_CONTINUATION | OP_TEXT | OP_BINARY => {
                    if head.opcode != OP_CONTINUATION && !self.client {
                        self.started.push(head.opcode);
                    }
                    self.rbuf.drain(..head.size);
                    self.remaining = head.len;
                    self.mask = head.mask;
                    self.mask_pos = 0;
                }
                _ => {
                    let end = head.size + head.len as usize;
                    if self.rbuf.len() < end {
                        let mut tmp = [0u8; 256];
                        match self.inner.read(&mut tmp)? {
                            0 => return Ok(0),
                            n => {
                                self.rbuf.extend_from_slice(&tmp[..n]);
                                continue;
                            }
                        }
                    }
                    let mut payload = self.rbuf[head.size..end].to_vec();
                    self.rbuf.drain(..end);
                    if let Some(k) = head.mask {
                        for (i, b) in payload.iter_mut().enumerate() {
                            *b ^= k[i % 4];
                        }
                    }
                    match head.opcode {
                        OP_PING => self.send_frame(OP_PONG, true, &payload)?,
                        OP_PONG => {}
                        _ => {
                            // Close: answer it, then end the stream. A normal close reads as
                            // the end of the connection; others carry the server's reason.
                            let _ =
                                self.send_frame(OP_CLOSE, true, payload.get(..2).unwrap_or(&[]));
                            let code = payload.get(..2).map(|c| u16::from_be_bytes([c[0], c[1]]));
                            if matches!(code, None | Some(1000) | Some(1001)) {
                                self.closed = Some(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "the WebSocket is closed",
                                ));
                                return Ok(0);
                            }
                            let e = io::Error::new(
                                io::ErrorKind::ConnectionAborted,
                                format!(
                                    "the server closed the WebSocket ({})",
                                    close_text(&payload)
                                ),
                            );
                            self.closed = Some(io::Error::new(e.kind(), e.to_string()));
                            return Err(e);
                        }
                    }
                }
            }
        }
    }
}

impl Write for WsStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.wbuf.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.wbuf.is_empty() {
            return self.inner.flush();
        }
        let msg = std::mem::take(&mut self.wbuf);
        let opcode = if self.text && std::str::from_utf8(&msg).is_ok() {
            OP_TEXT
        } else {
            OP_BINARY
        };
        self.send_frame(opcode, true, &msg)
    }
}

/// The `ws-authorization` header value: the setting, `ws-authorization-file`, or
/// `ws-authorization-env`.
pub fn authorization(ep: &Endpoint) -> Result<Option<String>> {
    if let Some(v) = ep.prop("ws-authorization") {
        return Ok(Some(v.to_string()));
    }
    if let Some(file) = ep.prop("ws-authorization-file") {
        return Ok(Some(read_secret_file(
            &expand_path(file),
            "ws-authorization-file",
            &ep.files.secret,
        )?));
    }
    if let Some(var) = ep.prop("ws-authorization-env") {
        return Ok(Some(std::env::var(var).map_err(|_| {
            err!(
                Config,
                "ws-authorization-env: environment variable {var} is not set"
            )
        })?));
    }
    Ok(None)
}

fn header_value(name: &str, v: &str) -> Result<String> {
    if v.contains(['\r', '\n']) {
        bail_kind!(Config, "{name} can't contain a line break");
    }
    Ok(v.trim().to_string())
}

/// The upgrade request's target, from `ws-path` or the module's default.
pub fn path(ep: &Endpoint, info: &WsInfo) -> Result<String> {
    let p = ep.prop("ws-path").unwrap_or(info.default_path);
    let p = header_value("ws-path", p)?;
    if !p.starts_with('/') || p.contains(char::is_whitespace) {
        bail_kind!(
            Config,
            "ws-path must start with / and have no spaces, got '{p}'"
        );
    }
    Ok(p)
}

/// Upgrade `inner` (plain or TLS, already connected to `ep`) to a WebSocket.
pub fn upgrade(
    mut inner: Stream,
    ep: &Endpoint,
    port: u16,
    default_port: u16,
    info: &WsInfo,
    opts: &SocketOptions,
    trace: &Trace,
) -> Result<Stream> {
    let path = path(ep, info)?;
    let origin = ep
        .prop("ws-origin")
        .map(|o| header_value("ws-origin", o))
        .transpose()?;
    let auth = authorization(ep)?
        .map(|a| header_value("ws-authorization", &a))
        .transpose()?;
    let mut trace = trace.clone();
    if let Some(a) = &auth {
        trace = trace.redacting(a);
    }
    let key = B64.encode(random::<16>().map_err(|e| err!(Io, "{e}"))?);
    let host = if ep.host.contains(':') {
        format!("[{}]", ep.host)
    } else {
        ep.host.clone()
    };
    let host = if port == default_port {
        host
    } else {
        format!("{host}:{port}")
    };
    let mut req = format!(
        "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nUser-Agent: pub/{}\r\n",
        env!("CARGO_PKG_VERSION")
    );
    if !info.subprotocols.is_empty() {
        req.push_str(&format!(
            "Sec-WebSocket-Protocol: {}\r\n",
            info.subprotocols.join(", ")
        ));
    }
    if let Some(o) = &origin {
        req.push_str(&format!("Origin: {o}\r\n"));
    }
    if let Some(a) = &auth {
        req.push_str(&format!("Authorization: {a}\r\n"));
    }
    req.push_str("\r\n");
    trace.info(format_args!(
        "WebSocket upgrade: GET {path}{}",
        if info.subprotocols.is_empty() {
            String::new()
        } else {
            format!(" (subprotocol {})", info.subprotocols.join(", "))
        }
    ));
    trace.debug(|| {
        req.trim_end()
            .lines()
            .map(|l| {
                if l.starts_with("Authorization:") {
                    "> Authorization: [redacted]".to_string()
                } else {
                    format!("> {l}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    });
    inner
        .write_all(req.as_bytes())
        .and_then(|_| inner.flush())
        .map_err(|e| err!(Io, "sending the WebSocket upgrade: {e}"))?;

    // The response headers, and whatever follows them (the start of the first frame).
    inner
        .set_read_timeout(opts.connect_timeout)
        .map_err(|e| err!(Io, "{e}"))?;
    let mut buf = Vec::new();
    let end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > MAX_HANDSHAKE {
            bail_kind!(Protocol, "the WebSocket upgrade response is too long");
        }
        if !buf.is_empty() && !b"HTTP/".starts_with(&buf[..buf.len().min(5)]) {
            bail_kind!(
                Protocol,
                "the server didn't answer the WebSocket upgrade with HTTP (is this a WebSocket port?){}",
                sniff::hint(&buf)
            );
        }
        let mut tmp = [0u8; 2048];
        match inner.read(&mut tmp) {
            Ok(0) => bail_kind!(
                Connect,
                "the server closed the connection during the WebSocket upgrade{}",
                sniff::hint(&buf)
            ),
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                bail_kind!(
                    Timeout,
                    "no answer to the WebSocket upgrade within {} (connect-timeout)",
                    describe_timeout(opts.connect_timeout)
                )
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => bail_kind!(Io, "reading the WebSocket upgrade response: {e}"),
        }
    };
    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
    let rest = buf[end..].to_vec();
    trace.debug(|| {
        head.trim_end()
            .lines()
            .map(|l| format!("< {l}"))
            .collect::<Vec<_>>()
            .join("\n")
    });
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let mut parts = status_line.splitn(3, ' ');
    let _version = parts.next();
    let status: u16 = parts.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let reason = parts.next().unwrap_or("").trim();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let header = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    };
    let what = format!("HTTP {status} {reason}").trim_end().to_string();
    match status {
        101 => {}
        401 | 403 => bail_kind!(
            Auth,
            "the server refused the WebSocket upgrade ({what}): check ws-authorization"
        ),
        404 => bail_kind!(
            Config,
            "there's no WebSocket endpoint at {path} ({what}): check ws-path"
        ),
        300..=399 => bail_kind!(
            Connect,
            "the server redirects the WebSocket upgrade ({what}) to {}; pub doesn't follow redirects",
            header("location").unwrap_or("?")
        ),
        200 => bail_kind!(
            Protocol,
            "the server answered the WebSocket upgrade with {what}: {path} isn't a WebSocket endpoint"
        ),
        500..=599 => bail_kind!(Connect, "the server failed the WebSocket upgrade ({what})"),
        _ => bail_kind!(
            Protocol,
            "the server refused the WebSocket upgrade ({what})"
        ),
    }
    let has_token = |name: &str, token: &str| {
        header(name).is_some_and(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case(token)))
    };
    if !has_token("upgrade", "websocket") || !has_token("connection", "upgrade") {
        bail_kind!(
            Protocol,
            "the server's 101 response doesn't upgrade to WebSocket"
        );
    }
    if header("sec-websocket-accept") != Some(accept_key(&key).as_str()) {
        bail_kind!(
            Protocol,
            "the server's Sec-WebSocket-Accept is wrong (a proxy or server that doesn't speak WebSocket?)"
        );
    }
    if header("sec-websocket-extensions").is_some_and(|v| !v.is_empty()) {
        bail_kind!(
            Protocol,
            "the server turned on a WebSocket extension pub didn't ask for"
        );
    }
    match header("sec-websocket-protocol") {
        Some(p) if !info.subprotocols.iter().any(|s| s.eq_ignore_ascii_case(p)) => bail_kind!(
            Protocol,
            "the server chose WebSocket subprotocol '{p}'; pub offered {}",
            if info.subprotocols.is_empty() {
                "none".to_string()
            } else {
                info.subprotocols.join(", ")
            }
        ),
        Some(p) => trace.info(format_args!("WebSocket connected (subprotocol {p})")),
        None => trace.info(format_args!("WebSocket connected")),
    }
    Ok(Stream::Ws(Box::new(WsStream::new(
        inner, true, info.text, rest,
    ))))
}

// ---- the server side, for tests

/// An upgrade request as [`Bridge`] saw it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Handshake {
    pub path: String,
    pub host: String,
    pub subprotocols: Vec<String>,
    pub origin: Option<String>,
    pub authorization: Option<String>,
    /// Data frame types the client sent (`"text"` / `"binary"`), in order.
    pub frames: Vec<&'static str>,
}

#[derive(Debug, Clone, Default)]
pub struct BridgeOptions {
    /// Answer every upgrade with this status instead of 101.
    pub status: Option<u16>,
    /// Only this path is a WebSocket endpoint (404 for others).
    pub path: Option<String>,
    /// Send what the backend says as two frames (a fragmented message) with a ping between.
    pub fragment: bool,
}

/// A WebSocket front for a TCP server: each WebSocket connection gets its own connection to
/// `backend`, and bytes flow between them. The subprotocol chosen is the first one offered.
pub struct Bridge {
    pub addr: SocketAddr,
    seen: Arc<Mutex<Vec<Handshake>>>,
}

impl Bridge {
    pub fn start(backend: SocketAddr, opts: BridgeOptions) -> Bridge {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let s = seen.clone();
        std::thread::spawn(move || {
            for tcp in listener.incoming().flatten() {
                let (s, opts) = (s.clone(), opts.clone());
                std::thread::spawn(move || {
                    let _ = serve(tcp, backend, opts, s);
                });
            }
        });
        Bridge { addr, seen }
    }

    /// The upgrade requests received so far.
    pub fn handshakes(&self) -> Vec<Handshake> {
        self.seen.lock().unwrap().clone()
    }
}

fn serve(
    mut tcp: TcpStream,
    backend: SocketAddr,
    opts: BridgeOptions,
    seen: Arc<Mutex<Vec<Handshake>>>,
) -> io::Result<()> {
    let mut buf = Vec::new();
    let end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        let mut tmp = [0u8; 1024];
        match tcp.read(&mut tmp)? {
            0 => return Ok(()),
            n => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
    let mut lines = head.split("\r\n");
    let path = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .unwrap_or("")
        .to_string();
    let mut hs = Handshake {
        path: path.clone(),
        ..Default::default()
    };
    let mut key = String::new();
    for l in lines {
        let Some((k, v)) = l.split_once(':') else {
            continue;
        };
        let v = v.trim().to_string();
        match k.trim().to_ascii_lowercase().as_str() {
            "host" => hs.host = v,
            "sec-websocket-key" => key = v,
            "sec-websocket-protocol" => {
                hs.subprotocols = v.split(',').map(|p| p.trim().to_string()).collect()
            }
            "origin" => hs.origin = Some(v),
            "authorization" => hs.authorization = Some(v),
            _ => {}
        }
    }
    let index = {
        let mut s = seen.lock().unwrap();
        s.push(hs.clone());
        s.len() - 1
    };
    let refuse = opts
        .status
        .or_else(|| opts.path.as_ref().filter(|p| **p != path).map(|_| 404));
    if let Some(status) = refuse {
        tcp.write_all(
            format!("HTTP/1.1 {status} Refused\r\nContent-Length: 0\r\n\r\n").as_bytes(),
        )?;
        return Ok(());
    }
    let mut resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n",
        accept_key(&key)
    );
    if let Some(p) = hs.subprotocols.first() {
        resp.push_str(&format!("Sec-WebSocket-Protocol: {p}\r\n"));
    }
    resp.push_str("\r\n");
    tcp.write_all(resp.as_bytes())?;

    let back = TcpStream::connect(backend)?;
    let mut from_client = WsStream::new(
        Stream::Plain(tcp.try_clone()?),
        false,
        false,
        buf[end..].to_vec(),
    );
    let mut to_client = WsStream::new(Stream::Plain(tcp.try_clone()?), false, false, Vec::new());
    let mut back_read = back.try_clone()?;
    let pump = std::thread::spawn(move || -> io::Result<()> {
        let mut chunk = [0u8; 16 * 1024];
        loop {
            let n = back_read.read(&mut chunk)?;
            if n == 0 {
                let _ = to_client.send_frame(OP_CLOSE, true, &1000u16.to_be_bytes());
                return Ok(());
            }
            let data = &chunk[..n];
            if opts.fragment && n > 1 {
                let (a, b) = data.split_at(n / 2);
                to_client.send_frame(OP_BINARY, false, a)?;
                to_client.send_frame(OP_PING, true, b"hi")?;
                to_client.send_frame(OP_CONTINUATION, true, b)?;
            } else {
                to_client.send_frame(OP_BINARY, true, data)?;
            }
        }
    });
    let mut back_write = back;
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = match from_client.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        for op in from_client.started.drain(..) {
            seen.lock().unwrap()[index]
                .frames
                .push(if op == OP_TEXT { "text" } else { "binary" });
        }
        if back_write.write_all(&chunk[..n]).is_err() {
            break;
        }
    }
    let _ = back_write.shutdown(Shutdown::Both);
    let _ = tcp.shutdown(Shutdown::Both);
    let _ = pump.join();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc6455_accept_key() {
        assert_eq!(
            accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }

    #[test]
    fn frame_lengths_and_masking() {
        for n in [0usize, 5, 125, 126, 300, 65_535, 65_536, 70_000] {
            let payload: Vec<u8> = (0..n).map(|i| i as u8).collect();
            for mask in [None, Some([1, 2, 3, 4])] {
                let f = encode_frame(OP_BINARY, true, &payload, mask);
                let h = parse_head(&f).unwrap().unwrap();
                assert_eq!((h.len as usize, h.mask), (n, mask));
                let mut body = f[h.size..].to_vec();
                if let Some(k) = mask {
                    for (i, b) in body.iter_mut().enumerate() {
                        *b ^= k[i % 4];
                    }
                }
                assert_eq!(body, payload, "{n}");
                // Every prefix of a header is "not yet".
                for cut in 0..h.size {
                    assert!(parse_head(&f[..cut]).unwrap().is_none());
                }
            }
        }
        assert!(
            parse_head(&[0x80 | 0x40 | OP_BINARY, 0]).is_err(),
            "RSV bit"
        );
        assert!(parse_head(&[0x80 | 3, 0]).is_err(), "unknown opcode");
        assert!(parse_head(&[OP_PING, 0]).is_err(), "fragmented ping");
        assert!(
            parse_head(&[0x80 | OP_PING, 126, 0, 200]).is_err(),
            "long ping"
        );
    }

    #[test]
    fn close_reasons() {
        assert_eq!(
            close_text(&[0x03, 0xf0, b'b', b'y', b'e']),
            "1008 policy violation: bye"
        );
        assert_eq!(close_text(&[0x0f, 0xa0]), "4000");
        assert_eq!(close_text(&[]), "no code");
    }

    // ---- the upgrade, end to end through a Bridge to an echo server

    use crate::module::SchemeInfo;
    use crate::transport;

    const INFO: WsInfo = WsInfo {
        subprotocols: &["v12.stomp", "v11.stomp"],
        default_path: "/ws",
        text: true,
    };

    fn echo_server() -> SocketAddr {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap();
        std::thread::spawn(move || {
            for mut c in l.incoming().flatten() {
                std::thread::spawn(move || {
                    let mut b = [0u8; 4096];
                    while let Ok(n) = c.read(&mut b) {
                        if n == 0 || c.write_all(&b[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        addr
    }

    fn open(url: &str, info: WsInfo) -> Result<Stream> {
        let ep = Endpoint::parse(url).unwrap();
        let scheme = SchemeInfo {
            scheme: "stomp+ws",
            default_port: 80,
            tls: false,
            websocket: Some(info),
        };
        let opts = SocketOptions::from_endpoint(&ep)?;
        transport::connect(&ep, &scheme, &opts, &Trace::default())
    }

    fn fail(url: &str, info: WsInfo) -> anyhow::Error {
        match open(url, info) {
            Ok(_) => panic!("{url} connected"),
            Err(e) => e,
        }
    }

    fn read_n(s: &mut Stream, n: usize) -> Vec<u8> {
        s.set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut out = vec![0u8; n];
        s.read_exact(&mut out).unwrap();
        out
    }

    #[test]
    fn upgrade_and_echo() {
        for fragment in [false, true] {
            let bridge = Bridge::start(
                echo_server(),
                BridgeOptions {
                    fragment,
                    ..Default::default()
                },
            );
            let url = format!(
                "stomp://127.0.0.1:{}/q?ws-origin=https://app.example&ws-authorization=Bearer%20t0k",
                bridge.addr.port()
            );
            let mut s = open(&url, INFO).unwrap();
            assert!(s.is_websocket() && !s.is_tls());
            s.write_all(b"CONNECT\n\n\0").unwrap();
            s.flush().unwrap();
            assert_eq!(read_n(&mut s, 10), b"CONNECT\n\n\0");
            // Not UTF-8: a binary frame. Bigger than one read, and than a 16-bit length.
            let big: Vec<u8> = (0..70_000u32).map(|i| (i % 251) as u8 | 0x80).collect();
            s.write_all(&big).unwrap();
            s.flush().unwrap();
            assert_eq!(read_n(&mut s, big.len()), big, "fragment={fragment}");
            s.shutdown();

            let hs = &bridge.handshakes()[0];
            assert_eq!(hs.path, "/ws");
            assert_eq!(hs.host, format!("127.0.0.1:{}", bridge.addr.port()));
            assert_eq!(hs.subprotocols, ["v12.stomp", "v11.stomp"]);
            assert_eq!(hs.origin.as_deref(), Some("https://app.example"));
            assert_eq!(hs.authorization.as_deref(), Some("Bearer t0k"));
            assert_eq!(hs.frames, ["text", "binary"]);
        }
    }

    #[test]
    fn upgrade_failures_are_explained() {
        let backend = echo_server();
        let refused = |status| {
            let b = Bridge::start(
                backend,
                BridgeOptions {
                    status: Some(status),
                    ..Default::default()
                },
            );
            fail(&format!("stomp://127.0.0.1:{}", b.addr.port()), INFO)
        };
        let kind = |e: &anyhow::Error| crate::error::kind_of(e);
        let e = refused(404);
        assert!(e.to_string().contains("check ws-path"), "{e}");
        assert_eq!(kind(&e), Some(crate::ErrorKind::Config));
        assert_eq!(kind(&refused(401)), Some(crate::ErrorKind::Auth));
        assert_eq!(kind(&refused(503)), Some(crate::ErrorKind::Connect));
        assert!(
            refused(200)
                .to_string()
                .contains("isn't a WebSocket endpoint")
        );

        let b = Bridge::start(
            backend,
            BridgeOptions {
                path: Some("/mqtt".into()),
                ..Default::default()
            },
        );
        let port = b.addr.port();
        assert!(open(&format!("stomp://127.0.0.1:{port}?ws-path=/mqtt"), INFO).is_ok());
        assert!(open(&format!("stomp://127.0.0.1:{port}"), INFO).is_err());
        let e = fail(&format!("stomp://127.0.0.1:{port}?ws-path=mqtt"), INFO);
        assert_eq!(kind(&e), Some(crate::ErrorKind::Config));

        // A plain protocol port answers with its own bytes, not HTTP.
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let (mut c, _) = l.accept().unwrap();
            let mut b = [0u8; 512];
            let _ = c.read(&mut b);
            let _ = c.write_all(b"AMQP\x00\x01\x00\x00");
            std::thread::sleep(std::time::Duration::from_millis(200));
        });
        let e = fail(&format!("stomp://127.0.0.1:{port}"), INFO);
        assert!(e.to_string().contains("AMQP 1.0 port"), "{e}");
    }

    #[test]
    fn subprotocol_must_be_one_offered() {
        let b = Bridge::start(echo_server(), BridgeOptions::default());
        // The bridge picks the first offered; offering none but getting one is an error. Here
        // the bridge sees none offered and picks none: fine.
        let none = WsInfo {
            subprotocols: &[],
            default_path: "/",
            text: false,
        };
        assert!(open(&format!("stomp://127.0.0.1:{}", b.addr.port()), none).is_ok());
    }
}

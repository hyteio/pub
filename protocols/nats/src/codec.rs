//! NATS's wire protocol: text control lines (`PUB subject 5`), each ending in CRLF, some
//! followed by a payload of the stated size and another CRLF.
//!
//! One codec serves both sides: the client's session and the tests' mock server.

use pub_core::{Codec, Decoded, Result, bail_kind};

/// The longest control line accepted (the server's own default is 4 KiB).
pub const MAX_CONTROL_LINE: usize = 64 * 1024;

/// The header block that starts every HPUB/HMSG payload.
pub const HEADER_VERSION: &str = "NATS/1.0";

#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    /// Server greeting and updates: a JSON object.
    Info(String),
    /// Client handshake: a JSON object.
    Connect(String),
    Ping,
    Pong,
    Ok,
    Err(String),
    /// PUB or HPUB (client to server).
    Pub(Publish),
    /// MSG or HMSG (server to client).
    Msg(Delivery),
    Sub {
        subject: String,
        queue: Option<String>,
        sid: String,
    },
    Unsub {
        sid: String,
        max: Option<u64>,
    },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Publish {
    pub subject: String,
    pub reply: Option<String>,
    /// The raw header block (`NATS/1.0\r\n...\r\n\r\n`), when there are headers.
    pub headers: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Delivery {
    pub subject: String,
    pub sid: String,
    pub reply: Option<String>,
    pub headers: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl Frame {
    pub fn name(&self) -> &'static str {
        match self {
            Frame::Info(_) => "INFO",
            Frame::Connect(_) => "CONNECT",
            Frame::Ping => "PING",
            Frame::Pong => "PONG",
            Frame::Ok => "+OK",
            Frame::Err(_) => "-ERR",
            Frame::Pub(p) if p.headers.is_some() => "HPUB",
            Frame::Pub(_) => "PUB",
            Frame::Msg(m) if m.headers.is_some() => "HMSG",
            Frame::Msg(_) => "MSG",
            Frame::Sub { .. } => "SUB",
            Frame::Unsub { .. } => "UNSUB",
        }
    }
}

pub struct NatsCodec {
    /// Largest payload (headers included) accepted from the peer.
    pub max_frame: usize,
}

impl Default for NatsCodec {
    fn default() -> Self {
        NatsCodec {
            max_frame: pub_core::limits::DEFAULT_MAX_FRAME_SIZE,
        }
    }
}

/// Subjects, queue groups, sids and reply subjects are single tokens.
fn check_token(what: &str, t: &str) -> Result<()> {
    if t.is_empty() || t.chars().any(|c| c.is_whitespace() || c.is_control()) {
        bail_kind!(
            Usage,
            "NATS {what} '{}' must be non-empty, without spaces or control characters",
            t.escape_debug()
        );
    }
    Ok(())
}

impl Codec for NatsCodec {
    type Frame = Frame;

    fn encode(&mut self, frame: &Frame, out: &mut Vec<u8>) -> Result<()> {
        let mut line = |l: &str| {
            out.extend_from_slice(l.as_bytes());
            out.extend_from_slice(b"\r\n");
        };
        match frame {
            Frame::Info(json) => line(&format!("INFO {json}")),
            Frame::Connect(json) => line(&format!("CONNECT {json}")),
            Frame::Ping => line("PING"),
            Frame::Pong => line("PONG"),
            Frame::Ok => line("+OK"),
            Frame::Err(e) => line(&format!("-ERR '{e}'")),
            Frame::Sub {
                subject,
                queue,
                sid,
            } => {
                check_token("subject", subject)?;
                check_token("sid", sid)?;
                match queue {
                    Some(q) => {
                        check_token("queue group", q)?;
                        line(&format!("SUB {subject} {q} {sid}"))
                    }
                    None => line(&format!("SUB {subject} {sid}")),
                }
            }
            Frame::Unsub { sid, max } => match max {
                Some(n) => line(&format!("UNSUB {sid} {n}")),
                None => line(&format!("UNSUB {sid}")),
            },
            Frame::Pub(p) => {
                check_token("subject", &p.subject)?;
                let reply = match &p.reply {
                    Some(r) => {
                        check_token("reply subject", r)?;
                        format!(" {r}")
                    }
                    None => String::new(),
                };
                let total = p.headers.as_ref().map_or(0, Vec::len) + p.payload.len();
                match &p.headers {
                    Some(h) => line(&format!("HPUB {}{reply} {} {total}", p.subject, h.len())),
                    None => line(&format!("PUB {}{reply} {total}", p.subject)),
                }
                if let Some(h) = &p.headers {
                    out.extend_from_slice(h);
                }
                out.extend_from_slice(&p.payload);
                out.extend_from_slice(b"\r\n");
            }
            Frame::Msg(m) => {
                let reply = m
                    .reply
                    .as_ref()
                    .map(|r| format!(" {r}"))
                    .unwrap_or_default();
                let total = m.headers.as_ref().map_or(0, Vec::len) + m.payload.len();
                match &m.headers {
                    Some(h) => line(&format!(
                        "HMSG {} {}{reply} {} {total}",
                        m.subject,
                        m.sid,
                        h.len()
                    )),
                    None => line(&format!("MSG {} {}{reply} {total}", m.subject, m.sid)),
                }
                if let Some(h) = &m.headers {
                    out.extend_from_slice(h);
                }
                out.extend_from_slice(&m.payload);
                out.extend_from_slice(b"\r\n");
            }
        }
        Ok(())
    }

    fn decode(&mut self, buf: &[u8]) -> Result<Decoded<Frame>> {
        let Some(eol) = buf.windows(2).position(|w| w == b"\r\n") else {
            if buf.len() > MAX_CONTROL_LINE {
                bail_kind!(
                    Protocol,
                    "NATS control line longer than {MAX_CONTROL_LINE} bytes"
                );
            }
            return Ok(Decoded::NeedMore);
        };
        let line = std::str::from_utf8(&buf[..eol])
            .map_err(|_| pub_core::err!(Protocol, "NATS control line isn't UTF-8"))?;
        let after = eol + 2;
        let (op, rest) = line.split_once([' ', '\t']).unwrap_or((line, ""));
        let rest = rest.trim();
        let args: Vec<&str> = rest.split_whitespace().collect();
        let simple = |f| Ok(Decoded::Frame(f, after));
        match op.to_ascii_uppercase().as_str() {
            "INFO" => simple(Frame::Info(rest.to_string())),
            "CONNECT" => simple(Frame::Connect(rest.to_string())),
            "PING" => simple(Frame::Ping),
            "PONG" => simple(Frame::Pong),
            "+OK" => simple(Frame::Ok),
            "-ERR" => simple(Frame::Err(rest.trim_matches('\'').to_string())),
            "SUB" => match args.as_slice() {
                [subject, sid] => simple(Frame::Sub {
                    subject: subject.to_string(),
                    queue: None,
                    sid: sid.to_string(),
                }),
                [subject, queue, sid] => simple(Frame::Sub {
                    subject: subject.to_string(),
                    queue: Some(queue.to_string()),
                    sid: sid.to_string(),
                }),
                _ => bail_kind!(Protocol, "malformed NATS SUB: {line}"),
            },
            "UNSUB" => match args.as_slice() {
                [sid] => simple(Frame::Unsub {
                    sid: sid.to_string(),
                    max: None,
                }),
                [sid, max] => simple(Frame::Unsub {
                    sid: sid.to_string(),
                    max: Some(number(max, line)?),
                }),
                _ => bail_kind!(Protocol, "malformed NATS UNSUB: {line}"),
            },
            "MSG" | "HMSG" | "PUB" | "HPUB" => {
                let op = op.to_ascii_uppercase();
                let with_headers = op.starts_with('H');
                let delivery = op.ends_with("MSG");
                // subject [sid] [reply] [header size] total size
                let fixed = 1 + usize::from(delivery) + 1 + usize::from(with_headers);
                if args.len() != fixed && args.len() != fixed + 1 {
                    bail_kind!(Protocol, "malformed NATS {op}: {line}");
                }
                let has_reply = args.len() == fixed + 1;
                let total = number(args[args.len() - 1], line)? as usize;
                let header_len = if with_headers {
                    number(args[args.len() - 2], line)? as usize
                } else {
                    0
                };
                if header_len > total {
                    bail_kind!(Protocol, "NATS {op} header size exceeds the total: {line}");
                }
                if total > self.max_frame {
                    bail_kind!(
                        Protocol,
                        "NATS {op} of {total} bytes exceeds max-frame-size ({})",
                        self.max_frame
                    );
                }
                let end = after + total;
                if buf.len() < end + 2 {
                    return Ok(Decoded::NeedMore);
                }
                if &buf[end..end + 2] != b"\r\n" {
                    bail_kind!(Protocol, "NATS {op} payload isn't followed by CRLF");
                }
                let body = &buf[after..end];
                let headers = with_headers.then(|| body[..header_len].to_vec());
                let payload = body[header_len..].to_vec();
                let subject = args[0].to_string();
                let frame = if delivery {
                    Frame::Msg(Delivery {
                        subject,
                        sid: args[1].to_string(),
                        reply: has_reply.then(|| args[2].to_string()),
                        headers,
                        payload,
                    })
                } else {
                    Frame::Pub(Publish {
                        subject,
                        reply: has_reply.then(|| args[1].to_string()),
                        headers,
                        payload,
                    })
                };
                Ok(Decoded::Frame(frame, end + 2))
            }
            _ => bail_kind!(
                Protocol,
                "unknown NATS operation '{}'",
                op.chars().take(32).collect::<String>().escape_debug()
            ),
        }
    }
}

fn number(s: &str, line: &str) -> Result<u64> {
    s.parse()
        .map_err(|_| pub_core::err!(Protocol, "bad number '{s}' in NATS line: {line}"))
}

/// NATS headers in order; a name may repeat.
pub type Headers = Vec<(String, String)>;

/// The header block for `headers` (`NATS/1.0`, `Name: value` lines, a blank line).
pub fn encode_headers(headers: &[(String, String)]) -> Result<Vec<u8>> {
    let mut out = format!("{HEADER_VERSION}\r\n");
    for (k, v) in headers {
        if k.is_empty()
            || k.chars()
                .any(|c| c == ':' || c.is_whitespace() || c.is_control())
        {
            bail_kind!(
                Usage,
                "'{}' can't be a NATS header name (no spaces, colons or control characters)",
                k.escape_debug()
            );
        }
        if v.contains(['\r', '\n']) {
            bail_kind!(Usage, "NATS header '{k}' can't contain line breaks");
        }
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    Ok(out.into_bytes())
}

/// A decoded header block: the status (`503 No Responders`), if any, and the headers in order.
pub fn decode_headers(block: &[u8]) -> Result<(Option<String>, Headers)> {
    let text = String::from_utf8_lossy(block);
    let mut lines = text.split("\r\n");
    let first = lines.next().unwrap_or_default();
    let Some(status) = first.strip_prefix(HEADER_VERSION) else {
        bail_kind!(
            Protocol,
            "NATS header block doesn't start with {HEADER_VERSION}"
        );
    };
    let status = Some(status.trim().to_string()).filter(|s| !s.is_empty());
    let mut headers = Vec::new();
    for l in lines.filter(|l| !l.is_empty()) {
        match l.split_once(':') {
            Some((k, v)) => headers.push((k.trim().to_string(), v.trim().to_string())),
            None => bail_kind!(
                Protocol,
                "malformed NATS header line '{}'",
                l.escape_debug()
            ),
        }
    }
    Ok((status, headers))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(f: Frame) -> Frame {
        let mut c = NatsCodec::default();
        let mut out = Vec::new();
        c.encode(&f, &mut out).unwrap();
        match c.decode(&out).unwrap() {
            Decoded::Frame(g, n) => {
                assert_eq!(n, out.len());
                g
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn frames_round_trip() {
        let headers = encode_headers(&[("Nats-Msg-Id".into(), "m1".into())]).unwrap();
        for f in [
            Frame::Info(r#"{"server_id":"x","max_payload":1048576}"#.into()),
            Frame::Connect(r#"{"verbose":false}"#.into()),
            Frame::Ping,
            Frame::Pong,
            Frame::Ok,
            Frame::Err("Authorization Violation".into()),
            Frame::Sub {
                subject: "orders.>".into(),
                queue: Some("workers".into()),
                sid: "1".into(),
            },
            Frame::Unsub {
                sid: "1".into(),
                max: Some(5),
            },
            Frame::Pub(Publish {
                subject: "orders.new".into(),
                reply: Some("_INBOX.a".into()),
                headers: Some(headers.clone()),
                payload: b"hi\r\nthere".to_vec(),
            }),
            Frame::Msg(Delivery {
                subject: "orders.new".into(),
                sid: "1".into(),
                reply: None,
                headers: None,
                payload: Vec::new(),
            }),
            Frame::Msg(Delivery {
                subject: "orders.new".into(),
                sid: "1".into(),
                reply: Some("r".into()),
                headers: Some(headers),
                payload: b"x".to_vec(),
            }),
        ] {
            assert_eq!(round_trip(f.clone()), f);
        }
    }

    #[test]
    fn partial_frames_wait_and_bad_ones_fail() {
        let mut c = NatsCodec::default();
        assert_eq!(c.decode(b"MSG a 1 5\r\nhel").unwrap(), Decoded::NeedMore);
        assert_eq!(c.decode(b"PIN").unwrap(), Decoded::NeedMore);
        assert!(c.decode(b"MSG a 1 5\r\nhelloXX").is_err());
        assert!(c.decode(b"BOGUS x\r\n").is_err());
        assert!(
            c.decode(b"HMSG a 1 9 5\r\n").is_err(),
            "header size over total"
        );
        c.max_frame = 4;
        assert!(c.decode(b"MSG a 1 5\r\n").is_err());
        assert!(c.decode(&vec![b'x'; MAX_CONTROL_LINE + 1]).is_err());
    }

    #[test]
    fn subjects_are_single_tokens() {
        let mut out = Vec::new();
        let bad = Frame::Pub(Publish {
            subject: "a b".into(),
            ..Default::default()
        });
        assert!(NatsCodec::default().encode(&bad, &mut out).is_err());
    }

    #[test]
    fn header_blocks() {
        let block = encode_headers(&[("A".into(), "1".into()), ("A".into(), "2".into())]).unwrap();
        assert_eq!(block, b"NATS/1.0\r\nA: 1\r\nA: 2\r\n\r\n");
        assert_eq!(
            decode_headers(&block).unwrap(),
            (
                None,
                vec![("A".into(), "1".into()), ("A".into(), "2".into())]
            )
        );
        assert_eq!(
            decode_headers(b"NATS/1.0 503\r\n\r\n")
                .unwrap()
                .0
                .as_deref(),
            Some("503")
        );
        assert!(encode_headers(&[("bad name".into(), "x".into())]).is_err());
        assert!(encode_headers(&[("k".into(), "x\r\ny".into())]).is_err());
        assert!(decode_headers(b"HTTP/1.1\r\n\r\n").is_err());
    }
}

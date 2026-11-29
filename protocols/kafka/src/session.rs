//! A Kafka producer conversation.
//!
//! Connect to a bootstrap server (or the first that accepts, from a list), check its API versions
//! (pub needs Kafka 4.0+), log in with SASL when there are credentials, then per send: look up the
//! topic's partitions (Metadata), pick one (the `partition` setting, the key's murmur2 hash as
//! Java does, or one at random per topic), connect to that partition's leader (often another
//! broker; each connection logs in too) and Produce one record batch. A leader that moved gets one
//! metadata refresh and retry.
//!
//! SASL `auto` tries SCRAM-SHA-512, and on UNSUPPORTED_SASL_MECHANISM reconnects with the best
//! the broker offers: SCRAM-SHA-512, SCRAM-SHA-256, then PLAIN, but PLAIN only over TLS (it sends
//! the password as it is) unless `sasl-mechanism = PLAIN` asks for it.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use pub_core::{
    Connection, Context, Destination, Endpoint, Field, Message, Result, SchemeInfo, Session, Trace,
    bail_kind, err,
};

use crate::protocol::{
    self, API_METADATA, API_PRODUCE, API_SASL_AUTHENTICATE, API_SASL_HANDSHAKE, ApiVersions,
    Broker, KafkaCodec, Metadata, Request, Response, TopicMetadata,
};
use crate::records::{self, Compression, Record};
use crate::sasl::{self, Mechanism, ScramClient};

/// Waiting for a topic's leader to be elected (a topic just created): tries and pause.
const LEADER_RETRIES: usize = 5;
const LEADER_PAUSE: Duration = Duration::from_millis(300);

struct Link {
    conn: Connection<KafkaCodec>,
    next_correlation: i32,
}

impl Link {
    fn call(
        &mut self,
        req: &Request,
        client_id: &str,
        deadline: Option<Instant>,
    ) -> Result<Response> {
        self.next_correlation += 1;
        let id = self.next_correlation;
        self.conn.send(&req.encode(id, client_id))?;
        let what = protocol::api_name(req.api());
        loop {
            let frame = self.conn.recv_reply_until(deadline, what)?;
            let (got, resp) = Response::decode(&frame, req.api())?;
            if got == id {
                return Ok(resp);
            }
            // A late answer to an earlier request (acks=0 sends get none): skip it.
        }
    }
}

pub struct KafkaSession {
    ep: Endpoint,
    scheme: SchemeInfo,
    trace: Trace,
    client_id: String,
    /// Always set once connected (an Option only so login can take it by value).
    bootstrap: Option<Link>,
    /// Connections to partition leaders, by node id.
    leaders: HashMap<i32, Link>,
    apis: ApiVersions,
    metadata: Metadata,
    topics: HashMap<String, TopicMetadata>,
    /// The partition used for keyless messages, per topic.
    sticky: HashMap<String, i32>,
    mechanism: Option<Mechanism>,
    acks: i16,
    timeout: Duration,
    compression: Compression,
    tls: bool,
}

fn parse_acks(v: &str) -> Result<i16> {
    match v {
        "all" | "-1" => Ok(-1),
        "1" => Ok(1),
        "0" => Ok(0),
        other => bail_kind!(Config, "acks must be all, 1 or 0, got '{other}'"),
    }
}

impl KafkaSession {
    pub fn connect(ep: &Endpoint, ctx: &Context) -> Result<Self> {
        let mut trace = ctx.trace.clone();
        if let Some(p) = &ep.password {
            trace = trace.redacting(p);
        }
        let timeout = ep
            .prop_duration("request-timeout")?
            .unwrap_or(Duration::from_secs(30));
        let compression = match ep.prop("compression").unwrap_or("none") {
            "none" => Compression::None,
            "gzip" => Compression::Gzip,
            other => bail_kind!(
                Unsupported,
                "compression '{other}' isn't supported (none or gzip)"
            ),
        };
        let client_id = ep.prop("client-id").unwrap_or("pub").to_string();
        let mut conn = Connection::open(ep, &ctx.scheme, trace.clone(), KafkaCodec::default())?;
        conn.codec.max_frame = conn.limits().max_frame_size;
        let tls = conn.stream().is_tls();
        let mut bootstrap = Link {
            conn,
            next_correlation: 0,
        };
        let deadline = bootstrap.conn.reply_deadline();
        let apis = match bootstrap.call(&Request::ApiVersions, &client_id, deadline)? {
            Response::ApiVersions(v) => v,
            _ => bail_kind!(Protocol, "expected an ApiVersions response"),
        };
        if apis.error != protocol::NONE {
            if apis.error == protocol::UNSUPPORTED_VERSION {
                bail_kind!(Unsupported, "pub needs Kafka 4.0 or newer");
            }
            return Err(protocol::error(apis.error, "ApiVersions", None));
        }
        for api in protocol::REQUIRED {
            check_version(&apis, *api)?;
        }
        let mut session = KafkaSession {
            ep: ep.clone(),
            scheme: ctx.scheme,
            trace,
            client_id,
            bootstrap: None,
            leaders: HashMap::new(),
            apis,
            metadata: Metadata::default(),
            topics: HashMap::new(),
            sticky: HashMap::new(),
            mechanism: None,
            acks: parse_acks(ep.prop("acks").unwrap_or("all"))?,
            timeout,
            compression,
            tls,
        };
        session.bootstrap = Some(if session.ep.username.is_some() {
            session.login(bootstrap)?
        } else {
            bootstrap
        });
        session.metadata = session.fetch_metadata(None)?;
        session.trace.info(format_args!(
            "Kafka cluster {} ({} broker{}){}",
            session.metadata.cluster_id.as_deref().unwrap_or("?"),
            session.metadata.brokers.len(),
            if session.metadata.brokers.len() == 1 {
                ""
            } else {
                "s"
            },
            session
                .mechanism
                .map(|m| format!(", SASL {}", m.name()))
                .unwrap_or_default()
        ));
        Ok(session)
    }

    fn deadline(&self) -> Option<Instant> {
        Some(Instant::now() + self.timeout + Duration::from_secs(5))
    }

    /// Log in on `link`. `auto` may need a new connection when the broker doesn't offer the
    /// mechanism tried first.
    fn login(&mut self, link: Link) -> Result<Link> {
        let (Some(user), Some(password)) = (self.ep.username.clone(), self.ep.password.clone())
        else {
            bail_kind!(
                Config,
                "Kafka SASL needs a password too (in the URL, -u user, or password-file)"
            );
        };
        check_version(&self.apis, API_SASL_HANDSHAKE)?;
        check_version(&self.apis, API_SASL_AUTHENTICATE)?;
        let setting = self.ep.prop("sasl-mechanism").unwrap_or("auto");
        let explicit = Mechanism::parse(setting);
        if explicit.is_none() && !setting.eq_ignore_ascii_case("auto") {
            bail_kind!(
                Config,
                "sasl-mechanism must be auto, PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512"
            );
        }
        let first = self
            .mechanism
            .or(explicit)
            .unwrap_or(Mechanism::ScramSha512);
        let mut link = link;
        match self.authenticate(&mut link, first, &user, &password)? {
            None => {
                self.mechanism = Some(first);
                Ok(link)
            }
            Some(offered) if explicit.is_none() && self.mechanism.is_none() => {
                let best = [Mechanism::ScramSha512, Mechanism::ScramSha256, Mechanism::Plain]
                    .into_iter()
                    .find(|m| offered.iter().any(|o| o.eq_ignore_ascii_case(m.name())))
                    .ok_or_else(|| {
                        err!(
                            Unsupported,
                            "the broker offers SASL {}; pub supports PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512",
                            offered.join(", ")
                        )
                    })?;
                if best == Mechanism::Plain && !self.tls {
                    bail_kind!(
                        Config,
                        "the broker only offers SASL PLAIN, which would send the password unencrypted: use kafkas:// (TLS), or set sasl-mechanism = PLAIN to send it anyway"
                    );
                }
                // The broker closes the connection after refusing a mechanism.
                link.conn.shutdown();
                let mut link = self.reconnect(&self.ep.clone())?;
                match self.authenticate(&mut link, best, &user, &password)? {
                    None => {
                        self.mechanism = Some(best);
                        Ok(link)
                    }
                    Some(_) => bail_kind!(Auth, "the broker refused SASL {}", best.name()),
                }
            }
            Some(offered) => bail_kind!(
                Unsupported,
                "the broker doesn't offer SASL {} (it offers {})",
                first.name(),
                offered.join(", ")
            ),
        }
    }

    /// One SASL exchange: `Some(offered)` when the broker doesn't support `m`.
    fn authenticate(
        &self,
        link: &mut Link,
        m: Mechanism,
        user: &str,
        password: &str,
    ) -> Result<Option<Vec<String>>> {
        let deadline = link.conn.reply_deadline();
        match link.call(
            &Request::SaslHandshake(m.name().into()),
            &self.client_id,
            deadline,
        )? {
            Response::SaslHandshake { error: 0, .. } => {}
            Response::SaslHandshake {
                error: protocol::UNSUPPORTED_SASL_MECHANISM,
                mechanisms,
            } => return Ok(Some(mechanisms)),
            Response::SaslHandshake { error, .. } => {
                return Err(protocol::error(error, "SASL handshake", None));
            }
            _ => bail_kind!(Protocol, "expected a SaslHandshake response"),
        }
        let mut step = |bytes: Vec<u8>| -> Result<Vec<u8>> {
            let deadline = link.conn.reply_deadline();
            match link.call(&Request::SaslAuthenticate(bytes), &self.client_id, deadline)? {
                Response::SaslAuthenticate {
                    error: 0, bytes, ..
                } => Ok(bytes),
                Response::SaslAuthenticate { error, message, .. } => Err(err!(
                    Auth,
                    "login refused ({}): {}",
                    m.name(),
                    message.unwrap_or_else(|| format!("Kafka error {error}"))
                )),
                _ => bail_kind!(Protocol, "expected a SaslAuthenticate response"),
            }
        };
        match m {
            Mechanism::Plain => {
                step(sasl::plain(user, password))?;
            }
            _ => {
                let mut scram = ScramClient::new(m, user, password, sasl::nonce()?);
                let server_first = step(scram.first())?;
                let last = scram.respond(&server_first)?;
                let server_final = step(last)?;
                scram.verify(&server_final)?;
            }
        }
        Ok(None)
    }

    /// A new connection to `ep`'s server (with this session's settings), not yet logged in.
    fn reconnect(&self, ep: &Endpoint) -> Result<Link> {
        let mut conn =
            Connection::open(ep, &self.scheme, self.trace.clone(), KafkaCodec::default())?;
        conn.codec.max_frame = conn.limits().max_frame_size;
        Ok(Link {
            conn,
            next_correlation: 0,
        })
    }

    fn boot(&mut self) -> &mut Link {
        self.bootstrap.as_mut().expect("connected")
    }

    fn fetch_metadata(&mut self, topic: Option<&str>) -> Result<Metadata> {
        let req = Request::Metadata(topic.map(|t| vec![t.to_string()]));
        let client_id = self.client_id.clone();
        let link = self.boot();
        let deadline = link.conn.reply_deadline();
        match link.call(&req, &client_id, deadline)? {
            Response::Metadata(m) => Ok(m),
            _ => bail_kind!(Protocol, "expected a Metadata response"),
        }
    }

    /// The topic's metadata, waiting briefly for a leader when one is being elected.
    fn topic(&mut self, name: &str, refresh: bool) -> Result<TopicMetadata> {
        if !refresh && let Some(t) = self.topics.get(name) {
            return Ok(t.clone());
        }
        for attempt in 0..LEADER_RETRIES {
            let m = self.fetch_metadata(Some(name))?;
            for b in &m.brokers {
                if !self.metadata.brokers.contains(b) {
                    self.metadata.brokers.push(b.clone());
                }
            }
            let Some(t) = m.topics.into_iter().find(|t| t.name == name) else {
                bail_kind!(
                    Protocol,
                    "the broker's metadata doesn't mention topic {name}"
                );
            };
            match t.error {
                protocol::NONE => {
                    if t.partitions.is_empty() {
                        bail_kind!(Protocol, "topic {name} has no partitions");
                    }
                    if t.partitions.iter().all(|p| p.leader >= 0) {
                        self.topics.insert(name.to_string(), t.clone());
                        return Ok(t);
                    }
                }
                protocol::LEADER_NOT_AVAILABLE => {}
                protocol::UNKNOWN_TOPIC_OR_PARTITION => bail_kind!(
                    Usage,
                    "topic {name} doesn't exist (pub doesn't create topics; create it first)"
                ),
                code => return Err(protocol::error(code, &format!("topic {name}"), None)),
            }
            if attempt + 1 < LEADER_RETRIES {
                std::thread::sleep(LEADER_PAUSE);
            }
        }
        bail_kind!(Timeout, "topic {name} has no leader yet")
    }

    fn partition_for(&mut self, topic: &TopicMetadata, key: Option<&[u8]>) -> Result<i32> {
        let n = topic.partitions.len();
        if let Some(p) = self.ep.prop("partition") {
            let p: i32 = p
                .parse()
                .map_err(|_| err!(Config, "partition must be a number, got '{p}'"))?;
            if !topic.partitions.iter().any(|x| x.index == p) {
                bail_kind!(
                    Usage,
                    "topic {} has partitions 0 to {}; there's no partition {p}",
                    topic.name,
                    n - 1
                );
            }
            return Ok(p);
        }
        if let Some(k) = key {
            return Ok(records::partition_for_key(k, n) as i32);
        }
        let pick = *self
            .sticky
            .entry(topic.name.clone())
            .or_insert_with(|| random_below(n) as i32);
        Ok(pick)
    }

    fn broker(&self, node: i32) -> Result<Broker> {
        self.metadata
            .brokers
            .iter()
            .find(|b| b.node_id == node)
            .cloned()
            .ok_or_else(|| err!(Protocol, "the cluster's metadata has no broker {node}"))
    }

    /// The connection to broker `node`: the bootstrap one if it's the same server.
    fn link(&mut self, node: i32) -> Result<&mut Link> {
        let b = self.broker(node)?;
        let same_as_bootstrap = b.host.eq_ignore_ascii_case(&self.ep.host)
            && b.port as u16 == self.ep.port.unwrap_or(self.scheme.default_port);
        if same_as_bootstrap {
            return Ok(self.boot());
        }
        if !self.leaders.contains_key(&node) {
            let mut ep = self.ep.clone();
            ep.host = b.host.clone();
            ep.port = Some(b.port as u16);
            ep.servers = vec![pub_core::endpoint::Server {
                host: b.host.clone(),
                port: Some(b.port as u16),
            }];
            self.trace.info(format_args!(
                "Connecting to broker {node} ({}:{})",
                b.host, b.port
            ));
            let link = self.reconnect(&ep).map_err(|e| {
                err!(
                    Connect,
                    "{e:#}: broker {node} advertises itself as {}:{}, which pub can't reach from here (check the broker's advertised.listeners)",
                    b.host,
                    b.port
                )
            })?;
            let link = if self.ep.username.is_some() {
                self.login(link)?
            } else {
                link
            };
            self.leaders.insert(node, link);
        }
        Ok(self.leaders.get_mut(&node).unwrap())
    }

    fn produce(&mut self, topic: &str, record: Record) -> Result<()> {
        let mut t = self.topic(topic, false)?;
        let partition = self.partition_for(&t, record.key.as_deref())?;
        let batch = records::encode_batch(std::slice::from_ref(&record), self.compression)?;
        for attempt in 0..2 {
            let leader = t
                .partitions
                .iter()
                .find(|p| p.index == partition)
                .map(|p| p.leader)
                .unwrap_or(-1);
            let req = Request::Produce {
                acks: self.acks,
                timeout_ms: self.timeout.as_millis().min(i32::MAX as u128) as i32,
                topic: topic.to_string(),
                partition,
                records: batch.clone(),
            };
            let client_id = self.client_id.clone();
            let acks = self.acks;
            let deadline = self.deadline();
            let link = self.link(leader)?;
            if acks == 0 {
                link.next_correlation += 1;
                let id = link.next_correlation;
                link.conn.send(&req.encode(id, &client_id))?;
                self.trace.info(format_args!(
                    "sent to {topic} partition {partition} (acks=0)"
                ));
                return Ok(());
            }
            let produced = match link.call(&req, &client_id, deadline)? {
                Response::Produce(p) => p,
                _ => bail_kind!(Protocol, "expected a Produce response"),
            };
            match produced.error {
                protocol::NONE => {
                    self.trace.info(format_args!(
                        "sent to {topic} partition {partition} at offset {}",
                        produced.base_offset
                    ));
                    return Ok(());
                }
                protocol::NOT_LEADER_OR_FOLLOWER | protocol::LEADER_NOT_AVAILABLE
                    if attempt == 0 =>
                {
                    self.trace.info(format_args!(
                        "the leader moved; refreshing {topic}'s metadata"
                    ));
                    t = self.topic(topic, true)?;
                }
                code => {
                    return Err(protocol::error(
                        code,
                        &format!("send to {topic} partition {partition}"),
                        produced.message.as_deref(),
                    ));
                }
            }
        }
        bail_kind!(
            Protocol,
            "partition {partition} of {topic} kept changing leader"
        )
    }
}

fn check_version(apis: &ApiVersions, api: i16) -> Result<()> {
    let want = protocol::version_of(api);
    match apis.apis.iter().find(|(k, _, _)| *k == api) {
        Some((_, min, max)) if (*min..=*max).contains(&want) => Ok(()),
        _ => bail_kind!(
            Unsupported,
            "pub needs Kafka 4.0 or newer: the broker doesn't support {} v{want}",
            protocol::api_name(api)
        ),
    }
}

fn random_below(n: usize) -> usize {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(pub_core::now_millis() as u64);
    (h.finish() % n.max(1) as u64) as usize
}

/// Fields carried as headers named as pub names them (Kafka has no equivalents; a Kafka receive
/// can map them back).
pub const HEADER_FIELDS: &[Field] = &[
    Field::ContentType,
    Field::CorrelationId,
    Field::ReplyTo,
    Field::Type,
    Field::GroupSeq,
];

/// The record for a message: key (field, setting, or group-id), value, headers.
pub fn record_for(ep: &Endpoint, msg: &Message, trace: &Trace) -> Result<Record> {
    let map_group = ep.prop_bool("map-group-id-to-key", true)?;
    let group = msg.field(Field::GroupId).filter(|_| map_group);
    let key = msg
        .field(Field::Key)
        .or(ep.prop("record-key"))
        .or(group)
        .map(|k| k.as_bytes().to_vec());
    if let (Some(g), Some(k)) = (group, msg.field(Field::Key).or(ep.prop("record-key")))
        && g != k
    {
        trace.warn(format_args!(
            "the message has key '{k}' and group-id '{g}': Kafka carries only the key"
        ));
    }
    let mut headers: Vec<(String, Option<Vec<u8>>)> = Vec::new();
    for f in HEADER_FIELDS {
        if let Some(v) = msg.field(*f) {
            headers.push((f.name().to_string(), Some(v.as_bytes().to_vec())));
        }
    }
    headers.extend(
        msg.properties
            .iter()
            .map(|p| (p.name.clone(), Some(p.value.to_string().into_bytes()))),
    );
    headers.extend(
        msg.protocol
            .iter()
            .map(|(k, v)| (k.clone(), Some(v.as_bytes().to_vec()))),
    );
    Ok(Record {
        key,
        value: Some(msg.body.clone()),
        headers,
        timestamp: pub_core::now_millis(),
    })
}

impl Session for KafkaSession {
    fn info(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        if let Some(c) = &self.metadata.cluster_id {
            out.push(("cluster_id".into(), c.clone()));
        }
        out.push(("controller".into(), self.metadata.controller.to_string()));
        let brokers: Vec<String> = self
            .metadata
            .brokers
            .iter()
            .map(|b| format!("{}={}:{}", b.node_id, b.host, b.port))
            .collect();
        out.push(("brokers".into(), brokers.join(", ")));
        if let Some((_, min, max)) = self.apis.apis.iter().find(|a| a.0 == API_PRODUCE) {
            out.push(("produce_versions".into(), format!("{min}-{max}")));
        }
        if let Some((_, min, max)) = self.apis.apis.iter().find(|a| a.0 == API_METADATA) {
            out.push(("metadata_versions".into(), format!("{min}-{max}")));
        }
        out.push(("tls".into(), self.tls.to_string()));
        if let Some(m) = self.mechanism {
            out.push(("sasl".into(), m.name().into()));
        }
        out
    }

    fn send(&mut self, destination: &Destination, msg: &Message) -> Result<()> {
        let topic = destination.name.as_str();
        check_topic(topic)?;
        let record = record_for(&self.ep, msg, &self.trace)?;
        self.produce(topic, record)
    }

    fn close(&mut self) -> Result<()> {
        for link in self.leaders.values_mut() {
            link.conn.shutdown();
        }
        if let Some(b) = &mut self.bootstrap {
            b.conn.shutdown();
        }
        Ok(())
    }
}

/// Kafka topic names: 1-249 of `a-z A-Z 0-9 . _ -`, not `.` or `..`.
pub fn check_topic(topic: &str) -> Result<()> {
    if topic.is_empty() {
        bail_kind!(
            Usage,
            "no topic: give it as the URL path (kafka://broker:9092/orders) or --dest"
        );
    }
    if topic.len() > 249
        || topic == "."
        || topic == ".."
        || !topic
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        bail_kind!(
            Usage,
            "'{topic}' isn't a valid Kafka topic (1-249 of a-z A-Z 0-9 . _ -)"
        );
    }
    Ok(())
}

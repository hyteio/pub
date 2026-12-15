//! A Kafka client conversation: producing, and reading partitions without a consumer group.
//!
//! Connect to a bootstrap server (or the first that accepts, from a list), check its API versions
//! (pub needs Kafka 4.0+), log in with SASL when there are credentials, then per send: look up the
//! topic's partitions (Metadata), pick one (the `partition` setting, the key's murmur2 hash as
//! Java does, or one at random per topic), connect to that partition's leader (often another
//! broker; each connection logs in too) and Produce one record batch. A leader that moved gets one
//! metadata refresh and retry.
//!
//! Receiving and browsing read a topic's partitions (or the one in `partition`) from their
//! leaders with Fetch, from where the `offset` setting says (ListOffsets finds the first and next
//! offsets). Browsing stops at the offsets that were next when it started. Nothing is committed:
//! with no consumer group, reading leaves no trace on the broker.
//!
//! SASL `auto` tries SCRAM-SHA-512, and on UNSUPPORTED_SASL_MECHANISM reconnects with the best
//! the broker offers: SCRAM-SHA-512, SCRAM-SHA-256, then PLAIN, but PLAIN only over TLS (it sends
//! the password as it is) unless `sasl-mechanism = PLAIN` asks for it.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use pub_core::module::ReceiveOptions;
use pub_core::{
    Connection, Context, Destination, Endpoint, Field, Message, Result, SchemeInfo, Session, Trace,
    Value, bail_kind, err,
};

use crate::protocol::{
    self, API_FETCH, API_LIST_OFFSETS, API_METADATA, API_PRODUCE, API_SASL_AUTHENTICATE,
    API_SASL_HANDSHAKE, ApiVersions, Broker, KafkaCodec, Metadata, Request, Response,
    TopicMetadata,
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
            "zstd" => Compression::Zstd,
            other => bail_kind!(
                Unsupported,
                "compression '{other}' isn't supported (none, gzip or zstd)"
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

/// Where reading a partition starts: the `offset` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    Earliest,
    Latest,
    /// This offset (clamped to what the partition has).
    At(i64),
    /// This many records before the end.
    Last(i64),
}

impl Start {
    pub fn parse(v: &str) -> Result<Start> {
        match v.trim().to_ascii_lowercase().as_str() {
            "earliest" | "beginning" | "first" => Ok(Start::Earliest),
            "latest" | "end" => Ok(Start::Latest),
            n => match n.parse::<i64>() {
                Ok(n) if n >= 0 => Ok(Start::At(n)),
                Ok(n) => Ok(Start::Last(n.saturating_neg())),
                Err(_) => bail_kind!(
                    Config,
                    "offset must be earliest, latest, an offset, or -N for the last N records; got '{v}'"
                ),
            },
        }
    }

    /// The first offset to read, in a partition holding `first..next`.
    pub fn resolve(self, first: i64, next: i64) -> i64 {
        match self {
            Start::Earliest => first,
            Start::Latest => next,
            Start::At(n) => n.clamp(first, next),
            Start::Last(n) => next.saturating_sub(n).max(first),
        }
    }
}

/// Reading one partition.
struct Cursor {
    partition: i32,
    leader: i32,
    next: i64,
    /// Browsing: stop here.
    end: Option<i64>,
    /// The last fetch returned data but no whole batch (another partition filled the
    /// response): fetch this one alone, which always gets a whole batch.
    alone: bool,
}

/// Errors that mean the partition's leader has changed.
fn leader_moved(code: i16) -> bool {
    matches!(
        code,
        protocol::NOT_LEADER_OR_FOLLOWER
            | protocol::LEADER_NOT_AVAILABLE
            | protocol::FENCED_LEADER_EPOCH
            | protocol::UNKNOWN_LEADER_EPOCH
    )
}

impl KafkaSession {
    /// Offsets at `timestamp` ([`protocol::EARLIEST`] or [`protocol::LATEST`]) of `partitions`,
    /// asking each one's leader.
    fn offsets(
        &mut self,
        topic: &TopicMetadata,
        partitions: &[i32],
        timestamp: i64,
    ) -> Result<HashMap<i32, i64>> {
        let mut by_leader: HashMap<i32, Vec<(i32, i64)>> = HashMap::new();
        for p in partitions {
            by_leader
                .entry(leader_of(topic, *p))
                .or_default()
                .push((*p, timestamp));
        }
        let mut out = HashMap::new();
        for (leader, parts) in by_leader {
            let req = Request::ListOffsets {
                topic: topic.name.clone(),
                partitions: parts,
            };
            let client_id = self.client_id.clone();
            let deadline = self.deadline();
            let resp = match self.link(leader)?.call(&req, &client_id, deadline)? {
                Response::ListOffsets(r) => r,
                _ => bail_kind!(Protocol, "expected a ListOffsets response"),
            };
            for po in resp {
                if po.error != protocol::NONE {
                    return Err(protocol::error(
                        po.error,
                        &format!("offsets of {} partition {}", topic.name, po.partition),
                        None,
                    ));
                }
                out.insert(po.partition, po.offset);
            }
        }
        Ok(out)
    }

    /// The partitions to read: the `partition` setting's, or all.
    fn partitions_to_read(&self, topic: &TopicMetadata) -> Result<Vec<i32>> {
        match self.ep.prop("partition") {
            None => Ok(topic.partitions.iter().map(|p| p.index).collect()),
            Some(p) => {
                let p: i32 = p
                    .parse()
                    .map_err(|_| err!(Config, "partition must be a number, got '{p}'"))?;
                if !topic.partitions.iter().any(|x| x.index == p) {
                    bail_kind!(
                        Usage,
                        "topic {} has partitions 0 to {}; there's no partition {p}",
                        topic.name,
                        topic.partitions.len() - 1
                    );
                }
                Ok(vec![p])
            }
        }
    }

    /// Receive (`browse = false`) or browse a topic.
    fn read(
        &mut self,
        destination: &Destination,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
        browse: bool,
    ) -> Result<usize> {
        if opts.selector.is_some() {
            bail_kind!(Unsupported, "Kafka has no message selectors");
        }
        check_version(&self.apis, API_FETCH)?;
        check_version(&self.apis, API_LIST_OFFSETS)?;
        let name = destination.name.as_str();
        check_topic(name)?;
        let mut topic = self.topic(name, false)?;
        let partitions = self.partitions_to_read(&topic)?;
        let start = Start::parse(self.ep.prop("offset").unwrap_or(if browse {
            "earliest"
        } else {
            "latest"
        }))?;
        let first = self.offsets(&topic, &partitions, protocol::EARLIEST)?;
        let next = self.offsets(&topic, &partitions, protocol::LATEST)?;
        let mut cursors: Vec<Cursor> = partitions
            .iter()
            .map(|p| {
                let (f, n) = (first[p], next[p]);
                Cursor {
                    partition: *p,
                    leader: leader_of(&topic, *p),
                    next: start.resolve(f, n),
                    end: browse.then_some(n),
                    alone: false,
                }
            })
            .collect();
        for c in &cursors {
            self.trace.info(format_args!(
                "{name} partition {}: offsets {} to {}, reading from {}",
                c.partition,
                first[&c.partition],
                next[&c.partition] - 1,
                c.next
            ));
        }
        let map_group = self.ep.prop_bool("map-group-id-to-key", true)?;
        let deadline = opts.timeout.map(|t| Instant::now() + t);
        let mut idle_until = opts.idle.map(|d| Instant::now() + d);
        let mut received = 0;
        loop {
            cursors.retain(|c| c.end.is_none_or(|e| c.next < e));
            if cursors.is_empty() || opts.count.is_some_and(|n| received >= n) {
                break;
            }
            let now = Instant::now();
            let stop = [deadline, idle_until].into_iter().flatten().min();
            if stop.is_some_and(|s| now >= s) {
                break;
            }
            // One Fetch per leader (a stuck partition alone); each waits for data at most
            // `wait`, shared out between the leaders.
            let mut requests: Vec<Vec<usize>> = Vec::new();
            let mut leaders: Vec<i32> = cursors.iter().map(|c| c.leader).collect();
            leaders.sort_unstable();
            leaders.dedup();
            for l in &leaders {
                let mine: Vec<usize> = (0..cursors.len())
                    .filter(|i| cursors[*i].leader == *l)
                    .collect();
                match mine.iter().find(|i| cursors[**i].alone) {
                    Some(i) => requests.push(vec![*i]),
                    None => requests.push(mine),
                }
            }
            let mut wait = Duration::from_millis(500 / requests.len().max(1) as u64)
                .max(Duration::from_millis(50));
            if let Some(s) = stop {
                wait = wait.min(s.saturating_duration_since(now));
            }
            let mut refresh = false;
            for idx in requests {
                let leader = cursors[idx[0]].leader;
                let req = Request::Fetch {
                    max_wait_ms: wait.as_millis() as i32,
                    max_bytes: self.max_fetch_bytes(),
                    topic: name.to_string(),
                    partitions: idx
                        .iter()
                        .map(|i| (cursors[*i].partition, cursors[*i].next))
                        .collect(),
                };
                let client_id = self.client_id.clone();
                let call_deadline = Some(Instant::now() + wait + self.timeout);
                let parts = match self.link(leader)?.call(&req, &client_id, call_deadline)? {
                    Response::Fetch { error, .. } if error != protocol::NONE => {
                        return Err(protocol::error(error, &format!("reading {name}"), None));
                    }
                    Response::Fetch { partitions, .. } => partitions,
                    _ => bail_kind!(Protocol, "expected a Fetch response"),
                };
                for fp in parts {
                    let Some(c) = cursors.iter_mut().find(|c| c.partition == fp.partition) else {
                        continue;
                    };
                    match fp.error {
                        protocol::NONE => {}
                        code if leader_moved(code) => {
                            refresh = true;
                            continue;
                        }
                        protocol::OFFSET_OUT_OF_RANGE if c.next < fp.log_start.max(0) => {
                            // Retention deleted records before pub got to them.
                            self.trace.warn(format_args!(
                                "{name} partition {}: offsets before {} were deleted; skipping to there",
                                c.partition, fp.log_start
                            ));
                            c.next = fp.log_start;
                            continue;
                        }
                        code => {
                            return Err(protocol::error(
                                code,
                                &format!("reading {name} partition {}", c.partition),
                                None,
                            ));
                        }
                    }
                    let fetched = records::decode_fetched(&fp.records, c.next)?;
                    c.alone = !fp.records.is_empty() && fetched.next_offset.is_none();
                    for (offset, record) in fetched.records {
                        if c.end.is_some_and(|e| offset >= e)
                            || opts.count.is_some_and(|n| received >= n)
                        {
                            break;
                        }
                        sink(message_for(name, c.partition, offset, record, map_group))?;
                        received += 1;
                        c.next = offset + 1;
                        idle_until = opts.idle.map(|d| Instant::now() + d);
                    }
                    if opts.count.is_none_or(|n| received < n)
                        && let Some(n) = fetched.next_offset
                    {
                        c.next = c.next.max(n);
                    }
                }
            }
            if refresh {
                self.trace
                    .info(format_args!("a leader moved; refreshing {name}'s metadata"));
                topic = self.topic(name, true)?;
                for c in &mut cursors {
                    c.leader = leader_of(&topic, c.partition);
                }
            }
        }
        Ok(received)
    }

    /// The most one Fetch response may hold, within the frame size limit.
    fn max_fetch_bytes(&self) -> i32 {
        let frame = self
            .boot_ref()
            .map_or(pub_core::limits::DEFAULT_MAX_FRAME_SIZE, |b| {
                b.conn.codec.max_frame
            });
        frame
            .saturating_sub(64 * 1024)
            .clamp(64 * 1024, i32::MAX as usize) as i32
    }

    fn boot_ref(&self) -> Option<&Link> {
        self.bootstrap.as_ref()
    }
}

fn leader_of(topic: &TopicMetadata, partition: i32) -> i32 {
    topic
        .partitions
        .iter()
        .find(|p| p.index == partition)
        .map_or(-1, |p| p.leader)
}

/// A fetched record as a message: the value is the body; the key the `key` (and `group-id`,
/// when mapped); headers named as pub's fields are those fields, others properties. The
/// partition and offset are protocol headers, and `topic-partition@offset` the message ID.
pub fn message_for(
    topic: &str,
    partition: i32,
    offset: i64,
    record: Record,
    map_group: bool,
) -> Message {
    let tombstone = record.value.is_none();
    let mut msg = Message::new(record.value.unwrap_or_default());
    msg.fields
        .insert(Field::MessageId, format!("{topic}-{partition}@{offset}"));
    msg.fields.insert(Field::Destination, topic.to_string());
    if record.timestamp >= 0 {
        msg.fields
            .insert(Field::Timestamp, record.timestamp.to_string());
    }
    for (name, value) in record.headers {
        let text = value
            .as_deref()
            .map(|v| String::from_utf8_lossy(v).into_owned())
            .unwrap_or_default();
        let field = HEADER_FIELDS
            .iter()
            .chain([&Field::GroupId])
            .find(|f| f.name() == name);
        match field {
            Some(f) if !msg.fields.contains_key(f) && f.normalize(&text).is_ok() => {
                msg.fields.insert(*f, f.normalize(&text).unwrap_or(text));
            }
            _ if msg.property(&name).is_none() => {
                msg.properties.push(pub_core::message::Property {
                    name,
                    value: Value::String(text),
                });
            }
            _ => {}
        }
    }
    if let Some(k) = record.key {
        let k = String::from_utf8_lossy(&k).into_owned();
        if map_group {
            msg.fields
                .entry(Field::GroupId)
                .or_insert_with(|| k.clone());
        }
        msg.fields.insert(Field::Key, k);
    }
    msg.protocol
        .push(("partition".into(), partition.to_string()));
    msg.protocol.push(("offset".into(), offset.to_string()));
    if tombstone {
        msg.protocol.push(("tombstone".into(), "true".into()));
    }
    msg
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
    fn info(&mut self) -> Vec<(String, String)> {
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

    fn receive(
        &mut self,
        destination: &Destination,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
    ) -> Result<usize> {
        self.read(destination, opts, sink, false)
    }

    fn browse(
        &mut self,
        destination: &Destination,
        opts: &ReceiveOptions,
        sink: &mut dyn FnMut(Message) -> Result<()>,
    ) -> Result<usize> {
        self.read(destination, opts, sink, true)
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

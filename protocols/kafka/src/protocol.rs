//! The Kafka requests pub makes, at fixed versions within Kafka 4.0's ranges (from the 4.0.0
//! message definitions): ApiVersions v3, Metadata v12, Produce v9, Fetch v12 (the last with
//! topic names rather than ids), ListOffsets v6, SaslHandshake v1, SaslAuthenticate v2. Both directions are here: the session encodes requests and decodes
//! responses; the tests' mock broker does the reverse.
//!
//! Every message is a 4-byte size and a body. Request headers: api key, version, correlation id,
//! client id (always a classic string), plus a tagged-field section for flexible versions.
//! Response headers: the correlation id, plus tags for flexible versions, except ApiVersions,
//! whose response header never changes (so a client can always read it).

use pub_core::{Codec, Decoded, Result, bail_kind};

use crate::wire::{Reader, Writer};

pub const API_PRODUCE: i16 = 0;
pub const API_FETCH: i16 = 1;
pub const API_LIST_OFFSETS: i16 = 2;
pub const API_METADATA: i16 = 3;
pub const API_SASL_HANDSHAKE: i16 = 17;
pub const API_VERSIONS: i16 = 18;
pub const API_SASL_AUTHENTICATE: i16 = 36;

/// (api key, version pub uses, first flexible version)
const VERSIONS: &[(i16, i16, i16)] = &[
    (API_PRODUCE, 9, 9),
    (API_FETCH, 12, 12),
    (API_LIST_OFFSETS, 6, 6),
    (API_METADATA, 12, 9),
    (API_SASL_HANDSHAKE, 1, i16::MAX),
    (API_VERSIONS, 3, 3),
    (API_SASL_AUTHENTICATE, 2, 2),
];

pub fn version_of(api: i16) -> i16 {
    VERSIONS.iter().find(|v| v.0 == api).map_or(0, |v| v.1)
}

fn flexible(api: i16, version: i16) -> bool {
    VERSIONS
        .iter()
        .find(|v| v.0 == api)
        .is_some_and(|v| version >= v.2)
}

pub fn api_name(api: i16) -> &'static str {
    match api {
        API_PRODUCE => "Produce",
        API_FETCH => "Fetch",
        API_LIST_OFFSETS => "ListOffsets",
        API_METADATA => "Metadata",
        API_SASL_HANDSHAKE => "SaslHandshake",
        API_VERSIONS => "ApiVersions",
        API_SASL_AUTHENTICATE => "SaslAuthenticate",
        _ => "request",
    }
}

/// The APIs every command needs: checked against the broker's ApiVersions. (Receiving checks
/// Fetch and ListOffsets when it starts.)
pub const REQUIRED: &[i16] = &[API_PRODUCE, API_METADATA];

/// ListOffsets timestamps that mean the first and the next offset.
pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;

// ---- framing

/// A size-prefixed message body.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame(pub Vec<u8>);

pub struct KafkaCodec {
    pub max_frame: usize,
}

impl Default for KafkaCodec {
    fn default() -> Self {
        KafkaCodec {
            max_frame: pub_core::limits::DEFAULT_MAX_FRAME_SIZE,
        }
    }
}

impl Codec for KafkaCodec {
    type Frame = Frame;

    fn encode(&mut self, f: &Frame, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&(f.0.len() as i32).to_be_bytes());
        out.extend_from_slice(&f.0);
        Ok(())
    }

    fn decode(&mut self, buf: &[u8]) -> Result<Decoded<Frame>> {
        let Some(head) = buf.get(..4) else {
            return Ok(Decoded::NeedMore);
        };
        let size = i32::from_be_bytes(head.try_into().unwrap());
        if size < 0 || size as usize > self.max_frame {
            bail_kind!(
                Protocol,
                "Kafka message of {size} bytes exceeds max-frame-size ({})",
                self.max_frame
            );
        }
        let end = 4 + size as usize;
        match buf.get(4..end) {
            Some(body) => Ok(Decoded::Frame(Frame(body.to_vec()), end)),
            None => Ok(Decoded::NeedMore),
        }
    }
}

// ---- requests

#[derive(Debug, Clone, PartialEq)]
pub enum Request {
    ApiVersions,
    /// `None`: no topics (just the brokers); `Some(names)`: those topics.
    Metadata(Option<Vec<String>>),
    Produce {
        acks: i16,
        timeout_ms: i32,
        topic: String,
        partition: i32,
        records: Vec<u8>,
    },
    /// Read `topic`'s partitions from offsets: (partition, offset).
    Fetch {
        max_wait_ms: i32,
        max_bytes: i32,
        topic: String,
        partitions: Vec<(i32, i64)>,
    },
    /// Offsets of `topic`'s partitions at timestamps ([`EARLIEST`], [`LATEST`]): (partition,
    /// timestamp).
    ListOffsets {
        topic: String,
        partitions: Vec<(i32, i64)>,
    },
    SaslHandshake(String),
    SaslAuthenticate(Vec<u8>),
}

/// The most a Fetch asks for from one partition.
pub const PARTITION_MAX_BYTES: i32 = 1 << 20;

impl Request {
    pub fn api(&self) -> i16 {
        match self {
            Request::ApiVersions => API_VERSIONS,
            Request::Metadata(_) => API_METADATA,
            Request::Produce { .. } => API_PRODUCE,
            Request::Fetch { .. } => API_FETCH,
            Request::ListOffsets { .. } => API_LIST_OFFSETS,
            Request::SaslHandshake(_) => API_SASL_HANDSHAKE,
            Request::SaslAuthenticate(_) => API_SASL_AUTHENTICATE,
        }
    }

    pub fn encode(&self, correlation_id: i32, client_id: &str) -> Frame {
        let api = self.api();
        let version = version_of(api);
        let mut w = Writer::default();
        w.i16(api)
            .i16(version)
            .i32(correlation_id)
            .string(Some(client_id));
        if flexible(api, version) {
            w.no_tags();
        }
        match self {
            Request::ApiVersions => {
                w.compact_string(Some("pub"))
                    .compact_string(Some(env!("CARGO_PKG_VERSION")))
                    .no_tags();
            }
            Request::Metadata(topics) => {
                match topics {
                    // v1+: an empty array means no topics; null would mean all.
                    None => {
                        w.compact_len(Some(0));
                    }
                    Some(names) => {
                        w.compact_len(Some(names.len()));
                        for n in names {
                            w.raw(&[0u8; 16]).compact_string(Some(n)).no_tags();
                        }
                    }
                }
                w.bool(false) // AllowAutoTopicCreation: missing topics are errors
                    .bool(false) // IncludeTopicAuthorizedOperations
                    .no_tags();
            }
            Request::Produce {
                acks,
                timeout_ms,
                topic,
                partition,
                records,
            } => {
                w.compact_string(None) // TransactionalId
                    .i16(*acks)
                    .i32(*timeout_ms)
                    .compact_len(Some(1))
                    .compact_string(Some(topic))
                    .compact_len(Some(1))
                    .i32(*partition)
                    .compact_bytes(Some(records))
                    .no_tags() // partition
                    .no_tags() // topic
                    .no_tags();
            }
            Request::Fetch {
                max_wait_ms,
                max_bytes,
                topic,
                partitions,
            } => {
                w.i32(-1) // ReplicaId: a consumer
                    .i32(*max_wait_ms)
                    .i32(1) // MinBytes: answer as soon as there's anything
                    .i32(*max_bytes)
                    .i8(0) // IsolationLevel: read uncommitted, as Java's default
                    .i32(0) // SessionId: no fetch session
                    .i32(-1) // SessionEpoch: full fetch
                    .compact_len(Some(1))
                    .compact_string(Some(topic))
                    .compact_len(Some(partitions.len()));
                for (p, offset) in partitions {
                    w.i32(*p)
                        .i32(-1) // CurrentLeaderEpoch
                        .i64(*offset)
                        .i32(-1) // LastFetchedEpoch
                        .i64(-1) // LogStartOffset (followers only)
                        .i32(PARTITION_MAX_BYTES)
                        .no_tags();
                }
                w.no_tags() // topic
                    .compact_len(Some(0)) // ForgottenTopicsData
                    .compact_string(Some("")) // RackId
                    .no_tags();
            }
            Request::ListOffsets { topic, partitions } => {
                w.i32(-1) // ReplicaId
                    .i8(0) // IsolationLevel
                    .compact_len(Some(1))
                    .compact_string(Some(topic))
                    .compact_len(Some(partitions.len()));
                for (p, ts) in partitions {
                    w.i32(*p).i32(-1).i64(*ts).no_tags();
                }
                w.no_tags().no_tags();
            }
            Request::SaslHandshake(m) => {
                w.string(Some(m));
            }
            Request::SaslAuthenticate(bytes) => {
                w.compact_bytes(Some(bytes)).no_tags();
            }
        }
        Frame(w.buf)
    }

    /// A request as a broker reads it: (correlation id, request).
    pub fn decode(f: &Frame) -> Result<(i32, Request)> {
        let mut r = Reader::new(&f.0, "request");
        let api = r.i16()?;
        let version = r.i16()?;
        let correlation = r.i32()?;
        let _client = r.string()?;
        if flexible(api, version) {
            r.skip_tags()?;
        }
        let req = match api {
            API_VERSIONS => Request::ApiVersions,
            API_METADATA => {
                let topics = match r.compact_len()? {
                    None => None,
                    Some(0) => None,
                    Some(n) => {
                        let mut names = Vec::new();
                        for _ in 0..n {
                            r.uuid()?;
                            names.push(r.compact_string()?.unwrap_or_default());
                            r.skip_tags()?;
                        }
                        Some(names)
                    }
                };
                Request::Metadata(topics)
            }
            API_PRODUCE => {
                let _tx = r.compact_string()?;
                let acks = r.i16()?;
                let timeout_ms = r.i32()?;
                r.compact_len()?;
                let topic = r.compact_string()?.unwrap_or_default();
                r.compact_len()?;
                let partition = r.i32()?;
                let records = r.compact_bytes()?.unwrap_or_default().to_vec();
                Request::Produce {
                    acks,
                    timeout_ms,
                    topic,
                    partition,
                    records,
                }
            }
            API_FETCH => {
                let _replica = r.i32()?;
                let max_wait_ms = r.i32()?;
                let _min_bytes = r.i32()?;
                let max_bytes = r.i32()?;
                let _isolation = r.i8()?;
                let _session = r.i32()?;
                let _epoch = r.i32()?;
                let mut topic = String::new();
                let mut partitions = Vec::new();
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    topic = r.compact_string()?.unwrap_or_default();
                    for _ in 0..r.compact_len()?.unwrap_or(0) {
                        let p = r.i32()?;
                        let _leader_epoch = r.i32()?;
                        let offset = r.i64()?;
                        r.raw(4 + 8 + 4)?; // last fetched epoch, log start, max bytes
                        r.skip_tags()?;
                        partitions.push((p, offset));
                    }
                    r.skip_tags()?;
                }
                Request::Fetch {
                    max_wait_ms,
                    max_bytes,
                    topic,
                    partitions,
                }
            }
            API_LIST_OFFSETS => {
                let _replica = r.i32()?;
                let _isolation = r.i8()?;
                let mut topic = String::new();
                let mut partitions = Vec::new();
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    topic = r.compact_string()?.unwrap_or_default();
                    for _ in 0..r.compact_len()?.unwrap_or(0) {
                        let p = r.i32()?;
                        let _epoch = r.i32()?;
                        partitions.push((p, r.i64()?));
                        r.skip_tags()?;
                    }
                    r.skip_tags()?;
                }
                Request::ListOffsets { topic, partitions }
            }
            API_SASL_HANDSHAKE => Request::SaslHandshake(r.string()?.unwrap_or_default()),
            API_SASL_AUTHENTICATE => {
                Request::SaslAuthenticate(r.compact_bytes()?.unwrap_or_default().to_vec())
            }
            other => bail_kind!(Protocol, "unknown Kafka api key {other}"),
        };
        Ok((correlation, req))
    }
}

// ---- responses

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ApiVersions {
    pub error: i16,
    /// (api key, min, max)
    pub apis: Vec<(i16, i16, i16)>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Broker {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartitionMetadata {
    pub error: i16,
    pub index: i32,
    pub leader: i32,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct TopicMetadata {
    pub error: i16,
    pub name: String,
    pub internal: bool,
    pub partitions: Vec<PartitionMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Metadata {
    pub brokers: Vec<Broker>,
    pub cluster_id: Option<String>,
    pub controller: i32,
    pub topics: Vec<TopicMetadata>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Produced {
    pub error: i16,
    pub base_offset: i64,
    pub message: Option<String>,
}

/// One partition of a Fetch response.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FetchedPartition {
    pub partition: i32,
    pub error: i16,
    pub high_watermark: i64,
    pub log_start: i64,
    /// Record batches; the last may be cut short.
    pub records: Vec<u8>,
}

/// One partition of a ListOffsets response.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartitionOffset {
    pub partition: i32,
    pub error: i16,
    pub offset: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Response {
    ApiVersions(ApiVersions),
    Metadata(Metadata),
    Produce(Produced),
    Fetch {
        error: i16,
        partitions: Vec<FetchedPartition>,
    },
    ListOffsets(Vec<PartitionOffset>),
    SaslHandshake {
        error: i16,
        mechanisms: Vec<String>,
    },
    SaslAuthenticate {
        error: i16,
        message: Option<String>,
        bytes: Vec<u8>,
    },
}

impl Response {
    /// Encode for the mock broker, answering request `api`.
    pub fn encode(&self, correlation_id: i32, api: i16) -> Frame {
        let mut w = Writer::default();
        w.i32(correlation_id);
        if api != API_VERSIONS && flexible(api, version_of(api)) {
            w.no_tags();
        }
        match self {
            Response::ApiVersions(v) => {
                w.i16(v.error).compact_len(Some(v.apis.len()));
                for (k, min, max) in &v.apis {
                    w.i16(*k).i16(*min).i16(*max).no_tags();
                }
                w.i32(0).no_tags();
            }
            Response::Metadata(m) => {
                w.i32(0).compact_len(Some(m.brokers.len()));
                for b in &m.brokers {
                    w.i32(b.node_id)
                        .compact_string(Some(&b.host))
                        .i32(b.port)
                        .compact_string(None)
                        .no_tags();
                }
                w.compact_string(m.cluster_id.as_deref())
                    .i32(m.controller)
                    .compact_len(Some(m.topics.len()));
                for t in &m.topics {
                    w.i16(t.error)
                        .compact_string(Some(&t.name))
                        .raw(&[0u8; 16])
                        .bool(t.internal)
                        .compact_len(Some(t.partitions.len()));
                    for p in &t.partitions {
                        w.i16(p.error)
                            .i32(p.index)
                            .i32(p.leader)
                            .i32(0)
                            .compact_len(Some(1))
                            .i32(p.leader)
                            .compact_len(Some(1))
                            .i32(p.leader)
                            .compact_len(Some(0))
                            .no_tags();
                    }
                    w.i32(i32::MIN).no_tags();
                }
                w.no_tags();
            }
            Response::Produce(p) => {
                w.compact_len(Some(1))
                    .compact_string(Some("topic"))
                    .compact_len(Some(1))
                    .i32(0)
                    .i16(p.error)
                    .i64(p.base_offset)
                    .i64(-1)
                    .i64(-1)
                    .compact_len(Some(0))
                    .compact_string(p.message.as_deref())
                    .no_tags()
                    .no_tags()
                    .i32(0)
                    .no_tags();
            }
            Response::Fetch { error, partitions } => {
                w.i32(0) // throttle
                    .i16(*error)
                    .i32(0) // session id
                    .compact_len(Some(1))
                    .compact_string(Some("topic"))
                    .compact_len(Some(partitions.len()));
                for p in partitions {
                    w.i32(p.partition)
                        .i16(p.error)
                        .i64(p.high_watermark)
                        .i64(p.high_watermark) // last stable offset
                        .i64(p.log_start)
                        .compact_len(None) // aborted transactions
                        .i32(-1) // preferred read replica
                        .compact_bytes(Some(&p.records))
                        .no_tags();
                }
                w.no_tags().no_tags();
            }
            Response::ListOffsets(partitions) => {
                w.i32(0)
                    .compact_len(Some(1))
                    .compact_string(Some("topic"))
                    .compact_len(Some(partitions.len()));
                for p in partitions {
                    w.i32(p.partition)
                        .i16(p.error)
                        .i64(-1)
                        .i64(p.offset)
                        .i32(-1)
                        .no_tags();
                }
                w.no_tags().no_tags();
            }
            Response::SaslHandshake { error, mechanisms } => {
                w.i16(*error).i32(mechanisms.len() as i32);
                for m in mechanisms {
                    w.string(Some(m));
                }
            }
            Response::SaslAuthenticate {
                error,
                message,
                bytes,
            } => {
                w.i16(*error)
                    .compact_string(message.as_deref())
                    .compact_bytes(Some(bytes))
                    .i64(0)
                    .no_tags();
            }
        }
        Frame(w.buf)
    }

    /// Decode the response to request `api` (a response doesn't say what it answers).
    pub fn decode(f: &Frame, api: i16) -> Result<(i32, Response)> {
        let mut r = Reader::new(&f.0, api_name(api));
        let correlation = r.i32()?;
        if api != API_VERSIONS && flexible(api, version_of(api)) {
            r.skip_tags()?;
        }
        let resp = match api {
            API_VERSIONS => {
                let error = r.i16()?;
                // An old broker answers an unsupported version in the v0 format.
                if error == UNSUPPORTED_VERSION {
                    return Ok((
                        correlation,
                        Response::ApiVersions(ApiVersions {
                            error,
                            apis: Vec::new(),
                        }),
                    ));
                }
                let n = r.compact_len()?.unwrap_or(0);
                let mut apis = Vec::with_capacity(n);
                for _ in 0..n {
                    apis.push((r.i16()?, r.i16()?, r.i16()?));
                    r.skip_tags()?;
                }
                Response::ApiVersions(ApiVersions { error, apis })
            }
            API_METADATA => {
                let _throttle = r.i32()?;
                let mut m = Metadata::default();
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    let node_id = r.i32()?;
                    let host = r.compact_string()?.unwrap_or_default();
                    let port = r.i32()?;
                    let _rack = r.compact_string()?;
                    r.skip_tags()?;
                    m.brokers.push(Broker {
                        node_id,
                        host,
                        port,
                    });
                }
                m.cluster_id = r.compact_string()?;
                m.controller = r.i32()?;
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    let error = r.i16()?;
                    let name = r.compact_string()?.unwrap_or_default();
                    r.uuid()?;
                    let internal = r.bool()?;
                    let mut partitions = Vec::new();
                    for _ in 0..r.compact_len()?.unwrap_or(0) {
                        let error = r.i16()?;
                        let index = r.i32()?;
                        let leader = r.i32()?;
                        let _epoch = r.i32()?;
                        for _ in 0..3 {
                            // replicas, in-sync replicas, offline replicas
                            for _ in 0..r.compact_len()?.unwrap_or(0) {
                                r.i32()?;
                            }
                        }
                        r.skip_tags()?;
                        partitions.push(PartitionMetadata {
                            error,
                            index,
                            leader,
                        });
                    }
                    let _ops = r.i32()?;
                    r.skip_tags()?;
                    m.topics.push(TopicMetadata {
                        error,
                        name,
                        internal,
                        partitions,
                    });
                }
                r.skip_tags()?;
                Response::Metadata(m)
            }
            API_PRODUCE => {
                let mut produced = None;
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    let _topic = r.compact_string()?;
                    for _ in 0..r.compact_len()?.unwrap_or(0) {
                        let _index = r.i32()?;
                        let error = r.i16()?;
                        let base_offset = r.i64()?;
                        let _append_time = r.i64()?;
                        let _log_start = r.i64()?;
                        let mut messages = Vec::new();
                        for _ in 0..r.compact_len()?.unwrap_or(0) {
                            let _batch = r.i32()?;
                            if let Some(m) = r.compact_string()? {
                                messages.push(m);
                            }
                            r.skip_tags()?;
                        }
                        let message = r.compact_string()?.or(messages.pop());
                        r.skip_tags()?;
                        produced.get_or_insert(Produced {
                            error,
                            base_offset,
                            message,
                        });
                    }
                    r.skip_tags()?;
                }
                Response::Produce(produced.unwrap_or(Produced {
                    error: UNKNOWN_SERVER_ERROR,
                    base_offset: -1,
                    message: Some("the broker's Produce response had no partition".into()),
                }))
            }
            API_FETCH => {
                let _throttle = r.i32()?;
                let error = r.i16()?;
                let _session = r.i32()?;
                let mut partitions = Vec::new();
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    let _topic = r.compact_string()?;
                    for _ in 0..r.compact_len()?.unwrap_or(0) {
                        let partition = r.i32()?;
                        let error = r.i16()?;
                        let high_watermark = r.i64()?;
                        let _last_stable = r.i64()?;
                        let log_start = r.i64()?;
                        for _ in 0..r.compact_len()?.unwrap_or(0) {
                            r.raw(16)?; // producer id, first offset
                            r.skip_tags()?;
                        }
                        let _preferred_replica = r.i32()?;
                        let records = r.compact_bytes()?.unwrap_or_default().to_vec();
                        r.skip_tags()?;
                        partitions.push(FetchedPartition {
                            partition,
                            error,
                            high_watermark,
                            log_start,
                            records,
                        });
                    }
                    r.skip_tags()?;
                }
                r.skip_tags()?;
                Response::Fetch { error, partitions }
            }
            API_LIST_OFFSETS => {
                let _throttle = r.i32()?;
                let mut out = Vec::new();
                for _ in 0..r.compact_len()?.unwrap_or(0) {
                    let _topic = r.compact_string()?;
                    for _ in 0..r.compact_len()?.unwrap_or(0) {
                        let partition = r.i32()?;
                        let error = r.i16()?;
                        let _timestamp = r.i64()?;
                        let offset = r.i64()?;
                        let _epoch = r.i32()?;
                        r.skip_tags()?;
                        out.push(PartitionOffset {
                            partition,
                            error,
                            offset,
                        });
                    }
                    r.skip_tags()?;
                }
                r.skip_tags()?;
                Response::ListOffsets(out)
            }
            API_SASL_HANDSHAKE => {
                let error = r.i16()?;
                let mut mechanisms = Vec::new();
                for _ in 0..r.array_len()?.unwrap_or(0) {
                    mechanisms.push(r.string()?.unwrap_or_default());
                }
                Response::SaslHandshake { error, mechanisms }
            }
            API_SASL_AUTHENTICATE => {
                let error = r.i16()?;
                let message = r.compact_string()?;
                let bytes = r.compact_bytes()?.unwrap_or_default().to_vec();
                Response::SaslAuthenticate {
                    error,
                    message,
                    bytes,
                }
            }
            other => bail_kind!(Protocol, "unknown Kafka api key {other}"),
        };
        Ok((correlation, resp))
    }
}

// ---- error codes (the ones pub reacts to)

pub const UNKNOWN_SERVER_ERROR: i16 = -1;
pub const NONE: i16 = 0;
pub const OFFSET_OUT_OF_RANGE: i16 = 1;
pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const LEADER_NOT_AVAILABLE: i16 = 5;
pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
pub const REQUEST_TIMED_OUT: i16 = 7;
pub const MESSAGE_TOO_LARGE: i16 = 10;
pub const INVALID_TOPIC: i16 = 17;
pub const RECORD_LIST_TOO_LARGE: i16 = 18;
pub const NOT_ENOUGH_REPLICAS: i16 = 19;
pub const NOT_ENOUGH_REPLICAS_AFTER_APPEND: i16 = 20;
pub const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
pub const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
pub const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
pub const ILLEGAL_SASL_STATE: i16 = 34;
pub const UNSUPPORTED_VERSION: i16 = 35;
pub const FENCED_LEADER_EPOCH: i16 = 74;
pub const UNKNOWN_LEADER_EPOCH: i16 = 75;
pub const INVALID_RECORD: i16 = 87;
pub const SASL_AUTHENTICATION_FAILED: i16 = 58;

/// A Kafka error code as a pub error.
pub fn error(code: i16, context: &str, message: Option<&str>) -> anyhow::Error {
    let detail = message.map(|m| format!(": {m}")).unwrap_or_default();
    let name = match code {
        OFFSET_OUT_OF_RANGE => "OFFSET_OUT_OF_RANGE",
        UNKNOWN_TOPIC_OR_PARTITION => "UNKNOWN_TOPIC_OR_PARTITION",
        LEADER_NOT_AVAILABLE => "LEADER_NOT_AVAILABLE",
        NOT_LEADER_OR_FOLLOWER => "NOT_LEADER_OR_FOLLOWER",
        REQUEST_TIMED_OUT => "REQUEST_TIMED_OUT",
        MESSAGE_TOO_LARGE => "MESSAGE_TOO_LARGE",
        INVALID_TOPIC => "INVALID_TOPIC_EXCEPTION",
        RECORD_LIST_TOO_LARGE => "RECORD_LIST_TOO_LARGE",
        NOT_ENOUGH_REPLICAS => "NOT_ENOUGH_REPLICAS",
        NOT_ENOUGH_REPLICAS_AFTER_APPEND => "NOT_ENOUGH_REPLICAS_AFTER_APPEND",
        TOPIC_AUTHORIZATION_FAILED => "TOPIC_AUTHORIZATION_FAILED",
        CLUSTER_AUTHORIZATION_FAILED => "CLUSTER_AUTHORIZATION_FAILED",
        UNSUPPORTED_SASL_MECHANISM => "UNSUPPORTED_SASL_MECHANISM",
        ILLEGAL_SASL_STATE => "ILLEGAL_SASL_STATE",
        UNSUPPORTED_VERSION => "UNSUPPORTED_VERSION",
        SASL_AUTHENTICATION_FAILED => "SASL_AUTHENTICATION_FAILED",
        INVALID_RECORD => "INVALID_RECORD",
        _ => "",
    };
    let what = if name.is_empty() {
        format!("Kafka error {code}")
    } else {
        format!("{name} ({code})")
    };
    let text = format!("{context}: {what}{detail}");
    match code {
        UNKNOWN_TOPIC_OR_PARTITION | INVALID_TOPIC | OFFSET_OUT_OF_RANGE => {
            pub_core::err!(Usage, "{text}")
        }
        TOPIC_AUTHORIZATION_FAILED | CLUSTER_AUTHORIZATION_FAILED | SASL_AUTHENTICATION_FAILED => {
            pub_core::err!(Auth, "{text}")
        }
        UNSUPPORTED_SASL_MECHANISM | UNSUPPORTED_VERSION => pub_core::err!(Unsupported, "{text}"),
        MESSAGE_TOO_LARGE | RECORD_LIST_TOO_LARGE | INVALID_RECORD => {
            pub_core::err!(Usage, "{text}")
        }
        REQUEST_TIMED_OUT => pub_core::err!(Timeout, "{text}"),
        _ => pub_core::err!(Protocol, "{text}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(req: Request) {
        let f = req.encode(7, "pub-test");
        assert_eq!(Request::decode(&f).unwrap(), (7, req));
    }

    #[test]
    fn requests_round_trip() {
        round_trip(Request::ApiVersions);
        round_trip(Request::Metadata(None));
        round_trip(Request::Metadata(Some(vec!["orders".into(), "b".into()])));
        round_trip(Request::Produce {
            acks: -1,
            timeout_ms: 30_000,
            topic: "orders".into(),
            partition: 2,
            records: vec![1, 2, 3],
        });
        round_trip(Request::Fetch {
            max_wait_ms: 500,
            max_bytes: 1 << 20,
            topic: "orders".into(),
            partitions: vec![(0, 5), (3, 0)],
        });
        round_trip(Request::ListOffsets {
            topic: "orders".into(),
            partitions: vec![(0, EARLIEST), (1, LATEST)],
        });
        round_trip(Request::SaslHandshake("SCRAM-SHA-512".into()));
        round_trip(Request::SaslAuthenticate(b"n,,n=u,r=x".to_vec()));
    }

    #[test]
    fn request_header_layout() {
        // ApiVersions v3: key 18, version 3, correlation 1, client id "c" (int16 length), then
        // the flexible header's empty tag section.
        let f = Request::ApiVersions.encode(1, "c");
        assert_eq!(&f.0[..12], &[0, 18, 0, 3, 0, 0, 0, 1, 0, 1, b'c', 0]);
        // SaslHandshake v1 isn't flexible: no tag byte after the client id.
        let f = Request::SaslHandshake("PLAIN".into()).encode(1, "c");
        assert_eq!(&f.0[..13], &[0, 17, 0, 1, 0, 0, 0, 1, 0, 1, b'c', 0, 5]);
    }

    #[test]
    fn responses_round_trip() {
        let cases = vec![
            (
                API_VERSIONS,
                Response::ApiVersions(ApiVersions {
                    error: 0,
                    apis: vec![(0, 3, 12), (3, 0, 13)],
                }),
            ),
            (
                API_METADATA,
                Response::Metadata(Metadata {
                    brokers: vec![Broker {
                        node_id: 1,
                        host: "kafka-1".into(),
                        port: 9092,
                    }],
                    cluster_id: Some("abc".into()),
                    controller: 1,
                    topics: vec![TopicMetadata {
                        error: 0,
                        name: "orders".into(),
                        internal: false,
                        partitions: vec![PartitionMetadata {
                            error: 0,
                            index: 0,
                            leader: 1,
                        }],
                    }],
                }),
            ),
            (
                API_PRODUCE,
                Response::Produce(Produced {
                    error: 0,
                    base_offset: 42,
                    message: None,
                }),
            ),
            (
                API_FETCH,
                Response::Fetch {
                    error: 0,
                    partitions: vec![FetchedPartition {
                        partition: 1,
                        error: 0,
                        high_watermark: 10,
                        log_start: 2,
                        records: vec![1, 2, 3],
                    }],
                },
            ),
            (
                API_LIST_OFFSETS,
                Response::ListOffsets(vec![PartitionOffset {
                    partition: 0,
                    error: 0,
                    offset: 7,
                }]),
            ),
            (
                API_SASL_HANDSHAKE,
                Response::SaslHandshake {
                    error: 0,
                    mechanisms: vec!["PLAIN".into()],
                },
            ),
            (
                API_SASL_AUTHENTICATE,
                Response::SaslAuthenticate {
                    error: 0,
                    message: None,
                    bytes: b"r=x".to_vec(),
                },
            ),
        ];
        for (api, resp) in cases {
            let f = resp.encode(9, api);
            assert_eq!(Response::decode(&f, api).unwrap(), (9, resp));
        }
    }

    #[test]
    fn errors_have_kinds() {
        use pub_core::ErrorKind;
        let kind = |c| pub_core::error::kind_of(&error(c, "send", None));
        assert_eq!(kind(UNKNOWN_TOPIC_OR_PARTITION), Some(ErrorKind::Usage));
        assert_eq!(kind(TOPIC_AUTHORIZATION_FAILED), Some(ErrorKind::Auth));
        assert_eq!(kind(SASL_AUTHENTICATION_FAILED), Some(ErrorKind::Auth));
        assert_eq!(kind(42), Some(ErrorKind::Protocol));
        assert!(
            error(MESSAGE_TOO_LARGE, "send", Some("big"))
                .to_string()
                .contains("MESSAGE_TOO_LARGE (10): big")
        );
    }
}

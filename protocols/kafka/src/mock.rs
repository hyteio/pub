//! A tiny in-process Kafka cluster for tests (feature `mock`): two brokers on two localhost
//! ports, partition leadership alternating between them, ApiVersions, SASL (PLAIN and SCRAM, with
//! the broker's habit of closing the connection after refusing a mechanism), Metadata, Produce
//! (batches checked and stored), ListOffsets and Fetch (stored records, a few per batch, waiting
//! up to the request's MaxWaitMs for new ones). [`MockConfig`] adds failures: a leader change, a denied topic, an
//! old broker.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use pub_core::transport::Stream;
use pub_core::{Connection, Trace};

use crate::protocol::{
    self, API_SASL_AUTHENTICATE, API_VERSIONS, ApiVersions, Broker, FetchedPartition, KafkaCodec,
    Metadata, PartitionMetadata, PartitionOffset, Produced, Request, Response, TopicMetadata,
};
use crate::records::{Compression, Record, decode_batches, encode_batch};
use crate::sasl::{Mechanism, ScramServer};

#[derive(Debug, Clone)]
pub struct MockConfig {
    /// Topics and their partition counts.
    pub topics: Vec<(String, usize)>,
    /// Require this SASL login.
    pub sasl: Option<(Mechanism, String, String)>,
    /// Answer the first Produce with NOT_LEADER_OR_FOLLOWER.
    pub leader_moves_once: bool,
    /// Topics producing to is refused (TOPIC_AUTHORIZATION_FAILED).
    pub denied: Vec<String>,
    /// Advertise only Produce v0-8, like a pre-4.0 broker.
    pub old_broker: bool,
    /// How fetched batches are compressed.
    pub fetch_compression: Compression,
    /// Records per fetched batch.
    pub batch_size: usize,
}

impl Default for MockConfig {
    fn default() -> Self {
        MockConfig {
            topics: vec![("orders".into(), 4)],
            sasl: None,
            leader_moves_once: false,
            denied: Vec::new(),
            old_broker: false,
            fetch_compression: Compression::None,
            batch_size: 3,
        }
    }
}

#[derive(Default)]
struct State {
    /// Stored records per (topic, partition).
    logs: HashMap<(String, i32), Vec<Record>>,
    /// Produce requests answered, per node.
    produced_on: HashMap<i32, usize>,
    leader_moved: bool,
    /// SASL mechanisms clients tried, in order.
    handshakes: Vec<String>,
    /// Client ids seen.
    client_ids: Vec<String>,
    fetches: usize,
}

pub struct MockCluster {
    /// The bootstrap broker (node 1); node 2 is the other.
    pub addrs: [SocketAddr; 2],
    state: Arc<Mutex<State>>,
}

impl MockCluster {
    pub fn start(cfg: MockConfig) -> Self {
        let listeners = [
            TcpListener::bind("127.0.0.1:0").expect("bind"),
            TcpListener::bind("127.0.0.1:0").expect("bind"),
        ];
        let addrs = [
            listeners[0].local_addr().unwrap(),
            listeners[1].local_addr().unwrap(),
        ];
        let state = Arc::new(Mutex::new(State::default()));
        for (i, listener) in listeners.into_iter().enumerate() {
            let st = state.clone();
            let cfg = cfg.clone();
            thread::spawn(move || {
                for tcp in listener.incoming().flatten() {
                    let st = st.clone();
                    let cfg = cfg.clone();
                    thread::spawn(move || {
                        let _ = serve(tcp, i as i32 + 1, addrs, st, cfg);
                    });
                }
            });
        }
        MockCluster { addrs, state }
    }

    /// `kafka://127.0.0.1:PORT` (node 1) + `path`.
    pub fn url(&self, path: &str) -> String {
        format!("kafka://{}{path}", self.addrs[0])
    }

    /// Records stored on a topic's partition.
    pub fn records(&self, topic: &str, partition: i32) -> Vec<Record> {
        let st = self.state.lock().unwrap();
        st.logs
            .get(&(topic.to_string(), partition))
            .cloned()
            .unwrap_or_default()
    }

    /// Every stored record of a topic, with its partition.
    pub fn all_records(&self, topic: &str) -> Vec<(i32, Record)> {
        let st = self.state.lock().unwrap();
        let mut out: Vec<(i32, Record)> = st
            .logs
            .iter()
            .filter(|((t, _), _)| t == topic)
            .flat_map(|((_, p), rs)| rs.iter().map(move |r| (*p, r.clone())))
            .collect();
        out.sort_by_key(|(p, r)| (*p, r.timestamp));
        out
    }

    /// Produce requests answered by node 1 and node 2.
    pub fn produced_on(&self) -> (usize, usize) {
        let st = self.state.lock().unwrap();
        (
            st.produced_on.get(&1).copied().unwrap_or(0),
            st.produced_on.get(&2).copied().unwrap_or(0),
        )
    }

    pub fn handshakes(&self) -> Vec<String> {
        self.state.lock().unwrap().handshakes.clone()
    }

    pub fn client_ids(&self) -> Vec<String> {
        self.state.lock().unwrap().client_ids.clone()
    }

    /// Store `records` on a partition, as if produced.
    pub fn append(&self, topic: &str, partition: i32, records: Vec<Record>) {
        let mut st = self.state.lock().unwrap();
        st.logs
            .entry((topic.to_string(), partition))
            .or_default()
            .extend(records);
    }

    /// Fetch requests answered.
    pub fn fetches(&self) -> usize {
        self.state.lock().unwrap().fetches
    }
}

/// Partition `p`'s leader: node 1 for even partitions, node 2 for odd.
pub fn leader_of(p: i32) -> i32 {
    p % 2 + 1
}

fn serve(
    tcp: TcpStream,
    node: i32,
    addrs: [SocketAddr; 2],
    st: Arc<Mutex<State>>,
    cfg: MockConfig,
) -> pub_core::Result<()> {
    let mut conn = Connection::new(Stream::Plain(tcp), KafkaCodec::default(), Trace::default());
    let mut authenticated = cfg.sasl.is_none();
    let mut scram: Option<ScramServer> = None;
    let mut scram_step = 0;
    loop {
        let Some(frame) = conn.recv(None)? else {
            continue;
        };
        // The client id sits after the api key, version and correlation id.
        if let Some(len) = frame.0.get(8..10) {
            let n = i16::from_be_bytes([len[0], len[1]]).max(0) as usize;
            if let Some(id) = frame.0.get(10..10 + n) {
                st.lock()
                    .unwrap()
                    .client_ids
                    .push(String::from_utf8_lossy(id).into_owned());
            }
        }
        let api = i16::from_be_bytes([frame.0[0], frame.0[1]]);
        let (id, req) = Request::decode(&frame)?;
        let reply = |conn: &mut Connection<KafkaCodec>, r: Response| conn.send(&r.encode(id, api));
        match req {
            Request::ApiVersions => {
                let produce = if cfg.old_broker {
                    (0, 0, 8)
                } else {
                    (0, 3, 12)
                };
                reply(
                    &mut conn,
                    Response::ApiVersions(ApiVersions {
                        error: 0,
                        apis: vec![
                            produce,
                            (1, 4, 17),
                            (2, 1, 10),
                            (3, 0, 13),
                            (17, 0, 1),
                            (API_VERSIONS, 0, 4),
                            (API_SASL_AUTHENTICATE, 0, 2),
                        ],
                    }),
                )?;
            }
            Request::SaslHandshake(m) => {
                st.lock().unwrap().handshakes.push(m.clone());
                let Some((mech, user, pass)) = &cfg.sasl else {
                    return Ok(());
                };
                if !m.eq_ignore_ascii_case(mech.name()) {
                    reply(
                        &mut conn,
                        Response::SaslHandshake {
                            error: protocol::UNSUPPORTED_SASL_MECHANISM,
                            mechanisms: vec![mech.name().into()],
                        },
                    )?;
                    // Like Kafka: refusing a mechanism ends the connection.
                    return Ok(());
                }
                if *mech != Mechanism::Plain {
                    scram = Some(ScramServer::new(*mech, user, pass));
                }
                reply(
                    &mut conn,
                    Response::SaslHandshake {
                        error: 0,
                        mechanisms: vec![mech.name().into()],
                    },
                )?;
            }
            Request::SaslAuthenticate(bytes) => {
                let Some((mech, user, pass)) = &cfg.sasl else {
                    return Ok(());
                };
                let result = if *mech == Mechanism::Plain {
                    if bytes == crate::sasl::plain(user, pass) {
                        authenticated = true;
                        Ok(Vec::new())
                    } else {
                        Err("Invalid username or password".to_string())
                    }
                } else {
                    let s = scram.as_mut().unwrap();
                    scram_step += 1;
                    let r = if scram_step == 1 {
                        s.first(&bytes)
                    } else {
                        s.last(&bytes)
                    };
                    if scram_step == 2 && r.is_ok() {
                        authenticated = true;
                    }
                    r.map_err(|e| e.to_string())
                };
                match result {
                    Ok(bytes) => reply(
                        &mut conn,
                        Response::SaslAuthenticate {
                            error: 0,
                            message: None,
                            bytes,
                        },
                    )?,
                    Err(e) => {
                        reply(
                            &mut conn,
                            Response::SaslAuthenticate {
                                error: protocol::SASL_AUTHENTICATION_FAILED,
                                message: Some(format!("Authentication failed: {e}")),
                                bytes: Vec::new(),
                            },
                        )?;
                        return Ok(());
                    }
                }
            }
            _ if !authenticated => return Ok(()),
            Request::Metadata(topics) => {
                let wanted = topics.unwrap_or_default();
                let topics = wanted
                    .iter()
                    .map(|name| match cfg.topics.iter().find(|(t, _)| t == name) {
                        Some((_, n)) => TopicMetadata {
                            error: 0,
                            name: name.clone(),
                            internal: false,
                            partitions: (0..*n as i32)
                                .map(|index| PartitionMetadata {
                                    error: 0,
                                    index,
                                    leader: leader_of(index),
                                })
                                .collect(),
                        },
                        None => TopicMetadata {
                            error: protocol::UNKNOWN_TOPIC_OR_PARTITION,
                            name: name.clone(),
                            ..Default::default()
                        },
                    })
                    .collect();
                reply(
                    &mut conn,
                    Response::Metadata(Metadata {
                        brokers: (0..2)
                            .map(|i| Broker {
                                node_id: i + 1,
                                host: addrs[i as usize].ip().to_string(),
                                port: addrs[i as usize].port() as i32,
                            })
                            .collect(),
                        cluster_id: Some("mock-cluster".into()),
                        controller: 1,
                        topics,
                    }),
                )?;
            }
            Request::ListOffsets { topic, partitions } => {
                let s = st.lock().unwrap();
                let out = partitions
                    .iter()
                    .map(|(p, ts)| {
                        let len = s.logs.get(&(topic.clone(), *p)).map_or(0, Vec::len) as i64;
                        let (error, offset) = if leader_of(*p) != node {
                            (protocol::NOT_LEADER_OR_FOLLOWER, -1)
                        } else if *ts == protocol::EARLIEST {
                            (0, 0)
                        } else {
                            (0, len)
                        };
                        PartitionOffset {
                            partition: *p,
                            error,
                            offset,
                        }
                    })
                    .collect();
                drop(s);
                reply(&mut conn, Response::ListOffsets(out))?;
            }
            Request::Fetch {
                max_wait_ms,
                topic,
                partitions,
                ..
            } => {
                let until = Instant::now() + Duration::from_millis(max_wait_ms.max(0) as u64);
                let out = loop {
                    let mut s = st.lock().unwrap();
                    let mut any = false;
                    let mut out = Vec::new();
                    for (p, offset) in &partitions {
                        let log = s
                            .logs
                            .get(&(topic.clone(), *p))
                            .cloned()
                            .unwrap_or_default();
                        let len = log.len() as i64;
                        let mut fp = FetchedPartition {
                            partition: *p,
                            high_watermark: len,
                            ..Default::default()
                        };
                        if leader_of(*p) != node {
                            fp.error = protocol::NOT_LEADER_OR_FOLLOWER;
                        } else if *offset > len || *offset < 0 {
                            fp.error = protocol::OFFSET_OUT_OF_RANGE;
                        } else {
                            // Batches start at multiples of batch_size, as if produced that
                            // way: a fetch from the middle of one gets the whole batch.
                            let first = (*offset as usize / cfg.batch_size) * cfg.batch_size;
                            for chunk_start in (first..log.len()).step_by(cfg.batch_size) {
                                let end = (chunk_start + cfg.batch_size).min(log.len());
                                let mut b =
                                    encode_batch(&log[chunk_start..end], cfg.fetch_compression)?;
                                b[..8].copy_from_slice(&(chunk_start as i64).to_be_bytes());
                                fp.records.extend_from_slice(&b);
                                any = true;
                            }
                        }
                        any |= fp.error != 0;
                        out.push(fp);
                    }
                    if any || Instant::now() >= until {
                        s.fetches += 1;
                        break out;
                    }
                    drop(s);
                    thread::sleep(Duration::from_millis(10));
                };
                reply(
                    &mut conn,
                    Response::Fetch {
                        error: 0,
                        partitions: out,
                    },
                )?;
            }
            Request::Produce {
                acks,
                topic,
                partition,
                records,
                ..
            } => {
                let error = {
                    let mut s = st.lock().unwrap();
                    *s.produced_on.entry(node).or_default() += 1;
                    if cfg.denied.contains(&topic) {
                        protocol::TOPIC_AUTHORIZATION_FAILED
                    } else if leader_of(partition) != node {
                        protocol::NOT_LEADER_OR_FOLLOWER
                    } else if cfg.leader_moves_once && !s.leader_moved {
                        s.leader_moved = true;
                        protocol::NOT_LEADER_OR_FOLLOWER
                    } else {
                        0
                    }
                };
                let mut base_offset = -1;
                if error == 0 {
                    let decoded = decode_batches(&records)?;
                    let mut s = st.lock().unwrap();
                    let log = s.logs.entry((topic.clone(), partition)).or_default();
                    base_offset = log.len() as i64;
                    log.extend(decoded);
                }
                if acks != 0 {
                    reply(
                        &mut conn,
                        Response::Produce(Produced {
                            error,
                            base_offset,
                            message: None,
                        }),
                    )?;
                }
            }
        }
    }
}

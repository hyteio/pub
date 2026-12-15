use pub_core::module::connect_any;
use pub_core::{Context, Destination, Endpoint, ErrorKind, Field, Message, Module, Trace, Value};
use pub_kafka::KafkaModule;
use pub_kafka::mock::{MockCluster, MockConfig, leader_of};
use pub_kafka::records::partition_for_key;
use pub_kafka::sasl::Mechanism;

fn ctx() -> Context {
    Context {
        trace: Trace::default(),
        scheme: KafkaModule.schemes()[0],
    }
}

fn connect(url: &str) -> pub_core::Result<Box<dyn pub_core::Session>> {
    KafkaModule.connect(&Endpoint::parse(url).unwrap(), &ctx())
}

fn kind(e: &anyhow::Error) -> Option<ErrorKind> {
    pub_core::error::kind_of(e)
}

fn send(s: &mut Box<dyn pub_core::Session>, topic: &str, m: &Message) -> pub_core::Result<()> {
    s.send(&Destination::new(topic), m)
}

#[test]
fn ping_shows_the_cluster() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("?client-id=orders-app")).unwrap();
    let info = s.info();
    assert!(info.contains(&("cluster_id".into(), "mock-cluster".into())));
    assert!(info.contains(&("produce_versions".into(), "3-12".into())));
    let brokers = &info.iter().find(|(k, _)| k == "brokers").unwrap().1;
    assert!(
        brokers.starts_with("1=127.0.0.1:") && brokers.contains(", 2=127.0.0.1:"),
        "{brokers}"
    );
    assert!(c.client_ids().iter().all(|id| id == "orders-app"));
}

#[test]
fn keys_pick_partitions_like_java_and_reach_the_leader() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("")).unwrap();
    let mut m = Message::new("hello");
    m.set_field(Field::Key, "customer-42").unwrap();
    m.set_field(Field::ContentType, "text/plain").unwrap();
    m.set_property("region", Value::String("EU".into()));
    send(&mut s, "orders", &m).unwrap();
    send(&mut s, "orders", &m).unwrap();

    let p = partition_for_key(b"customer-42", 4) as i32;
    let stored = c.records("orders", p);
    assert_eq!(stored.len(), 2, "both on the key's partition");
    assert_eq!(stored[0].key.as_deref(), Some(&b"customer-42"[..]));
    assert_eq!(stored[0].value.as_deref(), Some(&b"hello"[..]));
    assert!(
        stored[0]
            .headers
            .contains(&("content-type".into(), Some(b"text/plain".to_vec())))
    );
    assert!(
        stored[0]
            .headers
            .contains(&("region".into(), Some(b"EU".to_vec())))
    );
    // Sent to that partition's leader, which may not be the bootstrap broker.
    let (one, two) = c.produced_on();
    assert_eq!(
        if leader_of(p) == 1 {
            (one, two)
        } else {
            (two, one)
        },
        (2, 0)
    );
}

#[test]
fn every_partition_is_reachable() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("")).unwrap();
    for p in 0..4 {
        let mut s2 = connect(&c.url(&format!("?partition={p}"))).unwrap();
        send(&mut s2, "orders", &Message::new(format!("p{p}"))).unwrap();
    }
    for p in 0..4 {
        assert_eq!(c.records("orders", p).len(), 1, "partition {p}");
    }
    // Keyless messages from one command stay on one partition.
    for i in 0..5 {
        send(&mut s, "orders", &Message::new(format!("k{i}"))).unwrap();
    }
    let counts: Vec<usize> = (0..4).map(|p| c.records("orders", p).len()).collect();
    assert!(counts.contains(&6), "{counts:?}");
    let e = connect(&c.url("?partition=9")).unwrap();
    let mut e = e;
    let err = send(&mut e, "orders", &Message::new("x")).unwrap_err();
    assert_eq!(kind(&err), Some(ErrorKind::Usage));
}

#[test]
fn keys_from_settings_and_group_ids() {
    let c = MockCluster::start(MockConfig::default());
    // Everything on partition 0, so the last stored record is the last sent.
    let key_of = |c: &MockCluster| {
        c.records("orders", 0)
            .last()
            .map(|r| r.key.clone().map(|k| String::from_utf8(k).unwrap()))
            .unwrap()
    };
    // ?record-key= is the default key.
    let mut s = connect(&c.url("?record-key=from-url&partition=0")).unwrap();
    send(&mut s, "orders", &Message::new("a")).unwrap();
    assert_eq!(key_of(&c).as_deref(), Some("from-url"));
    // A message's own key beats it.
    let mut m = Message::new("b");
    m.set_field(Field::Key, "own").unwrap();
    send(&mut s, "orders", &m).unwrap();
    assert_eq!(key_of(&c).as_deref(), Some("own"));

    // group-id becomes the key, unless mapping is off.
    let mut g = Message::new("c");
    g.set_field(Field::GroupId, "group-7").unwrap();
    let mut s = connect(&c.url("?partition=0")).unwrap();
    send(&mut s, "orders", &g).unwrap();
    assert_eq!(key_of(&c).as_deref(), Some("group-7"));
    let mut s = connect(&c.url("?map-group-id-to-key=false&partition=0")).unwrap();
    send(&mut s, "orders", &g).unwrap();
    assert_eq!(key_of(&c), None);
}

#[test]
fn gzip_and_acks() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("?compression=gzip&partition=0")).unwrap();
    send(&mut s, "orders", &Message::new("x".repeat(1000))).unwrap();
    assert_eq!(
        c.records("orders", 0)[0].value.as_ref().unwrap().len(),
        1000
    );
    // acks=0: nothing comes back, the send still lands.
    let mut s = connect(&c.url("?acks=0&partition=0")).unwrap();
    send(&mut s, "orders", &Message::new("fire")).unwrap();
    s.close().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert_eq!(c.records("orders", 0).len(), 2);
}

#[test]
fn errors() {
    let c = MockCluster::start(MockConfig {
        denied: vec!["secret".into()],
        topics: vec![("orders".into(), 1), ("secret".into(), 1)],
        ..Default::default()
    });
    let mut s = connect(&c.url("")).unwrap();
    let e = send(&mut s, "missing", &Message::new("x")).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage));
    assert!(e.to_string().contains("doesn't exist"), "{e}");
    let e = send(&mut s, "secret", &Message::new("x")).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Auth));
    for bad in ["", "a b", "a/b", ".."] {
        assert!(send(&mut s, bad, &Message::new("x")).is_err(), "{bad}");
    }
}

#[test]
fn a_moved_leader_is_retried() {
    let c = MockCluster::start(MockConfig {
        leader_moves_once: true,
        ..Default::default()
    });
    let mut s = connect(&c.url("?partition=0")).unwrap();
    send(&mut s, "orders", &Message::new("x")).unwrap();
    assert_eq!(c.records("orders", 0).len(), 1);
}

#[test]
fn old_brokers_are_refused() {
    let c = MockCluster::start(MockConfig {
        old_broker: true,
        ..Default::default()
    });
    let e = connect(&c.url("")).err().unwrap();
    assert_eq!(kind(&e), Some(ErrorKind::Unsupported));
    assert!(e.to_string().contains("Kafka 4.0"), "{e}");
}

#[test]
fn sasl_logins() {
    for mech in [
        Mechanism::ScramSha512,
        Mechanism::ScramSha256,
        Mechanism::Plain,
    ] {
        let c = MockCluster::start(MockConfig {
            sasl: Some((mech, "app".into(), "s3cret".into())),
            ..Default::default()
        });
        let url = c.url("").replace("kafka://", "kafka://app:s3cret@");
        // PLAIN over plain TCP needs asking for; SCRAM is found by auto.
        let url = if mech == Mechanism::Plain {
            format!("{url}?sasl-mechanism=PLAIN")
        } else {
            url
        };
        let mut s = connect(&url).unwrap_or_else(|e| panic!("{mech:?}: {e:#}"));
        assert!(s.info().contains(&("sasl".into(), mech.name().into())));
        // The leader connection logs in too.
        for p in 0..2 {
            let mut m = Message::new("x");
            m.set_field(Field::Key, &format!("k{p}")).unwrap();
            send(&mut s, "orders", &m).unwrap();
        }
        let bad = c.url("").replace("kafka://", "kafka://app:wrong@");
        let bad = if mech == Mechanism::Plain {
            format!("{bad}?sasl-mechanism=PLAIN")
        } else {
            bad
        };
        let e = connect(&bad).err().unwrap();
        assert_eq!(kind(&e), Some(ErrorKind::Auth), "{mech:?}: {e:#}");
    }
    // auto tried SCRAM-SHA-512 first, then reconnected with what the broker offered.
    let c = MockCluster::start(MockConfig {
        sasl: Some((Mechanism::ScramSha256, "app".into(), "s3cret".into())),
        ..Default::default()
    });
    connect(&c.url("").replace("kafka://", "kafka://app:s3cret@")).unwrap();
    assert_eq!(c.handshakes()[..2], ["SCRAM-SHA-512", "SCRAM-SHA-256"]);
    // auto won't fall back to PLAIN without TLS.
    let c = MockCluster::start(MockConfig {
        sasl: Some((Mechanism::Plain, "app".into(), "s3cret".into())),
        ..Default::default()
    });
    let e = connect(&c.url("").replace("kafka://", "kafka://app:s3cret@"))
        .err()
        .unwrap();
    assert!(e.to_string().contains("unencrypted"), "{e}");
}

#[test]
fn bootstrap_lists() {
    let c = MockCluster::start(MockConfig::default());
    let down = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let url = format!(
        "kafka://{down},kafka://{}?randomize=false&connect-timeout=2s",
        c.addrs[0]
    );
    let ep = Endpoint::parse(&url).unwrap();
    let mut s = connect_any(&KafkaModule, &ep, &ctx()).unwrap();
    assert!(
        s.info()
            .contains(&("cluster_id".into(), "mock-cluster".into()))
    );
}

// ---- receiving and browsing

use pub_core::module::ReceiveOptions;
use pub_kafka::records::{Compression, Record};
use std::time::Duration;

fn rec(key: Option<&str>, value: &str) -> Record {
    Record {
        key: key.map(|k| k.as_bytes().to_vec()),
        value: Some(value.as_bytes().to_vec()),
        headers: Vec::new(),
        timestamp: 1_700_000_000_000,
    }
}

fn opts(count: Option<usize>, timeout_ms: u64) -> ReceiveOptions {
    ReceiveOptions {
        count,
        timeout: Some(Duration::from_millis(timeout_ms)),
        ack: true,
        ..Default::default()
    }
}

fn bodies(msgs: &[Message]) -> Vec<String> {
    msgs.iter()
        .map(|m| String::from_utf8_lossy(&m.body).into_owned())
        .collect()
}

fn browse(url: &str, o: &ReceiveOptions) -> pub_core::Result<Vec<Message>> {
    let mut s = connect(url)?;
    let mut out = Vec::new();
    s.browse(&Destination::new("orders"), o, &mut |m| {
        out.push(m);
        Ok(())
    })?;
    Ok(out)
}

#[test]
fn browse_reads_every_partition_to_its_end() {
    for compression in [Compression::None, Compression::Gzip, Compression::Zstd] {
        let c = MockCluster::start(MockConfig {
            fetch_compression: compression,
            ..Default::default()
        });
        // Partitions 0 and 2 lead on node 1, 1 and 3 on node 2; batches of 3.
        c.append(
            "orders",
            0,
            (0..7).map(|i| rec(None, &format!("p0-{i}"))).collect(),
        );
        c.append("orders", 3, vec![rec(Some("k"), "p3-0")]);
        let got = browse(&c.url(""), &opts(None, 5_000)).unwrap();
        let mut b = bodies(&got);
        b.sort();
        let mut want: Vec<String> = (0..7).map(|i| format!("p0-{i}")).collect();
        want.push("p3-0".into());
        assert_eq!(b, want, "{compression:?}");
        // Per partition, in offset order.
        let p0: Vec<&Message> = got
            .iter()
            .filter(|m| m.protocol.contains(&("partition".into(), "0".into())))
            .collect();
        assert_eq!(p0[6].field(Field::MessageId), Some("orders-0@6"));
        assert!(p0.windows(2).all(|w| w[0].body < w[1].body));
    }
}

#[test]
fn offsets_partition_and_count() {
    let c = MockCluster::start(MockConfig::default());
    c.append(
        "orders",
        2,
        (0..10).map(|i| rec(None, &i.to_string())).collect(),
    );
    let b = |q: &str, o| bodies(&browse(&c.url(q), &o).unwrap());
    assert_eq!(
        b("?partition=2&offset=7", opts(None, 5_000)),
        ["7", "8", "9"]
    );
    assert_eq!(b("?partition=2&offset=-2", opts(None, 5_000)), ["8", "9"]);
    assert_eq!(b("?partition=2&offset=4", opts(Some(2), 5_000)), ["4", "5"]);
    // Past the end: nothing to browse.
    assert!(b("?partition=2&offset=99", opts(None, 5_000)).is_empty());
    assert!(b("?partition=1", opts(None, 5_000)).is_empty());
    let e = browse(&c.url("?partition=9"), &opts(None, 1_000)).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage));
    let e = browse(&c.url("?offset=soon"), &opts(None, 1_000)).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Config));
}

#[test]
fn received_fields_come_back() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("?partition=1")).unwrap();
    let mut m = Message::new("hello");
    m.set_field(Field::Key, "customer-42").unwrap();
    m.set_field(Field::CorrelationId, "c-1").unwrap();
    m.set_field(Field::ContentType, "application/json").unwrap();
    m.set_property("region", Value::String("EU".into()));
    send(&mut s, "orders", &m).unwrap();
    let got = browse(&c.url("?partition=1"), &opts(None, 5_000)).unwrap();
    let r = &got[0];
    assert_eq!(r.field(Field::Key), Some("customer-42"));
    assert_eq!(r.field(Field::GroupId), Some("customer-42"), "mapped");
    assert_eq!(r.field(Field::CorrelationId), Some("c-1"));
    assert_eq!(r.field(Field::ContentType), Some("application/json"));
    assert_eq!(r.field(Field::Destination), Some("orders"));
    assert!(r.field(Field::Timestamp).is_some());
    assert_eq!(
        r.property("region").map(|v| v.to_string()),
        Some("EU".into())
    );
    let unmapped = browse(
        &c.url("?partition=1&map-group-id-to-key=false"),
        &opts(None, 5_000),
    )
    .unwrap();
    assert_eq!(unmapped[0].field(Field::GroupId), None);
}

#[test]
fn recv_waits_for_new_records_from_latest() {
    let c = MockCluster::start(MockConfig::default());
    c.append("orders", 0, vec![rec(None, "old")]);
    let url = c.url("");
    let sender = {
        let url = url.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(400));
            let mut s = connect(&url).unwrap();
            for i in 0..3 {
                send(&mut s, "orders", &Message::new(format!("new-{i}"))).unwrap();
            }
        })
    };
    let mut s = connect(&url).unwrap();
    let mut got = Vec::new();
    let n = s
        .receive(
            &Destination::new("orders"),
            &opts(Some(3), 10_000),
            &mut |m| {
                got.push(m);
                Ok(())
            },
        )
        .unwrap();
    sender.join().unwrap();
    assert_eq!(n, 3);
    assert_eq!(bodies(&got), ["new-0", "new-1", "new-2"]);

    // A timeout with nothing new ends it with none.
    let mut none = 0;
    s.receive(&Destination::new("orders"), &opts(None, 300), &mut |_| {
        none += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(none, 0);
    assert!(c.fetches() > 0);
}

#[test]
fn selectors_are_refused() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("")).unwrap();
    let o = ReceiveOptions {
        selector: Some("a = 1".into()),
        ..opts(None, 100)
    };
    let e = s
        .receive(&Destination::new("orders"), &o, &mut |_| Ok(()))
        .unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Unsupported));
}

#[test]
fn zstd_sends() {
    let c = MockCluster::start(MockConfig::default());
    let mut s = connect(&c.url("?compression=zstd&partition=0")).unwrap();
    send(&mut s, "orders", &Message::new("squeeze me".repeat(50))).unwrap();
    assert_eq!(
        c.records("orders", 0)[0].value.as_deref(),
        Some("squeeze me".repeat(50).as_bytes())
    );
}

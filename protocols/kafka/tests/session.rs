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
    let s = connect(&c.url("?client-id=orders-app")).unwrap();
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
    let s = connect_any(&KafkaModule, &ep, &ctx()).unwrap();
    assert!(
        s.info()
            .contains(&("cluster_id".into(), "mock-cluster".into()))
    );
}

//! JetStream against the mock server's small JetStream.

use std::thread;
use std::time::{Duration, Instant};

use pub_core::module::DestinationKinds;
use pub_core::{
    Context, Destination, Endpoint, ErrorKind, Field, Message, Module, ReceiveOptions, Session,
    Trace,
};
use pub_nats::NatsModule;
use pub_nats::codec::Frame;
use pub_nats::mock::{MockConfig, MockServer};

fn ctx() -> Context {
    Context {
        trace: Trace::default(),
        scheme: NatsModule.schemes()[0],
    }
}

fn connect(url: &str) -> pub_core::Result<Box<dyn Session>> {
    let mut ep = Endpoint::parse(url).unwrap();
    NatsModule.prepare_endpoint(&mut ep).unwrap();
    NatsModule.connect(&ep, &ctx())
}

fn kind(e: &anyhow::Error) -> Option<ErrorKind> {
    pub_core::error::kind_of(e)
}

/// A JetStream server with ORDERS capturing `orders.>`.
fn server() -> MockServer {
    let s = MockServer::start(MockConfig {
        jetstream: true,
        ..Default::default()
    });
    s.add_stream("ORDERS", &["orders.>"]);
    s
}

fn send(s: &mut Box<dyn Session>, subject: &str, body: &str) {
    s.send(&Destination::new(subject), &Message::new(body))
        .unwrap();
}

fn opts(count: usize) -> ReceiveOptions {
    ReceiveOptions {
        count: Some(count),
        timeout: Some(Duration::from_secs(5)),
        ack: true,
        ..Default::default()
    }
}

fn read(
    s: &mut Box<dyn Session>,
    subject: &str,
    o: &ReceiveOptions,
    browse: bool,
) -> pub_core::Result<Vec<Message>> {
    let mut got = Vec::new();
    let dest = Destination::new(subject);
    let mut sink = |m: Message| {
        got.push(m);
        Ok(())
    };
    if browse {
        s.browse(&dest, o, &mut sink)?;
    } else {
        s.receive(&dest, o, &mut sink)?;
    }
    Ok(got)
}

fn bodies(msgs: &[Message]) -> Vec<String> {
    msgs.iter()
        .map(|m| String::from_utf8_lossy(&m.body).into_owned())
        .collect()
}

fn names_lookups(server: &MockServer) -> usize {
    server
        .log()
        .iter()
        .filter(|f| matches!(f, Frame::Pub(p) if p.subject == "$JS.API.STREAM.NAMES"))
        .count()
}

#[test]
fn sends_are_stored_and_acknowledged() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    send(&mut s, "orders.new", "one");
    send(&mut s, "orders.eu.new", "two");
    // Not captured: core NATS.
    send(&mut s, "billing.new", "x");
    // A repeated Nats-Msg-Id is stored once.
    for _ in 0..2 {
        let mut m = Message::new("three");
        m.protocol.push(("Nats-Msg-Id".into(), "m-3".into()));
        s.send(&Destination::new("orders.new"), &m).unwrap();
    }
    let stored = server.stream_messages("ORDERS");
    assert_eq!(
        stored.iter().map(|m| m.payload.clone()).collect::<Vec<_>>(),
        [b"one".to_vec(), b"two".to_vec(), b"three".to_vec()]
    );
    // One lookup per subject.
    assert_eq!(names_lookups(&server), 3);

    // JetStream keeps no reply subject: refused rather than lost.
    let mut m = Message::new("r");
    m.set_field(Field::ReplyTo, "replies.1").unwrap();
    let e = s.send(&Destination::new("orders.new"), &m).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage), "{e:#}");
    assert!(format!("{e:#}").contains("jetstream=off"), "{e:#}");

    // jetstream=on insists on a stream; off never asks.
    let mut on = connect(&server.url("?jetstream=on")).unwrap();
    let e = on
        .send(&Destination::new("billing.new"), &Message::new("x"))
        .unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage), "{e:#}");
    assert!(
        format!("{e:#}").contains("no JetStream stream captures"),
        "{e:#}"
    );
    let before = names_lookups(&server);
    let mut off = connect(&server.url("?jetstream=off")).unwrap();
    send(&mut off, "orders.new", "core");
    assert_eq!(names_lookups(&server), before);
    // ... though the stream still stores what core NATS publishes to it.
    assert_eq!(server.stream_messages("ORDERS").len(), 4);
}

#[test]
fn servers_without_jetstream_stay_core() {
    let server = MockServer::start(MockConfig::default());
    let mut s = connect(&server.url("")).unwrap();
    send(&mut s, "orders.new", "x");
    assert_eq!(names_lookups(&server), 0);

    // Asked for, it's explained.
    let mut s = connect(&server.url("?jetstream=on")).unwrap();
    let e = s
        .send(&Destination::new("orders.new"), &Message::new("x"))
        .unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Unsupported), "{e:#}");
    assert!(
        format!("{e:#}").contains("JetStream isn't available"),
        "{e:#}"
    );
    let e = read(&mut s, "orders.new", &opts(1), true).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Unsupported), "{e:#}");
}

#[test]
fn receive_acks_each_message() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    for b in ["one", "two", "three"] {
        send(&mut s, "orders.new", b);
    }
    let mut r = connect(&server.url("?deliver=all")).unwrap();
    let got = read(&mut r, "orders.new", &opts(2), false).unwrap();
    assert_eq!(bodies(&got), ["one", "two"]);
    let m = &got[1];
    assert_eq!(m.field(Field::MessageId), Some("ORDERS@2"));
    assert_eq!(m.field(Field::Destination), Some("orders.new"));
    assert_eq!(m.field(Field::DeliveryCount), Some("1"));
    assert_eq!(m.field(Field::Redelivered), Some("false"));
    assert_eq!(m.field(Field::ReplyTo), None);
    assert!(m.field(Field::Timestamp).is_some());
    assert!(m.protocol.contains(&("stream".into(), "ORDERS".into())));
    assert!(m.protocol.contains(&("sequence".into(), "2".into())));
    assert_eq!(server.acks(), 2);
    // The ephemeral consumer is gone, and it asked for explicit acks with the default ack-wait.
    assert!(server.consumers().is_empty());
    let cfg = &server.consumer_configs()[0];
    assert_eq!(cfg["ack_policy"], "explicit");
    assert_eq!(cfg["ack_wait"], 30_000_000_000u64);
    assert_eq!(cfg["deliver_policy"], "all");
    assert_eq!(cfg["filter_subject"], "orders.new");
    assert!(cfg.get("durable_name").is_none());

    // --no-ack: nothing acked.
    let o = ReceiveOptions {
        ack: false,
        ..opts(1)
    };
    read(&mut r, "orders.new", &o, false).unwrap();
    assert_eq!(server.acks(), 2);
    assert_eq!(server.consumer_configs()[1]["ack_policy"], "none");

    // Selectors aren't JetStream's.
    let o = ReceiveOptions {
        selector: Some("a = 1".into()),
        ..opts(1)
    };
    assert_eq!(
        kind(&read(&mut r, "orders.new", &o, false).unwrap_err()),
        Some(ErrorKind::Unsupported)
    );
}

#[test]
fn receive_starts_with_new_messages() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    send(&mut s, "orders.new", "old");
    let url = server.url("");
    let h = thread::spawn(move || {
        let mut r = connect(&url).unwrap();
        read(&mut r, "orders.>", &opts(1), false).unwrap()
    });
    // Wait until the consumer exists, then publish.
    let start = Instant::now();
    while server.consumers().is_empty() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(10));
    }
    send(&mut s, "orders.eu.new", "new");
    let got = h.join().unwrap();
    assert_eq!(bodies(&got), ["new"]);
    assert_eq!(got[0].field(Field::Destination), Some("orders.eu.new"));
    assert_eq!(server.consumer_configs()[0]["deliver_policy"], "new");

    // A timeout with nothing new ends quietly, after about the time given.
    let mut r = connect(&server.url("")).unwrap();
    let o = ReceiveOptions {
        timeout: Some(Duration::from_millis(300)),
        ..opts(1)
    };
    let start = Instant::now();
    assert!(read(&mut r, "orders.new", &o, false).unwrap().is_empty());
    assert!(start.elapsed() < Duration::from_secs(3));
}

#[test]
fn start_positions() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    for (subject, b) in [
        ("orders.a", "a1"),
        ("orders.b", "b1"),
        ("orders.a", "a2"),
        ("orders.b", "b2"),
    ] {
        send(&mut s, subject, b);
    }
    let all = |q: &str| {
        let mut r = connect(&server.url(q)).unwrap();
        let o = ReceiveOptions {
            count: None,
            timeout: Some(Duration::from_millis(300)),
            ..opts(0)
        };
        bodies(&read(&mut r, "orders.>", &o, false).unwrap())
    };
    assert_eq!(all("?start-sequence=3"), ["a2", "b2"]);
    assert_eq!(all("?deliver=last"), ["b2"]);
    assert_eq!(all("?deliver=last-per-subject"), ["a2", "b2"]);
    let cfgs = server.consumer_configs();
    assert_eq!(cfgs[0]["deliver_policy"], "by_start_sequence");
    assert_eq!(cfgs[0]["opt_start_seq"], 3);
    assert_eq!(cfgs[2]["deliver_policy"], "last_per_subject");

    let mut r = connect(&server.url("?start-time=2026-11-29T10:00:00Z")).unwrap();
    read(
        &mut r,
        "orders.>",
        &ReceiveOptions {
            timeout: Some(Duration::from_millis(100)),
            ..opts(1)
        },
        false,
    )
    .unwrap();
    let cfg = server.consumer_configs().pop().unwrap();
    assert_eq!(cfg["deliver_policy"], "by_start_time");
    assert_eq!(cfg["opt_start_time"], "2026-11-29T10:00:00Z");

    assert_eq!(
        kind(
            &connect(&server.url("?deliver=last&start-sequence=2"))
                .err()
                .unwrap()
        ),
        Some(ErrorKind::Config)
    );
}

#[test]
fn durable_consumers_resume_and_unsubscribe() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    for b in ["one", "two", "three"] {
        send(&mut s, "orders.new", b);
    }
    let durable = |count| ReceiveOptions {
        subscription: Some("audit".into()),
        timeout: Some(Duration::from_millis(500)),
        ..opts(count)
    };
    let mut r = connect(&server.url("?deliver=all")).unwrap();
    assert_eq!(
        bodies(&read(&mut r, "orders.new", &durable(2), false).unwrap()),
        ["one", "two"]
    );
    assert_eq!(
        server.consumers(),
        [("ORDERS".into(), "audit".into(), true)]
    );
    assert_eq!(server.consumer_configs()[0]["durable_name"], "audit");
    assert_eq!(server.consumer_configs()[0]["ack_policy"], "explicit");
    // Picks up where it left off, on a new connection.
    let mut r = connect(&server.url("")).unwrap();
    assert_eq!(
        bodies(&read(&mut r, "orders.new", &durable(5), false).unwrap()),
        ["three"]
    );
    // Created once.
    assert_eq!(server.consumer_configs().len(), 1);

    // Unsubscribe deletes it; twice is an error. The subject finds the stream, or stream= names it.
    r.unsubscribe(&Destination::new("orders.new"), "audit")
        .unwrap();
    assert!(server.consumers().is_empty());
    let e = r
        .unsubscribe(&Destination::new("orders.new"), "audit")
        .unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage), "{e:#}");
    let mut named = connect(&server.url("?stream=ORDERS")).unwrap();
    let e = named
        .unsubscribe(&Destination::new(""), "audit")
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("no consumer named audit"),
        "{e:#}"
    );
    let e = r.unsubscribe(&Destination::new(""), "audit").unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage), "{e:#}");

    // jetstream=off can't do it.
    let mut off = connect(&server.url("?jetstream=off")).unwrap();
    let e = read(&mut off, "orders.new", &durable(1), false).unwrap_err();
    assert!(format!("{e:#}").contains("jetstream=off"), "{e:#}");

    // A queue group stays core NATS in auto; with --durable it's refused.
    let mut q = connect(&server.url("?queue-group=workers")).unwrap();
    let o = ReceiveOptions {
        timeout: Some(Duration::from_millis(200)),
        ..opts(1)
    };
    assert!(read(&mut q, "orders.new", &o, false).unwrap().is_empty());
    assert_eq!(server.consumers().len(), 0);
    let e = read(&mut q, "orders.new", &durable(1), false).unwrap_err();
    assert!(format!("{e:#}").contains("queue-group"), "{e:#}");

    // --durable needs a stream.
    let e = read(&mut r, "billing.new", &durable(1), false).unwrap_err();
    assert!(
        format!("{e:#}").contains("no JetStream stream captures"),
        "{e:#}"
    );
}

#[test]
fn unacknowledged_messages_come_back() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    send(&mut s, "orders.new", "one");
    let o = ReceiveOptions {
        subscription: Some("worker".into()),
        ..opts(1)
    };
    // The sink fails: no ack.
    let mut r = connect(&server.url("?deliver=all&ack-wait=200ms")).unwrap();
    let e = r
        .receive(&Destination::new("orders.new"), &o, &mut |_| {
            Err(pub_core::err!(Io, "disk full"))
        })
        .unwrap_err();
    assert!(format!("{e:#}").contains("disk full"));
    assert_eq!(server.acks(), 0);
    assert_eq!(server.consumer_configs()[0]["ack_wait"], 200_000_000u64);

    let mut r = connect(&server.url("")).unwrap();
    let got = read(&mut r, "orders.new", &o, false).unwrap();
    assert_eq!(bodies(&got), ["one"]);
    assert_eq!(got[0].field(Field::DeliveryCount), Some("2"));
    assert_eq!(got[0].field(Field::Redelivered), Some("true"));
    assert_eq!(server.acks(), 1);
    assert_eq!(server.unacked("ORDERS", "worker"), 0);
}

#[test]
fn browse_reads_to_the_end_without_consuming() {
    let server = server();
    let mut s = connect(&server.url("")).unwrap();
    for (subject, b) in [
        ("orders.new", "one"),
        ("orders.eu.new", "two"),
        ("orders.new", "three"),
    ] {
        send(&mut s, subject, b);
    }
    let long = ReceiveOptions {
        count: None,
        timeout: Some(Duration::from_secs(10)),
        ..opts(0)
    };
    let start = Instant::now();
    let got = read(&mut s, "orders.>", &long, true).unwrap();
    assert!(start.elapsed() < Duration::from_secs(3), "browse waited");
    assert_eq!(bodies(&got), ["one", "two", "three"]);
    // Again: nothing was consumed. A subject filters, -n stops early.
    assert_eq!(
        bodies(&read(&mut s, "orders.new", &long, true).unwrap()),
        ["one", "three"]
    );
    assert_eq!(
        bodies(&read(&mut s, "orders.>", &opts(2), true).unwrap()),
        ["one", "two"]
    );
    assert_eq!(server.acks(), 0);
    assert!(server.consumers().is_empty());
    let cfg = &server.consumer_configs()[0];
    assert_eq!(cfg["ack_policy"], "none");
    assert_eq!(cfg["deliver_policy"], "all");
    assert_eq!(cfg["mem_storage"], true);

    // The whole stream by name, with no subject.
    let mut named = connect(&server.url("?stream=ORDERS")).unwrap();
    assert_eq!(read(&mut named, "", &long, true).unwrap().len(), 3);
    assert!(server.consumer_configs()[3].get("filter_subject").is_none());

    // An empty stream is a fine answer.
    server.add_stream("EMPTY", &["empty.>"]);
    assert!(read(&mut s, "empty.x", &long, true).unwrap().is_empty());
    // No stream: explained.
    let e = read(&mut s, "billing.new", &long, true).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Usage), "{e:#}");
}

#[test]
fn streams_are_listed() {
    let server = server();
    server.add_stream("BILLING", &["billing.*", "invoices.>"]);
    server.add_stream("KV_settings", &["$KV.settings.>"]);
    server.add_stream("AUDIT", &["audit"]);
    let mut s = connect(&server.url("")).unwrap();
    send(&mut s, "orders.new", "12345");
    let kinds = |internal| DestinationKinds {
        queues: true,
        topics: true,
        internal,
    };
    assert_eq!(
        s.list_destinations(kinds(false), Duration::ZERO).unwrap(),
        [
            "stream://AUDIT subjects=audit messages=0 bytes=0",
            "stream://BILLING subjects=billing.*,invoices.> messages=0 bytes=0",
            "stream://ORDERS subjects=orders.> messages=1 bytes=5",
        ]
    );
    assert_eq!(
        s.list_destinations(kinds(true), Duration::ZERO)
            .unwrap()
            .len(),
        4
    );
    let e = s.create_destination(&Destination::new("X")).unwrap_err();
    assert!(format!("{e:#}").contains("nats stream add"));

    let info = s.info();
    assert!(
        info.contains(&("jetstream".into(), "true".into())),
        "{info:?}"
    );
    assert!(
        info.contains(&("jetstream_streams".into(), "4".into())),
        "{info:?}"
    );
}

#[test]
fn domains_and_ambiguous_subjects() {
    let server = MockServer::start(MockConfig {
        jetstream: true,
        js_domain: Some("hub".into()),
        ..Default::default()
    });
    server.add_stream("ORDERS", &["orders.>"]);
    let mut s = connect(&server.url("?js-domain=hub")).unwrap();
    send(&mut s, "orders.new", "x");
    assert!(
        server
            .log()
            .iter()
            .any(|f| matches!(f, Frame::Pub(p) if p.subject == "$JS.hub.API.STREAM.NAMES"))
    );
    assert_eq!(server.stream_messages("ORDERS").len(), 1);

    // A wildcard can span two streams.
    server.add_stream("ORDERS_EU", &["orders_eu.>"]);
    server.add_stream("MORE", &["orders.eu.>"]);
    let e = read(&mut s, "orders.>", &opts(1), true).unwrap_err();
    assert!(format!("{e:#}").contains("stream=NAME"), "{e:#}");
}

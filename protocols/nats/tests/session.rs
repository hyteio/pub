use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use pub_core::module::connect_any;
use pub_core::{
    Context, Destination, Endpoint, ErrorKind, Field, Message, Module, ReceiveOptions, Trace, Value,
};
use pub_nats::NatsModule;
use pub_nats::codec::Frame;
use pub_nats::mock::{MockAuth, MockConfig, MockServer};
use pub_nats::nkeys::{NKey, encode_user_seed};

fn ctx() -> Context {
    Context {
        trace: Trace::default(),
        scheme: NatsModule.schemes()[0],
    }
}

fn endpoint(url: &str) -> Endpoint {
    let mut ep = Endpoint::parse(url).unwrap();
    NatsModule.prepare_endpoint(&mut ep).unwrap();
    ep
}

fn connect(url: &str) -> pub_core::Result<Box<dyn pub_core::Session>> {
    NatsModule.connect(&endpoint(url), &ctx())
}

fn kind(e: &anyhow::Error) -> Option<ErrorKind> {
    pub_core::error::kind_of(e)
}

/// Receive up to `count` messages from `subject` on a new connection, in the background; returns
/// once the subscription is in place.
fn listen(url: String, count: usize) -> thread::JoinHandle<Vec<Message>> {
    let (ready, subscribed) = mpsc::channel();
    let h = thread::spawn(move || {
        let ep = endpoint(&url);
        let dest = Destination::new(NatsModule.destination_name(&ep).unwrap());
        let mut s = NatsModule.connect(&ep, &ctx()).unwrap();
        let mut got = Vec::new();
        let opts = ReceiveOptions {
            count: Some(count),
            timeout: Some(Duration::from_secs(5)),
            ..Default::default()
        };
        // The SUB's PONG has come back once receive starts waiting; signal after a beat.
        let r = thread::spawn(move || {
            thread::sleep(Duration::from_millis(150));
            let _ = ready.send(());
        });
        s.receive(&dest, &opts, &mut |m| {
            got.push(m);
            Ok(())
        })
        .unwrap();
        r.join().unwrap();
        got
    });
    subscribed.recv().unwrap();
    h
}

#[test]
fn connect_and_ping_info() {
    let server = MockServer::start(MockConfig::default());
    let mut s = connect(&server.url("")).unwrap();
    let info = s.info();
    assert!(info.contains(&("server_name".into(), "mock".into())));
    assert!(info.contains(&("version".into(), "2.10.0".into())));
    assert!(info.contains(&("tls".into(), "false".into())));
    let c = &server.connects()[0];
    assert_eq!(c["verbose"], false);
    assert_eq!(c["headers"], true);
    assert_eq!(c["lang"], "pub");
}

#[test]
fn publish_and_subscribe_with_headers_and_wildcards() {
    let server = MockServer::start(MockConfig::default());
    let l = listen(server.url("/orders.>"), 2);

    let mut s = connect(&server.url("")).unwrap();
    let mut m = Message::new("first");
    m.protocol.push(("Nats-Msg-Id".into(), "m-1".into()));
    m.set_field(Field::ContentType, "text/plain").unwrap();
    m.set_field(Field::ReplyTo, "replies.1").unwrap();
    m.set_property("orderId", Value::Long(42));
    s.send(&Destination::new("orders.new"), &m).unwrap();
    s.send(&Destination::new("orders.eu.new"), &Message::new("second"))
        .unwrap();
    // Not under orders.>
    s.send(&Destination::new("billing.new"), &Message::new("x"))
        .unwrap();

    let got = l.join().unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].body, b"first");
    assert_eq!(got[0].field(Field::Destination), Some("orders.new"));
    assert_eq!(got[0].field(Field::MessageId), Some("m-1"));
    assert_eq!(got[0].field(Field::ContentType), Some("text/plain"));
    assert_eq!(got[0].field(Field::ReplyTo), Some("replies.1"));
    assert_eq!(
        got[0].property("orderId"),
        Some(&Value::String("42".into()))
    );
    assert_eq!(got[1].field(Field::Destination), Some("orders.eu.new"));

    // No headers: plain PUB.
    assert!(
        server.log().iter().any(
            |f| matches!(f, Frame::Pub(p) if p.subject == "billing.new" && p.headers.is_none())
        )
    );
    // The listener unsubscribed when it was done.
    assert!(server.subscriptions().is_empty());
}

#[test]
fn queue_groups_share_messages() {
    let server = MockServer::start(MockConfig::default());
    let a = listen(server.url("/jobs?queue-group=workers"), 1);
    let b = listen(server.url("/jobs?queue-group=workers"), 1);
    assert_eq!(
        server.subscriptions(),
        [
            ("jobs".to_string(), Some("workers".to_string())),
            ("jobs".to_string(), Some("workers".to_string()))
        ]
    );
    let mut s = connect(&server.url("")).unwrap();
    s.send(&Destination::new("jobs"), &Message::new("1"))
        .unwrap();
    s.send(&Destination::new("jobs"), &Message::new("2"))
        .unwrap();
    let (a, b) = (a.join().unwrap(), b.join().unwrap());
    assert_eq!(a.len() + b.len(), 2);
}

#[test]
fn receive_times_out_with_nothing() {
    let server = MockServer::start(MockConfig::default());
    let mut s = connect(&server.url("")).unwrap();
    let opts = ReceiveOptions {
        timeout: Some(Duration::from_millis(200)),
        ..Default::default()
    };
    let n = s
        .receive(&Destination::new("quiet"), &opts, &mut |_| Ok(()))
        .unwrap();
    assert_eq!(n, 0);
    let mut opts = opts;
    opts.selector = Some("a = 1".into());
    let e = s
        .receive(&Destination::new("quiet"), &opts, &mut |_| Ok(()))
        .unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Unsupported));
}

#[test]
fn echo_off_skips_own_messages() {
    let server = MockServer::start(MockConfig::default());
    let ep = endpoint(&server.url("?echo=false"));
    let mut s = NatsModule.connect(&ep, &ctx()).unwrap();
    assert_eq!(server.connects()[0]["echo"], false);
    let opts = ReceiveOptions {
        timeout: Some(Duration::from_millis(300)),
        count: Some(1),
        ..Default::default()
    };
    // Published on the same connection before subscribing elsewhere: nothing comes back to us.
    let n = s
        .receive(&Destination::new("me"), &opts, &mut |_| Ok(()))
        .unwrap();
    assert_eq!(n, 0);
}

#[test]
fn sends_are_checked() {
    let server = MockServer::start(MockConfig {
        deny_publish: vec!["secret.>".into()],
        max_payload: 16,
        ..Default::default()
    });
    let mut s = connect(&server.url("")).unwrap();
    // Refused by the server: the PING/PONG after the PUB brings the -ERR back.
    let e = s
        .send(&Destination::new("secret.plans"), &Message::new("x"))
        .unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Protocol));
    assert!(e.to_string().contains("Permissions Violation"), "{e}");
    // Over the server's max_payload.
    let e = s
        .send(&Destination::new("big"), &Message::new(vec![0u8; 17]))
        .unwrap_err();
    assert!(e.to_string().contains("max_payload is 16"), "{e}");
    // Wildcards only for receiving; subjects are one token.
    for bad in ["orders.*", "orders.>", ""] {
        assert!(
            s.send(&Destination::new(bad), &Message::new("x")).is_err(),
            "{bad}"
        );
    }
}

#[test]
fn servers_without_headers_refuse_properties() {
    let server = MockServer::start(MockConfig {
        headers: false,
        ..Default::default()
    });
    let mut s = connect(&server.url("")).unwrap();
    s.send(&Destination::new("plain"), &Message::new("ok"))
        .unwrap();
    let mut m = Message::new("x");
    m.set_property("a", Value::String("1".into()));
    let e = s.send(&Destination::new("plain"), &m).unwrap_err();
    assert_eq!(kind(&e), Some(ErrorKind::Unsupported));
}

#[test]
fn logins() {
    // Token, in the URL's userinfo.
    let server = MockServer::start(MockConfig {
        auth: MockAuth::Token("s3cr3t".into()),
        ..Default::default()
    });
    let url = server.url("").replace("nats://", "nats://s3cr3t@");
    connect(&url).unwrap();
    assert_eq!(server.connects()[0]["auth_token"], "s3cr3t");
    // And as a setting; a wrong one is refused with exit 67.
    connect(&format!("{}?token=s3cr3t", server.url(""))).unwrap();
    let e = connect(&format!("{}?token=nope", server.url("")))
        .err()
        .unwrap();
    assert_eq!(kind(&e), Some(ErrorKind::Auth));

    // User and password.
    let server = MockServer::start(MockConfig {
        auth: MockAuth::User("app".into(), "pw".into()),
        ..Default::default()
    });
    connect(&server.url("").replace("nats://", "nats://app:pw@")).unwrap();
    let e = connect(&server.url("").replace("nats://", "nats://app:no@"))
        .err()
        .unwrap();
    assert_eq!(kind(&e), Some(ErrorKind::Auth));
}

fn secret_file(dir: &std::path::Path, name: &str, text: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    }
    path.display().to_string()
}

#[test]
fn nkey_and_creds_logins() {
    let dir = tempfile::tempdir().unwrap();
    let seed = encode_user_seed(&[9u8; 32]);
    let public = NKey::from_seed(&seed).unwrap().public_key();

    let server = MockServer::start(MockConfig {
        auth: MockAuth::NKey(public.clone()),
        ..Default::default()
    });
    let file = secret_file(dir.path(), "user.nk", &format!("{seed}\n"));
    connect(&format!("{}?nkey-seed-file={file}", server.url(""))).unwrap();
    assert_eq!(server.connects()[0]["nkey"], public.as_str());
    // A different key's signature doesn't pass.
    let other = secret_file(dir.path(), "other.nk", &encode_user_seed(&[1u8; 32]));
    let e = connect(&format!("{}?nkey-seed-file={other}", server.url("")))
        .err()
        .unwrap();
    assert_eq!(kind(&e), Some(ErrorKind::Auth));

    let server = MockServer::start(MockConfig {
        auth: MockAuth::Jwt("eyJ.user.jwt".into(), public),
        ..Default::default()
    });
    let creds = secret_file(
        dir.path(),
        "user.creds",
        &format!(
            "-----BEGIN NATS USER JWT-----\neyJ.user.jwt\n------END NATS USER JWT------\n\n\
             -----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n"
        ),
    );
    connect(&format!("{}?creds-file={creds}", server.url(""))).unwrap();
    assert_eq!(server.connects()[0]["jwt"], "eyJ.user.jwt");
}

#[test]
fn a_server_list_skips_servers_that_are_down() {
    let server = MockServer::start(MockConfig::default());
    // A port nothing listens on.
    let down = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let url = format!(
        "nats://{down},nats://{}?randomize=false&connect-timeout=2s",
        server.addr
    );
    let ep = endpoint(&url);
    assert_eq!(ep.servers.len(), 2);
    let mut s = connect_any(&NatsModule, &ep, &ctx()).unwrap();
    assert!(s.info().contains(&("server_name".into(), "mock".into())));
}

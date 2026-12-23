//! Real-broker tests, ignored by default: `interop/run.sh` starts ActiveMQ
//! ActiveMQ and Artemis (plain, TLS and mutual-TLS OpenWire, ActiveMQ's STOMP),
//! compiles the Java helpers in `interop/java`, sets the `PUB_IT_*` variables
//! and runs these with `--ignored`.
//!
//! Every test uses its own destinations, so they can run in parallel and
//! against brokers that already hold messages.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::Value as Json;

fn env(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} is not set: run these tests with interop/run.sh"))
}

struct Broker {
    name: &'static str,
    url: String,
    tls: String,
    java: String,
    java_creds: &'static [&'static str],
}

fn brokers() -> Vec<Broker> {
    vec![
        Broker {
            name: "activemq",
            url: env("PUB_IT_ACTIVEMQ"),
            tls: env("PUB_IT_ACTIVEMQ_TLS"),
            java: env("PUB_IT_ACTIVEMQ_JAVA"),
            java_creds: &[],
        },
        Broker {
            name: "artemis",
            url: env("PUB_IT_ARTEMIS"),
            tls: env("PUB_IT_ARTEMIS_TLS"),
            java: env("PUB_IT_ARTEMIS_JAVA"),
            java_creds: &["artemis", "artemis"],
        },
    ]
}

/// A destination name no other test (or earlier run) uses.
fn unique(name: &str) -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!(
        "pub.it.{name}.{}.{t}.{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

/// Run pub with a fresh, empty home.
fn pub_cmd(args: &[&str], stdin: Option<&[u8]>) -> Output {
    let home = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pub"))
        .args(args)
        .env("PUB_HOME", home.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut pipe = child.stdin.take().unwrap();
    if let Some(data) = stdin {
        pipe.write_all(data).unwrap();
    }
    drop(pipe);
    child.wait_with_output().unwrap()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

fn ok(args: &[&str]) -> String {
    let o = pub_cmd(args, None);
    assert!(
        o.status.success(),
        "pub {args:?}: {:?}\n{}",
        o.status,
        stderr(&o)
    );
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn code(args: &[&str]) -> Option<i32> {
    pub_cmd(args, None).status.code()
}

/// Run an interop helper (`JP`/`JC`) with ActiveMQ's own Java client.
fn java(class: &str, args: &[&str]) -> String {
    let o = Command::new("java")
        .arg("-cp")
        .arg(env("PUB_IT_JAVA_CP"))
        .arg(class)
        .args(args)
        .output()
        .expect("java");
    assert!(o.status.success(), "{class} {args:?}: {}", stderr(&o));
    String::from_utf8_lossy(&o.stdout)
        .lines()
        .filter(|l| !l.starts_with("SLF4J"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn java_args<'a>(b: &'a Broker, url: &'a str, queue: &'a str) -> Vec<&'a str> {
    let mut a = vec![url, queue];
    a.extend_from_slice(b.java_creds);
    a
}

fn json_lines(out: &str) -> Vec<Json> {
    out.lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{e}: {l}")))
        .collect()
}

fn ca() -> String {
    format!("ca-file={}", env("PUB_IT_CA"))
}

// ---- TLS

#[test]
#[ignore]
fn tls_server_auth_versions_and_trust() {
    let ca = ca();
    for b in brokers() {
        let out = ok(&["ping", &b.tls, "-O", &ca]);
        assert!(out.contains("tight"), "{}: {out}", b.name);
        // TLS 1.2 when asked (the brokers offer both).
        ok(&[
            "ping",
            &b.tls,
            "-O",
            &ca,
            "-O",
            "tls-min-version=1.2",
            "-O",
            "tls-max-version=1.2",
        ]);
        // Our CA is not a public one: untrusted without it.
        assert_eq!(code(&["ping", &b.tls]), Some(35), "{}", b.name);
        // A send/receive round trip over TLS.
        let q = format!("{}/queue/{}", b.tls, unique("tls"));
        ok(&["send", &q, "-O", &ca, "-d", "over tls"]);
        assert_eq!(ok(&["recv", &q, "-O", &ca, "-m", "5s"]), "over tls");
    }
}

#[test]
#[ignore]
fn tls_mutual_auth_on_activemq() {
    let (ca, url) = (ca(), env("PUB_IT_ACTIVEMQ_MTLS"));
    let cert = format!("cert={}", env("PUB_IT_CLIENT_CERT"));
    let key = format!("key={}", env("PUB_IT_CLIENT_KEY"));
    // The listener requires a client certificate.
    let o = pub_cmd(&["ping", &url, "-O", &ca], None);
    assert_eq!(o.status.code(), Some(35), "{}", stderr(&o));
    let out = ok(&["ping", &url, "-O", &ca, "-O", &cert, "-O", &key]);
    assert!(out.contains("tight"), "{out}");
}

// ---- interop with the Java client

#[test]
#[ignore]
fn java_producer_to_pub() {
    for b in brokers() {
        for compressed in [false, true] {
            let q = unique("j2p");
            let url = if compressed {
                format!("{}?jms.useCompression=true", b.java)
            } else {
                b.java.clone()
            };
            java("JP", &java_args(&b, &url, &q));
            let out = ok(&[
                "recv",
                &format!("{}/queue/{q}", b.url),
                "-n",
                "3",
                "-F",
                "json",
                "-m",
                "10s",
            ]);
            let m = json_lines(&out);
            let what = format!("{} compressed={compressed}", b.name);
            assert_eq!(m.len(), 3, "{what}: {out}");
            let (f, p) = (&m[0]["fields"], &m[0]["properties"]);
            assert_eq!(m[0]["body"]["data"], "from java ünïcödé 😀", "{what}");
            assert_eq!(m[0]["body"]["type"], "text", "{what}");
            assert_eq!(f["correlation-id"], "jc-1", "{what}");
            assert_eq!(f["type"], "jtype", "{what}");
            assert_eq!(f["reply-to"], "topic://jreplies", "{what}");
            assert_eq!(f["priority"], 8, "{what}");
            assert_eq!(
                (&f["group-id"], &f["group-seq"]),
                (&Json::from("grp"), &Json::from(3)),
                "{what}"
            );
            assert!(
                f["expiration"].as_i64().unwrap() > f["timestamp"].as_i64().unwrap(),
                "{what}"
            );
            assert_eq!(p["i"], serde_json::json!({"int": 42}), "{what}");
            assert_eq!(p["l"], serde_json::json!({"long": 1u64 << 40}), "{what}");
            assert_eq!(p["s"], serde_json::json!({"short": 7}), "{what}");
            assert_eq!(p["y"], serde_json::json!({"byte": -1}), "{what}");
            assert_eq!(p["f"], serde_json::json!({"float": 1.25}), "{what}");
            assert_eq!(
                (&p["b"], &p["d"], &p["str"]),
                (&Json::from(true), &Json::from(2.5), &Json::from("x")),
                "{what}"
            );
            assert_eq!(
                m[1]["body"],
                serde_json::json!({"type": "bytes", "base64": "AAEC/w=="}),
                "{what}"
            );
            assert_eq!(m[2]["protocol"]["message-class"], "MapMessage", "{what}");
        }
    }
}

#[test]
#[ignore]
fn pub_to_java_consumer() {
    for b in brokers() {
        let q = unique("p2j");
        let url = format!("{}/queue/{q}", b.url);
        ok(&[
            "send",
            &url,
            "-d",
            "from pub ünï 😀",
            "-O",
            "message-type=text",
            "-H",
            "priority: 9",
            "-H",
            "JMSCorrelationID: pc",
            "-H",
            "reply-to: /queue/back",
            "-H",
            "ttl: 5m",
            "-P",
            "n:long=7",
            "-P",
            "f:float=0.5",
            "-P",
            "s=str",
        ]);
        ok(&[
            "send",
            &url,
            "-d",
            "zipped",
            "-O",
            "message-type=text",
            "-O",
            "jms.useCompression=true",
        ]);
        ok(&["send", &url, "-d", "raw", "-H", "persistent: false"]);
        let out = java("JC", &java_args(&b, &b.java, &q));
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 3, "{}: {out}", b.name);
        assert!(
            lines[0].starts_with("text:from pub ünï 😀 | prio=9 corr=pc"),
            "{}: {out}",
            b.name
        );
        assert!(
            lines[0].contains("replyTo=queue://back") && lines[0].contains("exp=true"),
            "{out}"
        );
        assert!(
            lines[0].contains("n=7(Long)")
                && lines[0].contains("f=0.5(Float)")
                && lines[0].contains("s=str(String)"),
            "{out}"
        );
        assert!(lines[1].starts_with("text:zipped"), "{out}");
        assert!(
            lines[2].starts_with("bytes:3") && lines[2].contains("persistent=false"),
            "{out}"
        );
    }
}

// ---- consumer behaviour

#[test]
#[ignore]
fn prefetch_leftovers_are_not_redelivered() {
    for b in brokers() {
        let url = format!("{}/queue/{}", b.url, unique("prefetch"));
        for i in 1..=5 {
            ok(&[
                "send",
                &url,
                "-d",
                &format!("m{i}"),
                "-O",
                "message-type=text",
            ]);
        }
        let o = pub_cmd(
            &[
                "recv",
                &format!("{url}?jms.prefetchPolicy.queuePrefetch=3"),
                "-v",
            ],
            None,
        );
        assert!(stderr(&o).contains("(prefetch 3)"), "{}", stderr(&o));
        assert_eq!(String::from_utf8_lossy(&o.stdout), "m1", "{}", b.name);
        let next = &json_lines(&ok(&["recv", &url, "-F", "json", "-m", "5s"]))[0];
        assert_eq!(next["body"]["data"], "m2", "{}", b.name);
        assert_eq!(next["fields"]["redelivered"], false, "{}", b.name);
        // The default prefetch follows -n.
        let o = pub_cmd(&["recv", &url, "-n", "2", "-v"], None);
        assert!(stderr(&o).contains("(prefetch 2)"), "{}", stderr(&o));
    }
}

#[test]
#[ignore]
fn selectors_and_zero_prefetch_pulls() {
    for b in brokers() {
        let url = format!("{}/queue/{}", b.url, unique("select"));
        for (body, region) in [("eu1", "EU"), ("us", "US"), ("eu2", "EU")] {
            ok(&["send", &url, "-d", body, "-P", &format!("region={region}")]);
        }
        assert_eq!(
            ok(&["recv", &url, "-s", "region = 'US'", "-m", "5s"]),
            "us",
            "{}",
            b.name
        );
        assert_eq!(
            code(&["recv", &url, "-s", "region = ((", "-m", "2s"]),
            Some(2),
            "{}",
            b.name
        );
        let out = ok(&[
            "recv",
            &format!("{url}?jms.prefetchPolicy.all=0"),
            "-n",
            "0",
            "-m",
            "2s",
            "--lines",
        ]);
        assert_eq!(out, "eu1\neu2\n", "{}", b.name);
        assert_eq!(code(&["recv", &url, "-m", "500ms"]), Some(28), "{}", b.name);
    }
}

#[test]
#[ignore]
fn topics_deliver_to_current_subscribers() {
    for b in brokers() {
        let url = format!("{}/topic/{}", b.url, unique("topic"));
        let listener = {
            let url = url.clone();
            thread::spawn(move || ok(&["recv", &url, "-n", "2", "-m", "15s", "--lines"]))
        };
        thread::sleep(Duration::from_secs(2));
        ok(&["send", &url, "-d", "t1"]);
        ok(&["send", &url, "-d", "t2"]);
        assert_eq!(listener.join().unwrap(), "t1\nt2\n", "{}", b.name);
    }
}

#[test]
#[ignore]
fn scheduled_delivery() {
    for b in brokers() {
        let url = format!("{}/queue/{}", b.url, unique("delay"));
        ok(&["send", &url, "-d", "later", "-H", "delivery-delay: 3s"]);
        assert_eq!(
            code(&["recv", &url, "-m", "1s"]),
            Some(28),
            "{}: delivered early",
            b.name
        );
        assert_eq!(ok(&["recv", &url, "-m", "8s"]), "later", "{}", b.name);
    }
}

// ---- replay

#[test]
#[ignore]
fn replay_header_strategies() {
    for b in brokers() {
        let src = format!("{}/queue/{}", b.url, unique("src"));
        ok(&[
            "send",
            &src,
            "-d",
            "one",
            "-O",
            "message-type=text",
            "-H",
            "ttl: 1h",
            "-P",
            "n:int=1",
        ]);
        let capture = ok(&["recv", &src, "-F", "json", "-m", "5s"]);
        let original = &json_lines(&capture)[0]["fields"];

        let fresh = format!("{}/queue/{}", b.url, unique("fresh"));
        ok(&["send", &fresh, "-F", "json", "-d", &capture]);
        let got = &json_lines(&ok(&["recv", &fresh, "-F", "json", "-m", "5s"]))[0]["fields"];
        assert_ne!(got["message-id"], original["message-id"], "{}", b.name);
        let ttl = |f: &Json| f["expiration"].as_i64().unwrap() - f["timestamp"].as_i64().unwrap();
        assert_eq!(ttl(got), 3_600_000, "{}", b.name);

        let exact = format!("{}/queue/{}", b.url, unique("exact"));
        ok(&[
            "send",
            &exact,
            "-F",
            "json",
            "-d",
            &capture,
            "--header-strategy",
            "admin",
        ]);
        ok(&[
            "send",
            &exact,
            "-F",
            "json",
            "-d",
            &capture,
            "--header-strategy",
            "admin",
        ]);
        let copies = json_lines(&ok(&["recv", &exact, "-F", "json", "-n", "0", "-m", "3s"]));
        for c in &copies {
            for f in ["message-id", "timestamp", "expiration"] {
                assert_eq!(c["fields"][f], original[f], "{}: {f}", b.name);
            }
        }
        // ActiveMQ's duplicate detection drops a repeated id; Artemis keeps it.
        let expected = if b.name == "activemq" { 1 } else { 2 };
        assert_eq!(copies.len(), expected, "{}", b.name);
    }
}

// ---- across protocols

#[test]
#[ignore]
fn stomp_and_openwire_on_activemq() {
    let (amq, stomp) = (env("PUB_IT_ACTIVEMQ"), env("PUB_IT_ACTIVEMQ_STOMP"));
    let q = unique("cross");
    ok(&[
        "send",
        &format!("{stomp}/queue/{q}"),
        "-d",
        "via stomp",
        "-H",
        "JMSCorrelationID: sc",
        "-H",
        "priority: 6",
        "-P",
        "region=EU",
    ]);
    let m = &json_lines(&ok(&[
        "recv",
        &format!("{amq}/queue/{q}"),
        "-F",
        "json",
        "-m",
        "5s",
    ]))[0];
    assert_eq!(m["body"]["base64"], "dmlhIHN0b21w"); // bytes: pub's STOMP default
    assert_eq!(
        (&m["fields"]["correlation-id"], &m["fields"]["priority"]),
        (&Json::from("sc"), &Json::from(6))
    );
    assert_eq!(m["properties"]["region"], "EU");

    ok(&[
        "send",
        &format!("{amq}/queue/{q}"),
        "-d",
        "via openwire",
        "-O",
        "message-type=text",
        "-H",
        "JMSCorrelationID: oc",
        "-P",
        "n:int=4",
    ]);
    let m = &json_lines(&ok(&[
        "recv",
        &format!("{stomp}/queue/{q}"),
        "-F",
        "json",
        "-m",
        "5s",
    ]))[0];
    assert_eq!(m["body"]["data"], "via openwire");
    assert_eq!(m["fields"]["correlation-id"], "oc");
    assert_eq!(m["properties"]["n"], "4"); // STOMP carries strings
}

// ---- browse and durable subscriptions

#[test]
#[ignore]
fn browse_leaves_messages_on_the_queue() {
    for b in brokers() {
        let url = format!("{}/queue/{}", b.url, unique("browse"));
        for (body, region) in [("a", "EU"), ("b", "US"), ("c", "EU")] {
            ok(&["send", &url, "-d", body, "-P", &format!("region={region}")]);
        }
        assert_eq!(ok(&["browse", &url, "--lines"]), "a\nb\nc\n", "{}", b.name);
        assert_eq!(
            ok(&["browse", &url, "-n", "2", "--lines"]),
            "a\nb\n",
            "{}",
            b.name
        );
        assert_eq!(
            ok(&["browse", &url, "-s", "region = 'EU'", "--lines"]),
            "a\nc\n",
            "{}",
            b.name
        );
        let first = &json_lines(&ok(&["browse", &url, "-n", "1", "-F", "json"]))[0];
        assert_eq!(first["fields"]["redelivered"], false, "{}", b.name);
        // Still all there, and not marked redelivered by the browsing.
        let all = json_lines(&ok(&["recv", &url, "-n", "3", "-F", "json", "-m", "5s"]));
        assert_eq!(all.len(), 3, "{}", b.name);
        assert!(
            all.iter().all(|m| m["fields"]["redelivered"] == false),
            "{}: {all:?}",
            b.name
        );
        // Empty now: an empty browse, still success.
        assert_eq!(ok(&["browse", &url]), "", "{}", b.name);
    }
}

#[test]
#[ignore]
fn durable_subscriptions_keep_messages_while_offline() {
    for b in brokers() {
        let topic = format!("{}/topic/{}", b.url, unique("durable"));
        let client = format!("client-id={}", unique("client"));
        let sub = ["--durable", "audit", "-O", &client];
        // Subscribe (nothing yet), go away, miss two messages, come back.
        let mut args = vec!["recv", &topic, "-m", "1s"];
        args.extend_from_slice(&sub);
        assert_eq!(code(&args), Some(28), "{}", b.name);
        ok(&["send", &topic, "-d", "m1"]);
        ok(&["send", &topic, "-d", "m2"]);
        let mut args = vec!["recv", &topic, "-n", "2", "-m", "5s", "--lines"];
        args.extend_from_slice(&sub);
        assert_eq!(ok(&args), "m1\nm2\n", "{}", b.name);
        // Unsubscribed: gone, and removing it again is an error.
        ok(&["unsubscribe", &topic, "--durable", "audit", "-O", &client]);
        let o = pub_cmd(
            &["unsubscribe", &topic, "--durable", "audit", "-O", &client],
            None,
        );
        // Both brokers: InvalidDestinationException, a usage error.
        assert_eq!(o.status.code(), Some(2), "{}: {}", b.name, stderr(&o));
    }
}

// ---- transactions and move

#[test]
#[ignore]
fn transactions_commit_and_roll_back() {
    for b in brokers() {
        let url = format!("{}/queue/{}", b.url, unique("tx"));
        ok(&[
            "send",
            &url,
            "-d",
            "t",
            "-n",
            "4",
            "--transaction",
            "--batch",
            "3",
        ]);
        // A transacted receive whose output fails (stdout closed): rolled back,
        // so the messages are still there, now marked redelivered.
        let home = tempfile::tempdir().unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_pub"))
            .args(["recv", &url, "-n", "4", "--transaction", "-m", "5s"])
            .env("PUB_HOME", home.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let o = child.wait_with_output().unwrap();
        assert_eq!(o.status.code(), Some(26), "{}: {}", b.name, stderr(&o));
        let all = json_lines(&ok(&[
            "recv",
            &url,
            "-n",
            "4",
            "-F",
            "json",
            "--transaction",
            "-m",
            "5s",
        ]));
        assert_eq!(all.len(), 4, "{}", b.name);
        assert_eq!(all[0]["fields"]["redelivered"], true, "{}", b.name);
        assert_eq!(
            code(&["recv", &url, "-m", "500ms"]),
            Some(28),
            "{}: committed receive left messages",
            b.name
        );
    }
}

#[test]
#[ignore]
fn move_redrives_exact_copies_with_a_selector() {
    for b in brokers() {
        let (dlq, target) = (unique("DLQ"), unique("redriven"));
        java("JP", &java_args(&b, &b.java, &dlq)); // text (typed properties), bytes, map
        ok(&[
            "send",
            &format!("{}/queue/{dlq}", b.url),
            "-d",
            "keep me",
            "-P",
            "region=US",
        ]);
        let before = json_lines(&ok(&[
            "browse",
            &format!("{}/queue/{dlq}", b.url),
            "-F",
            "json",
        ]));
        assert_eq!(before.len(), 4, "{}", b.name);

        let o = pub_cmd(
            &[
                "move",
                &format!("{}/queue/{dlq}", b.url),
                "--to",
                &format!("/queue/{target}"),
                "-s",
                "region IS NULL",
                "--batch",
                "2",
                "-m",
                "2s",
            ],
            None,
        );
        assert!(o.status.success(), "{}: {}", b.name, stderr(&o));
        assert!(
            stderr(&o).contains("moved 3 messages"),
            "{}: {}",
            b.name,
            stderr(&o)
        );
        // The one that didn't match stays.
        assert_eq!(
            ok(&["recv", &format!("{}/queue/{dlq}", b.url), "-m", "5s"]),
            "keep me",
            "{}",
            b.name
        );

        // Exact copies: same ids, and the Java client sees the same types.
        let moved = json_lines(&ok(&[
            "browse",
            &format!("{}/queue/{target}", b.url),
            "-F",
            "json",
        ]));
        for (m, orig) in moved.iter().zip(&before) {
            assert_eq!(
                m["fields"]["message-id"], orig["fields"]["message-id"],
                "{}",
                b.name
            );
            assert_eq!(
                m["fields"]["timestamp"], orig["fields"]["timestamp"],
                "{}",
                b.name
            );
        }
        let out = java("JC", &java_args(&b, &b.java, &target));
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 3, "{}: {out}", b.name);
        assert!(
            lines[0].starts_with("text:from java") && lines[0].contains("i=42(Integer)"),
            "{}: {out}",
            b.name
        );
        assert!(lines[1].starts_with("bytes:4"), "{}: {out}", b.name);
        assert!(
            lines[2].starts_with("ActiveMQMapMessage"),
            "{}: {out}",
            b.name
        );
    }
}

// ---- destination management

#[test]
#[ignore]
fn destination_lifecycle() {
    for b in brokers() {
        let (q, t) = (unique("made"), unique("feed"));
        ok(&["dest", "create", &format!("{}/queue/{q}", b.url)]);
        ok(&["send", &format!("{}/topic/{t}", b.url), "-d", "x"]);
        let all = ok(&["dest", "list", &b.url]);
        assert!(
            all.lines().any(|l| l == format!("queue://{q}")),
            "{}: {all}",
            b.name
        );
        assert!(
            all.lines().any(|l| l == format!("topic://{t}")),
            "{}: {all}",
            b.name
        );
        assert!(
            !all.contains("ActiveMQ.Advisory") && !all.contains("$sys") && !all.contains("ID:pub-"),
            "{}: {all}",
            b.name
        );
        let queues = ok(&["dest", "list", &b.url, "--queues"]);
        assert!(
            queues.lines().all(|l| l.starts_with("queue://")),
            "{}: {queues}",
            b.name
        );
        let topics = ok(&["dest", "list", &b.url, "--topics"]);
        assert!(
            topics.lines().all(|l| l.starts_with("topic://")),
            "{}: {topics}",
            b.name
        );

        // In use: refused while a consumer is attached.
        let busy = format!("{}/queue/{q}", b.url);
        let listener = {
            let busy = busy.clone();
            thread::spawn(move || pub_cmd(&["recv", &busy, "-m", "4s"], None))
        };
        thread::sleep(Duration::from_millis(1500));
        let o = pub_cmd(&["dest", "delete", &busy], None);
        // ActiveMQ: JMSException "still has an active subscription"; Artemis: "it has consumers".
        assert_eq!(o.status.code(), Some(8), "{}: {}", b.name, stderr(&o));
        assert!(
            stderr(&o).contains("refused delete"),
            "{}: {}",
            b.name,
            stderr(&o)
        );
        listener.join().unwrap();

        ok(&["dest", "delete", &busy]);
        let after = ok(&["dest", "list", &b.url, "--queues"]);
        assert!(
            !after.lines().any(|l| l == format!("queue://{q}")),
            "{}: still listed: {after}",
            b.name
        );
    }
}

// ---- XML

#[test]
#[ignore]
fn xml_capture_replays_to_the_java_client() {
    for b in brokers() {
        let (src, dst) = (unique("xsrc"), unique("xdst"));
        java("JP", &java_args(&b, &b.java, &src)); // text with typed properties, bytes, map
        let xml = ok(&[
            "recv",
            &format!("{}/queue/{src}", b.url),
            "-n",
            "3",
            "-F",
            "xml",
            "-m",
            "5s",
        ]);
        assert!(
            xml.contains(r#"<property name="i" type="int">42</property>"#),
            "{}: {xml}",
            b.name
        );
        let o = pub_cmd(
            &["send", &format!("{}/queue/{dst}", b.url), "-F", "xml"],
            Some(xml.as_bytes()),
        );
        assert!(o.status.success(), "{}: {}", b.name, stderr(&o));
        let out = java("JC", &java_args(&b, &b.java, &dst));
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 3, "{}: {out}", b.name);
        assert!(
            lines[0].starts_with("text:from java ünïcödé 😀 | prio=8 corr=jc-1 type=jtype"),
            "{}: {out}",
            b.name
        );
        assert!(
            lines[0].contains("i=42(Integer)") && lines[0].contains("l=1099511627776(Long)"),
            "{}: {out}",
            b.name
        );
        assert!(lines[1].starts_with("bytes:4"), "{}: {out}", b.name);
        // A MapMessage's body travels as bytes in pub's model; it arrives as a BytesMessage.
        assert!(lines[2].starts_with("bytes:"), "{}: {out}", b.name);
    }
}

// ---- STOMP

/// STOMP endpoints: (name, URL, OpenWire URL of the same broker for Java, Java creds).
fn stomp_brokers() -> Vec<(&'static str, String, String, &'static [&'static str])> {
    vec![
        (
            "activemq",
            env("PUB_IT_ACTIVEMQ_STOMP"),
            env("PUB_IT_ACTIVEMQ_JAVA"),
            &[],
        ),
        (
            "artemis",
            env("PUB_IT_ARTEMIS_STOMP"),
            env("PUB_IT_ARTEMIS_JAVA"),
            &["artemis", "artemis"],
        ),
    ]
}

/// What `pub -v` logs once a subscription is in place, per protocol.
const SUBSCRIBED: &[&str] = &[
    "* subscribed to ",  // STOMP (after the RECEIPT), MQTT (after SUBACK)
    "* receiving from ", // AMQP 1.0 (after the broker's attach)
    "* consuming ",      // OpenWire (after the ConsumerInfo response), AMQP 0-9-1
    "* reading stream ", // JetStream (after the consumer is created)
];

/// Start `pub recv` in the background: a subscriber that must exist before
/// anything is sent. Returns once its `-v` trace shows the subscription is in
/// place (or after 15s, leaving the test to fail on what it gets).
fn listen(args: Vec<String>) -> thread::JoinHandle<Output> {
    let home = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pub"))
        .args(&args)
        .arg("-v")
        .env("PUB_HOME", home.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (ready, subscribed) = std::sync::mpsc::channel();
    let err = child.stderr.take().unwrap();
    let stderr = thread::spawn(move || {
        let mut all = Vec::new();
        for line in BufReader::new(err).split(b'\n') {
            let line = line.unwrap_or_default();
            if SUBSCRIBED
                .iter()
                .any(|m| line.windows(m.len()).any(|w| w == m.as_bytes()))
            {
                let _ = ready.send(());
            }
            all.extend_from_slice(&line);
            all.push(b'\n');
        }
        all
    });
    let h = thread::spawn(move || {
        let _home = home;
        let mut stdout = Vec::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        let status = child.wait().unwrap();
        Output {
            status,
            stdout,
            stderr: stderr.join().unwrap(),
        }
    });
    let _ = subscribed.recv_timeout(Duration::from_secs(15));
    h
}

#[test]
#[ignore]
fn stomp_round_trip() {
    for (name, url, ..) in stomp_brokers() {
        let q = format!("{url}/queue/{}", unique("stomp"));
        ok(&[
            "send",
            &q,
            "-d",
            "héllo",
            "-O",
            "message-type=text",
            "-H",
            "JMSCorrelationID: c-1",
            "-H",
            "priority: 7",
            "-P",
            "region=EU",
        ]);
        let o = pub_cmd(&["send", &q], Some(&[0u8, 1, 0, 255][..]));
        assert!(o.status.success(), "{name}: {}", stderr(&o));
        let m = json_lines(&ok(&["recv", &q, "-n", "2", "-F", "json", "-m", "5s"]));
        assert_eq!(m.len(), 2, "{name}");
        assert_eq!(m[0]["body"]["data"], "héllo", "{name}");
        assert_eq!(m[0]["fields"]["correlation-id"], "c-1", "{name}");
        assert_eq!(m[0]["fields"]["priority"], 7, "{name}");
        assert_eq!(m[0]["properties"]["region"], "EU", "{name}");
        assert_eq!(
            m[1]["body"]["base64"], "AAEA/w==",
            "{name}: NUL bytes survive (content-length)"
        );
        // Selectors.
        ok(&["send", &q, "-d", "eu", "-P", "region=EU"]);
        ok(&["send", &q, "-d", "us", "-P", "region=US"]);
        assert_eq!(
            ok(&["recv", &q, "-s", "region = 'US'", "-m", "5s"]),
            "us",
            "{name}"
        );
        assert_eq!(ok(&["recv", &q, "-m", "5s"]), "eu", "{name}");
        // Topics.
        let t = format!("{url}/topic/{}", unique("stomp-topic"));
        let l = listen(vec!["recv".into(), t.clone(), "-m".into(), "10s".into()]);
        ok(&["send", &t, "-d", "news"]);
        let o = l.join().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&o.stdout),
            "news",
            "{name}: {}",
            stderr(&o)
        );
    }
}

#[test]
#[ignore]
fn stomp_heart_beats_browse_and_durable() {
    for (name, url, ..) in stomp_brokers() {
        // Heart-beats both ways every 500ms: a 3s wait isn't cut short by a
        // missed beat, and ends as a plain timeout.
        let q = format!("{url}/queue/{}", unique("stomp-hb"));
        let o = pub_cmd(
            &["recv", &q, "-m", "3s", "-O", "heart-beat=500ms", "-v"],
            None,
        );
        assert_eq!(o.status.code(), Some(28), "{name}: {}", stderr(&o));
        assert!(stderr(&o).contains("heart-beat"), "{name}: {}", stderr(&o));

        // Durable subscriptions keep messages while the subscriber is away.
        let topic = format!("{url}/topic/{}", unique("stomp-durable"));
        let client = format!("client-id={}", unique("client"));
        let sub = ["--durable", "audit", "-O", &client];
        let mut args = vec!["recv", &topic, "-m", "1s"];
        args.extend_from_slice(&sub);
        assert_eq!(code(&args), Some(28), "{name}");
        ok(&["send", &topic, "-d", "m1"]);
        ok(&["send", &topic, "-d", "m2"]);
        let mut args = vec!["recv", &topic, "-n", "2", "-m", "5s", "--lines"];
        args.extend_from_slice(&sub);
        assert_eq!(ok(&args), "m1\nm2\n", "{name}");
        ok(&["unsubscribe", &topic, "--durable", "audit", "-O", &client]);
        ok(&["send", &topic, "-d", "m3"]);
        let mut args = vec!["recv", &topic, "-m", "1s"];
        args.extend_from_slice(&sub);
        assert_eq!(
            code(&args),
            Some(28),
            "{name}: m3 was sent while unsubscribed"
        );
        ok(&["unsubscribe", &topic, "--durable", "audit", "-O", &client]);

        // Browsing: ActiveMQ only, and the queue is untouched.
        let q = format!("{url}/queue/{}", unique("stomp-browse"));
        ok(&["send", &q, "-d", "b1"]);
        ok(&["send", &q, "-d", "b2"]);
        if name == "activemq" {
            assert_eq!(ok(&["browse", &q, "--lines"]), "b1\nb2\n");
            assert_eq!(ok(&["browse", &q, "-n", "1"]), "b1");
        } else {
            let o = pub_cmd(&["browse", &q], None);
            assert_eq!(o.status.code(), Some(1), "{name}: {}", stderr(&o));
        }
        assert_eq!(
            ok(&["recv", &q, "-n", "2", "-m", "5s", "--lines"]),
            "b1\nb2\n",
            "{name}"
        );
    }
}

#[test]
#[ignore]
fn stomp_transactions_and_move() {
    for (name, url, ..) in stomp_brokers() {
        let q = format!("{url}/queue/{}", unique("stomp-tx"));
        // Sending in transactions of two.
        ok(&[
            "send",
            &q,
            "-d",
            "t",
            "-n",
            "4",
            "--transaction",
            "--batch",
            "2",
        ]);
        assert_eq!(
            ok(&["recv", &q, "-n", "0", "-m", "2s", "--lines"]),
            "t\nt\nt\nt\n",
            "{name}"
        );

        // A transactional receive, one message per transaction.
        ok(&["send", &q, "-d", "a"]);
        ok(&["send", &q, "-d", "b"]);
        assert_eq!(
            ok(&[
                "recv",
                &q,
                "-n",
                "2",
                "-m",
                "5s",
                "--lines",
                "--transaction",
                "--batch",
                "1"
            ]),
            "a\nb\n",
            "{name}"
        );

        ok(&[
            "send",
            &q,
            "-d",
            "keep",
            "-H",
            "JMSCorrelationID: c-9",
            "-P",
            "region=EU",
        ]);
        ok(&["send", &q, "-d", "bin"]);

        // Move with a selector: headers and properties travel with the copy.
        let dlq = format!("{url}/queue/{}", unique("stomp-dlq"));
        let to = dlq
            .rsplit_once("/queue/")
            .map(|(_, n)| format!("/queue/{n}"))
            .unwrap();
        let o = pub_cmd(
            &["move", &q, "--to", &to, "-s", "region = 'EU'", "-m", "2s"],
            None,
        );
        assert!(o.status.success(), "{name}: {}", stderr(&o));
        assert!(
            stderr(&o).contains("moved 1 message"),
            "{name}: {}",
            stderr(&o)
        );
        let m = json_lines(&ok(&["recv", &dlq, "-n", "0", "-m", "2s", "-F", "json"]));
        assert_eq!(m.len(), 1, "{name}");
        assert_eq!(m[0]["body"]["data"], "keep", "{name}");
        assert_eq!(m[0]["fields"]["correlation-id"], "c-9", "{name}");
        assert_eq!(m[0]["properties"]["region"], "EU", "{name}");
        // The rest stays.
        assert_eq!(ok(&["recv", &q, "-n", "0", "-m", "2s"]), "bin", "{name}");
    }
}

#[test]
#[ignore]
fn stomp_to_the_java_client() {
    for (name, url, java_url, creds) in stomp_brokers() {
        let q = unique("stomp-java");
        let dest = format!("{url}/queue/{q}");
        ok(&[
            "send",
            &dest,
            "-d",
            "as text",
            "-O",
            "message-type=text",
            "-H",
            "priority: 6",
            "-P",
            "region=EU",
        ]);
        ok(&["send", &dest, "-d", "as bytes"]);
        let mut args = vec![java_url.as_str(), q.as_str()];
        args.extend_from_slice(creds);
        let out = java("JC", &args);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 2, "{name}: {out}");
        // No content-length: a TextMessage; content-length: a BytesMessage.
        assert!(
            lines[0].starts_with("text:as text | prio=6"),
            "{name}: {out}"
        );
        assert!(lines[0].contains("region=EU(String)"), "{name}: {out}");
        assert!(lines[1].starts_with("bytes:8"), "{name}: {out}");
    }
}

#[test]
#[ignore]
fn stomp_tls_and_auth() {
    let ca = ca();
    let tls = format!(
        "{}/queue/{}",
        env("PUB_IT_ACTIVEMQ_STOMP_TLS"),
        unique("stomp-tls")
    );
    ok(&["send", &tls, "-O", &ca, "-d", "over tls"]);
    assert_eq!(ok(&["recv", &tls, "-O", &ca, "-m", "5s"]), "over tls");
    assert_eq!(code(&["ping", &tls]), Some(35));
    let wrong = env("PUB_IT_ARTEMIS_STOMP").replace("artemis:artemis@", "artemis:nope@");
    let o = pub_cmd(&["ping", &wrong], None);
    assert_eq!(o.status.code(), Some(67), "{}", stderr(&o));
}

// ---- MQTT

/// MQTT endpoints and the versions each speaks (ActiveMQ: 3.1.1 only).
fn mqtt_brokers() -> Vec<(&'static str, String, &'static [&'static str])> {
    vec![
        ("mosquitto", env("PUB_IT_MOSQUITTO"), &["5", "3.1.1"]),
        ("hivemq", env("PUB_IT_HIVEMQ"), &["5", "3.1.1"]),
        ("artemis", env("PUB_IT_ARTEMIS_MQTT"), &["5", "3.1.1"]),
        ("activemq", env("PUB_IT_ACTIVEMQ_MQTT"), &["3.1.1"]),
    ]
}

#[test]
#[ignore]
fn mqtt_publish_subscribe() {
    for (name, url, versions) in mqtt_brokers() {
        for v in versions.iter() {
            let what = format!("{name} v{v}");
            let ver = format!("version={v}");
            let topic = format!("{url}/{}/sensors/t1", unique("mqtt").replace('.', "-"));
            let l = listen(vec![
                "recv".into(),
                topic.clone(),
                "-O".into(),
                ver.clone(),
                "-F".into(),
                "json".into(),
                "-m".into(),
                "10s".into(),
            ]);
            let mut send = vec!["send", &topic, "-O", &ver, "-d", "21.5"];
            if *v == "5" {
                send.extend_from_slice(&[
                    "-H",
                    "correlation-id: c-9",
                    "-P",
                    "unit=C",
                    "-t",
                    "text/plain",
                ]);
            }
            ok(&send);
            let o = l.join().unwrap();
            assert!(o.status.success(), "{what}: {}", stderr(&o));
            let m = &json_lines(&String::from_utf8_lossy(&o.stdout))[0];
            assert_eq!(m["body"]["data"], "21.5", "{what}: {m}");
            if *v == "5" {
                assert_eq!(m["fields"]["correlation-id"], "c-9", "{what}: {m}");
                assert_eq!(m["fields"]["content-type"], "text/plain", "{what}: {m}");
                assert_eq!(m["properties"]["unit"], "C", "{what}: {m}");
            }

            // A retained message reaches a later subscriber.
            ok(&[
                "send",
                &topic,
                "-O",
                &ver,
                "-O",
                "retain=true",
                "-d",
                "last",
            ]);
            assert_eq!(
                ok(&["recv", &topic, "-O", &ver, "-m", "5s"]),
                "last",
                "{what}"
            );
            ok(&["send", &topic, "-O", &ver, "-O", "retain=true", "-d", ""]); // clear it
        }
    }
}

#[test]
#[ignore]
fn mqtt_persistent_sessions_queue_while_offline() {
    for (name, url, versions) in mqtt_brokers() {
        for v in versions.iter() {
            let what = format!("{name} v{v}");
            let topic = format!("{url}/{}/orders", unique("mqtt-session").replace('.', "-"));
            let client = format!("client-id={}", unique("c").replace('.', "-"));
            let mut session = vec![
                "-O".to_string(),
                format!("version={v}"),
                "-O".into(),
                client.clone(),
                "-O".into(),
                "clean-start=false".into(),
            ];
            if *v == "5" {
                session.extend(["-O".to_string(), "session-expiry=1h".into()]);
            }
            let s: Vec<&str> = session.iter().map(String::as_str).collect();
            let mut first = vec!["recv", topic.as_str(), "-m", "1s"];
            first.extend_from_slice(&s);
            assert_eq!(code(&first), Some(28), "{what}: subscribe");
            let ver = format!("version={v}");
            ok(&["send", &topic, "-O", &ver, "-d", "m1"]);
            ok(&["send", &topic, "-O", &ver, "-d", "m2"]);
            let mut again = vec!["recv", topic.as_str(), "-n", "2", "-m", "5s", "--lines"];
            again.extend_from_slice(&s);
            assert_eq!(ok(&again), "m1\nm2\n", "{what}");
        }
    }
}

#[test]
#[ignore]
fn mqtt_durable_and_unsubscribe() {
    for (name, url, versions) in mqtt_brokers() {
        for v in versions.iter() {
            let what = format!("{name} v{v}");
            let topic = format!("{url}/{}/audit", unique("mqtt-durable").replace('.', "-"));
            let session = unique("d").replace('.', "-");
            let ver = format!("version={v}");
            let durable = ["--durable", session.as_str(), "-O", ver.as_str()];
            let recv = |extra: &[&str]| {
                let mut a = vec!["recv", topic.as_str()];
                a.extend_from_slice(extra);
                a.extend_from_slice(&durable);
                pub_cmd(&a, None)
            };
            assert_eq!(
                recv(&["-m", "1s"]).status.code(),
                Some(28),
                "{what}: subscribe"
            );
            ok(&["send", &topic, "-O", &ver, "-d", "m1"]);
            ok(&["send", &topic, "-O", &ver, "-d", "m2"]);
            let o = recv(&["-n", "2", "-m", "5s", "--lines"]);
            assert_eq!(
                String::from_utf8_lossy(&o.stdout),
                "m1\nm2\n",
                "{what}: {}",
                stderr(&o)
            );
            // Unsubscribed: what is sent next isn't kept for the name.
            ok(&["unsubscribe", &topic, "--durable", &session, "-O", &ver]);
            // ActiveMQ accepts the clean connect before it has dropped the subscription.
            thread::sleep(Duration::from_secs(1));
            ok(&["send", &topic, "-O", &ver, "-d", "m3"]);
            assert_eq!(
                recv(&["-m", "1s"]).status.code(),
                Some(28),
                "{what}: m3 kept"
            );
            ok(&["unsubscribe", &topic, "--durable", &session, "-O", &ver]);
        }
    }
}

#[test]
#[ignore]
fn mqtt_wills_shared_subscriptions_and_topic_aliases() {
    for (name, url, versions) in mqtt_brokers() {
        for v in versions.iter() {
            let what = format!("{name} v{v}");
            let ver = format!("version={v}");
            let base = format!("{url}/{}", unique("mqtt-x").replace('.', "-"));
            let status = format!("{base}/status");
            let recv_status = || {
                listen(vec![
                    "recv".into(),
                    status.clone(),
                    "-O".into(),
                    ver.clone(),
                    "-m".into(),
                    "10s".into(),
                ])
            };

            // A will: published when pub's connection dies.
            let l = recv_status();
            let will_topic = format!(
                "will-topic={}",
                status.split_once(&url).unwrap().1.trim_start_matches('/')
            );
            let home = tempfile::tempdir().unwrap();
            let mut victim = Command::new(env!("CARGO_BIN_EXE_pub"))
                .args([
                    "recv",
                    &format!("{base}/idle"),
                    "-m",
                    "30s",
                    "-O",
                    &ver,
                    "-O",
                    &will_topic,
                    "-O",
                    "will-message=gone",
                ])
                .env("PUB_HOME", home.path())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            thread::sleep(Duration::from_secs(2));
            victim.kill().unwrap();
            let _ = victim.wait();
            let o = l.join().unwrap();
            assert_eq!(
                String::from_utf8_lossy(&o.stdout),
                "gone",
                "{what}: {}",
                stderr(&o)
            );

            if *v == "5" {
                // MQTT 5: the will even on a normal disconnect, when asked.
                // Artemis ignores DISCONNECT's reason code (0x04 included).
                if name != "artemis" {
                    let l = recv_status();
                    ok(&[
                        "send",
                        &format!("{base}/x"),
                        "-d",
                        "x",
                        "-O",
                        &ver,
                        "-O",
                        &will_topic,
                        "-O",
                        "will-message=bye",
                        "-O",
                        "will-on-disconnect=true",
                    ]);
                    let o = l.join().unwrap();
                    assert_eq!(
                        String::from_utf8_lossy(&o.stdout),
                        "bye",
                        "{what}: {}",
                        stderr(&o)
                    );
                }

                // Topic aliases: repeated sends to one topic arrive under its name.
                let t = format!("{base}/aliased");
                let l = listen(vec![
                    "recv".into(),
                    t.clone(),
                    "-O".into(),
                    ver.clone(),
                    "-n".into(),
                    "3".into(),
                    "-m".into(),
                    "10s".into(),
                    "-F".into(),
                    "json".into(),
                ]);
                let o = pub_cmd(&["send", &t, "-d", "a", "-n", "3", "-O", &ver, "-v"], None);
                assert!(o.status.success(), "{what}: {}", stderr(&o));
                let o = l.join().unwrap();
                let m = json_lines(&String::from_utf8_lossy(&o.stdout));
                assert_eq!(m.len(), 3, "{what}: {}", stderr(&o));
                let topic = t.split_once(&url).unwrap().1.trim_start_matches('/');
                assert!(m.iter().all(|m| m["destination"] == topic), "{what}: {m:?}");
            }

            // Shared subscriptions: each message to one member of the group.
            if name == "activemq" {
                continue; // no $share in ActiveMQ's MQTT
            }
            let jobs = format!("{base}/jobs");
            let member = || {
                listen(vec![
                    "recv".into(),
                    jobs.clone(),
                    "-O".into(),
                    ver.clone(),
                    "-O".into(),
                    "share-group=workers".into(),
                    "-n".into(),
                    "0".into(),
                    "-m".into(),
                    "6s".into(),
                    "--lines".into(),
                ])
            };
            let (a, b) = (member(), member());
            // HiveMQ picks a member at random for each message: send enough that both get some.
            let sent: Vec<String> = (0..24).map(|i| format!("j{i:02}")).collect();
            for job in &sent {
                ok(&["send", &jobs, "-O", &ver, "-d", job]);
            }
            let (a, b) = (a.join().unwrap(), b.join().unwrap());
            let mut all: Vec<String> = [&a, &b]
                .iter()
                .flat_map(|o| {
                    String::from_utf8_lossy(&o.stdout)
                        .lines()
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .collect();
            all.sort();
            assert_eq!(all, sent, "{what}: {} / {}", stderr(&a), stderr(&b));
            assert!(
                !a.stdout.is_empty() && !b.stdout.is_empty(),
                "{what}: both members get some"
            );
        }
    }
}

#[test]
#[ignore]
fn mqtt_durable_session_with_two_filters_warns() {
    let url = env("PUB_IT_MOSQUITTO");
    let base = format!("{url}/{}", unique("mqtt-two").replace('.', "-"));
    let (orders, alerts) = (format!("{base}/orders"), format!("{base}/alerts"));
    let session = unique("s").replace('.', "-");
    let durable = ["--durable", session.as_str()];
    let mut first = vec!["recv", orders.as_str(), "-m", "1s"];
    first.extend_from_slice(&durable);
    assert_eq!(code(&first), Some(28));
    ok(&["send", &orders, "-d", "an order"]);
    // Same session, another topic: the queued order still arrives, with a warning.
    let mut second = vec!["recv", alerts.as_str(), "-n", "1", "-m", "5s"];
    second.extend_from_slice(&durable);
    let o = pub_cmd(&second, None);
    assert!(o.status.success(), "{}", stderr(&o));
    assert_eq!(String::from_utf8_lossy(&o.stdout), "an order");
    assert!(
        stderr(&o).contains("another subscription in session"),
        "{}",
        stderr(&o)
    );
    ok(&["unsubscribe", &url, "--durable", &session]);
}

#[test]
#[ignore]
fn mqtt_tls_and_auth() {
    let ca = ca();
    for broker in [env("PUB_IT_MOSQUITTO_TLS"), env("PUB_IT_HIVEMQ_TLS")] {
        let tls = format!("{broker}/{}/t", unique("mqtts").replace('.', "-"));
        ok(&["ping", &tls, "-O", &ca]);
        assert_eq!(code(&["ping", &tls]), Some(35), "{tls}");
        let l = listen(vec![
            "recv".into(),
            tls.clone(),
            "-O".into(),
            ca.clone(),
            "-m".into(),
            "10s".into(),
        ]);
        ok(&["send", &tls, "-O", &ca, "-d", "secure"]);
        let out = l.join().unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout), "secure", "{tls}");
    }

    let auth = env("PUB_IT_MOSQUITTO_AUTH");
    ok(&["ping", &auth, "-u", "app:s3cret"]);
    let o = pub_cmd(&["ping", &auth, "-u", "app:wrong"], None);
    assert_eq!(o.status.code(), Some(67), "{}", stderr(&o));
}

#[test]
#[ignore]
fn mqtt_and_openwire_meet_on_the_same_topic() {
    // ActiveMQ maps MQTT's '/' to JMS's '.'.
    for (name, mqtt, amq) in [
        (
            "activemq",
            env("PUB_IT_ACTIVEMQ_MQTT"),
            env("PUB_IT_ACTIVEMQ"),
        ),
        ("artemis", env("PUB_IT_ARTEMIS_MQTT"), env("PUB_IT_ARTEMIS")),
    ] {
        let base = unique("cross").replace('.', "-");
        let l = listen(vec![
            "recv".into(),
            format!("{amq}/topic/{base}.a"),
            "-m".into(),
            "10s".into(),
        ]);
        ok(&[
            "send",
            &format!("{mqtt}/{base}/a"),
            "-O",
            "version=3.1.1",
            "-d",
            "from mqtt",
        ]);
        let o = l.join().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&o.stdout),
            "from mqtt",
            "{name}: {}",
            stderr(&o)
        );

        let l = listen(vec![
            "recv".into(),
            format!("{mqtt}/{base}/b"),
            "-O".into(),
            "version=3.1.1".into(),
            "-m".into(),
            "10s".into(),
        ]);
        ok(&[
            "send",
            &format!("{amq}/topic/{base}.b"),
            "-d",
            "from openwire",
        ]);
        let o = l.join().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&o.stdout),
            "from openwire",
            "{name}: {}",
            stderr(&o)
        );
    }
}

/// ActiveMQ speaks MQTT 3.1.1 only: options in the URL after a `#` wildcard still apply, and
/// pub's MQTT 5 default gets a hint instead of a bare "connection closed".
#[test]
#[ignore]
fn mqtt_activemq_wildcard_url_and_version_hint() {
    let mqtt = env("PUB_IT_ACTIVEMQ_MQTT");
    let base = unique("wild").replace('.', "-");
    let l = listen(vec![
        "recv".into(),
        format!("{mqtt}/{base}/#?version=3.1.1"),
        "-m".into(),
        "10s".into(),
    ]);
    ok(&[
        "send",
        &format!("{mqtt}/{base}/kitchen?version=3.1.1"),
        "-d",
        "21.5",
    ]);
    let o = l.join().unwrap();
    assert_eq!(String::from_utf8_lossy(&o.stdout), "21.5", "{}", stderr(&o));

    let o = pub_cmd(&["ping", &mqtt], None);
    assert!(!o.status.success());
    assert!(
        stderr(&o).contains("try -O version=3.1.1"),
        "{}",
        stderr(&o)
    );
}

/// An amqp:// URL pointed at ActiveMQ's OpenWire port says so.
#[test]
#[ignore]
fn wrong_port_names_the_protocol() {
    let openwire = env("PUB_IT_ACTIVEMQ").replacen("amq://", "amqp://", 1);
    // Now and then ActiveMQ closes on the bad header before it has sent its own first
    // frame, and then there is nothing to recognise: try again.
    let mut o = pub_cmd(&["ping", &openwire], None);
    for _ in 0..4 {
        if !stderr(&o).contains("connection closed by server") {
            break;
        }
        o = pub_cmd(&["ping", &openwire], None);
    }
    assert!(!o.status.success());
    assert!(
        stderr(&o).contains("the server looks like an ActiveMQ OpenWire port"),
        "{}",
        stderr(&o)
    );
}

// ---- AMQP 1.0

/// The same broker over OpenWire, for the Java client: (URL, credentials).
type JavaSide = Option<(String, &'static [&'static str])>;

/// AMQP endpoints: (name, URL, the Java side if the broker has one).
fn amqp_brokers() -> Vec<(&'static str, String, JavaSide)> {
    vec![
        (
            "activemq",
            env("PUB_IT_ACTIVEMQ_AMQP"),
            Some((env("PUB_IT_ACTIVEMQ_JAVA"), &[][..])),
        ),
        (
            "artemis",
            env("PUB_IT_ARTEMIS_AMQP"),
            Some((env("PUB_IT_ARTEMIS_JAVA"), &["artemis", "artemis"][..])),
        ),
        ("rabbitmq", env("PUB_IT_RABBITMQ_AMQP"), None),
    ]
}

/// A queue for a test: RabbitMQ's must be declared first (it never auto-creates
/// over AMQP 1.0) and is addressed as /queues/NAME.
fn amqp_queue(name: &str, url: &str) -> String {
    let q = unique(name);
    if name.is_empty() || !url.contains(&std::env::var("PUB_IT_RABBITMQ_AMQP").unwrap_or_default())
    {
        return format!("{url}/queue/{q}");
    }
    let o = Command::new("docker")
        .args([
            "exec",
            &env("PUB_IT_RABBITMQ_CONTAINER"),
            "rabbitmqadmin",
            "queues",
            "declare",
            "--name",
            &q,
            "--durable",
            "true",
        ])
        .output()
        .expect("docker");
    assert!(o.status.success(), "declaring {q}: {}", stderr(&o));
    format!("{url}/queues/{q}")
}

#[test]
#[ignore]
fn amqp_round_trip() {
    for (name, url, _) in amqp_brokers() {
        let q = amqp_queue("amqp", &url);
        ok(&[
            "send",
            &q,
            "-d",
            "héllo",
            "-O",
            "message-type=text",
            "-H",
            "JMSCorrelationID: c-1",
            "-H",
            "priority: 7",
            "-H",
            "ttl: 5m",
            "-P",
            "n:int=5",
            "-P",
            "region=EU",
        ]);
        let o = pub_cmd(&["send", &q], Some(&[0u8, 1, 0, 255][..]));
        assert!(o.status.success(), "{name}: {}", stderr(&o));
        // Bigger than the brokers' frames (128 KiB): several transfer frames each way.
        let big = vec![b'x'; 300_000];
        let o = pub_cmd(&["send", &q], Some(&big));
        assert!(o.status.success(), "{name}: {}", stderr(&o));
        let m = json_lines(&ok(&["recv", &q, "-n", "3", "-F", "json", "-m", "10s"]));
        assert_eq!(m.len(), 3, "{name}");
        assert_eq!(
            m[0]["body"],
            serde_json::json!({"type": "text", "data": "héllo"}),
            "{name}"
        );
        assert_eq!(m[0]["fields"]["correlation-id"], "c-1", "{name}");
        assert_eq!(m[0]["fields"]["priority"], 7, "{name}");
        assert!(
            m[0]["fields"]["expiration"].as_i64().unwrap()
                > m[0]["fields"]["timestamp"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(
            m[0]["properties"]["n"],
            serde_json::json!({"int": 5}),
            "{name}"
        );
        assert_eq!(m[1]["body"]["base64"], "AAEA/w==", "{name}");
        assert_eq!(
            m[2]["body"]["base64"].as_str().unwrap().len(),
            400_000,
            "{name}"
        );
        // Selectors are JMS-only (RabbitMQ has none for classic queues).
        if name != "rabbitmq" {
            ok(&["send", &q, "-d", "eu", "-P", "region=EU"]);
            ok(&["send", &q, "-d", "us", "-P", "region=US"]);
            assert_eq!(
                ok(&["recv", &q, "-s", "region = 'US'", "-m", "5s"]),
                "us",
                "{name}"
            );
            assert_eq!(ok(&["recv", &q, "-m", "5s"]), "eu", "{name}");
        }
    }
}

#[test]
#[ignore]
fn amqp_transactions_and_move() {
    for (name, url, _) in amqp_brokers() {
        let q = amqp_queue("amqp-tx", &url);
        if name == "rabbitmq" {
            // RabbitMQ has no AMQP 1.0 transactions: a clear refusal.
            let o = pub_cmd(&["send", &q, "-d", "x", "--transaction"], None);
            assert_eq!(o.status.code(), Some(1), "{name}: {}", stderr(&o));
            assert!(stderr(&o).contains("transaction"), "{name}: {}", stderr(&o));
            continue;
        }
        ok(&[
            "send",
            &q,
            "-d",
            "t",
            "-n",
            "4",
            "--transaction",
            "--batch",
            "2",
        ]);
        assert_eq!(
            ok(&["recv", &q, "-n", "0", "-m", "2s", "--lines"]),
            "t\nt\nt\nt\n",
            "{name}"
        );
        ok(&["send", &q, "-d", "a"]);
        ok(&["send", &q, "-d", "b"]);
        assert_eq!(
            ok(&[
                "recv",
                &q,
                "-n",
                "2",
                "-m",
                "5s",
                "--lines",
                "--transaction",
                "--batch",
                "1"
            ]),
            "a\nb\n",
            "{name}"
        );

        ok(&[
            "send",
            &q,
            "-d",
            "keep",
            "-O",
            "message-type=text",
            "-H",
            "JMSCorrelationID: c-9",
            "-P",
            "region=EU",
            "-P",
            "n:int=5",
        ]);
        ok(&["send", &q, "-d", "bin"]);
        let dlq_name = unique("amqp-dlq");
        let to = format!("/queue/{dlq_name}");
        let o = pub_cmd(
            &["move", &q, "--to", &to, "-s", "region = 'EU'", "-m", "2s"],
            None,
        );
        assert!(o.status.success(), "{name}: {}", stderr(&o));
        assert!(
            stderr(&o).contains("moved 1 message"),
            "{name}: {}",
            stderr(&o)
        );
        let m = json_lines(&ok(&[
            "recv",
            &format!("{url}{to}"),
            "-n",
            "0",
            "-m",
            "2s",
            "-F",
            "json",
        ]));
        assert_eq!(m.len(), 1, "{name}");
        assert_eq!(m[0]["body"]["data"], "keep", "{name}");
        assert_eq!(m[0]["fields"]["correlation-id"], "c-9", "{name}");
        assert_eq!(m[0]["properties"]["region"], "EU", "{name}");
        assert_eq!(m[0]["properties"]["n"]["int"], 5, "{name}");
        assert_eq!(ok(&["recv", &q, "-n", "0", "-m", "2s"]), "bin", "{name}");
    }
}

#[test]
#[ignore]
fn amqp_and_the_java_client() {
    for (name, url, java_url) in amqp_brokers() {
        let Some((java_url, creds)) = java_url else {
            continue;
        };
        // pub over AMQP → Java over OpenWire, through ActiveMQ's transformer.
        let q = unique("amqp-java");
        let dest = format!("{url}/queue/{q}");
        ok(&[
            "send",
            &dest,
            "-d",
            "as text",
            "-O",
            "message-type=text",
            "-H",
            "priority: 6",
            "-P",
            "n:long=7",
            "-P",
            "region=EU",
        ]);
        ok(&[
            "send",
            &dest,
            "-d",
            "as data text",
            "-O",
            "message-type=text",
            "-O",
            "text-body=data",
        ]);
        ok(&["send", &dest, "-d", "as bytes"]);
        let mut args = vec![java_url.as_str(), q.as_str()];
        args.extend_from_slice(creds);
        let out = java("JC", &args);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 3, "{name}: {out}");
        assert!(
            lines[0].starts_with("text:as text | prio=6"),
            "{name}: {out}"
        );
        assert!(
            lines[0].contains("n=7(Long)") && lines[0].contains("region=EU(String)"),
            "{name}: {out}"
        );
        assert!(
            lines[1].starts_with("text:as data text"),
            "{name}: a data section with text/plain is a TextMessage too: {out}"
        );
        assert!(lines[2].starts_with("bytes:8"), "{name}: {out}");

        // Java → pub over AMQP: every property type survives.
        let q2 = unique("java-amqp");
        let mut jp = vec![java_url.as_str(), q2.as_str()];
        jp.extend_from_slice(creds);
        java("JP", &jp);
        let m = json_lines(&ok(&[
            "recv",
            &format!("{url}/queue/{q2}"),
            "-n",
            "3",
            "-F",
            "json",
            "-m",
            "10s",
        ]));
        assert_eq!(
            m[0]["body"]["data"], "from java ünïcödé 😀",
            "{name}: {}",
            m[0]
        );
        assert_eq!(m[0]["fields"]["correlation-id"], "jc-1", "{name}");
        assert_eq!(
            m[0]["properties"]["i"],
            serde_json::json!({"int": 42}),
            "{name}: {}",
            m[0]
        );
        assert_eq!(
            m[0]["properties"]["l"],
            serde_json::json!({"long": 1u64 << 40}),
            "{name}"
        );
        assert_eq!(m[1]["body"]["type"], "bytes", "{name}: {}", m[1]);
    }
}

#[test]
#[ignore]
fn amqp_topics_durable_browse_and_delay() {
    for (name, url, _) in amqp_brokers()
        .into_iter()
        .filter(|(n, ..)| *n != "rabbitmq")
    {
        // A topic and a queue of the same name are different things.
        let base = unique("amqp-t");
        let t = format!("{url}/topic/{base}");
        let l = listen(vec!["recv".into(), t.clone(), "-m".into(), "10s".into()]);
        ok(&["send", &t, "-d", "news"]);
        assert_eq!(
            String::from_utf8_lossy(&l.join().unwrap().stdout),
            "news",
            "{name}"
        );

        // Durable: subscribe, miss two, come back, unsubscribe.
        let client = format!("client-id={}", unique("amqp-c"));
        let sub = ["--durable", "audit", "-O", client.as_str()];
        let mut first = vec!["recv", t.as_str(), "-m", "1s"];
        first.extend_from_slice(&sub);
        assert_eq!(code(&first), Some(28), "{name}");
        ok(&["send", &t, "-d", "d1"]);
        ok(&["send", &t, "-d", "d2"]);
        let mut again = vec!["recv", t.as_str(), "-n", "2", "-m", "5s", "--lines"];
        again.extend_from_slice(&sub);
        assert_eq!(ok(&again), "d1\nd2\n", "{name}");
        ok(&["unsubscribe", &url, "--durable", "audit", "-O", &client]);
        assert_eq!(
            code(&["unsubscribe", &url, "--durable", "audit", "-O", &client]),
            Some(2),
            "{name}"
        );

        // Browse in small batches: everything, nothing consumed.
        let q = format!("{url}/queue/{}", unique("amqp-b"));
        for i in 1..=5 {
            ok(&["send", &q, "-d", &format!("m{i}")]);
        }
        assert_eq!(
            ok(&["browse", &format!("{q}?credit=2"), "--lines"]),
            "m1\nm2\nm3\nm4\nm5\n",
            "{name}"
        );
        assert_eq!(
            ok(&["recv", &q, "-n", "5", "-m", "5s", "--lines"]),
            "m1\nm2\nm3\nm4\nm5\n",
            "{name}"
        );

        // Scheduled delivery (x-opt-delivery-delay).
        let d = format!("{url}/queue/{}", unique("amqp-d"));
        ok(&["send", &d, "-d", "later", "-H", "delivery-delay: 3s"]);
        assert_eq!(
            code(&["recv", &d, "-m", "1s"]),
            Some(28),
            "{name}: delivered early"
        );
        assert_eq!(ok(&["recv", &d, "-m", "8s"]), "later", "{name}");
    }
}

#[test]
#[ignore]
fn amqp_rabbitmq_specifics_and_tls() {
    let rabbit = env("PUB_IT_RABBITMQ_AMQP");
    // RabbitMQ never creates queues over AMQP 1.0: a clear not-found.
    let o = pub_cmd(
        &[
            "send",
            &format!("{rabbit}/queues/{}", unique("none")),
            "-d",
            "x",
        ],
        None,
    );
    assert_eq!(o.status.code(), Some(2), "{}", stderr(&o));
    assert!(stderr(&o).contains("amqp:not-found"), "{}", stderr(&o));
    // Its classic queues can't browse (no copy distribution): refused, nothing consumed.
    let q = amqp_queue("rabbit-b", &rabbit);
    ok(&["send", &q, "-d", "keep"]);
    let o = pub_cmd(&["browse", &q], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert_eq!(ok(&["recv", &q, "-m", "5s"]), "keep");
    let o = pub_cmd(
        &["ping", &rabbit.replace("guest:guest@", "guest:nope@")],
        None,
    );
    assert_eq!(o.status.code(), Some(67), "{}", stderr(&o));

    // AMQP over TLS on ActiveMQ.
    let ca = ca();
    let tls = format!("{}/queue/{}", env("PUB_IT_ACTIVEMQ_AMQPS"), unique("amqps"));
    ok(&["send", &tls, "-O", &ca, "-d", "over tls"]);
    assert_eq!(ok(&["recv", &tls, "-O", &ca, "-m", "5s"]), "over tls");
    assert_eq!(code(&["ping", &tls]), Some(35));
}

// ---- AMQP 0-9-1 (ramqp) on RabbitMQ

#[test]
#[ignore]
fn ramqp_on_rabbitmq() {
    let url = env("PUB_IT_RABBITMQ_RAMQP");
    let q = format!("{url}/queue/{}", unique("rq"));
    ok(&["dest", "create", &q]);
    ok(&[
        "send",
        &q,
        "-d",
        "héllo",
        "-O",
        "message-type=text",
        "-H",
        "JMSCorrelationID: c-1",
        "-H",
        "priority: 7",
        "-H",
        "ttl: 5m",
        "-P",
        "n:int=5",
    ]);
    let big = vec![b'x'; 300_000];
    let o = pub_cmd(&["send", &q], Some(&big));
    assert!(o.status.success(), "{}", stderr(&o));
    let m = json_lines(&ok(&["recv", &q, "-n", "2", "-F", "json", "-m", "5s"]));
    assert_eq!(
        m[0]["body"],
        serde_json::json!({"type": "text", "data": "héllo"})
    );
    assert_eq!(
        (
            &m[0]["fields"]["correlation-id"],
            &m[0]["fields"]["priority"]
        ),
        (&Json::from("c-1"), &Json::from(7))
    );
    assert_eq!(m[0]["properties"]["n"], serde_json::json!({"int": 5}));
    assert_eq!(m[1]["body"]["base64"].as_str().unwrap().len(), 400_000);

    // Unroutable is an error for queues; topics with no listeners aren't.
    assert_eq!(
        code(&[
            "send",
            &format!("{url}/queue/{}", unique("none")),
            "-d",
            "x"
        ]),
        Some(2)
    );
    ok(&[
        "send",
        &format!("{url}/topic/{}.x", unique("nobody").replace('.', "-")),
        "-d",
        "x",
    ]);

    // Topic wildcards, durable subscriptions, unsubscribe.
    let base = unique("rqt").replace('.', "-");
    let sub = unique("rq-sub");
    let pattern = format!("{url}/topic/{base}.#");
    assert_eq!(
        code(&["recv", &pattern, "--durable", &sub, "-m", "1s"]),
        Some(28)
    );
    ok(&["send", &format!("{url}/topic/{base}.a.b"), "-d", "d1"]);
    ok(&[
        "send",
        &format!("{url}/exchange/amq.topic/{base}.c"),
        "-d",
        "d2",
    ]);
    assert_eq!(
        ok(&[
            "recv",
            &pattern,
            "--durable",
            &sub,
            "-n",
            "2",
            "-m",
            "5s",
            "--lines"
        ]),
        "d1\nd2\n"
    );
    ok(&["unsubscribe", &url, "--durable", &sub]);
    assert_eq!(code(&["unsubscribe", &url, "--durable", &sub]), Some(2));

    // Transactions and move.
    let (dlq, back) = (
        format!("{url}/queue/{}", unique("rq-dlq")),
        unique("rq-back"),
    );
    ok(&["dest", "create", &dlq]);
    ok(&["dest", "create", &format!("{url}/queue/{back}")]);
    ok(&[
        "send",
        &dlq,
        "-d",
        "m",
        "-n",
        "5",
        "--transaction",
        "--batch",
        "2",
    ]);
    let o = pub_cmd(
        &[
            "move",
            &dlq,
            "--to",
            &format!("/queue/{back}"),
            "--batch",
            "2",
            "-m",
            "2s",
        ],
        None,
    );
    assert!(stderr(&o).contains("moved 5 messages"), "{}", stderr(&o));
    assert_eq!(
        ok(&[
            "recv",
            &format!("{url}/queue/{back}"),
            "-n",
            "5",
            "-m",
            "5s",
            "--lines"
        ]),
        "m\nm\nm\nm\nm\n"
    );
    // Moving to a queue that doesn't exist fails, and the messages stay put.
    ok(&["send", &dlq, "-d", "keep", "-n", "2"]);
    let o = pub_cmd(
        &[
            "move",
            &dlq,
            "--to",
            &format!("/queue/{}", unique("nope")),
            "-m",
            "2s",
        ],
        None,
    );
    assert_eq!(o.status.code(), Some(2), "{}", stderr(&o));
    assert_eq!(
        ok(&["recv", &dlq, "-n", "0", "-m", "2s", "--lines"]),
        "keep\nkeep\n"
    );

    // Refusals.
    assert_eq!(
        code(&["ping", &url.replace("guest:guest@", "guest:nope@")]),
        Some(67)
    );
    assert_eq!(code(&["ping", &format!("{url}?vhost=nope")]), Some(67));
}

/// The vhost in the path, in each `url-format`; a vhost with a slash, and a queue of the same name
/// in two vhosts, so a message in the wrong one shows.
#[test]
#[ignore]
fn ramqp_url_formats_on_rabbitmq() {
    let url = env("PUB_IT_RABBITMQ_RAMQP");
    let vhost = format!("{}/eu", unique("vh"));
    let ctl = |args: &[&str]| {
        let o = Command::new("docker")
            .args(["exec", &env("PUB_IT_RABBITMQ_CONTAINER"), "rabbitmqctl"])
            .args(args)
            .output()
            .expect("docker");
        assert!(o.status.success(), "rabbitmqctl {args:?}: {}", stderr(&o));
    };
    ctl(&["add_vhost", &vhost]);
    ctl(&["set_permissions", "-p", &vhost, "guest", ".*", ".*", ".*"]);
    let encoded = vhost.replace('/', "%2F");
    let q = unique("rq-url");
    let (default, other) = (
        format!("{url}/queue/{q}"),
        format!("{url}/{encoded}/queue/{q}"),
    );
    for (target, body) in [(&default, "in /"), (&other, "in eu")] {
        ok(&["dest", "create", target]);
        ok(&["send", target, "-d", body]);
    }
    assert_eq!(ok(&["recv", &format!("{url}/%2F/queue/{q}")]), "in /");
    assert_eq!(ok(&["recv", &other]), "in eu");

    // The same queues in the other formats.
    let legacy = format!("{url}/{q}?url-format=legacy");
    ok(&["send", &legacy, "-d", "legacy"]);
    assert_eq!(ok(&["recv", &default]), "legacy");
    let strict = format!("{url}/{encoded}?url-format=strict");
    let dest = format!("/queue/{q}");
    ok(&["send", &strict, "--dest", &dest, "-d", "strict"]);
    assert_eq!(ok(&["recv", &other]), "strict");
    // RabbitMQ has no vhost with an empty name, which is what the spec makes of a bare slash.
    assert_eq!(
        code(&["ping", &format!("{url}/?url-format=strict")]),
        Some(67)
    );
    assert_eq!(code(&["ping", &format!("{url}/nope")]), Some(67));

    // An exchange with a slash in its name.
    let ex = format!("{url}/{encoded}/exchange/{}%2Fev", unique("ex"));
    ok(&["dest", "create", &ex]);
    let sub = unique("rq-ex");
    let keyed = format!("{ex}/o.%23");
    assert_eq!(
        code(&["recv", &keyed, "--durable", &sub, "-m", "1s"]),
        Some(28)
    );
    ok(&["send", &format!("{ex}/o.new"), "-d", "event"]);
    assert_eq!(
        ok(&["recv", &keyed, "--durable", &sub, "-m", "5s"]),
        "event"
    );
    ctl(&["delete_vhost", &vhost]);
    ok(&["dest", "delete", &default]);
}

#[test]
#[ignore]
fn ramqp_and_amqp_1_0_on_the_same_rabbitmq() {
    let (ramqp, amqp) = (env("PUB_IT_RABBITMQ_RAMQP"), env("PUB_IT_RABBITMQ_AMQP"));
    let q = unique("cross-rq");
    ok(&["dest", "create", &format!("{ramqp}/queue/{q}")]);
    // 0-9-1 → 1.0: text stays text (content type).
    ok(&[
        "send",
        &format!("{ramqp}/queue/{q}"),
        "-d",
        "from 0-9-1",
        "-O",
        "message-type=text",
    ]);
    let m = &json_lines(&ok(&[
        "recv",
        &format!("{amqp}/queues/{q}"),
        "-F",
        "json",
        "-m",
        "5s",
    ]))[0];
    assert_eq!(
        m["body"],
        serde_json::json!({"type": "text", "data": "from 0-9-1"})
    );
    // 1.0 → 0-9-1: a data section with text/plain is text there (an amqp-value isn't).
    ok(&[
        "send",
        &format!("{amqp}/queues/{q}"),
        "-d",
        "from 1.0",
        "-O",
        "message-type=text",
        "-O",
        "text-body=data",
    ]);
    let m = &json_lines(&ok(&[
        "recv",
        &format!("{ramqp}/queue/{q}"),
        "-F",
        "json",
        "-m",
        "5s",
    ]))[0];
    assert_eq!(
        m["body"],
        serde_json::json!({"type": "text", "data": "from 1.0"})
    );
}

// ---- Azure Service Bus (the emulator; AZURE_SERVICEBUS=1 interop/run.sh)

#[test]
#[ignore]
fn servicebus_emulator() {
    let Ok(sb) = std::env::var("PUB_IT_AZURE_SERVICEBUS") else {
        eprintln!("skipped: AZURE_SERVICEBUS=1 interop/run.sh starts the emulator");
        return;
    };
    let at = |path: &str| format!("{sb}/{path}");
    // Entities are fixed (interop/servicebus/Config.json): start them empty.
    for e in [
        "pub.basic",
        "pub.browse",
        "pub.tx",
        "pub.delay",
        "pub.events/Subscriptions/all",
        "pub.events/Subscriptions/eu",
    ] {
        let _ = pub_cmd(&["recv", &at(e), "-n", "0", "-m", "2s"], None);
    }
    assert!(ok(&["ping", &sb]).contains("Azure Service Bus"));

    // Round trip: fields, typed properties, text and bytes, multi-frame (64 KiB frames).
    let q = at("pub.basic");
    ok(&[
        "send",
        &q,
        "-d",
        "héllo",
        "-O",
        "message-type=text",
        "-H",
        "correlation-id: c-1",
        "-H",
        "ttl: 5m",
        "-P",
        "n:int=5",
        "-P",
        "region=EU",
    ]);
    let big = vec![b'x'; 200_000];
    let o = pub_cmd(&["send", &q], Some(&big));
    assert!(o.status.success(), "{}", stderr(&o));
    let m = json_lines(&ok(&["recv", &q, "-n", "2", "-m", "10s", "-F", "json"]));
    assert_eq!(m[0]["body"]["data"], "héllo");
    assert_eq!(m[0]["fields"]["correlation-id"], "c-1");
    assert_eq!(m[0]["properties"]["n"]["int"], 5);
    assert_eq!(m[0]["properties"]["region"], "EU");
    assert!(m[0]["fields"]["expiration"].is_number());
    assert_eq!(m[1]["body"]["type"], "bytes");
    assert_eq!(m[1]["body"]["base64"].as_str().unwrap().len(), 266_668);

    // Topics: subscriptions are entities, with their own rules.
    let t = at("pub.events");
    ok(&["send", &t, "-d", "eu", "-P", "region=EU"]);
    ok(&["send", &t, "-d", "us", "-P", "region=US"]);
    assert_eq!(
        ok(&[
            "recv",
            &at("pub.events/Subscriptions/all"),
            "-n",
            "0",
            "-m",
            "3s",
            "--lines"
        ]),
        "eu\nus\n"
    );
    assert_eq!(
        ok(&[
            "recv",
            &at("pub.events/Subscriptions/eu"),
            "-n",
            "0",
            "-m",
            "3s",
            "--lines"
        ]),
        "eu\n"
    );

    // Browse peeks: nothing is locked or consumed.
    let b = at("pub.browse");
    for i in 1..=3 {
        ok(&["send", &b, "-d", &format!("b{i}")]);
    }
    assert_eq!(ok(&["browse", &b, "--lines"]), "b1\nb2\nb3\n");
    assert_eq!(ok(&["browse", &b, "-n", "2", "--lines"]), "b1\nb2\n");
    assert_eq!(
        ok(&["recv", &b, "-n", "0", "-m", "3s", "--lines"]),
        "b1\nb2\nb3\n"
    );
    assert_eq!(ok(&["browse", &b]), "");

    // Transactions within one entity.
    let tx = at("pub.tx");
    ok(&[
        "send",
        &tx,
        "-d",
        "t",
        "-n",
        "4",
        "--transaction",
        "--batch",
        "2",
    ]);
    assert_eq!(
        ok(&[
            "recv",
            &tx,
            "-n",
            "4",
            "-m",
            "5s",
            "--lines",
            "--transaction",
            "--batch",
            "1"
        ]),
        "t\nt\nt\nt\n"
    );

    // Delivery delay becomes Service Bus's scheduled enqueue time.
    let d = at("pub.delay");
    ok(&["send", &d, "-d", "later", "-H", "delivery-delay: 3s"]);
    assert_eq!(code(&["recv", &d, "-m", "1s"]), Some(28));
    assert_eq!(ok(&["recv", &d, "-m", "10s"]), "later");

    // What Service Bus can't do is refused, not half-done.
    for args in [
        vec![
            "recv".to_string(),
            q.clone(),
            "-s".into(),
            "region = 'EU'".into(),
            "-m".into(),
            "1s".into(),
        ],
        vec!["move".into(), q.clone(), "--to".into(), "pub.tx".into()],
        vec![
            "recv".into(),
            t.clone(),
            "--durable".into(),
            "x".into(),
            "-O".into(),
            "client-id=c".into(),
            "-m".into(),
            "1s".into(),
        ],
        vec![
            "unsubscribe".into(),
            t.clone(),
            "--durable".into(),
            "x".into(),
            "-O".into(),
            "client-id=c".into(),
        ],
    ] {
        let a: Vec<&str> = args.iter().map(String::as_str).collect();
        let o = pub_cmd(&a, None);
        assert_eq!(o.status.code(), Some(1), "{args:?}: {}", stderr(&o));
        assert!(
            stderr(&o).contains("Service Bus"),
            "{args:?}: {}",
            stderr(&o)
        );
    }
    assert_eq!(code(&["send", &at("missing"), "-d", "x"]), Some(2));
}

// ---- NATS

/// Publish and subscribe on a real NATS server: wildcards, headers, a queue group, and a refused
/// password.
#[test]
#[ignore]
fn nats_publish_subscribe() {
    let base = env("PUB_IT_NATS").replacen("nats://", "nats://app:s3cret@", 1);
    let root = unique("nats").replace('.', "-");
    let l = listen(vec![
        "recv".into(),
        format!("{base}/{root}.>"),
        "-n".into(),
        "2".into(),
        "-m".into(),
        "10s".into(),
        "-F".into(),
        "json".into(),
    ]);
    ok(&[
        "send",
        &format!("{base}/{root}.orders.new"),
        "-d",
        "hello",
        "-t",
        "text/plain",
        "-H",
        "Nats-Msg-Id: m-1",
        "-P",
        "region=EU",
    ]);
    ok(&["send", &format!("{base}/{root}.orders.old"), "-d", "bye"]);
    let o = l.join().unwrap();
    let out = String::from_utf8_lossy(&o.stdout);
    let msgs: Vec<serde_json::Value> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(msgs.len(), 2, "{out}\n{}", stderr(&o));
    assert_eq!(msgs[0]["destination"], format!("{root}.orders.new"));
    assert_eq!(msgs[0]["fields"]["message-id"], "m-1");
    assert_eq!(msgs[0]["fields"]["content-type"], "text/plain");
    assert_eq!(msgs[0]["properties"]["region"], "EU");
    assert_eq!(msgs[1]["body"]["data"], "bye");

    // A queue group: two members, two messages, one each... or both to one; never duplicated.
    let member = || {
        listen(vec![
            "recv".into(),
            format!("{base}/{root}.jobs?queue-group=workers"),
            "-n".into(),
            "0".into(),
            "-m".into(),
            "3s".into(),
            "-l".into(),
        ])
    };
    let (a, b) = (member(), member());
    for i in 0..4 {
        ok(&[
            "send",
            &format!("{base}/{root}.jobs"),
            "-d",
            &format!("job{i}"),
        ]);
    }
    let lines = |o: Output| {
        String::from_utf8_lossy(&o.stdout)
            .lines()
            .map(str::to_string)
            .collect::<Vec<_>>()
    };
    let mut all = lines(a.join().unwrap());
    all.extend(lines(b.join().unwrap()));
    all.sort();
    assert_eq!(all, ["job0", "job1", "job2", "job3"]);

    let wrong = env("PUB_IT_NATS").replacen("nats://", "nats://app:wrong@", 1);
    assert_eq!(code(&["ping", &wrong]), Some(67));
}

/// A JetStream API call over a raw NATS connection (pub doesn't create streams): the reply's JSON.
fn nats_api(subject: &str, body: &str) -> Json {
    let url = env("PUB_IT_NATS");
    let addr = url.trim_start_matches("nats://").trim_end_matches('/');
    let tcp = std::net::TcpStream::connect(addr).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut w = tcp.try_clone().unwrap();
    let mut r = BufReader::new(tcp);
    let mut line = String::new();
    r.read_line(&mut line).unwrap(); // INFO
    write!(
        w,
        "CONNECT {{\"user\":\"app\",\"pass\":\"s3cret\",\"verbose\":false,\"headers\":true}}\r\nSUB _INBOX.it 1\r\nPUB {subject} _INBOX.it {}\r\n{body}\r\n",
        body.len()
    )
    .unwrap();
    loop {
        line.clear();
        r.read_line(&mut line).unwrap();
        if let Some(rest) = line.strip_prefix("MSG ") {
            let len: usize = rest.split_whitespace().last().unwrap().parse().unwrap();
            let mut payload = vec![0; len + 2];
            r.read_exact(&mut payload).unwrap();
            return serde_json::from_slice(&payload[..len]).unwrap();
        }
        assert!(!line.starts_with("-ERR"), "{subject}: {line}");
        assert!(!line.is_empty(), "{subject}: no reply");
    }
}

/// JetStream on a real server: acknowledged sends and duplicates, browse, durable consumers that
/// resume and redeliver what wasn't acked, live recv, unsub, dest list, ping.
#[test]
#[ignore]
fn nats_jetstream() {
    let base = env("PUB_IT_NATS").replacen("nats://", "nats://app:s3cret@", 1);
    let root = unique("js").replace('.', "-");
    let stream = root.to_ascii_uppercase().replace('-', "_");
    let created = nats_api(
        &format!("$JS.API.STREAM.CREATE.{stream}"),
        &format!(r#"{{"name":"{stream}","subjects":["{root}.>"],"storage":"memory"}}"#),
    );
    assert!(created.get("error").is_none(), "{created}");
    let url = format!("{base}/{root}.orders");

    let o = pub_cmd(&["send", &url, "-d", "one", "-v"], None);
    assert!(
        stderr(&o).contains(&format!("stored in stream {stream}, sequence 1")),
        "{}",
        stderr(&o)
    );
    for _ in 0..2 {
        ok(&["send", &url, "-d", "two", "-H", "Nats-Msg-Id: it-2"]);
    }
    ok(&["send", &url, "-d", "three", "-P", "region=EU"]);
    assert_eq!(ok(&["browse", &url, "-l"]), "one\ntwo\nthree\n");
    // Browsing consumed nothing.
    assert_eq!(ok(&["browse", &url, "-n", "1"]), "one");

    // A durable consumer from the start, resuming.
    let from_start = format!("{url}?deliver=all");
    let out = ok(&[
        "recv",
        &from_start,
        "--durable",
        "audit",
        "-n",
        "2",
        "-F",
        "json",
    ]);
    let msgs: Vec<Json> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(msgs.len(), 2, "{out}");
    assert_eq!(msgs[0]["body"]["data"], "one");
    assert_eq!(msgs[0]["fields"]["message-id"], format!("{stream}@1"));
    assert_eq!(msgs[1]["fields"]["message-id"], "it-2");
    assert_eq!(msgs[1]["fields"]["delivery-count"], 1);
    let out = ok(&[
        "recv",
        &url,
        "--durable",
        "audit",
        "-n",
        "5",
        "-m",
        "2s",
        "-F",
        "json",
    ]);
    let msgs: Vec<Json> = out
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(msgs.len(), 1, "{out}");
    assert_eq!(msgs[0]["properties"]["region"], "EU");
    ok(&["unsub", &url, "--durable", "audit"]);
    assert_eq!(code(&["unsub", &url, "--durable", "audit"]), Some(2));

    // Not acked: redelivered after ack-wait.
    let worker = format!("{url}?deliver=all&ack-wait=1s");
    assert_eq!(ok(&["recv", &worker, "--durable", "w", "--no-ack"]), "one");
    thread::sleep(Duration::from_millis(1500));
    let out = ok(&["recv", &worker, "--durable", "w", "-F", "json"]);
    let m: Json = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(m["body"]["data"], "one");
    assert_eq!(m["fields"]["delivery-count"], 2);
    assert_eq!(m["fields"]["redelivered"], true);
    ok(&["unsub", &url, "--durable", "w"]);

    // Live: recv starts with new messages.
    let l = listen(vec![
        "recv".into(),
        format!("{base}/{root}.>"),
        "-n".into(),
        "1".into(),
        "-m".into(),
        "10s".into(),
    ]);
    ok(&["send", &format!("{base}/{root}.live"), "-d", "live"]);
    let o = l.join().unwrap();
    assert_eq!(String::from_utf8_lossy(&o.stdout), "live", "{}", stderr(&o));

    let list = ok(&["dest", "list", &base]);
    assert!(
        list.contains(&format!("stream://{stream} subjects={root}.> messages=4")),
        "{list}"
    );
    assert!(ok(&["ping", &base]).contains("jetstream_streams"));
    // A subject no stream captures is core NATS; jetstream=on refuses it.
    ok(&["send", &format!("{base}/{root}-core.x"), "-d", "x"]);
    assert_eq!(
        code(&[
            "send",
            &format!("{base}/{root}-core.x?jetstream=on"),
            "-d",
            "x"
        ]),
        Some(2)
    );
    nats_api(&format!("$JS.API.STREAM.DELETE.{stream}"), "");
}

/// Logging in with an NKEY seed file.
#[test]
#[ignore]
fn nats_nkey_login() {
    let dir = tempfile::tempdir().unwrap();
    let seed = pub_nats::nkeys::encode_user_seed(&[9u8; 32]);
    assert_eq!(
        pub_nats::nkeys::NKey::from_seed(&seed)
            .unwrap()
            .public_key(),
        env("PUB_IT_NATS_NKEY"),
        "interop/run.sh configures the public key of this seed"
    );
    let path = dir.path().join("user.nk");
    std::fs::write(&path, &seed).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
    }
    let url = format!("{}?nkey-seed-file={}", env("PUB_IT_NATS"), path.display());
    let out = ok(&["ping", &url]);
    assert!(out.contains("version"), "{out}");
    // No login: refused.
    assert_eq!(code(&["ping", &env("PUB_IT_NATS")]), Some(67));
}

/// TLS: started after the server's greeting (natss://, with a token), and first (tls-first).
#[test]
#[ignore]
fn nats_tls() {
    let ca = env("PUB_IT_CA");
    let tls = env("PUB_IT_NATS_TLS");
    let token = tls.replacen("natss://", "natss://t0ken@", 1);
    let subject = unique("natstls").replace('.', "-");
    let l = listen(vec![
        "recv".into(),
        format!("{token}/{subject}?ca-file={ca}"),
        "-m".into(),
        "10s".into(),
    ]);
    ok(&[
        "send",
        &format!("{token}/{subject}?ca-file={ca}"),
        "-d",
        "over tls",
    ]);
    let o = l.join().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&o.stdout),
        "over tls",
        "{}",
        stderr(&o)
    );
    // The token never shows.
    let o = pub_cmd(&["ping", &format!("{token}?ca-file={ca}"), "-v"], None);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(stderr(&o).contains("Starting TLS"), "{}", stderr(&o));
    assert!(!stderr(&o).contains("t0ken"), "{}", stderr(&o));
    // Without the CA, the certificate isn't trusted (exit 35).
    assert_eq!(code(&["ping", &token]), Some(35));
    // A plain nats:// URL follows the server into TLS.
    let plain = token.replacen("natss://", "nats://", 1);
    assert!(
        pub_cmd(&["ping", &format!("{plain}?ca-file={ca}")], None)
            .status
            .success()
    );

    // handshake_first servers need tls-first.
    let first = env("PUB_IT_NATS_TLSFIRST");
    ok(&["ping", &format!("{first}?ca-file={ca}&tls-first=true")]);
    assert_ne!(
        code(&["ping", &format!("{first}?ca-file={ca}&receive-timeout=2s")]),
        Some(0)
    );
}

/// A server list where the first server is down.
#[test]
#[ignore]
fn nats_server_list() {
    let down = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let up = env("PUB_IT_NATS").replacen("nats://", "", 1);
    let url = format!("nats://app:s3cret@{down},{up}?randomize=false&connect-timeout=2s");
    let o = pub_cmd(&["ping", &url, "-v"], None);
    assert!(o.status.success(), "{}", stderr(&o));
    assert!(
        stderr(&o).contains(&format!("Server {down}")),
        "{}",
        stderr(&o)
    );
    // All down: one error naming both.
    let o = pub_cmd(
        &["ping", &format!("nats://{down},{down}?connect-timeout=1s")],
        None,
    );
    assert_eq!(o.status.code(), Some(7), "{}", stderr(&o));
    assert!(
        stderr(&o).contains("none of the 2 servers"),
        "{}",
        stderr(&o)
    );
}

// ---- Kafka

fn docker(args: &[&str]) -> String {
    let o = Command::new("docker").args(args).output().unwrap();
    assert!(o.status.success(), "docker {args:?}: {}", stderr(&o));
    String::from_utf8_lossy(&o.stdout).into_owned()
}

/// Create a topic on the interop Kafka broker (pub doesn't create topics).
fn kafka_topic(name: &str, partitions: u32) {
    docker(&[
        "exec",
        &env("PUB_IT_KAFKA_CONTAINER"),
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        "localhost:9096",
        "--create",
        "--topic",
        name,
        "--partitions",
        &partitions.to_string(),
    ]);
}

/// Every record of a topic as Kafka's Java console consumer sees it:
/// `Partition:N<TAB>headers<TAB>key<TAB>value` lines.
///
/// Reads as many as the broker says there are. The first consumer of a new broker waits for its
/// offsets topic to be created, so stopping after a few quiet seconds can miss everything.
fn kafka_consume(topic: &str) -> Vec<String> {
    let container = env("PUB_IT_KAFKA_CONTAINER");
    let offsets = docker(&[
        "exec",
        &container,
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "localhost:9096",
        "--topic",
        topic,
    ]);
    // TOPIC:PARTITION:END-OFFSET
    let count: u64 = offsets
        .lines()
        .map(|l| l.rsplit(':').next().unwrap().parse::<u64>().expect(l))
        .sum();
    let out = docker(&[
        "exec",
        &container,
        "/opt/kafka/bin/kafka-console-consumer.sh",
        "--bootstrap-server",
        "localhost:9096",
        "--topic",
        topic,
        "--from-beginning",
        "--max-messages",
        &count.to_string(),
        "--timeout-ms",
        "60000",
        "--formatter-property",
        "print.key=true",
        "--formatter-property",
        "print.headers=true",
        "--formatter-property",
        "print.partition=true",
    ]);
    out.lines().map(str::to_string).collect()
}

/// Sends over plain TCP, TLS and every SASL mechanism, read back by Kafka's Java consumer.
#[test]
#[ignore]
fn kafka_send() {
    let topic = unique("kafka").replace('.', "-");
    kafka_topic(&topic, 3);
    let ca = env("PUB_IT_CA");
    let plain = format!("{}/{topic}", env("PUB_IT_KAFKA"));
    ok(&[
        "send",
        &plain,
        "-d",
        "hello",
        "-t",
        "text/plain",
        "-H",
        "key: customer-42",
        "-H",
        "correlation-id: c-1",
        "-P",
        "region=EU",
    ]);
    ok(&[
        "send",
        &format!(
            "{}/{topic}?ca-file={ca}&compression=gzip",
            env("PUB_IT_KAFKA_TLS")
        ),
        "-d",
        "over tls",
        "-H",
        "group-id: group-7",
    ]);
    let sasl = format!("{}/{topic}", env("PUB_IT_KAFKA_SASL"));
    for m in ["auto", "SCRAM-SHA-256", "PLAIN"] {
        let o = pub_cmd(
            &[
                "send",
                &format!("{sasl}?sasl-mechanism={m}"),
                "-d",
                &format!("sasl {m}"),
                "-v",
            ],
            None,
        );
        assert!(o.status.success(), "{m}: {}", stderr(&o));
        let expect = if m == "auto" { "SCRAM-SHA-512" } else { m };
        assert!(
            stderr(&o).contains(&format!("SASL {expect}")),
            "{}",
            stderr(&o)
        );
        assert!(!stderr(&o).contains("s3cret"), "{}", stderr(&o));
    }

    let records = kafka_consume(&topic);
    assert_eq!(records.len(), 5, "{records:#?}");
    let find = |value: &str| {
        records
            .iter()
            .find(|r| r.ends_with(&format!("\t{value}")))
            .unwrap_or_else(|| panic!("{value} not in {records:#?}"))
    };
    let first = find("hello");
    assert!(first.contains("\tcustomer-42\t"), "{first}");
    for h in ["content-type:text/plain", "correlation-id:c-1", "region:EU"] {
        assert!(first.contains(h), "{first}");
    }
    assert!(
        find("over tls").contains("\tgroup-7\t"),
        "the group-id became the key"
    );

    let wrong = env("PUB_IT_KAFKA_SASL").replacen("s3cret", "wrong", 1);
    assert_eq!(code(&["ping", &wrong]), Some(67));
    assert_eq!(
        code(&[
            "send",
            &format!("{}/no-such-topic", env("PUB_IT_KAFKA")),
            "-d",
            "x"
        ]),
        Some(2)
    );
}

/// pub picks the partition Java's producer picks for each key.
#[test]
#[ignore]
fn kafka_partitions_match_java() {
    let topic = unique("kafkakeys").replace('.', "-");
    kafka_topic(&topic, 5);
    let keys = [
        "customer-42",
        "order-7",
        "abc",
        "21",
        "a-little-bit-longer-string",
    ];
    for k in keys {
        let mut child = Command::new("docker")
            .args([
                "exec",
                "-i",
                &env("PUB_IT_KAFKA_CONTAINER"),
                "/opt/kafka/bin/kafka-console-producer.sh",
                "--bootstrap-server",
                "localhost:9096",
                "--topic",
                &topic,
                "--reader-property",
                "parse.key=true",
                "--reader-property",
                "key.separator=|",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(format!("{k}|java\n").as_bytes())
            .unwrap();
        assert!(child.wait().unwrap().success());
        ok(&[
            "send",
            &format!("{}/{topic}", env("PUB_IT_KAFKA")),
            "-d",
            "pub",
            "-H",
            &format!("key: {k}"),
        ]);
    }
    let records = kafka_consume(&topic);
    for k in keys {
        let partition = |who: &str| {
            records
                .iter()
                .find(|r| r.contains(&format!("\t{k}\t")) && r.ends_with(&format!("\t{who}")))
                .map(|r| r.split('\t').next().unwrap().to_string())
                .unwrap_or_else(|| panic!("{k}/{who} not in {records:#?}"))
        };
        assert_eq!(partition("pub"), partition("java"), "key {k}");
    }
}

/// Kafka's Java console producer: `key|value` lines, with a compression codec.
fn kafka_produce_java(topic: &str, codec: &str, lines: &[&str]) {
    let mut child = Command::new("docker")
        .args([
            "exec",
            "-i",
            &env("PUB_IT_KAFKA_CONTAINER"),
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "localhost:9096",
            "--topic",
            topic,
            "--compression-codec",
            codec,
            "--reader-property",
            "parse.key=true",
            "--reader-property",
            "key.separator=|",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = lines.join("\n");
    input.push('\n');
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let o = child.wait_with_output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
}

/// Browse and receive: records from Java's producer (zstd) and pub's (gzip, zstd), over plain
/// TCP, TLS and SASL; recv waits for new records; LZ4 is refused by name.
#[test]
#[ignore]
fn kafka_receive() {
    let topic = unique("kafkarecv").replace('.', "-");
    kafka_topic(&topic, 2);
    let plain = format!("{}/{topic}", env("PUB_IT_KAFKA"));
    kafka_produce_java(&topic, "zstd", &["k1|java-1", "k2|java-2", "k1|java-3"]);
    for c in ["gzip", "zstd"] {
        ok(&[
            "send",
            &format!("{plain}?compression={c}"),
            "-d",
            &format!("pub-{c}"),
            "-H",
            "key: k1",
            "-H",
            "correlation-id: c-1",
            "-P",
            "region=EU",
        ]);
    }

    let out = ok(&["browse", &plain, "-F", "json"]);
    let docs: Vec<&str> = out.lines().collect();
    assert_eq!(docs.len(), 5, "{out}");
    for v in ["java-1", "java-2", "java-3", "pub-gzip", "pub-zstd"] {
        assert!(out.contains(v), "{v}: {out}");
    }
    // k1's records share a partition, in the order they were sent.
    let k1: Vec<&str> = docs
        .iter()
        .filter(|d| d.contains(r#""key":"k1""#))
        .copied()
        .collect();
    assert_eq!(k1.len(), 4, "{out}");
    let pos = |v: &str| k1.iter().position(|d| d.contains(v)).unwrap();
    assert!(pos("java-1") < pos("java-3") && pos("java-3") < pos("pub-gzip"));
    let pubbed = k1[pos("pub-zstd")];
    for want in [
        r#""correlation-id":"c-1""#,
        r#""region":"EU""#,
        r#""group-id":"k1""#,
    ] {
        assert!(pubbed.contains(want), "{want}: {pubbed}");
    }

    // The last record of each partition, over TLS and over SASL.
    let ca = env("PUB_IT_CA");
    let tls = ok(&[
        "browse",
        &format!("{}/{topic}?ca-file={ca}&offset=-1", env("PUB_IT_KAFKA_TLS")),
    ]);
    assert!(tls.contains("pub-zstd"), "{tls}");
    let sasl = ok(&[
        "browse",
        &format!("{}/{topic}?offset=-1", env("PUB_IT_KAFKA_SASL")),
    ]);
    assert!(sasl.contains("pub-zstd"), "{sasl}");

    // recv starts at the end and waits for what's sent next.
    let home = tempfile::tempdir().unwrap();
    let recv = Command::new(env!("CARGO_BIN_EXE_pub"))
        .args(["recv", &plain, "-n", "1", "-m", "20s"])
        .env("PUB_HOME", home.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_secs(2));
    ok(&["send", &plain, "-d", "live"]);
    let o = recv.wait_with_output().unwrap();
    assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(String::from_utf8_lossy(&o.stdout), "live");

    let lz4 = unique("kafkalz4").replace('.', "-");
    kafka_topic(&lz4, 1);
    kafka_produce_java(&lz4, "lz4", &["k|v"]);
    let o = pub_cmd(&["browse", &format!("{}/{lz4}", env("PUB_IT_KAFKA"))], None);
    assert!(
        !o.status.success() && stderr(&o).contains("LZ4"),
        "{}",
        stderr(&o)
    );
}

/// A bootstrap list where the first server is down.
#[test]
#[ignore]
fn kafka_bootstrap_list() {
    let down = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let up = env("PUB_IT_KAFKA").replacen("kafka://", "", 1);
    let o = pub_cmd(
        &[
            "ping",
            &format!("kafka://{down},{up}?randomize=false&connect-timeout=2s"),
        ],
        None,
    );
    assert!(o.status.success(), "{}", stderr(&o));
}

/// Redpanda, a second implementation of the Kafka protocol: send, then browse back.
#[test]
#[ignore]
fn redpanda_send() {
    let topic = unique("redpanda").replace('.', "-");
    docker(&[
        "exec",
        &env("PUB_IT_REDPANDA_CONTAINER"),
        "rpk",
        "topic",
        "create",
        &topic,
        "-p",
        "3",
    ]);
    let info = ok(&["ping", &env("PUB_IT_REDPANDA")]);
    assert!(info.contains("redpanda"), "{info}");
    ok(&[
        "send",
        &format!("{}/{topic}", env("PUB_IT_REDPANDA")),
        "-d",
        "hello",
        "-H",
        "key: customer-42",
    ]);
    let out = docker(&[
        "exec",
        &env("PUB_IT_REDPANDA_CONTAINER"),
        "rpk",
        "topic",
        "consume",
        &topic,
        "-n",
        "1",
        "-f",
        "%k %v\n",
    ]);
    assert_eq!(out.trim(), "customer-42 hello");
    let out = ok(&[
        "browse",
        &format!("{}/{topic}?compression=zstd", env("PUB_IT_REDPANDA")),
        "-F",
        "json",
    ]);
    assert!(
        out.contains(r#""key":"customer-42""#) && out.contains("hello"),
        "{out}"
    );
}

// ---- WebSockets

/// Subscribe with `recv_url`, publish with `send_url`, and check the message arrives.
fn ws_pubsub(name: &str, recv_url: &str, send_url: &str, extra: &[&str]) {
    let mut args: Vec<String> = vec!["recv".into(), recv_url.into(), "-m".into(), "15s".into()];
    args.extend(extra.iter().map(|s| s.to_string()));
    let l = listen(args);
    let mut send = vec!["send", send_url, "-d", "over websockets"];
    send.extend_from_slice(extra);
    ok(&send);
    let o = l.join().unwrap();
    assert_eq!(
        String::from_utf8_lossy(&o.stdout),
        "over websockets",
        "{name}: {}",
        stderr(&o)
    );
}

/// MQTT over WebSockets on every broker that has it, including over TLS.
#[test]
#[ignore]
fn websocket_mqtt() {
    let ca = ca();
    let topic = unique("ws").replace('.', "-");
    let cases = [
        ("mosquitto", env("PUB_IT_MOSQUITTO_WS"), vec![]),
        (
            "mosquitto wss",
            env("PUB_IT_MOSQUITTO_WSS"),
            vec!["-O", &ca],
        ),
        ("hivemq", env("PUB_IT_HIVEMQ_WS"), vec![]),
        ("hivemq wss", env("PUB_IT_HIVEMQ_WSS"), vec!["-O", &ca]),
        (
            "activemq",
            format!("mqtt+ws://{}", env("PUB_IT_ACTIVEMQ_WS")),
            vec!["-O", "version=3.1.1"],
        ),
        (
            "activemq wss",
            format!("mqtt+wss://{}", env("PUB_IT_ACTIVEMQ_WSS")),
            vec!["-O", "version=3.1.1", "-O", &ca],
        ),
        (
            "artemis",
            format!("mqtt+ws://{}", env("PUB_IT_ARTEMIS_WS")),
            vec![],
        ),
        (
            "rabbitmq",
            env("PUB_IT_RABBITMQ_WEB_MQTT"),
            vec!["-O", "ws-path=/ws"],
        ),
    ];
    for (name, base, extra) in &cases {
        let url = format!("{base}/{topic}/{}", name.replace(' ', "-"));
        ws_pubsub(name, &url, &url, extra);
    }
}

/// STOMP over WebSockets: queues on ActiveMQ, Artemis and RabbitMQ Web STOMP.
#[test]
#[ignore]
fn websocket_stomp() {
    let ca = ca();
    let cases = [
        (
            "activemq",
            format!("stomp+ws://{}", env("PUB_IT_ACTIVEMQ_WS")),
            vec![],
        ),
        (
            "activemq wss",
            format!("stomp+wss://{}", env("PUB_IT_ACTIVEMQ_WSS")),
            vec!["-O", ca.as_str()],
        ),
        (
            "artemis",
            format!("stomp+ws://{}", env("PUB_IT_ARTEMIS_WS")),
            vec![],
        ),
        // RabbitMQ's virtual host is `/`, not the URL's host.
        (
            "rabbitmq",
            env("PUB_IT_RABBITMQ_WEB_STOMP"),
            vec!["-O", "vhost=/"],
        ),
    ];
    for (name, base, extra) in &cases {
        let q = format!("{base}/queue/{}", unique("wsstomp"));
        let mut send = vec!["send", q.as_str(), "-d", "over websockets"];
        send.extend_from_slice(extra);
        ok(&send);
        let mut recv = vec!["recv", q.as_str(), "-n", "1", "-m", "10s"];
        recv.extend_from_slice(extra);
        assert_eq!(ok(&recv), "over websockets", "{name}");
    }
}

/// NATS over WebSockets: plain with a user, and TLS with a token.
#[test]
#[ignore]
fn websocket_nats() {
    let ca = ca();
    let subject = unique("ws");
    let ws = format!("{}/{subject}.plain", env("PUB_IT_NATS_WS"));
    ws_pubsub("nats", &ws, &ws, &[]);
    let info = ok(&["ping", &env("PUB_IT_NATS_WS")]);
    assert!(info.contains("server_id"), "{info}");
    let wss = format!("{}/{subject}.tls", env("PUB_IT_NATS_WSS"));
    ws_pubsub("nats wss", &wss, &wss, &["-O", &ca]);
}

/// AMQP 1.0 over WebSockets (Artemis), and a wrong path explained (Mosquitto takes any path,
/// so this uses RabbitMQ's).
#[test]
#[ignore]
fn websocket_amqp_and_paths() {
    let q = format!(
        "amqp+ws://{}/queue/{}",
        env("PUB_IT_ARTEMIS_WS"),
        unique("wsamqp")
    );
    ok(&["send", &q, "-d", "amqp over websockets"]);
    assert_eq!(
        ok(&["recv", &q, "-n", "1", "-m", "10s"]),
        "amqp over websockets"
    );
    let o = pub_cmd(
        &[
            "ping",
            &format!("{}?ws-path=/nope", env("PUB_IT_RABBITMQ_WEB_STOMP")),
        ],
        None,
    );
    assert!(!o.status.success(), "{}", stderr(&o));
    eprintln!("wrong path: {}", stderr(&o));
}

/// 200 connections of `pub conns` subscribe to a topic; all get every message sent to it.
#[test]
#[ignore]
fn conns_on_every_broker() {
    let mut cases: Vec<(String, String, Vec<String>)> = Vec::new();
    for b in brokers() {
        let topic = unique("conns");
        let dest = format!("/topic/{topic}");
        cases.push((b.url.clone(), dest.clone(), vec![]));
        let tls = vec!["-O".to_string(), ca()];
        cases.push((b.tls.clone(), dest + ".tls", tls));
    }
    let topics = stomp_brokers().into_iter().map(|b| b.1);
    let topics = topics.chain(
        amqp_brokers()
            .into_iter()
            .filter(|b| b.0 != "rabbitmq")
            .map(|b| b.1),
    );
    for url in topics.chain([env("PUB_IT_RABBITMQ_RAMQP")]) {
        cases.push((url, format!("/topic/{}", unique("conns")), vec![]));
    }
    for (_, url, versions) in mqtt_brokers() {
        for v in versions {
            let version = vec!["-O".to_string(), format!("version={v}")];
            cases.push((url.clone(), format!("/{}", unique("conns")), version));
        }
    }
    let nats = env("PUB_IT_NATS").replacen("nats://", "nats://app:s3cret@", 1);
    cases.push((nats, format!("/{}", unique("conns")), vec![]));
    thread::scope(|s| {
        for (url, dest, extra) in &cases {
            s.spawn(move || {
                let extra: Vec<&str> = extra.iter().map(String::as_str).collect();
                let target = format!("{url}{dest}");
                let args = [
                    &["conns", &target, "-c", "200", "--subscribe", "--json", "-v"],
                    &extra[..],
                ];
                let args = [&args.concat()[..], &["--hold", "18s"]].concat();
                let home = tempfile::tempdir().unwrap();
                let mut child = Command::new(env!("CARGO_BIN_EXE_pub"))
                    .args(&args)
                    .env("PUB_HOME", home.path())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap();
                // -v says when all are connected, which is before the last ones have subscribed.
                // On a busy CI machine that can take more than 4 seconds.
                let mut log = BufReader::new(child.stderr.take().unwrap());
                let (mut line, mut seen) = (String::new(), String::new());
                while !line.contains("; holding") {
                    line.clear();
                    assert!(log.read_line(&mut line).unwrap() > 0, "{target}: {seen}");
                    seen += &line;
                }
                let rest = thread::spawn(move || {
                    let mut s = String::new();
                    log.read_to_string(&mut s).unwrap();
                    s
                });
                thread::sleep(Duration::from_secs(8));
                ok(&[&["send", &target, "-d", "x", "-n", "3"], &extra[..]].concat());
                let out = child.wait_with_output().unwrap();
                let rest = rest.join().unwrap();
                assert!(out.status.success(), "{target}: {rest}");
                let r: Json = serde_json::from_slice(&out.stdout).unwrap();
                assert_eq!(r["connected"], 200, "{target}");
                assert_eq!(r["messages"], 600, "{target}: {r:#}");
                assert_eq!(r["not_closed"], 0, "{target}: {r:#}");
            });
        }
    });
}

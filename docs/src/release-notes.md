# Release notes

Downloads for every release are on [GitHub](https://github.com/hyteio/pub/releases); see
[Installation](installation.md).

## 1.2.1

### Changed: RabbitMQ URLs

`ramqp://` URLs now start with the vhost, like RabbitMQ's own URIs:
`ramqp://host/orders-vhost/queue/orders`. The vhost is optional, so `ramqp://host/queue/orders` still
works.

**What breaks:** a bare queue name. `ramqp://host/orders` was the queue `orders` and is now the vhost
`orders`; `send` and `recv` stop before connecting and say so. Write `ramqp://host/queue/orders`, or
keep the old format for every URL:

```ini
[module "ramqp"]
	url-format = legacy
```

`url-format = strict` follows RabbitMQ's URI specification exactly: the path is only the vhost, and
the destination comes from `--dest` or the `destination` setting. RabbitMQ's query parameters
(`connection_timeout`, `cacertfile`, ...) work too, and `%2F` works inside vhost, queue and exchange
names. See [RabbitMQ URLs](protocols/ramqp.md#urls).

### New protocols

- **NATS** (`nats://`, `natss://`, `nats+tls://`): `send`, `recv` and `ping` for core NATS, with
  wildcards, queue groups, headers, and logins by user and password, token, NKEY or `.creds` file.
  And JetStream: when a stream captures the subject, `send` waits for the stream's acknowledgement
  and `recv` acknowledges each message (at least once). `browse` reads a stream, `--durable NAME`
  uses a durable consumer that resumes, `unsub` deletes it, and `dest list` lists the streams.
  Where reading starts: `deliver`, `start-sequence` or `start-time`. See
  [NATS](protocols/nats.md#jetstream).
- **Apache Kafka** 4.0 and newer (`kafka://`, `kafkas://`, `kafka+ssl://`): `send`, `recv`,
  `browse` and `ping`. Records go to their partition's leader, with the same partition per key as
  Java's producer; `acks`, gzip and zstd, and SASL PLAIN and SCRAM logins. Reading takes no
  consumer group (nothing is committed) and starts where `offset` says: `earliest`, `latest`, an
  offset, or the last N records. See [Apache Kafka](protocols/kafka.md).

### New command

- **`pub conns`** opens many connections at once (10,000 and more), holds them, optionally subscribed,
  and reports connect times, failures and drops, as text or JSON. For every protocol but Kafka. See
  [Many connections](connections.md).

### Fixed

- AMQP: `browse` on Artemis could stop early, with exit code 0, when the queue held more messages
  than the `credit` (1000 by default). It now reads the whole queue.

### Everything else

- **WebSockets** for MQTT, STOMP, NATS and AMQP 1.0: `mqtt+ws://`, `mqtt+wss://`,
  `stomp+ws(s)://`, `nats+ws(s)://`, `amqp+ws(s)://`, on ports 80 and 443 by default. Settings
  `ws-path`, `ws-origin`, and `ws-authorization` (or `-file`, `-env`) for gateways in front of
  brokers. Azure Service Bus over WebSockets (port 443) needs nothing extra. See
  [WebSockets](websockets.md).
- **Several servers in one URL**, for every protocol: `nats://n1,nats://n2` or
  `amq://mq1:61616,mq2:61616/queue/orders`. pub connects to the first that accepts, in random order
  unless `randomize = false`. See [Several servers](targets.md#several-servers).
- A new message field, `key` (`-H 'key: …'`), kept in captured and replayed messages: Kafka's record
  key. Other protocols can't carry it.
- TLS can start partway through a connection, as NATS needs; all the TLS settings apply.
- TLS key exchange now prefers secp384r1 over X25519, following rustls's new default. To keep the
  old order, set `tls-groups = X25519,secp256r1,secp384r1`.
- Updated dependencies, including rustls 0.23.49 and `serde_json` 1.0.157, for RUSTSEC-2026-0649,
  -0650 and -0659 (in features pub doesn't use).

## 1.0.4

### Documentation

- The documentation site keeps every release from 1.0.4 on: the latest release at the top, older
  ones and `main` (unreleased changes) under the version menu in the top bar.
- A new logo and favicon.
- The RabbitMQ page explains how RabbitMQ's `amqp://…/vhost` URIs map to pub's `ramqp://` URLs.

### Fixes

- Updated dependencies, including `url` 2.5.9 for RUSTSEC-2026-0592 (a stack overflow on nested
  `blob:` URLs, which pub never parses).

### Internal

- Rust edition 2024. No change in behaviour.

## 1.0.3

- `pub --help` and the starter configuration from `pub config init` use ActiveMQ OpenWire
  (`amq://host:61616`) for their examples.

## 1.0.2

### Installing

- An install script for Linux and macOS: `curl -fsSL https://hyteio.github.io/pub/install.sh | sh`.
- Homebrew: `brew install hyteio/tap/pub`.
- Signed build provenance for every archive and binary: `gh attestation verify FILE --repo
  hyteio/pub` (see [Verifying a download](installation.md#verifying-a-download)).

### Fixes

- MQTT: settings after a `#` wildcard in a URL apply, so `mqtt://broker/sensors/#?version=3.1.1`
  subscribes to `sensors/#` with 3.1.1. They used to become part of the topic.
- MQTT: topic filters are checked before subscribing (`#` only as the whole last level, `+` only as
  a whole level).

### Clearer errors

- A URL pointed at another protocol's port names it, for example an `amqp://` URL on ActiveMQ's
  OpenWire port: "the server looks like an ActiveMQ OpenWire port; try amq:// or amqs://".
  OpenWire, AMQP 1.0, RabbitMQ AMQP 0-9-1, STOMP, HTTP and SSH are recognised.
- A TLS URL pointed at a plain-text port says so.
- A broker that hangs up on MQTT 5 gets a hint to try `-O version=3.1.1` (ActiveMQ speaks 3.1.1
  only).

### Changes

- OpenWire's `broker-type` is `activemq` or `artemis`; `classic` still works as `activemq`.

## 1.0.1

No changes to `pub` itself.

- The documentation adds these release notes.
- Releases attach only the binaries and their checksums (1.0.0 also carried the documentation
  bundle, `artifact.tar`).

## 1.0.0

The first release.

### Protocols

- [ActiveMQ OpenWire](protocols/openwire.md) v12 (`amq://`, `amqs://`), tight and loose encoding,
  for ActiveMQ 6.x and 5.17+.
- [AMQP 1.0](protocols/amqp.md) (`amqp://`, `amqps://`) for ActiveMQ, RabbitMQ 4, Qpid and
  [Azure Service Bus](protocols/servicebus.md).
- [MQTT](protocols/mqtt.md) 5.0 and 3.1.1 (`mqtt://`, `mqtts://`), with will messages, shared
  subscriptions and topic aliases.
- [RabbitMQ AMQP 0-9-1](protocols/ramqp.md) (`ramqp://`, `ramqps://`) for RabbitMQ and LavinMQ.
- [STOMP](protocols/stomp.md) 1.0–1.2 (`stomp://`, `stomps://`), with heart-beats.

### Commands

- `send`, `recv`, `browse`, `move`, `unsub` and `dest` (list, create and delete destinations),
  where the protocol supports them; `pub modules` shows which.
- Selectors, durable subscriptions and transactions on `recv`; transactional `move`.
- `ping` to check a connection, handshake and server details.
- `alias` and `config` for git-style configuration with aliases.

### Messages

- Bodies from the command line, a file or stdin, with headers and typed properties.
- [Formats](formats.md): raw, text, JSON / JSON Lines and XML, for output and for sending captured
  messages.
- [Replay](replay.md) captured messages as new messages or exact copies.

### Security

- TLS 1.2 and 1.3 with rustls and the `ring` provider; no OpenSSL.
- Mutual TLS, SPIFFE ID verification, and configurable versions, cipher suites and groups.
- Servers are verified against the system's trusted roots, or only `ca-file` when it's set.
- Passwords from files, environment variables or a prompt, masked in traces and errors.

### Builds

Linux x86_64 and arm64 (static, musl) and macOS Intel and Apple Silicon, about 2 MB each.

### Known limitations

- OpenWire sends Java's modified UTF-8, so characters outside the Basic Multilingual Plane (emoji,
  for instance) need a Java client that reads it; reading accepts both forms. See the
  [backlog](development/backlog.md).
- On Azure Service Bus, selectors, `--durable`, `unsub`, `move` and destination management are
  refused: Service Bus can't do them over AMQP. See [Azure Service Bus](protocols/servicebus.md).
- No post-quantum key exchange yet: `ring` has no ML-KEM.

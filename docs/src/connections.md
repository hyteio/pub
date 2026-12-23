# Many connections

`pub conns` opens many connections to a broker at once, keeps them open, and reports how it went. Use
it to see how a broker behaves with 10,000 clients, to check a connection limit, or to find out how
long logging in takes under load.

```bash
pub conns amq://mq01:61616 -c 10000 --hold 1m
pub conns 'mqtt://broker/devices/{i}' -c 10000 -O client-id=device-{i} --subscribe
pub conns natss://nats01 -c 5000 --rate 500 --json
```

```text
nats://nats01:4222 10000 of 10000 connected in 0.47 s (21122/s)
  failed    0
  dropped   0
  connect   p50 6.6 ms, p95 23.53 ms, p99 31.03 ms, max 42.64 ms
  held      60.0 s
```

A run has three parts:

1. **Ramp.** Connections are opened as fast as the broker accepts them, at most 200 connecting at the
   same time (`--connecting`), or at a steady `--rate` per second. Each one does everything a real
   client does: TCP, TLS, any WebSocket upgrade, and the protocol's login.
2. **Hold.** Once every connection has been tried, they stay open for `--hold` (10 seconds unless you
   say otherwise; `0` = until Ctrl-C). They answer and send the protocol's heartbeats. With
   `--subscribe`, each one subscribes to the destination as soon as it is connected, and acknowledges,
   counts and throws away what it receives.
3. **Close.** Every connection says goodbye as its protocol asks, for up to 30 seconds.

Ctrl-C ends the hold (or the ramp) early and still prints the report. A second Ctrl-C quits at once.

`conns` works with every protocol but Kafka, with TLS and over WebSockets, on Linux and macOS.

## Numbering

`{i}` becomes the connection's number, from 1, in the destination, the user name and settings:

```bash
pub conns 'stomp://broker/queue/orders.{i}' -c 100 --subscribe      # a queue each
pub conns mqtt://broker -u 'device-{i}:secret' -c 1000              # a login each
```

Without a `client-id`, pub makes a different one for each connection (or, with MQTT, the broker does).
A fixed `client-id` is refused, because no two connections can share one.

## The report

| Line | JSON | |
|---|---|---|
| | `connected` | connections that finished their login |
| `failed` | `failed`, `failures` | attempts that didn't, by reason |
| `dropped` | `dropped`, `drops` | connections that were made and then lost, or whose subscription was refused |
| `connect` | `connect_ms` | time from opening the socket to the end of the login |
| `held` | `held_ms` | how long the hold lasted |
| `messages` | `messages`, `without_messages` | with `--subscribe`: messages received, and connections that got none |
| `unclosed` | `not_closed` | connections still closing after 30 seconds |

`pub conns` exits with 0 if every connection was made and none was dropped. Otherwise the
[exit code](reference/exit-codes.md) is the one for the most common reason. A mistake in the command
or its settings stops the run at the first connection. `-v` shows the first connection only,
and says when the hold begins.

## Limits to know about

- **Open files.** Every connection is an open file, on both sides. pub raises its own soft limit as
  far as the hard limit (`ulimit -Hn`) allows, and stops before connecting if that isn't enough.
- **Local ports.** One machine can have about 28,000 connections to one server address and port with
  Linux's default `net.ipv4.ip_local_port_range`. pub warns when you ask for more. Closed connections
  keep their port for about a minute, so big runs right after each other can run out sooner.
- **The broker's own limit.** ActiveMQ's connectors come with `maximumConnections=1000`, for example,
  and its plain `tcp` connector uses a thread per connection where `nio` doesn't.
- **Memory.** About 40 KB per connection, 50 KB with TLS.
- **Memory mappings.** Each connection takes two; Linux allows 65,530 per process unless
  `vm.max_map_count` is raised, which is enough for about 32,000 connections.

TLS sessions are not resumed: every connection does the full handshake a new client would. Server
names are looked up once per run.

## How it works

A few threads (`--workers`, 4 by default) serve all the connections through epoll or kqueue; see
[Architecture](https://github.com/hyteio/pub/blob/main/docs/development/architecture.md#many-connections).

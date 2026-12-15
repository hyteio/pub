# NATS

`nats://host[:4222]/subject`, and `natss://` or `nats+tls://` to require TLS (also port 4222);
`nats+ws://` / `nats+wss://` over [WebSockets](../websockets.md).
Core NATS publishing and subscribing, and [JetStream](#jetstream): acknowledged sends, consumers
that acknowledge what they receive, browsing streams, durable consumers and listing streams.

Commands: `send`, `recv`, `browse`, `unsub`, `dest list`, `ping`.

```bash
pub recv 'nats://demo.nats.io/orders.>' -n 0 -m 30s -i
pub send nats://demo.nats.io/orders.new -d '{"id":1}' -t application/json
pub browse nats://demo.nats.io/orders.new             # a JetStream stream's messages
pub recv 'nats://demo.nats.io/orders.>?deliver=all' --durable audit
pub ping nats://demo.nats.io
```

The URL path is the subject without its leading `/`. Receiving takes NATS wildcards: `*` for one
token (`orders.*.new`), `>` for the rest (`orders.>`); sending needs a full subject.

> **No `tls://`.** NATS clients also accept `tls://host:4222` for TLS. pub doesn't: a scheme that
> generic would claim every TLS URL for NATS. Use `natss://` or `nats+tls://`.

| Setting | Default | |
|---|---|---|
| `queue-group` | – | receive as a member of a queue group: each message goes to one member |
| `echo` | `true` | receive the messages this connection publishes |
| `client-name` | – | the name shown in the server's monitoring |
| `ping-interval`, `max-pings-out` | `2m`, `2` | keep-alive while receiving; give up after that many unanswered PINGs |
| `tls-first` | `false` | start TLS before the server's greeting, for servers with `handshake_first` |
| `token`, `token-file`, `token-env` | – | an auth token |
| `nkey-seed-file` | – | a user NKEY seed (`SU…`) |
| `creds-file` | – | a user credentials file (JWT and NKEY seed, as `nsc` writes them) |

## Delivery

Core NATS doesn't acknowledge messages: **a received message is delivered at most once**. A
message published while no one is subscribed is gone, and one that arrives as `recv` stops is
lost. (pub's other protocols acknowledge after the message is written out, at least once.) When a
JetStream stream captures the subject, `recv` reads it through JetStream instead: [at least
once](#jetstream).

A send ends with a PING/PONG round trip, so a subject the server refuses (permissions) or a
connection problem is reported for that send, with a non-zero exit code.

## Messages

| pub | NATS |
|---|---|
| `destination` | the subject |
| `reply-to` (`-H 'reply-to: …'`) | the reply subject |
| `content-type` (`-t`) | the `Content-Type` header |
| `-H 'Nats-…: value'` | sent as that header, e.g. `Nats-Msg-Id` (JetStream drops duplicates by it) |
| properties (`-P`) | headers, values as strings |
| a received `Nats-Msg-Id` | `message-id` |
| a status line (`503 No Responders`) | the protocol header `status` |

Headers need NATS 2.2 or later; a server without them can still take a plain body. The server's
`max_payload` (1 MB by default) is checked before sending. Property names starting `Nats-` are
NATS's own and can't be used.

## JetStream

JetStream keeps messages in streams, each capturing some subjects. pub finds the stream that
captures the URL's subject, so the URL stays the same: `nats://host/orders.new`.

| Command | With JetStream |
|---|---|
| `send` | the stream acknowledges the message (`-v` shows the stream and sequence); a repeated `Nats-Msg-Id` is reported, not stored twice |
| `recv` | each message is acknowledged once it's written out: **at least once**. An unacknowledged message comes back after `ack-wait` |
| `recv --durable NAME` | a durable consumer NAME, created the first time; later runs carry on where it left off |
| `browse` | the stream's messages, from the first to the last when browsing started; nothing is consumed |
| `unsub --durable NAME` | deletes the durable consumer (exit 2 if there's none) |
| `dest list` | the streams: `stream://ORDERS subjects=orders.> messages=3 bytes=120` (`--all` adds KV buckets and object stores) |
| `ping` | adds the account's streams, consumers and storage |

With `jetstream = auto`, the default, `send` and `recv` use JetStream when a stream captures the
subject and core NATS when none does (or the server has no JetStream). `browse`, `--durable` and
`unsub` always need a stream.

| Setting | Default | |
|---|---|---|
| `jetstream` | `auto` | `on`: always (fail when no stream captures the subject); `off`: core NATS only |
| `stream` | – | the stream to use, instead of finding it; with no subject, `browse` and `recv` read the whole stream |
| `deliver` | `new` (`recv`), `all` (`browse`) | where reading starts: `all`, `new`, `last`, `last-per-subject` |
| `start-sequence` | – | start at this stream sequence |
| `start-time` | – | start at this time: `2026-11-29T10:00:00Z`, or how long ago (`1h`) |
| `ack-wait` | `30s` | how long JetStream waits for `recv`'s acknowledgement before sending the message again |
| `js-domain` | – | the JetStream domain (leaf nodes): uses `$JS.<domain>.API` |
| `js-api-prefix` | – | the API prefix, for JetStream imported from another account |

```bash
pub recv 'nats://n1/orders.>?deliver=all' --durable audit -n 100    # the first 100, then the next
pub recv 'nats://n1/orders.>?start-time=1h' -n 0 -m 10s              # the last hour's
pub browse 'nats://n1?stream=ORDERS' -F json                         # the whole stream
pub unsub nats://n1/orders.new --durable audit
```

- `deliver`, `start-sequence` and `start-time` apply when pub creates the consumer: a durable
  consumer that already exists carries on from where it is.
- `recv` without `--durable` uses a consumer of its own, deleted when it's done. `--no-ack`
  reads without acknowledging: through a durable consumer, the messages come back after `ack-wait`.
- Received messages carry `message-id` (`Nats-Msg-Id`, else `STREAM@sequence`), `timestamp`
  (when the stream stored it), `delivery-count` and `redelivered`, and the protocol headers
  `stream` and `sequence`.
- Not supported: selectors (JetStream filters by subject: the URL's), `queue-group` (several
  `recv`s sharing a `--durable` consumer split its messages), `reply-to` on a captured subject
  (JetStream doesn't store it; `jetstream = off` publishes with core NATS), and creating or
  deleting streams (the `nats` CLI does: `nats stream add`).

## TLS

A NATS server greets in plain text, and its greeting says whether TLS is required; pub then starts
TLS on the same connection. With `nats://` pub follows the server; `natss://` and `nats+tls://`
refuse a server that doesn't offer TLS. Servers configured with `handshake_first` expect TLS at
once: set `tls-first = true`. All of pub's [TLS settings](../tls.md) apply, including mutual TLS
(`cert`, `key`) and SPIFFE.

## Logging in

pub uses the first of these that is set:

1. `creds-file`: a user JWT and NKEY seed. pub signs the server's challenge with the seed.
2. `nkey-seed-file`: a user NKEY seed (`SU…`).
3. A token: `token`, `token-file`, `token-env`, or the URL's user part without a password,
   `nats://TOKEN@host`, as NATS clients read it. The token is masked in pub's output.
4. A user and password: `nats://app:secret@host`, `-u app`, or the usual
   [credential settings](../credentials.md).

Seed, credentials and token files get the same checks as password files: owned by you and not
readable by others. A refused login is exit 67.

## Clusters

Give several servers, comma-separated, and pub connects to the first that accepts, trying them in
random order (`randomize = false`: in the order given):

```bash
pub ping nats://n1:4222,nats://n2:4222,nats://n3:4222
pub recv 'nats://n1:4222,n2:4222,n3:4222/orders.>'
```

See [Targets and aliases](../targets.md#several-servers). `pub ping` shows the cluster's other
servers (`connect_urls`).

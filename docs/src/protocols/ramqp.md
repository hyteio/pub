# RabbitMQ AMQP 0-9-1

`ramqp://host[:5672][/vhost][/destination]`, `ramqps://host[:5671]` (TLS). "RabbitMQ AMQP 0.9.1":
written from the 0-9-1 specification plus RabbitMQ's extensions, and tested against RabbitMQ 4.

Commands: `send`, `recv`, `unsub`, `move`, `dest create` and `dest delete`, `ping`.

## URLs

The path starts with the vhost, as in RabbitMQ's own URIs, and can go on to a destination. Both are
optional:

| URL | Vhost | Destination |
|---|---|---|
| `ramqp://host/orders-vhost` | `orders-vhost` | from `--dest` |
| `ramqp://host/orders-vhost/queue/orders` | `orders-vhost` | queue `orders` |
| `ramqp://host/orders-vhost/exchange/events/order.created` | `orders-vhost` | exchange `events`, key `order.created` |
| `ramqp://host/prod%2Feu/topic/eu.%23` | `prod/eu` | `amq.topic`, key `eu.#` |
| `ramqp://host/queue/orders` | `/` | queue `orders` |
| `ramqp://host` | `/` | from `--dest` |

- A single segment is always the vhost. A path that starts with `queue`, `exchange` or `topic` and a
  name is a destination in the default vhost, so a vhost with one of those names needs the `vhost`
  setting instead when a destination follows.
- Write a `/` inside a vhost, queue or exchange name as `%2F`.
- After an [alias](../targets.md#aliases), the path is the destination, whether or not the alias's
  URL names a vhost: `rabbit/queue/orders`, or `rabbit/orders` for short.
- The `vhost` setting works too (`ramqp://host/queue/orders?vhost=orders-vhost`). A vhost in the path
  wins over one from a config file; `-O vhost=` wins over the path.

### Other URL formats

`url-format` changes how the path is read:

| `url-format` | The path is |
|---|---|
| `default` | a vhost and a destination, as above |
| `legacy` | the destination alone, as before pub 1.2: `ramqp://host/orders` is the queue `orders` |
| `strict` | the vhost alone, exactly as in [RabbitMQ's URI specification](https://www.rabbitmq.com/docs/uri-spec); the destination comes from `--dest` or the `destination` setting |

Set it for every RabbitMQ URL, for one alias, or for one command with `-O url-format=legacy`:

```ini
[module "ramqp"]
	url-format = legacy
```

With `strict`, `ramqp://host/` names a vhost with an empty name, as the specification says, and
RabbitMQ normally refuses it; leave the slash out for the default vhost.

### RabbitMQ's URIs

RabbitMQ's own URIs (`amqp://user:pass@host:5672/vhost`, as client libraries and hosted services
give them) mean AMQP 0-9-1, but in pub `amqp://` is [AMQP 1.0](amqp.md), a different protocol. Change
the scheme to `ramqp://` (or `amqps://` to `ramqps://`); the rest can stay:

```text
amqps://app:secret@rabbit.example/orders-vhost?heartbeat=30                RabbitMQ URI
ramqps://app:secret@rabbit.example/orders-vhost/queue/orders?heartbeat=30  pub
```

RabbitMQ's [query parameters](https://www.rabbitmq.com/docs/uri-query-parameters) work under their
own names:

| Parameter | pub setting |
|---|---|
| `connection_timeout` (milliseconds) | `connect-timeout` |
| `heartbeat` (seconds) | `heartbeat` |
| `auth_mechanism` | `sasl-mechanisms`; if repeated, the last one counts |
| `cacertfile`, `certfile`, `keyfile` | `ca-file`, `cert`, `key` |
| `server_name_indication` | `server-name` |
| `verify` | `verify_peer` is what pub does; `verify_none` is refused: use `--insecure` if you mean it |
| `channel_max` | ignored |

`password` is the login password in pub, not the key file's passphrase.

## Settings

| Setting | Default | |
|---|---|---|
| `url-format` | `default` | how the URL path is read: `default`, `legacy` or `strict` ([above](#other-url-formats)) |
| `vhost` | `/` | the virtual host, unless the path names it (an unknown one is exit 67) |
| `heartbeat` | `60s` | the smaller of ours and the broker's; `0` takes the broker's |
| `confirms` | `true` | publisher confirms |
| `mandatory` | queues yes, exchanges no | an unroutable message is an error |
| `prefetch`, `prefetch-follows-count` | `1000`, `true` | `basic.qos` for receiving |
| `sasl-mechanisms` | auto | EXTERNAL with a client certificate, PLAIN with a user, otherwise ANONYMOUS |
| `exchange-type`, `queue-type` | `topic`, the broker's | for what pub declares |
| `connection-name` | – | shown in RabbitMQ's management UI |

## Destinations

- `/queue/NAME` is a queue, published to through the default exchange.
- `/exchange/NAME/KEY` publishes to an exchange with a routing key; `/topic/KEY` is shorthand for
  `/exchange/amq.topic/KEY`. A `#` in a key is kept, though URLs treat it as a fragment, so quote
  such URLs.
- Receiving from an exchange binds a private, exclusive queue with the key.
- `/queues/NAME` and `/exchanges/NAME/KEY`, RabbitMQ 4's AMQP 1.0 addresses, mean the same, so a
  destination works on both `ramqp://` and `amqp://`.
- In `--dest`, a `/` in an exchange name is `%2F`; other characters aren't encoded.

## Sending

With publisher confirms (the default), each send waits for the broker's ack. Messages to queues are
`mandatory`, so a missing queue comes back as `NO_ROUTE` (exit 2); messages to exchanges aren't,
unless `-O mandatory=true`. Fields map to AMQP basic properties (content type, correlation id,
reply-to, expiration from `ttl`, message id, timestamp, type, priority, delivery mode); `-H`/`-P`
properties go in the headers table with their types.

## Receiving

`basic.consume`, with the prefetch following `-n`. Each message is acked after it has been written;
with `--no-ack`, as it arrives. pub always acks messages itself, since RabbitMQ ignores the
prefetch for auto-ack consumers and would push the whole queue. There are no selectors and no
browse.

## Durable subscriptions

`--durable NAME` on an exchange or topic declares the durable queue `NAME` (`queue-type` picks
classic, quorum or stream) and binds it. `pub unsub` deletes it, and exits 2 if it doesn't
exist.

## Transactions and move

`--transaction [--batch N]` uses `tx.select`, `tx.commit` and `tx.rollback`.

`pub move` doesn't use transactions: RabbitMQ reports an unroutable publish in a transaction only at
commit, after the source has already been acknowledged. Instead it publishes each copy as mandatory,
waits for the broker's confirm, and only then acknowledges the original. A move to a queue that
doesn't exist therefore fails and leaves the messages where they were. `--batch` has no effect.

## Destinations

`pub dest create` and `pub dest delete` declare or delete `/queue/NAME` and `/exchange/NAME`
(`exchange-type`, default `topic`). AMQP 0-9-1 can't list them; use RabbitMQ's management API.

## With AMQP 1.0 clients

RabbitMQ 4 serves 0-9-1 and 1.0 on one port. An AMQP 1.0 `amqp-value` string reaches 0-9-1
consumers as encoded bytes, so send with `-O text-body=data` on `amqp://` when 0-9-1 clients read
the same queues.

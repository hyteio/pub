# Apache Kafka

`kafka://broker[:9092]/topic`, and `kafkas://` or `kafka+ssl://` for TLS (port 9093). Kafka 4.0 and
newer (KRaft); older brokers are refused with a clear message.

Commands: `send`, `ping`. Receiving isn't supported yet.

```bash
pub send kafka://broker:9092/orders -d '{"id":1}' -t application/json -H 'key: customer-42'
pub send 'kafka://b1:9092,b2:9092,b3:9092/orders' -f order.json
pub ping kafka://broker:9092
```

The URL path is the topic, which must exist: pub doesn't create topics (exit 2 for a missing one).
Several servers are the bootstrap list (`bootstrap.servers`); see
[Targets and aliases](../targets.md#several-servers).

| Setting | Default | |
|---|---|---|
| `record-key` | – | the key for messages without their own |
| `map-group-id-to-key` | `true` | a message's `group-id` is its key when it has none |
| `partition` | – | send to this partition (default: from the key, below) |
| `acks` | `all` | `all`: every in-sync replica has the record; `1`: the leader has it; `0`: no acknowledgement |
| `request-timeout` | `30s` | how long the broker may take to acknowledge |
| `compression` | `none` | or `gzip` |
| `client-id` | `pub` | Kafka's `client.id`: the name in broker logs and quotas |
| `sasl-mechanism` | `auto` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` (below) |

## Keys

A record's key (other systems, such as Azure Event Hubs and AWS Kinesis, call theirs a *partition
key*) decides its partition: records with the same key go to the same partition, so they
keep their order. On compacted topics, the key is what the latest value is kept for. A key is per
record, not per connection: it isn't a client ID.

The key comes from, in order:

1. the message's `key` field: `-H 'key: customer-42'`, or `"key"` in a captured JSON or XML
   message;
2. the `record-key` setting: `?record-key=customer-42` or `-O record-key=…`, for every message of
   a command that has no key of its own (the setting isn't called `key`: that's the
   [TLS client key](../tls.md#mutual-tls));
3. the message's `group-id`, while `map-group-id-to-key` is on (the default). JMS message groups
   (`JMSXGroupID`) keep related messages together and in order, as a key does, so messages moved
   or replayed from ActiveMQ, Artemis or MQTT keep their grouping. If a message has both a key and
   a different group ID, the key wins and pub warns.

With a key, the partition is chosen as Java's producer does (murmur2 hash of the key, modulo the
partition count), so pub's records land where other producers' records with the same key do.
Without a key or `partition`, pub picks one partition at random and sends a command's records to
it. `-v` shows each record's partition and offset.

## Messages

| pub | Kafka |
|---|---|
| body | the record value |
| `key` (and `group-id`, above) | the record key |
| `content-type` (`-t`) | the `content-type` header |
| `correlation-id`, `reply-to`, `type`, `group-seq` | headers of those names (Kafka has no equivalents) |
| properties (`-P`) and `-H` protocol headers | headers, values as UTF-8 strings |
| the send time | the record timestamp (CreateTime) |

Fields that change how a message is delivered (`priority`, `ttl`, `persistent`, `delivery-delay`)
aren't carried, since Kafka wouldn't honour them: like any field a protocol can't carry, they're
an error in strict mode (the default) and dropped with a warning otherwise.

## Delivery

With `acks=all` (the default) a send succeeds once every in-sync replica has the record. pub sends
each record to its partition's leader, which is often a different broker from the one in the URL;
when the leader has moved, pub refreshes the topic's metadata and retries once. pub isn't an
idempotent producer: a retry after a timeout could, rarely, store a record twice.

A broker that can't be reached at the address it advertises is a common problem with Docker and
Kubernetes; pub names the broker and address, which points at the broker's `advertised.listeners`.

## Logging in

With a user and password (`kafka://app:secret@broker`, `-u app`, or the usual
[credential settings](../credentials.md)), pub logs in with SASL. `sasl-mechanism = auto` tries
SCRAM-SHA-512, then whatever the broker offers: SCRAM-SHA-256, or PLAIN. PLAIN sends the password
as it is, so `auto` only uses it over TLS; set `sasl-mechanism = PLAIN` to use it on a plain
connection anyway. A refused login is exit 67.

TLS works as for every protocol, including mutual TLS (`cert`, `key`) and SPIFFE (see
[TLS](../tls.md)).

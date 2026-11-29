# WebSockets

Many brokers and cloud gateways also take their protocols over WebSockets, often on port 443, where
firewalls and proxies that block 1883, 5672 or 61613 let them through. pub speaks MQTT, STOMP, NATS
and AMQP 1.0 over WebSockets: the same commands and settings, with a `+ws` (plain) or `+wss`
(TLS) scheme.

| Protocol | Schemes | Default path | Subprotocol pub offers |
|---|---|---|---|
| MQTT | `mqtt+ws://`, `mqtt+wss://` | `/mqtt` | `mqtt` |
| STOMP | `stomp+ws://`, `stomp+wss://` | `/ws` | `v12.stomp`, `v11.stomp`, `v10.stomp` |
| NATS | `nats+ws://`, `nats+wss://` | `/` | none |
| AMQP 1.0 | `amqp+ws://`, `amqp+wss://` | `/` (Azure Service Bus: `/$servicebus/websocket`) | `amqp` |

```bash
pub recv 'mqtt+wss://broker.example.com/sensors/#' -m 1m
pub send stomp+ws://rabbit:15674/queue/orders -d '{"id":1}' -u app
pub send 'mqtt+ws://rabbit:15675/sensors/t1?ws-path=/ws' -d 21.5
pub ping nats+wss://nats.example.com
```

The default ports are 80 (`+ws`) and 443 (`+wss`). A broker on another port takes it in the URL,
or an [alias](targets.md) remembers it, path and all.

> **No `ws://` or `wss://`.** Some clients (MQTT.js, Paho, NATS) use them, but in pub they couldn't
> say which protocol to speak. Use the protocol's own `+ws` or `+wss` scheme.

OpenWire, RabbitMQ's AMQP 0-9-1 and Kafka have no WebSocket transport, so they have no WebSocket
schemes.

## Settings

| Setting | |
|---|---|
| `ws-path` | the WebSocket endpoint's path, when the default above isn't it |
| `ws-origin` | an `Origin` header, for servers that only accept some origins |
| `ws-authorization` | an `Authorization` header value, such as `Bearer eyJ…` or `Basic …`, for a gateway in front of the broker. Hidden like a password: prefer `ws-authorization-env` or `ws-authorization-file` (yours, mode 0400) |

The URL's path is still the destination, so the WebSocket path is a setting:
`stomp+ws://rabbit:15674/queue/orders?ws-path=/ws`. `ws-authorization` is for gateways (an API
gateway, an authenticating proxy) that check the upgrade request; the broker's own login (`-u`,
the URL's user and password) works as usual inside the WebSocket.

## Paths and ports by broker

| Broker | Protocols | Usual port (ws / wss) | Path |
|---|---|---|---|
| ActiveMQ | STOMP, MQTT | 61614 (the `ws://` connector) | any |
| Artemis | STOMP, MQTT, AMQP | 61616 (any acceptor) | any |
| Mosquitto | MQTT | set per listener | any |
| EMQX | MQTT | 8083 / 8084 | `/mqtt` |
| HiveMQ | MQTT | 8000 / 8884 (Cloud) | `/mqtt` |
| VerneMQ | MQTT | 8080 | `/mqtt` |
| RabbitMQ Web STOMP | STOMP | 15674 | `/ws`; also set `vhost=/` (or your virtual host) |
| RabbitMQ Web MQTT | MQTT | 15675 | `/ws`: set `ws-path=/ws` |
| NATS | NATS | set in `websocket {}` | any |
| AWS IoT Core | MQTT | 443 | `/mqtt` |
| Azure IoT Hub | MQTT | 443 | `/$iothub/websocket`: set `ws-path` |
| Azure Event Grid (MQTT) | MQTT | 443 | `/mqtt` |
| Azure Service Bus, Event Hubs | AMQP | 443 | `/$servicebus/websocket` (pub sets it for `*.servicebus.*` hosts) |

## Details

- **TLS:** `+wss` uses every [TLS setting](tls.md): `ca-file`, mutual TLS, SPIFFE, versions. NATS
  over WebSockets never switches to TLS partway through: `nats+wss` is TLS from the start.
- **Messages:** each protocol frame is one WebSocket message: binary, except STOMP's, which are text
  when they're valid UTF-8 (what Web STOMP servers expect). pub reads text and binary messages,
  split or not, and answers the server's pings. No WebSocket extensions (compression).
- **Errors:** a refused upgrade is explained: 404 means the path is wrong (check `ws-path`), 401 or
  403 a gateway's refusal (exit 67), a redirect is shown but not followed. A plain `mqtt://` URL
  pointed at a WebSocket port says that the server looks like an HTTP server.
- **Several servers**, timeouts, keepalive and `-v` work as for any connection; `-vv` also shows the
  upgrade request and response, with `Authorization` hidden.
- **Proxies:** pub doesn't connect through HTTP proxies (`HTTPS_PROXY`), for WebSockets or anything
  else.

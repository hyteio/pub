#!/usr/bin/env bash
# Real-broker test suite for pub (opt-in; needs Docker, a JDK and openssl).
#
# Starts ActiveMQ and Artemis (OpenWire plain / TLS / mutual TLS, STOMP,
# STOMP over TLS, MQTT, AMQP 1.0, ActiveMQ's AMQP over TLS), RabbitMQ 4 (AMQP
# 1.0), Mosquitto (MQTT plain / TLS / password), HiveMQ CE (MQTT plain / TLS) and NATS (plain, TLS after the
# greeting, TLS first; password, NKEY and token logins), Kafka (plain, TLS, SASL
# PLAIN and SCRAM) and Redpanda, plus WebSocket listeners (ActiveMQ, Artemis, Mosquitto, HiveMQ, NATS,
# RabbitMQ Web STOMP and Web MQTT), compiles
# the Java interop helpers against ActiveMQ's own client jars, then runs the
# ignored tests in cli/tests/brokers.rs against them. Everything is torn down
# afterwards.
#
#   interop/run.sh                 # all broker tests
#   interop/run.sh tls             # only tests whose name contains "tls"
#   interop/run.sh durable --nocapture   # extra arguments go to the test runner
#   KEEP=1 interop/run.sh          # leave the brokers running afterwards
#   AZURE_SERVICEBUS=1 interop/run.sh  # also the Azure Service Bus emulator (see below)
#
# Azure Service Bus: Microsoft's emulator (with SQL Server Linux for its state)
# is opt-in. AZURE_SERVICEBUS=1 accepts the emulator's and SQL Server's license terms
# (https://github.com/Azure/azure-service-bus-emulator-installer/blob/main/EMULATOR_EULA.txt,
# https://go.microsoft.com/fwlink/?LinkId=746388). Its entities are fixed at
# start-up by interop/servicebus/Config.json. SQL Server is amd64-only, so on
# arm64 it runs emulated and the first start takes a few minutes.
#
# Images: ACTIVEMQ_IMAGE (apache/activemq:6.3.2), ARTEMIS_IMAGE
# (apache/activemq-artemis:latest), MOSQUITTO_IMAGE (eclipse-mosquitto:2),
# HIVEMQ_IMAGE (hivemq/hivemq-ce:2026.6), NATS_IMAGE (nats:2),
# KAFKA_IMAGE (apache/kafka:4.4.0), REDPANDA_IMAGE (redpandadata/redpanda:v26.3.1),
# RABBITMQ_IMAGE (rabbitmq:4-management), AZURE_SERVICEBUS_IMAGE
# (mcr.microsoft.com/azure-messaging/servicebus-emulator:latest), AZURE_MSSQL_IMAGE
# (mcr.microsoft.com/mssql/server:2022-latest).
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "$here")"
work="$(mktemp -d "${TMPDIR:-/tmp}/pub-interop.XXXXXX")"
activemq_image="${ACTIVEMQ_IMAGE:-apache/activemq:6.3.2}"
artemis_image="${ARTEMIS_IMAGE:-apache/activemq-artemis:latest}"
mosquitto_image="${MOSQUITTO_IMAGE:-eclipse-mosquitto:2}"
hivemq_image="${HIVEMQ_IMAGE:-hivemq/hivemq-ce:2026.6}"
nats_image="${NATS_IMAGE:-nats:2}"
kafka_image="${KAFKA_IMAGE:-apache/kafka:4.4.0}"
redpanda_image="${REDPANDA_IMAGE:-redpandadata/redpanda:v26.3.1}"
rabbitmq_image="${RABBITMQ_IMAGE:-rabbitmq:4-management}"
servicebus_image="${AZURE_SERVICEBUS_IMAGE:-mcr.microsoft.com/azure-messaging/servicebus-emulator:latest}"
mssql_image="${AZURE_MSSQL_IMAGE:-mcr.microsoft.com/mssql/server:2022-latest}"
pw=changeit
# Host ports: OpenWire plain / TLS / mTLS, STOMP.
ACTIVEMQ_PORT=${ACTIVEMQ_PORT:-61716} ACTIVEMQ_TLS_PORT=${ACTIVEMQ_TLS_PORT:-61717}
ACTIVEMQ_MTLS_PORT=${ACTIVEMQ_MTLS_PORT:-61718} ACTIVEMQ_STOMP_PORT=${ACTIVEMQ_STOMP_PORT:-61713}
ACTIVEMQ_STOMP_TLS_PORT=${ACTIVEMQ_STOMP_TLS_PORT:-61712} ACTIVEMQ_MQTT_PORT=${ACTIVEMQ_MQTT_PORT:-61783}
ARTEMIS_PORT=${ARTEMIS_PORT:-61726} ARTEMIS_TLS_PORT=${ARTEMIS_TLS_PORT:-61727}
ARTEMIS_STOMP_PORT=${ARTEMIS_STOMP_PORT:-61723} ARTEMIS_MQTT_PORT=${ARTEMIS_MQTT_PORT:-61793}
MOSQUITTO_PORT=${MOSQUITTO_PORT:-61883} MOSQUITTO_TLS_PORT=${MOSQUITTO_TLS_PORT:-61884}
MOSQUITTO_AUTH_PORT=${MOSQUITTO_AUTH_PORT:-61885}
HIVEMQ_PORT=${HIVEMQ_PORT:-61983} HIVEMQ_TLS_PORT=${HIVEMQ_TLS_PORT:-61984}
ACTIVEMQ_AMQP_PORT=${ACTIVEMQ_AMQP_PORT:-61772} ACTIVEMQ_AMQPS_PORT=${ACTIVEMQ_AMQPS_PORT:-61771}
ARTEMIS_AMQP_PORT=${ARTEMIS_AMQP_PORT:-61773} RABBITMQ_AMQP_PORT=${RABBITMQ_AMQP_PORT:-61774}
KAFKA_PORT=${KAFKA_PORT:-61892} KAFKA_TLS_PORT=${KAFKA_TLS_PORT:-61893} KAFKA_SASL_PORT=${KAFKA_SASL_PORT:-61894}
REDPANDA_PORT=${REDPANDA_PORT:-61895}
NATS_PORT=${NATS_PORT:-61822} NATS_TLS_PORT=${NATS_TLS_PORT:-61823} NATS_TLSFIRST_PORT=${NATS_TLSFIRST_PORT:-61824}
# WebSockets: ActiveMQ ws/wss (STOMP and MQTT), Mosquitto ws/wss, HiveMQ ws/wss,
# NATS ws/wss, RabbitMQ Web STOMP and Web MQTT. Artemis takes WebSockets on its main port.
ACTIVEMQ_WS_PORT=${ACTIVEMQ_WS_PORT:-61714} ACTIVEMQ_WSS_PORT=${ACTIVEMQ_WSS_PORT:-61719}
MOSQUITTO_WS_PORT=${MOSQUITTO_WS_PORT:-61886} MOSQUITTO_WSS_PORT=${MOSQUITTO_WSS_PORT:-61887}
HIVEMQ_WS_PORT=${HIVEMQ_WS_PORT:-61986} HIVEMQ_WSS_PORT=${HIVEMQ_WSS_PORT:-61987}
NATS_WS_PORT=${NATS_WS_PORT:-61825} NATS_WSS_PORT=${NATS_WSS_PORT:-61826}
RABBITMQ_WEB_STOMP_PORT=${RABBITMQ_WEB_STOMP_PORT:-61674} RABBITMQ_WEB_MQTT_PORT=${RABBITMQ_WEB_MQTT_PORT:-61675}
AZURE_SERVICEBUS_PORT=${AZURE_SERVICEBUS_PORT:-61775} AZURE_SERVICEBUS_HTTP_PORT=${AZURE_SERVICEBUS_HTTP_PORT:-61776}
containers="pub-it-activemq pub-it-artemis pub-it-mosquitto pub-it-hivemq pub-it-rabbitmq pub-it-nats pub-it-nats-tls pub-it-nats-tlsfirst pub-it-kafka pub-it-redpanda pub-it-servicebus pub-it-sb-sql"

for tool in docker java javac keytool openssl curl; do
  command -v "$tool" >/dev/null || { echo "interop: $tool is required" >&2; exit 1; }
done

cleanup() {
  if [ -z "${KEEP:-}" ]; then
    docker rm -f $containers >/dev/null 2>&1 || true
    docker network rm pub-it-sb >/dev/null 2>&1 || true
    rm -rf "$work"
  else
    echo "interop: brokers left running; files in $work"
  fi
}
trap cleanup EXIT

echo "interop: certificates"
certs="$work/certs"; mkdir -p "$certs"; cd "$certs"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 \
  -subj "/CN=pub interop CA" -keyout ca.key -out ca.pem 2>/dev/null
issue() { # name, subject, extensions
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "$2" \
    -keyout "$1.key" -out "$1.csr" 2>/dev/null
  printf '%s\n' "$3" > "$1.ext"
  openssl x509 -req -in "$1.csr" -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 \
    -extfile "$1.ext" -out "$1.pem" 2>/dev/null
}
issue server "/CN=localhost" "subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth"
issue client "/CN=pub interop client" "extendedKeyUsage=clientAuth"
openssl pkcs12 -export -in server.pem -inkey server.key -certfile ca.pem \
  -name server -passout pass:$pw -out server.p12
keytool -importcert -noprompt -alias ca -file ca.pem -keystore trust.p12 \
  -storetype PKCS12 -storepass $pw >/dev/null 2>&1
# pub's key-file checks want the key private to its owner.
chmod 600 client.key ca.key server.key
# Readable by the brokers' (non-root) users inside the containers.
chmod 644 server.p12 trust.p12
chmod 755 "$certs"

echo "interop: broker configuration"
mkdir -p "$work/activemq" "$work/artemis"
docker run --rm --entrypoint cat "$activemq_image" /opt/apache-activemq/conf/activemq.xml \
  > "$work/activemq/activemq.xml"
python3 - "$work/activemq/activemq.xml" <<PY
import re, sys
p = sys.argv[1]; s = open(p).read()
s = s.replace('<broker xmlns="http://activemq.apache.org/schema/core"',
              '<broker xmlns="http://activemq.apache.org/schema/core" schedulerSupport="true"', 1)
s = s.replace('<transportConnectors>', '''<sslContext>
            <sslContext keyStore="file:/certs/server.p12" keyStorePassword="$pw" keyStoreType="PKCS12"
                        trustStore="file:/certs/trust.p12" trustStorePassword="$pw" trustStoreType="PKCS12"/>
        </sslContext>
        <transportConnectors>
            <transportConnector name="pub-tls" uri="ssl://0.0.0.0:61617"/>
            <transportConnector name="pub-mtls" uri="ssl://0.0.0.0:61618?needClientAuth=true"/>
            <transportConnector name="pub-stomp-tls" uri="stomp+ssl://0.0.0.0:61612"/>
            <transportConnector name="pub-amqp-tls" uri="amqp+ssl://0.0.0.0:5671?transport.transformer=jms"/>
            <transportConnector name="pub-ws" uri="ws://0.0.0.0:61614"/>
            <transportConnector name="pub-wss" uri="wss://0.0.0.0:61619"/>''', 1)
# ActiveMQ 6.3+ ships with only OpenWire enabled: turn the AMQP, STOMP and MQTT
# connectors back on (a no-op where they already are).
s = re.sub(r'<!--\s*(<transportConnector name="(?:amqp|stomp|mqtt)"[^>]*/>)\s*-->', r'\1', s)
# ActiveMQ's AMQP connector defaults to the *native* transformer (JMS consumers
# would see raw AMQP bytes); JMS mapping is what interop wants.
s, n = re.subn(r'(uri="amqp://0\.0\.0\.0:5672\?)', r'\1transport.transformer=jms&amp;', s)
assert n == 1, "no amqp connector in activemq.xml"
open(p, "w").write(s)
PY
docker run --rm --entrypoint sh "$artemis_image" -c \
  '/opt/activemq-artemis/bin/artemis create --user x --password x --silent --require-login /tmp/i >/dev/null && cat /tmp/i/etc/broker.xml' \
  > "$work/artemis/broker.xml"
python3 - "$work/artemis/broker.xml" <<PY
import sys
p = sys.argv[1]; s = open(p).read()
s = s.replace('<acceptors>', '''<acceptors>
         <acceptor name="pub-tls">tcp://0.0.0.0:61617?sslEnabled=true;keyStorePath=/certs/server.p12;keyStorePassword=$pw;keyStoreType=PKCS12;protocols=OPENWIRE,CORE</acceptor>''', 1)
# STOMP's /queue/ and /topic/ mean what they mean on ActiveMQ.
import re
s, n = re.subn(r'(<acceptor name="stomp">[^<]*)(</acceptor>)', r'\1;anycastPrefix=/queue/;multicastPrefix=/topic/\2', s)
assert n == 1, "no stomp acceptor in broker.xml"
# The same on the main acceptor, which also takes STOMP over WebSockets.
s, n = re.subn(r'(<acceptor name="artemis">[^<]*)(</acceptor>)', r'\1;anycastPrefix=/queue/;multicastPrefix=/topic/\2', s)
assert n == 1, "no artemis acceptor in broker.xml"
open(p, "w").write(s)
PY

mkdir -p "$work/mosquitto"
# The broker runs as its own user: give it readable copies of the test key and certs.
cp "$certs/ca.pem" "$certs/server.pem" "$work/mosquitto/"
cp "$certs/server.key" "$work/mosquitto/server.key"; chmod 644 "$work/mosquitto/server.key"
cat > "$work/mosquitto/mosquitto.conf" <<CONF
per_listener_settings true
listener 1883
allow_anonymous true
listener 8883
allow_anonymous true
cafile /mosquitto/config/ca.pem
certfile /mosquitto/config/server.pem
keyfile /mosquitto/config/server.key
listener 1884
allow_anonymous false
password_file /mosquitto/data/passwd
listener 8080
protocol websockets
allow_anonymous true
listener 8443
protocol websockets
allow_anonymous true
cafile /mosquitto/config/ca.pem
certfile /mosquitto/config/server.pem
keyfile /mosquitto/config/server.key
CONF

mkdir -p "$work/hivemq"
hivemq_tls="<tls><keystore><path>/certs/server.p12</path><password>$pw</password><private-key-password>$pw</private-key-password></keystore></tls>"
hivemq_ws="<path>/mqtt</path><subprotocols><subprotocol>mqtt</subprotocol></subprotocols>"
cat > "$work/hivemq/config.xml" <<CONF
<?xml version="1.0"?>
<hivemq>
  <listeners>
    <tcp-listener><port>1883</port><bind-address>0.0.0.0</bind-address></tcp-listener>
    <tls-tcp-listener><port>8883</port><bind-address>0.0.0.0</bind-address>$hivemq_tls</tls-tcp-listener>
    <websocket-listener><port>8000</port><bind-address>0.0.0.0</bind-address>$hivemq_ws</websocket-listener>
    <tls-websocket-listener><port>8001</port><bind-address>0.0.0.0</bind-address>$hivemq_ws$hivemq_tls</tls-websocket-listener>
  </listeners>
</hivemq>
CONF

echo "interop: starting brokers"
docker rm -f $containers >/dev/null 2>&1 || true
docker run -d --name pub-it-activemq \
  -p $ACTIVEMQ_PORT:61616 -p $ACTIVEMQ_TLS_PORT:61617 -p $ACTIVEMQ_MTLS_PORT:61618 -p $ACTIVEMQ_STOMP_PORT:61613 \
  -p $ACTIVEMQ_STOMP_TLS_PORT:61612 -p $ACTIVEMQ_MQTT_PORT:1883 \
  -p $ACTIVEMQ_AMQP_PORT:5672 -p $ACTIVEMQ_AMQPS_PORT:5671 \
  -p $ACTIVEMQ_WS_PORT:61614 -p $ACTIVEMQ_WSS_PORT:61619 \
  -v "$certs:/certs:ro" -v "$work/activemq/activemq.xml:/opt/apache-activemq/conf/activemq.xml:ro" \
  "$activemq_image" >/dev/null
docker run -d --name pub-it-artemis -p $ARTEMIS_PORT:61616 -p $ARTEMIS_TLS_PORT:61617 \
  -p $ARTEMIS_STOMP_PORT:61613 -p $ARTEMIS_MQTT_PORT:1883 -p $ARTEMIS_AMQP_PORT:5672 \
  -e ARTEMIS_USER=artemis -e ARTEMIS_PASSWORD=artemis \
  -v "$certs:/certs:ro" -v "$work/artemis:/var/lib/artemis-instance/etc-override:ro" \
  "$artemis_image" >/dev/null
# The password file is made inside the container, owned by mosquitto and 0600:
# Mosquitto (which drops to its own user) must be able to read it, and 2.1 warns
# that it will refuse one others can read. Made on the host, Linux leaves it
# root's and unreadable.
docker run -d --name pub-it-mosquitto -p $MOSQUITTO_PORT:1883 -p $MOSQUITTO_TLS_PORT:8883 \
  -p $MOSQUITTO_AUTH_PORT:1884 -p $MOSQUITTO_WS_PORT:8080 -p $MOSQUITTO_WSS_PORT:8443 -v "$work/mosquitto:/mosquitto/config" "$mosquitto_image" \
  sh -c 'mosquitto_passwd -b -c /mosquitto/data/passwd app s3cret &&
         chown mosquitto:mosquitto /mosquitto/data/passwd && chmod 0600 /mosquitto/data/passwd &&
         exec mosquitto -c /mosquitto/config/mosquitto.conf' >/dev/null
docker run -d --name pub-it-hivemq -p $HIVEMQ_PORT:1883 -p $HIVEMQ_TLS_PORT:8883 \
  -p $HIVEMQ_WS_PORT:8000 -p $HIVEMQ_WSS_PORT:8001 \
  -v "$certs:/certs:ro" -v "$work/hivemq/config.xml:/opt/hivemq/conf/config.xml:ro" "$hivemq_image" >/dev/null

# NATS: plain with users (password and NKEY) and JetStream, TLS after the greeting with a token, and TLS first
# (handshake_first). The NKEY is the public key of the seed the tests use (32 bytes of 9s).
nats_nkey=UD6ROJBYLKQMOW3E7N4M2YBPUHMZD7PL65VRHRMO24BOVSBV5H3BRDGR
mkdir -p "$work/nats"
cp "$certs/server.pem" "$work/nats/"
cp "$certs/server.key" "$work/nats/server.key"; chmod 644 "$work/nats/server.key"
cat > "$work/nats/plain.conf" <<CONF
port: 4222
authorization {
  users = [
    { user: app, password: s3cret }
    { nkey: $nats_nkey }
  ]
}
websocket { port: 8080, no_tls: true }
jetstream { store_dir: "/tmp/jetstream" }
CONF
cat > "$work/nats/tls.conf" <<CONF
port: 4222
tls { cert_file: "/conf/server.pem", key_file: "/conf/server.key" }
authorization { token: "t0ken" }
websocket { port: 8443, tls { cert_file: "/conf/server.pem", key_file: "/conf/server.key" } }
CONF
cat > "$work/nats/tlsfirst.conf" <<CONF
port: 4222
tls { cert_file: "/conf/server.pem", key_file: "/conf/server.key", handshake_first: true }
CONF
# Kafka (KRaft, one node): plain, TLS and SASL listeners for pub, advertised on the host's ports,
# and an internal one the container's own admin tools use.
mkdir -p "$work/kafka"
cp "$certs/server.p12" "$work/kafka/"
cat > "$work/kafka/server.properties" <<CONF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9095
listeners=PLAINTEXT://:9092,SSL://:9093,SASL_PLAINTEXT://:9094,CONTROLLER://:9095,INTERNAL://:9096
advertised.listeners=PLAINTEXT://localhost:$KAFKA_PORT,SSL://localhost:$KAFKA_TLS_PORT,SASL_PLAINTEXT://localhost:$KAFKA_SASL_PORT,INTERNAL://localhost:9096
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
log.dirs=/tmp/kraft-logs
num.partitions=3
auto.create.topics.enable=false
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
ssl.keystore.type=PKCS12
ssl.keystore.location=/mnt/shared/config/server.p12
ssl.keystore.password=$pw
ssl.key.password=$pw
sasl.enabled.mechanisms=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512
listener.name.sasl_plaintext.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_app="s3cret";
listener.name.sasl_plaintext.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.sasl_plaintext.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
CONF
docker run -d --name pub-it-kafka -p $KAFKA_PORT:9092 -p $KAFKA_TLS_PORT:9093 -p $KAFKA_SASL_PORT:9094 \
  -v "$work/kafka:/mnt/shared/config" "$kafka_image" >/dev/null
docker run -d --name pub-it-redpanda -p $REDPANDA_PORT:19092 "$redpanda_image" redpanda start \
  --mode dev-container --smp 1 --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 \
  --advertise-kafka-addr internal://localhost:9092,external://localhost:$REDPANDA_PORT >/dev/null

for n in plain:$NATS_PORT:-p:$NATS_WS_PORT:8080 tls:$NATS_TLS_PORT:-p:$NATS_WSS_PORT:8443 tlsfirst:$NATS_TLSFIRST_PORT; do
  IFS=: read -r conf port wsflag wsport wsinner <<<"$n"
  name=pub-it-nats; [ "$conf" = plain ] || name=pub-it-nats-$conf
  docker run -d --name "$name" -p "$port:4222" ${wsflag:+$wsflag "$wsport:$wsinner"} \
    -v "$work/nats:/conf:ro" "$nats_image" -c "/conf/$conf.conf" >/dev/null
done
mkdir -p "$work/rabbitmq"
echo '[rabbitmq_management,rabbitmq_prometheus,rabbitmq_web_stomp,rabbitmq_web_mqtt].' \
  > "$work/rabbitmq/enabled_plugins"
docker run -d --name pub-it-rabbitmq -p $RABBITMQ_AMQP_PORT:5672 \
  -p $RABBITMQ_WEB_STOMP_PORT:15674 -p $RABBITMQ_WEB_MQTT_PORT:15675 \
  -v "$work/rabbitmq/enabled_plugins:/etc/rabbitmq/enabled_plugins:ro" "$rabbitmq_image" >/dev/null
if [ -n "${AZURE_SERVICEBUS:-}" ]; then
  # The SA password only lives inside this throwaway network.
  sql_pw="Pub-interop-$RANDOM-x1"
  docker network create pub-it-sb >/dev/null 2>&1 || true
  docker run -d --name pub-it-sb-sql --network pub-it-sb --network-alias mssql --platform linux/amd64 \
    -e ACCEPT_EULA=Y -e "MSSQL_SA_PASSWORD=$sql_pw" "$mssql_image" >/dev/null
  docker run -d --name pub-it-servicebus --network pub-it-sb \
    -p $AZURE_SERVICEBUS_PORT:5672 -p $AZURE_SERVICEBUS_HTTP_PORT:5300 \
    -v "$here/servicebus/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" \
    -e SQL_SERVER=mssql -e "MSSQL_SA_PASSWORD=$sql_pw" -e ACCEPT_EULA=Y "$servicebus_image" >/dev/null
fi
wait_for() { # container, log line
  for _ in $(seq 1 60); do
    docker logs "$1" 2>&1 | grep -q "$2" && return 0
    sleep 1
  done
  echo "interop: $1 did not start:" >&2; docker logs "$1" 2>&1 | tail -30 >&2; exit 1
}
wait_for pub-it-activemq "Apache ActiveMQ .* started"
wait_for pub-it-artemis "AMQ221007"
wait_for pub-it-mosquitto "mosquitto version .* running"
wait_for pub-it-hivemq "Started HiveMQ in"
wait_for pub-it-rabbitmq "Server startup complete"
for c in pub-it-nats pub-it-nats-tls pub-it-nats-tlsfirst; do wait_for $c "Server is ready"; done
wait_for pub-it-kafka "Kafka Server started"
# SCRAM credentials live in the cluster: one command per mechanism.
for m in SCRAM-SHA-256 SCRAM-SHA-512; do
  docker exec pub-it-kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9096 \
    --alter --add-config "$m=[password=s3cret]" --entity-type users --entity-name app >/dev/null
done
for _ in $(seq 1 60); do
  docker exec pub-it-redpanda rpk cluster health 2>/dev/null | grep -q "Healthy:.*true" && break
  sleep 1
done
if [ -n "${AZURE_SERVICEBUS:-}" ]; then
  echo "interop: waiting for the Service Bus emulator"
  for _ in $(seq 1 200); do
    curl -sf "http://localhost:$AZURE_SERVICEBUS_HTTP_PORT/health" >/dev/null && break
    sleep 3
  done
  curl -sf "http://localhost:$AZURE_SERVICEBUS_HTTP_PORT/health" >/dev/null || {
    echo "interop: the Service Bus emulator did not start:" >&2
    docker logs pub-it-servicebus 2>&1 | tail -30 >&2; exit 1; }
  # The emulator's fixed key (it accepts any, in fact).
  export PUB_IT_AZURE_SERVICEBUS="amqp://RootManageSharedAccessKey:SAS_KEY_VALUE@localhost:$AZURE_SERVICEBUS_PORT"
fi

echo "interop: Java helpers"
docker cp pub-it-activemq:/opt/apache-activemq/lib "$work/lib" >/dev/null
mkdir -p "$work/classes"
javac -nowarn -cp "$work/lib/*:$work/lib/optional/*" -d "$work/classes" "$here"/java/*.java

export PUB_IT_ACTIVEMQ="amq://localhost:$ACTIVEMQ_PORT"
export PUB_IT_ACTIVEMQ_TLS="amqs://localhost:$ACTIVEMQ_TLS_PORT"
export PUB_IT_ACTIVEMQ_MTLS="amqs://localhost:$ACTIVEMQ_MTLS_PORT"
export PUB_IT_ACTIVEMQ_STOMP="stomp://localhost:$ACTIVEMQ_STOMP_PORT"
export PUB_IT_ACTIVEMQ_JAVA="tcp://localhost:$ACTIVEMQ_PORT"
export PUB_IT_ACTIVEMQ_STOMP_TLS="stomps://localhost:$ACTIVEMQ_STOMP_TLS_PORT"
export PUB_IT_ACTIVEMQ_MQTT="mqtt://localhost:$ACTIVEMQ_MQTT_PORT"
export PUB_IT_ARTEMIS_STOMP="stomp://artemis:artemis@localhost:$ARTEMIS_STOMP_PORT"
export PUB_IT_ARTEMIS_MQTT="mqtt://artemis:artemis@localhost:$ARTEMIS_MQTT_PORT"
export PUB_IT_MOSQUITTO="mqtt://localhost:$MOSQUITTO_PORT"
export PUB_IT_MOSQUITTO_TLS="mqtts://localhost:$MOSQUITTO_TLS_PORT"
export PUB_IT_MOSQUITTO_AUTH="mqtt://localhost:$MOSQUITTO_AUTH_PORT"
export PUB_IT_HIVEMQ="mqtt://localhost:$HIVEMQ_PORT"
export PUB_IT_HIVEMQ_TLS="mqtts://localhost:$HIVEMQ_TLS_PORT"
export PUB_IT_ACTIVEMQ_AMQP="amqp://localhost:$ACTIVEMQ_AMQP_PORT"
export PUB_IT_ACTIVEMQ_AMQPS="amqps://localhost:$ACTIVEMQ_AMQPS_PORT"
export PUB_IT_ARTEMIS_AMQP="amqp://artemis:artemis@localhost:$ARTEMIS_AMQP_PORT"
export PUB_IT_RABBITMQ_AMQP="amqp://guest:guest@localhost:$RABBITMQ_AMQP_PORT"
# RabbitMQ serves AMQP 0-9-1 and 1.0 on the same port.
export PUB_IT_RABBITMQ_RAMQP="ramqp://guest:guest@localhost:$RABBITMQ_AMQP_PORT"
# RabbitMQ needs its queues declared; tests do it through this container.
export PUB_IT_RABBITMQ_CONTAINER=pub-it-rabbitmq
export PUB_IT_ARTEMIS="amq://artemis:artemis@localhost:$ARTEMIS_PORT"
export PUB_IT_ARTEMIS_TLS="amqs://artemis:artemis@localhost:$ARTEMIS_TLS_PORT"
export PUB_IT_ARTEMIS_JAVA="tcp://localhost:$ARTEMIS_PORT"
export PUB_IT_NATS="nats://localhost:$NATS_PORT"
export PUB_IT_NATS_TLS="natss://localhost:$NATS_TLS_PORT"
export PUB_IT_NATS_TLSFIRST="nats+tls://localhost:$NATS_TLSFIRST_PORT"
export PUB_IT_NATS_NKEY="$nats_nkey"
export PUB_IT_KAFKA="kafka://localhost:$KAFKA_PORT"
export PUB_IT_KAFKA_TLS="kafkas://localhost:$KAFKA_TLS_PORT"
export PUB_IT_KAFKA_SASL="kafka://app:s3cret@localhost:$KAFKA_SASL_PORT"
export PUB_IT_REDPANDA="kafka://localhost:$REDPANDA_PORT"
# Topics are created (pub doesn't) and read back through these containers' own tools.
export PUB_IT_KAFKA_CONTAINER=pub-it-kafka PUB_IT_REDPANDA_CONTAINER=pub-it-redpanda
export PUB_IT_ACTIVEMQ_WS="localhost:$ACTIVEMQ_WS_PORT" PUB_IT_ACTIVEMQ_WSS="localhost:$ACTIVEMQ_WSS_PORT"
export PUB_IT_ARTEMIS_WS="artemis:artemis@localhost:$ARTEMIS_PORT"
export PUB_IT_MOSQUITTO_WS="mqtt+ws://localhost:$MOSQUITTO_WS_PORT"
export PUB_IT_MOSQUITTO_WSS="mqtt+wss://localhost:$MOSQUITTO_WSS_PORT"
export PUB_IT_HIVEMQ_WS="mqtt+ws://localhost:$HIVEMQ_WS_PORT"
export PUB_IT_HIVEMQ_WSS="mqtt+wss://localhost:$HIVEMQ_WSS_PORT"
export PUB_IT_NATS_WS="nats+ws://app:s3cret@localhost:$NATS_WS_PORT"
export PUB_IT_NATS_WSS="nats+wss://t0ken@localhost:$NATS_WSS_PORT"
export PUB_IT_RABBITMQ_WEB_STOMP="stomp+ws://guest:guest@localhost:$RABBITMQ_WEB_STOMP_PORT"
export PUB_IT_RABBITMQ_WEB_MQTT="mqtt+ws://guest:guest@localhost:$RABBITMQ_WEB_MQTT_PORT"
export PUB_IT_CA="$certs/ca.pem" PUB_IT_CLIENT_CERT="$certs/client.pem" PUB_IT_CLIENT_KEY="$certs/client.key"
export PUB_IT_JAVA_CP="$work/lib/*:$work/lib/optional/*:$work/classes"

echo "interop: running tests"
cd "$root"
cargo test -p pub-cli --test brokers -- --ignored --test-threads=4 "$@"

#!/usr/bin/env bash
# Runs ON the broker instance as root, uploaded by ../create.sh and ../start.sh.
#
#   sudo bash setup-kafka.sh install <public-dns> <kafka-version>   first-time install, format, create topics
#   sudo bash setup-kafka.sh refresh <public-dns> <kafka-version>   re-issue TLS cert for a new DNS name, restart
#
# Kafka 4.x in KRaft combined mode (broker + controller), single node, replication factor 1.
#   EXTERNAL  0.0.0.0:9093     SASL_SSL, SCRAM-SHA-256  (the only port the security group opens)
#   INTERNAL  127.0.0.1:9095   SASL_SSL, SCRAM-SHA-256  (used by the broker itself and local admin commands)
#   CONTROLLER 127.0.0.1:9094  PLAINTEXT, bound to loopback only (KRaft quorum traffic, never leaves the host)
# No secret values are printed by this script.
set -euo pipefail

MODE="$1"
PUBLIC_DNS="$2"
V="$3"

KAFKA_HOME=/opt/kafka
ETC=/etc/kafka
SECRETS="$ETC/secrets"
TLS="$ETC/tls"
DATA=/var/lib/kafka-data
ADMIN_CFG="$ETC/client.properties"

if [ "$MODE" = install ]; then
  dnf install -y -q java-21-amazon-corretto-headless tar gzip >/dev/null
  id kafka >/dev/null 2>&1 || useradd --system --home-dir /opt/kafka --shell /sbin/nologin kafka
  mkdir -p "$ETC" "$SECRETS" "$TLS" "$DATA"

  if [ ! -d "/opt/kafka_2.13-$V" ]; then
    cd /tmp
    curl -fsSL -o kafka.tgz "https://downloads.apache.org/kafka/$V/kafka_2.13-$V.tgz"
    curl -fsSL -o kafka.tgz.sha512 "https://downloads.apache.org/kafka/$V/kafka_2.13-$V.tgz.sha512"
    expected=$(tr -d ' \n' < kafka.tgz.sha512 | sed 's/.*://' | tr 'a-f' 'A-F')
    actual=$(sha512sum kafka.tgz | cut -d' ' -f1 | tr 'a-f' 'A-F')
    if [ "$expected" != "$actual" ]; then echo "SHA512 mismatch for Kafka $V" >&2; exit 1; fi
    echo "Kafka $V tarball SHA512 verified"
    tar -xzf kafka.tgz -C /opt
    rm -f kafka.tgz kafka.tgz.sha512
  fi
  ln -sfn "/opt/kafka_2.13-$V" "$KAFKA_HOME"

  if [ -f /tmp/postman-rtm-scram.pw ]; then
    install -m 600 /tmp/postman-rtm-scram.pw "$SECRETS/scram.pw"
    rm -f /tmp/postman-rtm-scram.pw
  fi
  if [ ! -f "$SECRETS/tls.pass" ]; then
    openssl rand -hex 24 > "$SECRETS/tls.pass"
    chmod 600 "$SECRETS/tls.pass"
  fi
fi

if [ ! -f "$SECRETS/scram.pw" ]; then
  echo "missing $SECRETS/scram.pw" >&2
  exit 1
fi

SCRAM_PW="$(cat "$SECRETS/scram.pw")"
TLS_PW="$(cat "$SECRETS/tls.pass")"

# Self-signed certificate whose SAN includes the current EC2 public DNS name, localhost and 127.0.0.1.
rm -f "$TLS/broker.p12" "$TLS/truststore.p12" "$TLS/broker-cert.pem"
keytool -genkeypair -alias broker -keyalg RSA -keysize 2048 -validity 825 \
  -dname "CN=$PUBLIC_DNS" -ext "SAN=dns:$PUBLIC_DNS,dns:localhost,ip:127.0.0.1" \
  -keystore "$TLS/broker.p12" -storetype PKCS12 -storepass "$TLS_PW" -keypass "$TLS_PW" >/dev/null 2>&1
keytool -exportcert -alias broker -keystore "$TLS/broker.p12" -storetype PKCS12 \
  -storepass "$TLS_PW" -rfc -file "$TLS/broker-cert.pem" >/dev/null 2>&1
keytool -importcert -noprompt -alias broker -file "$TLS/broker-cert.pem" \
  -keystore "$TLS/truststore.p12" -storetype PKCS12 -storepass "$TLS_PW" >/dev/null 2>&1
echo "TLS certificate issued for $PUBLIC_DNS"

cat > "$ETC/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9094
controller.listener.names=CONTROLLER

listeners=EXTERNAL://0.0.0.0:9093,INTERNAL://127.0.0.1:9095,CONTROLLER://127.0.0.1:9094
advertised.listeners=EXTERNAL://$PUBLIC_DNS:9093,INTERNAL://127.0.0.1:9095
listener.security.protocol.map=EXTERNAL:SASL_SSL,INTERNAL:SASL_SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=INTERNAL

sasl.enabled.mechanisms=SCRAM-SHA-256
sasl.mechanism.inter.broker.protocol=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="$SCRAM_PW";
listener.name.external.sasl.enabled.mechanisms=SCRAM-SHA-256
listener.name.internal.sasl.enabled.mechanisms=SCRAM-SHA-256
listener.name.external.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.internal.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;

ssl.keystore.type=PKCS12
ssl.keystore.location=$TLS/broker.p12
ssl.keystore.password=$TLS_PW
ssl.key.password=$TLS_PW
ssl.truststore.type=PKCS12
ssl.truststore.location=$TLS/truststore.p12
ssl.truststore.password=$TLS_PW
ssl.client.auth=none

authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
# CONTROLLER listener is PLAINTEXT on 127.0.0.1 only, so its requests arrive as User:ANONYMOUS.
# Without this the controller denies its own registration requests.
super.users=User:admin;User:ANONYMOUS
allow.everyone.if.no.acl.found=false

log.dirs=$DATA
num.partitions=1
default.replication.factor=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
EOF

cat > "$ADMIN_CFG" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="$SCRAM_PW";
ssl.truststore.type=PKCS12
ssl.truststore.location=$TLS/truststore.p12
ssl.truststore.password=$TLS_PW
EOF

if [ "$MODE" = install ]; then
  if [ ! -f "$DATA/meta.properties" ]; then
    UUID="$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)"
    "$KAFKA_HOME/bin/kafka-storage.sh" format -t "$UUID" -c "$ETC/server.properties" \
      --add-scram "SCRAM-SHA-256=[name=admin,password=$SCRAM_PW]" >/dev/null
    echo "KRaft storage formatted (single node, SCRAM user admin)"
  fi
fi

chown root:root "$ETC"
chmod 755 "$ETC"
chown kafka:kafka "$ETC/server.properties" "$ADMIN_CFG"
chown -R kafka:kafka "$SECRETS" "$TLS" "$DATA" "/opt/kafka_2.13-$V"
chmod 600 "$ETC/server.properties" "$ADMIN_CFG" "$SECRETS"/* "$TLS"/*.p12
chmod 644 "$TLS/broker-cert.pem"

cat > /etc/systemd/system/kafka.service <<'EOF'
[Unit]
Description=Postman RTM demo Kafka broker (KRaft, SASL_SSL, single node)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=kafka
Group=kafka
Environment=KAFKA_HEAP_OPTS=-Xms1g -Xmx1g
ExecStart=/opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
Restart=on-failure
LimitNOFILE=100000

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable kafka >/dev/null 2>&1
systemctl restart kafka

ready=0
for _ in $(seq 1 90); do
  if (exec 3<>/dev/tcp/127.0.0.1/9095) 2>/dev/null; then ready=1; break; fi
  sleep 2
done
if [ "$ready" != 1 ]; then
  echo "Kafka did not open 127.0.0.1:9095" >&2
  echo "Inspect broker logs with credential redaction; raw logs are not printed here." >&2
  exit 1
fi
echo "Kafka listening on INTERNAL 127.0.0.1:9095"

if [ "$MODE" = install ]; then
  ADM=("$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9095 --command-config "$ADMIN_CFG")
  for t in ${TOPICS:-rtm-events}; do
    "${ADM[@]}" --create --if-not-exists --topic "$t" --partitions 6 --replication-factor 1
  done
  echo "Topics created"
fi

echo "Refresh/install complete for $PUBLIC_DNS"

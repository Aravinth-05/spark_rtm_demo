#!/usr/bin/env bash
# Install the Lakebase writer on the 05 broker machine and start it (systemd).
# Usage: ./install.sh        (idempotent; restarts the service)
set -euo pipefail
cd "$(dirname "$0")"

BROKER_DIR=../05-kafka-broker-serverless
DNS=$(grep PUBLIC_DNS "$BROKER_DIR/state.env" | cut -d= -f2)
KEY="$BROKER_DIR/.secrets/postman-rtm-broker-serverless-key.pem"
KNOWN="$BROKER_DIR/.secrets/known_hosts"
SSH="ssh -i $KEY -o UserKnownHostsFile=$KNOWN -o ConnectTimeout=5"
SCP="scp -i $KEY -o UserKnownHostsFile=$KNOWN -o ConnectTimeout=5"

# broker SCRAM password goes into the env file only on the remote box
ENV_FULL=$(mktemp)
cat .secrets/writer.env > "$ENV_FULL"
echo "KAFKA_SASL_PASSWORD=$(cat "$BROKER_DIR/.secrets/scram.pw")" >> "$ENV_FULL"
chmod 600 "$ENV_FULL"

echo "== copy writer + env to $DNS"
$SSH "ec2-user@$DNS" "mkdir -p /home/ec2-user/postman-writer"
$SCP writer.py "ec2-user@$DNS:/home/ec2-user/postman-writer/writer.py"
$SCP "$ENV_FULL" "ec2-user@$DNS:/home/ec2-user/postman-writer/writer.env"
rm -f "$ENV_FULL"
$SSH "ec2-user@$DNS" "chmod 600 /home/ec2-user/postman-writer/writer.env"

echo "== python deps"
$SSH "ec2-user@$DNS" "sudo dnf install -y -q python3-pip >/dev/null 2>&1 || true; pip3 install --user -q psycopg2-binary kafka-python 2>&1 | tail -1"

echo "== systemd unit + start"
$SSH "ec2-user@$DNS" "sudo bash -s" <<'REMOTE'
set -e
cat > /etc/systemd/system/postman-writer.service <<'UNIT'
[Unit]
Description=Postman RTM demo - Lakebase writer (serverless leg)
After=network-online.target

[Service]
Type=simple
User=ec2-user
EnvironmentFile=/home/ec2-user/postman-writer/writer.env
ExecStart=/usr/bin/python3 /home/ec2-user/postman-writer/writer.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable postman-writer
systemctl restart postman-writer     # plain 'enable --now' does NOT restart a running service
REMOTE

sleep 3
echo "== status"
$SSH "ec2-user@$DNS" "systemctl is-active postman-writer && sudo journalctl -u postman-writer -n 5 --no-pager | tail -5"

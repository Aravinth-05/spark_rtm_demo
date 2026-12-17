#!/usr/bin/env bash
# Start a stopped broker. The public DNS changes on every stop/start, so this also
# re-issues the TLS certificate for the new address and rewrites the client env.
set -euo pipefail
cd "$(dirname "$0")"

# ---- settings (must match create.sh) ----
PROFILE=aws-sandbox-field-eng_databricks-sandbox-admin
REGION=us-west-2
KEY_NAME=postman-rtm-broker-key
KAFKA_VERSION=4.4.0

. ./state.env

SECRETS=.secrets
awsx() { aws --profile "$PROFILE" --region "$REGION" "$@"; }
save() { grep -v "^$1=" state.env > state.env.tmp 2>/dev/null || true; echo "$1=$2" >> state.env.tmp; mv state.env.tmp state.env; }
ssh_opts() { echo "-i $SECRETS/$KEY_NAME.pem -o UserKnownHostsFile=$SECRETS/known_hosts -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5"; }

echo "== starting $INSTANCE_ID"
awsx ec2 start-instances --instance-ids "$INSTANCE_ID" >/dev/null
awsx ec2 wait instance-running --instance-ids "$INSTANCE_ID"

DNS=""
for _ in $(seq 1 30); do
  DNS="$(awsx ec2 describe-instances --instance-ids "$INSTANCE_ID" --query 'Reservations[0].Instances[0].PublicDnsName' --output text)"
  [ -n "$DNS" ] && [ "$DNS" != "None" ] && break
  sleep 3
done
save PUBLIC_DNS "$DNS"
echo "   running, public DNS $DNS"

echo "== wait for SSH"
for _ in $(seq 1 60); do
  ssh $(ssh_opts) "ec2-user@$DNS" true >/dev/null 2>&1 && break
  sleep 5
done

echo "== re-issue certificate for the new address and restart Kafka"
scp $(ssh_opts) "setup-kafka.sh" "ec2-user@$DNS:/tmp/postman-rtm-setup.sh" >/dev/null
ssh $(ssh_opts) "ec2-user@$DNS" "sudo bash /tmp/postman-rtm-setup.sh refresh $DNS $KAFKA_VERSION"
ssh $(ssh_opts) "ec2-user@$DNS" "rm -f /tmp/postman-rtm-setup.sh"

echo "== refresh local client env"
scp $(ssh_opts) "ec2-user@$DNS:/etc/kafka/tls/broker-cert.pem" "$SECRETS/broker-cert.pem" >/dev/null
sed -i '' "s|^BOOTSTRAP_SERVERS=.*|BOOTSTRAP_SERVERS=$DNS:9093|" "$SECRETS/kafka-client.env"
sed -i '' "s|^CA_CERT_FILE=.*|CA_CERT_FILE=$(cd "$SECRETS" && pwd)/broker-cert.pem|" "$SECRETS/kafka-client.env"

echo "== done. Broker at $DNS:9093"

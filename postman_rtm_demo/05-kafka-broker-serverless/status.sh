#!/usr/bin/env bash
# Is the broker up? Is port 9093 reachable from this laptop?
set -euo pipefail
cd "$(dirname "$0")"

# ---- settings (must match create.sh) ----
PROFILE=aws-sandbox-field-eng_databricks-sandbox-admin
REGION=us-west-2

. ./state.env

STATE=$(aws --profile "$PROFILE" --region "$REGION" ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].State.Name' --output text)
IP=$(aws --profile "$PROFILE" --region "$REGION" ec2 describe-instances \
  --instance-ids "$INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)

echo "instance: $INSTANCE_ID ($STATE)"
echo "address:  $IP"

if [ "$STATE" != "running" ]; then
  echo "broker is not running. ./start.sh to wake it (address + cert refresh)."
  exit 1
fi

if nc -z -w 5 "$IP" 9093 2>/dev/null; then
  echo "port 9093: reachable from this laptop"
else
  echo "port 9093: NOT reachable — if your IP changed, see README (add it to the SG)"
  exit 1
fi

if [ -f .secrets/kafka-client.env ]; then
  OLD=$(grep -o 'ec2-[0-9-]*\.[a-z0-9.-]*' .secrets/kafka-client.env | head -1 || true)
  if [ -n "${OLD:-}" ] && [ "$OLD" != "$PUBLIC_DNS" ]; then
    echo "warning: client env points at $OLD but current address is $PUBLIC_DNS — run ./start.sh to refresh"
  fi
fi

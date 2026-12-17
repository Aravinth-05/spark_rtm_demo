#!/usr/bin/env bash
# Delete everything create.sh made: instance (with its disk), security group, key pair.
# Irreversible — all Kafka data is lost. Run stop.sh first if you only want to pause.
set -euo pipefail
cd "$(dirname "$0")"

# ---- settings (must match create.sh) ----
PROFILE=aws-sandbox-field-eng_databricks-sandbox-admin
REGION=us-west-2
KEY_NAME=postman-rtm-broker-key

. ./state.env

awsx() { aws --profile "$PROFILE" --region "$REGION" "$@"; }

echo "This will DELETE instance $INSTANCE_ID (with its disk), SG $SG_ID, key $KEY_NAME."
read -r -p "Type yes to continue: " confirm
[ "$confirm" = "yes" ] || { echo "aborted"; exit 1; }

echo "== terminating $INSTANCE_ID"
awsx ec2 terminate-instances --instance-ids "$INSTANCE_ID" >/dev/null
awsx ec2 wait instance-terminated --instance-ids "$INSTANCE_ID"

echo "== deleting security group $SG_ID"
awsx ec2 delete-security-group --group-id "$SG_ID"

echo "== deleting key pair $KEY_NAME"
awsx ec2 delete-key-pair --key-name "$KEY_NAME"

rm -f state.env
rm -rf .secrets
echo "== done. All broker resources deleted. create.sh builds a fresh one."

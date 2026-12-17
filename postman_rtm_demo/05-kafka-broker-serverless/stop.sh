#!/usr/bin/env bash
# Stop the broker EC2. Compute billing stops; the disk (and all Kafka data) is kept.
set -euo pipefail
cd "$(dirname "$0")"

# ---- settings (must match create.sh) ----
PROFILE=aws-sandbox-field-eng_databricks-sandbox-admin
REGION=us-west-2

. ./state.env

aws --profile "$PROFILE" --region "$REGION" ec2 stop-instances --instance-ids "$INSTANCE_ID" >/dev/null
echo "stopping $INSTANCE_ID..."
aws --profile "$PROFILE" --region "$REGION" ec2 wait instance-stopped --instance-ids "$INSTANCE_ID"
echo "stopped. Disk kept (~\$2/mo). Data preserved. ./start.sh to resume."

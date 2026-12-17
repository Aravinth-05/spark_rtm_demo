#!/usr/bin/env bash
# One-shot build of the Postman RTM demo broker.
# Creates: key pair, security group, EC2 instance, Kafka install, topic rtm-events.
# Refuses to run if state.env exists (broker already created) — see stop.sh / start.sh.
set -euo pipefail
cd "$(dirname "$0")"

# ---- settings (edit here) ----
PROFILE=aws-sandbox-field-eng_databricks-sandbox-admin
REGION=us-west-2
AZ=us-west-2a
VPC_ID=vpc-03d93cab40957e28d
SUBNET_ID=subnet-0f8c08c13c40fe057
KEY_NAME=postman-rtm-broker-key
SG_NAME=postman-rtm-broker-sg
INSTANCE_NAME=postman-rtm-broker
INSTANCE_TYPE=t3.medium
VOLUME_GB=20
AMI_SSM_PARAM=/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64
KAFKA_VERSION=4.4.0
LAPTOP_CIDRS="75.125.238.145/32 75.125.238.241/32"
CLASSIC_NAT_CIDR=54.197.246.149/32
SERVERLESS_CIDRS="3.237.73.224/28 3.41.179.0/25 44.215.162.0/24 5.60.69.0/24 54.156.226.103/32"
TAG_PROJECT=postman-rtm-demo
TAG_OWNER=aravinth.kalaiselvan@databricks.com

STATE=state.env
SECRETS=.secrets
[ -f "$STATE" ] && { echo "state.env exists — broker already created. Use start.sh/stop.sh." >&2; exit 1; }

umask 077
mkdir -p "$SECRETS"
chmod 700 "$SECRETS"

awsx() { aws --profile "$PROFILE" --region "$REGION" "$@"; }
save() { grep -v "^$1=" "$STATE" > "$STATE.tmp" 2>/dev/null || true; echo "$1=$2" >> "$STATE.tmp"; mv "$STATE.tmp" "$STATE"; }
key_file() { echo "$SECRETS/$KEY_NAME.pem"; }
ssh_opts() { echo "-i $(key_file) -o UserKnownHostsFile=$SECRETS/known_hosts -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5"; }

TAGS="ResourceType=%s,Tags=[{Key=project,Value=$TAG_PROJECT},{Key=owner,Value=$TAG_OWNER}]"

echo "== 1. key pair $KEY_NAME"
awsx ec2 create-key-pair --key-name "$KEY_NAME" --key-type rsa --key-format pem \
  --tag-specifications "$(printf "$TAGS" key-pair)" \
  --query KeyMaterial --output text > "$(key_file).tmp"
mv "$(key_file).tmp" "$(key_file)"
chmod 600 "$(key_file)"
save KEY_NAME "$KEY_NAME"
echo "   saved to $(key_file)"

echo "== 2. security group $SG_NAME"
SG_ID="$(awsx ec2 create-security-group --group-name "$SG_NAME" \
  --description "postman-rtm broker: Kafka 9093 and SSH 22, scoped ingress" \
  --vpc-id "$VPC_ID" \
  --tag-specifications "$(printf "$TAGS" security-group)" \
  --query GroupId --output text)"
save SG_ID "$SG_ID"

# laptop: Kafka + SSH
L9093=""; L22=""
for c in $LAPTOP_CIDRS; do
  L9093="$L9093 {CidrIp=$c,Description=laptop-kafka},"
  L22="$L22 {CidrIp=$c,Description=laptop-ssh},"
done
awsx ec2 authorize-security-group-ingress --group-id "$SG_ID" --ip-permissions \
  "IpProtocol=tcp,FromPort=9093,ToPort=9093,IpRanges=[${L9093%,}]" \
  "IpProtocol=tcp,FromPort=22,ToPort=22,IpRanges=[${L22%,}]" >/dev/null
# classic compute NAT (fevm-aravinth-classic)
awsx ec2 authorize-security-group-ingress --group-id "$SG_ID" --ip-permissions \
  "IpProtocol=tcp,FromPort=9093,ToPort=9093,IpRanges=[{CidrIp=$CLASSIC_NAT_CIDR,Description=fevm-aravinth-classic-classic-nat}]" >/dev/null
# Databricks serverless egress us-east-1 (pipelines/apps)
RULES=""
for c in $SERVERLESS_CIDRS; do
  RULES="$RULES {CidrIp=$c,Description=databricks-serverless-us-east-1},"
done
awsx ec2 authorize-security-group-ingress --group-id "$SG_ID" --ip-permissions \
  "IpProtocol=tcp,FromPort=9093,ToPort=9093,IpRanges=[${RULES%,}]" >/dev/null
echo "   $SG_ID: 9093 open to laptop, classic NAT, serverless us-east-1; 22 open to laptop"

echo "== 3. latest Amazon Linux 2023 AMI"
AMI_ID="$(awsx ssm get-parameter --name "$AMI_SSM_PARAM" --query Parameter.Value --output text)"
save AMI_ID "$AMI_ID"
echo "   $AMI_ID"

echo "== 4. instance $INSTANCE_NAME ($INSTANCE_TYPE, $AZ, ${VOLUME_GB} GB gp3)"
INSTANCE_ID="$(awsx ec2 run-instances --image-id "$AMI_ID" --instance-type "$INSTANCE_TYPE" \
  --key-name "$KEY_NAME" --security-group-ids "$SG_ID" --subnet-id "$SUBNET_ID" \
  --associate-public-ip-address \
  --placement "AvailabilityZone=$AZ" \
  --block-device-mappings "DeviceName=/dev/xvda,Ebs={VolumeSize=$VOLUME_GB,VolumeType=gp3,DeleteOnTermination=true,Encrypted=true}" \
  --metadata-options "HttpTokens=required,HttpEndpoint=enabled" \
  --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$INSTANCE_NAME},{Key=project,Value=$TAG_PROJECT},{Key=owner,Value=$TAG_OWNER}]" \
    "ResourceType=volume,Tags=[{Key=project,Value=$TAG_PROJECT},{Key=owner,Value=$TAG_OWNER}]" \
  --query 'Instances[0].InstanceId' --output text)"
save INSTANCE_ID "$INSTANCE_ID"
echo "   $INSTANCE_ID"
awsx ec2 wait instance-running --instance-ids "$INSTANCE_ID"

DNS=""
for _ in $(seq 1 30); do
  DNS="$(awsx ec2 describe-instances --instance-ids "$INSTANCE_ID" --query 'Reservations[0].Instances[0].PublicDnsName' --output text)"
  [ -n "$DNS" ] && [ "$DNS" != "None" ] && break
  sleep 3
done
save PUBLIC_DNS "$DNS"
echo "   running, public DNS $DNS"

echo "== 5. wait for SSH"
for _ in $(seq 1 60); do
  ssh $(ssh_opts) "ec2-user@$DNS" true >/dev/null 2>&1 && break
  sleep 5
done
ssh $(ssh_opts) "ec2-user@$DNS" true >/dev/null

echo "== 6. generate Kafka admin password (64 hex, saved to $SECRETS only)"
openssl rand -hex 32 > "$SECRETS/scram.pw"
chmod 600 "$SECRETS/scram.pw"

echo "== 7. install and configure Kafka $KAFKA_VERSION"
scp $(ssh_opts) "$SECRETS/scram.pw" "ec2-user@$DNS:/tmp/postman-rtm-scram.pw" >/dev/null
scp $(ssh_opts) "setup-kafka.sh" "ec2-user@$DNS:/tmp/postman-rtm-setup.sh" >/dev/null
ssh $(ssh_opts) "ec2-user@$DNS" "sudo bash /tmp/postman-rtm-setup.sh install $DNS $KAFKA_VERSION"
ssh $(ssh_opts) "ec2-user@$DNS" "rm -f /tmp/postman-rtm-setup.sh"

echo "== 8. fetch broker certificate and write client env"
scp $(ssh_opts) "ec2-user@$DNS:/etc/kafka/tls/broker-cert.pem" "$SECRETS/broker-cert.pem" >/dev/null
chmod 644 "$SECRETS/broker-cert.pem"
cat > "$SECRETS/kafka-client.env" <<EOF
BOOTSTRAP_SERVERS=$DNS:9093
SASL_USERNAME=admin
SASL_PASSWORD=$(cat "$SECRETS/scram.pw")
CA_CERT_FILE=$(cd "$SECRETS" && pwd)/broker-cert.pem
EOF
chmod 600 "$SECRETS/kafka-client.env"
echo "   wrote $SECRETS/kafka-client.env"

echo "== done. Broker running at $DNS:9093 (topic rtm-events). Next: ./status.sh"

# 01 — Kafka broker

One EC2 machine running Kafka. Everything for it lives in this folder.

```
create.sh ──► EC2 (t3.medium) + Kafka 4.4 installed ──► topic "rtm-events"
start.sh  ──► wakes a stopped broker (refreshes address + certificate)
stop.sh   ──► stops the EC2 (compute free, disk kept, ~$2/mo)
status.sh ──► is it up? can we reach port 9093?
```

## Files

Only 4 action scripts + 1 payload. Settings live at the top of each script.

| File | What it does |
|---|---|
| `create.sh` | One-shot build: key pair → firewall (SG) → EC2 → Kafka install → client env |
| `start.sh` | Starts the EC2, re-issues the TLS cert for the NEW address, rewrites client env |
| `stop.sh` | Stops the EC2 (compute free, disk kept) |
| `teardown.sh` | Deletes everything (instance + disk, SG, key) — the "throw it away" button |
| `setup-kafka.sh` | The Kafka install itself. Not an action script — create.sh/start.sh upload it **to** the EC2 and run it there |

Written by create.sh at runtime: `state.env` (IDs of what it made) and `.secrets/` (SSH key, Kafka admin password, CA cert, `kafka-client.env`).

## Firewall rules (SG `postman-rtm-broker-sg`, port 9093 + 22)

- Your laptop /32 (Kafka + SSH)
- `54.197.246.149/32` — fevm-aravinth-classic classic-compute NAT
- us-east-1 Databricks serverless ranges (5 CIDRs) — for pipelines/apps later

If your laptop IP changes, add the new one:
```bash
aws ec2 authorize-security-group-ingress --group-id <SG_ID> --region us-west-2 \
  --profile aws-sandbox-field-eng_databricks-sandbox-admin \
  --ip-permissions "IpProtocol=tcp,FromPort=9093,ToPort=9093,IpRanges=[{CidrIp=<new-ip>/32,Description=laptop}]"
```

## Kafka layout on the machine

- Port **9093** — the only public listener (SASL_SSL + SCRAM-SHA-256)
- Port 9095 / 9094 — loopback only (admin + controller), never leave the machine
- One SCRAM user for now: `admin` (password in `.secrets/kafka-client.env`)
- Topic `rtm-events` (6 partitions) created at install

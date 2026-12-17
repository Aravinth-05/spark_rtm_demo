# 05 — Kafka broker for the serverless leg

A second, dedicated broker for the serverless demo path. Same scripts as
01-kafka-broker, different AWS resources and purpose:

```
01 broker (classic leg):   loadgen ──► rtm-events ──► classic RTM (03)
05 broker (this one):      serverless RTM (04) ──► rtm-events-serverless-clean ──► writer app (06, co-located)
```

Why separate: the 04 serverless pipeline's *source* stays the 01 broker (one
loadgen drives both legs for an apples-to-apples comparison), but its *sink*
and the writer's consumer live here — the writer app runs on this same
machine and consumes over loopback, the apple-runner topology.

## Differences from 01

| | 01-kafka-broker | 05 (this) |
|---|---|---|
| Topics | rtm-events, rtm-events-clean, rtm-events-serverless-clean (early validation) | rtm-events-serverless-clean |
| SG ingress | laptop + classic-compute NAT + serverless CIDRs | laptop + serverless CIDRs only |
| Resources | postman-rtm-broker-{key,sg,instance} | postman-rtm-broker-serverless-{key,sg,instance} |
| setup-kafka.sh | topic hardcoded | topic list via TOPICS env (default rtm-events) |

## Scripts

Same interface as 01: `create.sh`, `start.sh`, `stop.sh`, `status.sh`,
`teardown.sh`. State in `state.env`, credentials in `.secrets/`
(password, CA cert, `kafka-client.env`).

The Databricks side (04 pipeline) authenticates to this broker with the
`serverless_kafka_admin_password` / `serverless_broker_ca_pem` keys in the
`postman_rtm_demo` secret scope.

# 04 — RTM pipeline on serverless (SDP on RTM)

The serverless leg of the demo: one Spark Declarative Pipeline, serverless
compute, Real-Time Mode.

```
01 broker: rtm-events ──► SDP RTM flow (parse, dropDuplicates(event_id))
                       ──► 05 broker: rtm-events-serverless-clean
```

Kafka is the ONLY RTM sink in SDP — the Lakebase write happens in the
06-writer-app. Classic equivalent: 03-rtm-pipeline-classic. Source and sink
are different brokers (different SCRAM passwords + CA certs, wired per role in
the flow). The flow also forwards the source broker's append timestamp
(`src_append_ms`) so the writer can report pure pipeline latency
(01-append → 05-append) — the app's "RTM p50/p95" tile.

## Deploy and run

```bash
databricks bundle deploy --target dev
databricks pipelines start-update <pipeline-id> --profile fevm-aravinth-classic
```

(Pipeline id: `databricks bundle summary --target dev` — currently
`73a6d514-7683-485a-b11d-a1012c0eb7ce`.)

## Differences from the classic leg (03)

| | 03 classic | 04 serverless (this) |
|---|---|---|
| Compute | fixed classic cluster (c7i) | serverless, managed |
| Dedup op | dropDuplicatesWithinWatermark (10 s watermark) | dropDuplicates(event_id) — SDP-RTM does not support the watermark variant; state never evicts, so do a full-refresh update after heavy demo days |
| Sink | native Lakebase sink (one hop) | Kafka clean topic; writer service lands it (two hops) |
| CA cert | file in UC volume | PEM inline via `kafka.ssl.truststore.certificates` (serverless can't read volume files) |

## Gotchas encoded here

- **No `mode: development` on the bundle target** — DAB development mode drops
  `continuous: true` and the pipeline loops empty updates doing nothing.
- `serverless: true, continuous: true, channel: PREVIEW` + pipeline conf
  `spark.databricks.streaming.realTimeMode.enabled` + per-flow
  `pipelines.trigger: RealTime` are ALL required for RTM.
- One real-time flow per pipeline.
- `shuffle.partitions: 6` matches the 6-partition topics (slot math).

## Verified (2026-12-17)

- Every run reconciles `count = count(distinct event_id)` in Lakebase — 0 leaks
- **Pure pipeline latency (01-append → 05-append): p50 ~90-145 ms** — the
  engine's own number; remaining leg latency is transport + writer dwell
- Steady e2e p50 ~370-440 ms (includes the writer hop; see 06 README)

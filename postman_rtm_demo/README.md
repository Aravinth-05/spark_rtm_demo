# Real-Time Mode (RTM) on Databricks — working demo

An end-to-end, measured demo of **Spark Real-Time Mode** for a Postman-style
event pipeline: deduplicate a live event stream (first-wins on `event_id`)
and land it in **Lakebase** (Databricks' managed Postgres) with sub-second
end-to-end latency — built **two ways**, side by side, so the trade-offs are
visible in one screen.

```
                        ┌─────────────────────────────────────────────────────┐
 producer app ──► Kafka │  CLASSIC leg:  RTM on classic compute               │
 (02, choose rate,      │    dedup (watermark) ──► native Lakebase sink       │
  volume, duplicates)   │                          (one hop)                  │
                        │                                                     │
                        │  SERVERLESS leg: Spark Declarative Pipelines (SDP)  │
                        │    on RTM, serverless ──► dedup ──► clean Kafka     │
                        │    topic ──► writer app ──► Lakebase (two hops)     │
                        └─────────────────────────────────────────────────────┘
```

One producer drives both legs from the same topic; the app shows both panels
live — rows landed, lag, freshness, ingest rate, and **per-event latency
percentiles (p50 / p90 / p95)** measured Postgres-side, plus each leg's
hop-level breakdown (classic: sink flush; serverless: pipeline-only RTM time
and the writer hop split into fetch + dwell + write).

## Measured results (this repo, 300–500 events/s, 20% duplicates)

| | Classic RTM | Serverless RTM |
|---|---|---|
| e2e latency p50 | **~160-200 ms** | **~390-440 ms** |
| e2e latency p95 | ~250-290 ms | ~530-690 ms |
| Engine-only latency | processing ≈ ~160 ms | RTM pipeline ≈ **90-145 ms** |
| Duplicates leaked | 0 | 0 |
| First-row after idle (slow start) | ~1.9-2.1 s | ~3.9-4.5 s |

Both legs' *engines* sit in the same ~100-200 ms band. The visible gap is
plumbing, not the engine: the serverless path has one extra hop and, in this
demo, brokers run in us-west-2 while compute runs in us-east-1 (the serverless
leg crosses regions 4×, classic 2×). In a same-region setup the transport
terms shrink to near zero. See `SLOW_START.md` for the startup/ramp analysis
(including the Flink comparison) and `COST_ANALYSIS.md` for the cost model.

## What's in here

| Folder | Component |
|---|---|
| `01-kafka-broker/` | EC2 + Kafka for the shared input topic (`rtm-events`) — create/start/stop/status scripts |
| `02-app/` | Databricks App: load generator **+ live latency monitor** (the demo's front page) |
| `03-rtm-pipeline-classic/` | Classic-compute RTM stream: Kafka → `dropDuplicatesWithinWatermark` → **native Lakebase sink** |
| `04-rtm-pipeline-serverless/` | Serverless **SDP-on-RTM** flow: Kafka → `dropDuplicates` → clean topic |
| `05-kafka-broker-serverless/` | Dedicated broker hosting the serverless leg's clean topic |
| `06-writer-app/` | Databricks App: Kafka → Lakebase batched writer (single-statement upsert, per-batch latency metrics) |
| `07-lakebase-serverless/` | Lakebase tables, writer role, and ACL notes for the serverless leg |
| `slow-start-test.sh` | Measures first-row time + ramp vs steady-state latency per leg |
| `SLOW_START.md` | Why the first ~1-2 s after idle is slower (RTM vs Flink framing) |
| `COST_ANALYSIS.md` | List prices per compute SKU (from `system.billing.list_prices`) with the query to reproduce them |

## Running it (for the team operating the demo)

1. Start the brokers: `01-kafka-broker/status.sh` (and `05-...` for the
   serverless broker) — `start.sh` if stopped
2. Classic stream: `03-rtm-pipeline-classic/run-interactive.sh` (or the
   `postman-rtm-classic` job)
3. Serverless flow: `databricks pipelines start-update <pipeline-id>`
   (id in `04-rtm-pipeline-serverless/README.md`)
4. Open the app (link in `02-app/README.md`), set **Total events** and
   **Events/second**, press **Start run** — both legs race live

Each folder's README covers its own deploy/config in detail.

## Notes for readers evaluating RTM

- **Classic vs serverless is a packaging choice, not a latency choice.**
  Classic supports `dropDuplicatesWithinWatermark` and a native Lakebase
  sink (one hop). SDP-on-RTM is fully managed (no cluster to run) but sinks
  only to Kafka and lacks the watermark dedup variant — hence the writer hop.
- **Dedup is first-wins on `event_id`**; the app injects 20% duplicates on
  purpose and every run reconciles `count = count(distinct event_id)`.
- RTM is at-least-once at the sink boundary; both legs' writes are idempotent
  (upsert / `ON CONFLICT DO NOTHING` on the primary key), so replays are safe.

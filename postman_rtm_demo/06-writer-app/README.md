# 06 — Lakebase writer app (serverless leg)

A Databricks App (us-east-1, same region as Lakebase) that consumes the
serverless RTM output from the 05 broker and lands it in Lakebase.

```
rtm-events-serverless-clean (05 broker, Kafka fetch over WAN — pipelined, cheap)
   ──► ONE multi-row statement per batch (jsonb_to_recordset,
        ON CONFLICT (event_id) DO NOTHING — first wins, replay-safe)
   ──► Lakebase public.events_dedup_serverless
   ──► per-batch metrics → public.writer_metrics
```

Batching follows the proven config (batch 50 rows / 50 ms dwell): small
frequent batches keep latency low; one statement per batch keeps Postgres
commit cost at ~6-10 ms. Kafka offsets commit only after the DB commit
(at-least-once + idempotent insert = exactly-once effect).

## Deploy

```bash
databricks bundle deploy --target dev
databricks bundle run writer --target dev     # restarts the app
```

App URL: https://rtm-writer-aravinth-7474649352757042.aws.databricksapps.com
(small status page: batches, rows, last commit ms, Kafka lag)

## Files

| File | What it is |
|---|---|
| `src/app.py` | FastAPI app: background consumer thread + status page |
| `src/app.yaml` | command + env (broker address, topic, secret refs, Lakebase endpoint) |
| `src/requirements.txt` | fastapi, uvicorn, kafka-python, psycopg2-binary, databricks-sdk |
| `resources/writer.app.yml` | DAB app: 2 Kafka secrets + Lakebase postgres resource |
| `src/consumer.py` | v1 EC2 variant (kept for reference; not deployed) |

## Auth

- **Kafka**: the 05 broker's SCRAM password + CA cert, from secret scope
  `postman_rtm_demo` (keys `serverless_kafka_admin_password`,
  `serverless_broker_ca_pem`), attached as app secret resources
- **Lakebase**: the app's service principal mints a short-lived DB credential
  via the SDK (no stored password); the SP has INSERT/SELECT on
  `events_dedup_serverless` + INSERT on `writer_metrics`

## Metrics (per batch, in `public.writer_metrics`)

| Column | Meaning |
|---|---|
| `receive_to_commit_p50/p99_ms` | broker-append → DB commit (the "writer hop") |
| `fetch_p50_ms` | broker-append → writer received it (WAN fetch, upper bound) |
| `dwell_ms` | batch accumulation time |
| `commit_ms` | the Lakebase upsert itself |
| `rtm_p50/p90/p95_ms` | pure pipeline latency: 01-append → 05-append |
| `kafka_end_lag` | consumer lag at flush |

## History (why it's an app, not a broker-side service)

v1 ran as a systemd service on the us-west-2 broker: every batch paid ~140 ms
of cross-region commit RTT. Moving the writer into a Databricks App
(us-east-1, next to Lakebase) cut the write to ~6-10 ms; the fetch moves over
WAN instead, which Kafka pipelines far more cheaply than Postgres commits.

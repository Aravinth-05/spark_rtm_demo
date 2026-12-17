# 02 — Load generator + live classic-vs-serverless monitor

The demo's front page. A Databricks App (FastAPI, deployed as a DAB) that
produces events to the shared Kafka topic and watches BOTH legs land them in
Lakebase, live.

```
app UI ──► /api/start {total_events, eps, sessions, duplicate_factor}
        ──► producer thread ──► Kafka rtm-events (SASL_SSL, 01 broker)
        ──► monitor thread (every 2s) ──► Lakebase:
              public.events_dedup            (classic leg)
              public.events_dedup_serverless (serverless leg)
              public.rtm_metrics             (classic stream self-reported)
              public.writer_metrics          (serverless writer hop + RTM time)
```

## What the page shows

- **Run settings**: total events (up to 5M), events/second, sessions,
  duplicate factor (default 1-in-5 = 20% duplicates for the dedup demo)
- **Producer card**: produced (unique), produce rate, dupes filtered, errors
- **Two leg panels**, side by side, same tiles each:
  In Lakebase · Lag · Freshness · Ingest rate · hop tile · e2e p50 / p90 / p95
  - Classic hop tile: **Sink flush p50/p99** (native sink, stream-reported);
    the p50 tile also shows "processing ≈" (e2e minus flush)
  - Serverless hop tiles: **RTM p50/p95** (pure pipeline time, 01-append →
    05-append) and **Writer hop p50** with its live breakdown
    "fetch X + dwell Y + write Z ms"
- **Charts**: ingest rate per leg vs produce rate, lag per leg, freshness
  per leg — with proper axes
- **Drain banner**: when a run finishes, time from run start until each leg
  had every unique row

## Deploy

```bash
databricks bundle deploy --target dev
databricks bundle run loadgen --target dev
```

App URL: https://rtm-loadgen-aravinth-7474649352757042.aws.databricksapps.com
(user auth is on — sign in with a workspace account)

## Files

| File | What it is |
|---|---|
| `src/app.py` | FastAPI app: producer thread, monitor thread, HTML/CSS/JS page |
| `src/app.yaml` | command + env (broker address, LAKEBASE_ENDPOINT, secret refs) |
| `src/requirements.txt` | fastapi, uvicorn, kafka-python, psycopg2-binary, databricks-sdk |
| `resources/loadgen.app.yml` | DAB app: 2 Kafka secrets + the Lakebase postgres resource |
| `databricks.yml` | bundle, target dev on `fevm-aravinth-classic` |

## Auth

- **Kafka**: SCRAM password + CA cert from secret scope `postman_rtm_demo`
  (`kafka_admin_password`, `broker_ca_pem`) as app secret resources
- **Lakebase**: no stored password — the app's SP mints a short-lived DB
  credential via `WorkspaceClient().postgres.generate_database_credential`
  (cached 50 min). The SP has SELECT on the four tables above.

## Event contract

- 9 fields, canonical `event_id = run:session:type:object`, key `run:session`
- Every Nth send replays a recent event (the duplicates each leg must filter;
  every run reconciles `count = count(distinct event_id)` per leg)
- Pacing: 50 ms ticks with a credit accumulator; verified 48.7/50 and 495.6/500
  actual, 0 send errors, dupes exactly 20%

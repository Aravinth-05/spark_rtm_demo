# 03 — RTM pipeline on classic compute (direct Lakebase sink)

One Real-Time Mode stream on one classic cluster, straight into Lakebase:

```
rtm-events ──► parse ──► watermark 10s ──► dropDuplicatesWithinWatermark(event_id)
           ──► native Lakebase sink (format "postgresql", DBR 18.3+)
           ──► public.events_dedup in Lakebase project postman-rtm-demo
```

No clean-Kafka hop, no Delta table, no sync pipeline. The sink upserts
`ON CONFLICT (event_id)` — idempotent, which covers RTM's at-least-once
sink semantics (the same row may be written twice on restart; the final
state is the same).

## Deploy and run

Two ways to run the same `src/pipeline.py`:

**Interactive (testing / iterating):** an all-purpose cluster `postman-rtm-dev`
(2h auto-terminate) with the same RTM settings. The notebook is imported at
`/Workspace/Users/aravinth.kalaiselvan@databricks.com/postman_rtm_demo/pipeline`.
Run it from the UI, or from here:

```bash
./run-interactive.sh     # executes the notebook on postman-rtm-dev via the command API
```

`run-interactive.sh` runs the notebook via the command API. The cell always
`awaitTermination()`s — it must stay alive: when a cell finishes, the Python
metrics logger dies with it (the JVM stream survives, metrics stop).
**Lifecycle warning:** cancelling the command does NOT stop the stream. Never
start a second copy — concurrent streams on one checkpoint corrupted the v1
state store once already (now on `checkpoints/rtm_lakebase_v2`). To restart
cleanly: restart the cluster (kills everything), then run once.

**Job (steady state / demo):**

```bash
databricks bundle deploy --target dev
databricks bundle run rtm_classic --target dev     # streaming job — runs forever, cancel to stop
```

## Verified (2026-12-17)

- Every run reconciles `count = count(distinct event_id)` — zero dup leaks
- **Steady-state e2e p50 ~160-200 ms, p95 ~250-290 ms** (event → Lakebase)
- Sink flush (the Lakebase write itself, stream-reported): **p50 ~13-20 ms**
- First row after idle ~1.9-2.1 s, decaying to steady within ~200 events
  (see ../SLOW_START.md)
- Stream metrics land in `public.rtm_metrics` every 15 s (batch, input rate,
  flush percentiles, offsets-behind, dedup state rows)

## Files

| File | What it is |
|---|---|
| `src/pipeline.py` | The RTM stream + a logger thread writing stream metrics to `public.rtm_metrics` every 15 s. Always awaits termination |
| `resources/rtm_classic.job.yml` | Job + fixed classic cluster definition (DAB) |
| `run-interactive.sh` | Runs the notebook on interactive cluster `postman-rtm-dev` (command execution API) |
| `databricks.yml` | Bundle, target dev on `fevm-aravinth-classic` |

## Cluster (RTM requirements)

| Setting | Value | Why |
|---|---|---|
| DBR | 18.x-scala2.13 (needs ≥ 18.3 for the native sink) | RTM 16.4+; native sink 18.3+ |
| `runtime_engine` | STANDARD (Photon OFF) | Photon is incompatible with RTM |
| `num_workers` | 1 × c7i.4xlarge (16 vCPU), driver c7i.2xlarge | fixed size; slots = 6 (Kafka partitions) + 6 (dedup shuffle); c7i = cheapest fit (Graviton is blocked on this workspace) |
| `availability` | ON_DEMAND | no spot for streaming |
| `data_security_mode` | SINGLE_USER | Dedicated access mode for RTM |
| `spark.databricks.streaming.realTimeMode.enabled` | true | enables RTM |
| `spark.sql.shuffle.partitions` | 6 | matches the 6-partition topic |

## Kafka access

Same broker as 01/02 (SASL_SSL :9093). The notebook reads the SCRAM password
from secret scope `postman_rtm_demo` and the CA cert from UC volume
`aravinth_classic_catalog.postman_rtm.certs/broker-cert.pem`. The broker SG
already allows the fevm-aravinth-classic classic-compute NAT.

## Lakebase

- Project `postman-rtm-demo`, branch `production`, endpoint `primary`
  (RW, autoscaling, us-east-1)
- Sink address in the job: `endpoint = postman-rtm-demo.production`,
  `dbtable = public.events_dedup` (auto-selects the single RW endpoint)
- Auth is workspace-managed (query runner identity) — no passwords in the job
- Target table created once, up front:

```sql
CREATE TABLE public.events_dedup (
    schema_version INT, run_id TEXT, player_id TEXT, session_id TEXT,
    event_id TEXT PRIMARY KEY, event_type TEXT, object_id TEXT,
    player_seq BIGINT, client_ts TEXT, event_time TIMESTAMPTZ
);
```

## Verify

1. Start a run in the app (02) and watch the classic panel live.
2. In Lakebase: `SELECT count(*), count(distinct event_id) FROM
   public.events_dedup WHERE run_id = '...'` — equal counts = dedup worked.
3. `SELECT batch, input_rps, flush_p50_ms FROM public.rtm_metrics ORDER BY ts
   DESC LIMIT 5` — the stream's own view of its Lakebase write latency.

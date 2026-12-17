"""Postman RTM demo — Lakebase writer app (serverless leg), v2.

Runs as a Databricks App in us-east-1 — same region as Lakebase, so the per-
batch commit costs ~10 ms instead of ~140 ms of cross-region RTTs (v1 ran on
the us-west-2 broker; see README). Consumes rtm-events-serverless-clean from
the 05 broker (Kafka fetch over WAN is pipelined and cheap) and lands rows in
Lakebase with ONE multi-row statement per batch (jsonb_to_recordset), metrics
insert in the same transaction. Kafka offsets commit only after the DB commit.

Lakebase auth: the app's SP mints a short-lived DB credential via the SDK
(same pattern as 02-app). Kafka auth: SCRAM via the serverless broker's
secrets (05), attached as app secret resources.
"""
import json
import os
import tempfile
import threading
import time

import psycopg2
from databricks.sdk import WorkspaceClient
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from kafka import KafkaConsumer

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ.get("KAFKA_TOPIC", "rtm-events-serverless-clean")
GROUP = os.environ.get("KAFKA_GROUP", "postman-writer-serverless-app")
BATCH_MAX_ROWS = int(os.environ.get("BATCH_MAX_ROWS", "50"))
BATCH_MAX_MS = int(os.environ.get("BATCH_MAX_MS", "50"))
LEG = "serverless"

_CA_FILE = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False)
_CA_FILE.write(os.environ["KAFKA_CA_PEM"])
_CA_FILE.close()

app = FastAPI(title="Postman RTM writer")

UPSERT_SQL = """
INSERT INTO public.events_dedup_serverless
  (schema_version, run_id, player_id, session_id, event_id,
   event_type, object_id, player_seq, client_ts, event_time)
SELECT schema_version, run_id, player_id, session_id, event_id,
       event_type, object_id, player_seq, client_ts, event_time::timestamptz
FROM jsonb_to_recordset(%s::jsonb) AS x(
  schema_version int, run_id text, player_id text, session_id text,
  event_id text, event_type text, object_id text, player_seq bigint,
  client_ts text, event_time text)
ON CONFLICT (event_id) DO NOTHING
"""

METRICS_SQL = """
INSERT INTO public.writer_metrics
  (leg, rows, receive_to_commit_p50_ms, receive_to_commit_p99_ms, kafka_end_lag,
   fetch_p50_ms, dwell_ms, commit_ms, rtm_p50_ms, rtm_p90_ms, rtm_p95_ms)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

# --- Lakebase auth (app SP mints credentials; same pattern as 02-app) -------
_W = WorkspaceClient()
_LB_ENDPOINT = os.environ.get(
    "LAKEBASE_ENDPOINT",
    "projects/postman-rtm-demo/branches/production/endpoints/primary")
_token_cache = {"token": None, "at": 0.0}


def _lb_token() -> str:
    if time.time() - _token_cache["at"] > 3000 or not _token_cache["token"]:
        cred = _W.postgres.generate_database_credential(endpoint=_LB_ENDPOINT)
        _token_cache["token"] = cred.token
        _token_cache["at"] = time.time()
    return _token_cache["token"]


def pg_conn():
    return psycopg2.connect(
        host=os.environ["PGHOST"], dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"], password=_lb_token(),
        port=os.environ.get("PGPORT", "5432"), sslmode="require", connect_timeout=10)


def pct(vals, q):
    if not vals:
        return None
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(q * len(vals)))]


STATS = {"batches": 0, "rows": 0, "last_commit_ms": None, "kafka_lag": None,
         "last_error": None, "started_at": time.time(), "state": "starting"}


def writer_loop():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BOOTSTRAP],
        group_id=GROUP,
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_plain_username=os.environ["KAFKA_SASL_USERNAME"],
        sasl_plain_password=os.environ["KAFKA_SASL_PASSWORD"],
        ssl_cafile=_CA_FILE.name,
        auto_offset_reset="latest",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=100,
        fetch_max_wait_ms=50,        # latency-first: default 500ms stalls batches
        fetch_min_bytes=1,
    )
    db = pg_conn()
    STATS["state"] = "running"
    buf, t0, marks = [], time.monotonic(), []
    while True:
        try:
            for msg in consumer:
                # broker ts, receive time, source-append ms (for pure RTM latency)
                marks.append((msg.timestamp, time.time(), msg.value.get("src_append_ms")))
                buf.append(msg.value)
                if len(buf) >= BATCH_MAX_ROWS or (time.monotonic() - t0) * 1000 >= BATCH_MAX_MS:
                    break
            now = time.monotonic()
            if buf and (len(buf) >= BATCH_MAX_ROWS or (now - t0) * 1000 >= BATCH_MAX_MS):
                t_start = time.monotonic()
                now_ms = time.time() * 1000
                # decomposition: broker-append -> receive (fetch), receive -> flush (dwell),
                # flush -> commit done (commit)
                lat = [now_ms - m for m, _, _ in marks]
                fetch_lat = [(r - m / 1000) * 1000 for m, r, _ in marks]
                # pure RTM pipeline time: clean-topic append (05) minus source append (01)
                rtm_lat = [m - s for m, _, s in marks if isinstance(s, (int, float))]
                dwell_ms = (time.time() - marks[0][1]) * 1000
                with db.cursor() as cur:
                    # one statement for the whole batch
                    t_up = time.monotonic()
                    cur.execute(UPSERT_SQL, (json.dumps(buf, separators=(",", ":")),))
                    upsert_ms = (time.monotonic() - t_up) * 1000
                    cur.execute(METRICS_SQL, (LEG, len(buf), pct(lat, 0.5), pct(lat, 0.99),
                                              STATS["kafka_lag"],
                                              pct(fetch_lat, 0.5), round(dwell_ms, 1),
                                              round(upsert_ms, 1),
                                              pct(rtm_lat, 0.5) if rtm_lat else None,
                                              pct(rtm_lat, 0.9) if rtm_lat else None,
                                              pct(rtm_lat, 0.95) if rtm_lat else None))
                db.commit()
                consumer.commit()
                STATS["batches"] += 1
                STATS["rows"] += len(buf)
                STATS["last_commit_ms"] = round((time.monotonic() - t_start) * 1000, 1)
                # lag probe: WAN RPCs, so amortize — every 30th batch only
                if STATS["batches"] % 30 == 0:
                    try:
                        ends = consumer.end_offsets(list(consumer.assignment()))
                        STATS["kafka_lag"] = sum(max(0, e - consumer.position(tp))
                                                 for tp, e in ends.items())
                    except Exception:
                        pass
                STATS["last_error"] = None
                buf, marks = [], []
                t0 = time.monotonic()
        except Exception as e:
            STATS["last_error"] = str(e)[:300]
            try:
                db.close()
            except Exception:
                pass
            time.sleep(2)
            db = pg_conn()
            buf, marks = [], []
            t0 = time.monotonic()


threading.Thread(target=writer_loop, daemon=True).start()

PAGE = """<!doctype html><html><head><title>RTM writer</title>
<meta http-equiv="refresh" content="3"><style>
body{font-family:system-ui;max-width:520px;margin:40px auto;color:#1C2B22}
h1{font-size:18px;color:#14532D}.row{display:flex;justify-content:space-between;
padding:10px 0;border-bottom:1px solid #E4EAE5;font-size:14px}
.k{color:#5B6B60}.v{font-weight:700;font-variant-numeric:tabular-nums}
.err{color:#C2410C;font-size:12px;margin-top:14px}
</style></head><body>
<h1>Serverless-leg writer &rarr; Lakebase</h1>
<div class="row"><span class="k">state</span><span class="v">%STATE%</span></div>
<div class="row"><span class="k">batches committed</span><span class="v">%BATCHES%</span></div>
<div class="row"><span class="k">rows committed</span><span class="v">%ROWS%</span></div>
<div class="row"><span class="k">last batch commit</span><span class="v">%COMMIT% ms</span></div>
<div class="row"><span class="k">kafka end lag</span><span class="v">%LAG%</span></div>
<div class="err">%ERR%</div>
</body></html>"""


@app.get("/", response_class=HTMLResponse)
def page():
    return (PAGE
            .replace("%STATE%", STATS["state"])
            .replace("%BATCHES%", str(STATS["batches"]))
            .replace("%ROWS%", f"{STATS['rows']:,}")
            .replace("%COMMIT%", str(STATS["last_commit_ms"]))
            .replace("%LAG%", str(STATS["kafka_lag"]))
            .replace("%ERR%", STATS["last_error"] or ""))


@app.get("/api/status")
def status():
    return STATS

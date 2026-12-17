# Databricks notebook source
# Postman RTM demo — classic-compute pipeline, direct Lakebase sink
#
# One Real-Time Mode stream:
#
#   Kafka rtm-events
#     -> parse + event_time from client_ts
#     -> watermark(10s) + dropDuplicatesWithinWatermark(event_id)
#     -> native Lakebase sink (format "postgresql", DBR 18.3+)
#        upsert into public.events_dedup ON CONFLICT (event_id)
#
# No clean-Kafka hop, no Delta table, no synced-table pipeline: the RTM
# stream writes straight into Lakebase Postgres. Upsert is idempotent, which
# covers RTM's at-least-once sink semantics.

from pyspark.sql import functions as F
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField,
                               StructType)
import json
import threading
import time

# ---- parameters ----------------------------------------------------------
def w(name, default):
    dbutils.widgets.text(name, default)
    return dbutils.widgets.get(name)

BOOTSTRAP    = w("bootstrap_servers", "ec2-44-250-168-56.us-west-2.compute.amazonaws.com:9093")
TOPIC_IN     = w("topic_in", "rtm-events")
CKPT_ROOT    = w("checkpoint_root", "/Volumes/aravinth_classic_catalog/postman_rtm/checkpoints")
TRUSTSTORE   = w("truststore", "/Volumes/aravinth_classic_catalog/postman_rtm/certs/broker-cert.pem")
SECRET_SCOPE = w("secret_scope", "postman_rtm_demo")
SECRET_KEY   = w("secret_key", "kafka_admin_password")
LB_ENDPOINT  = w("lakebase_endpoint", "postman-rtm-demo.production")
LB_TABLE     = w("lakebase_table", "public.events_dedup")

KAFKA_PW = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)

# Databricks shades the Kafka client — the LoginModule class needs the
# kafkashaded. prefix or the connector throws "No LoginModule found".
JAAS = ('kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required '
        f'username="admin" password="{KAFKA_PW}";')

EVENT_SCHEMA = StructType([
    StructField("schema_version", IntegerType()),
    StructField("run_id",         StringType()),
    StructField("player_id",      StringType()),
    StructField("session_id",     StringType()),
    StructField("event_id",       StringType()),
    StructField("event_type",     StringType()),
    StructField("object_id",      StringType()),
    StructField("player_seq",     LongType()),
    StructField("client_ts",      StringType()),   # epoch millis as string
])

deduped = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC_IN)
    .option("startingOffsets", "latest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
    .option("kafka.sasl.jaas.config", JAAS)
    .option("kafka.ssl.truststore.location", TRUSTSTORE)
    .option("kafka.ssl.truststore.type", "PEM")
    .option("kafka.fetch.max.wait.ms", "50")   # low-latency reads (default 500 ms)
    .load()
    .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("d"))
    .select("d.*")
    .withColumn("event_time", (F.col("client_ts").cast("double") / 1000).cast("timestamp"))
    .withWatermark("event_time", "10 seconds")
    .dropDuplicatesWithinWatermark(["event_id"])   # one shuffle stage, RTM-supported
)

# Native Lakebase sink: workspace-managed auth, upserts via the table's
# PRIMARY KEY (event_id), batchinterval kept low for demo latency.
rtm_query = (deduped
    .writeStream
    .format("postgresql")
    .outputMode("update")                    # RTM requires update mode
    .option("endpoint", LB_ENDPOINT)         # project.branch -> primary RW endpoint
    .option("dbtable", LB_TABLE)
    .option("batchinterval", "100 milliseconds")
    .option("checkpointLocation", f"{CKPT_ROOT}/rtm_lakebase_v2")   # v1 corrupted 2026-12-17 by zombie concurrent streams
    .trigger(realTime="1 minute")            # RTM long-batch interval (1 min for demo metrics)
    .start()
)

# ---- demo observability: print + persist RTM latency metrics every 15 s ----
# Rows go to public.rtm_metrics in Lakebase so the 02-app can show RTM-side
# latency tiles. psycopg2 is driver-only here (the sink itself is native).
import subprocess, sys
# psycopg2 for the metrics insert (driver only). No SDK dependency: the SDK
# bundled with DBR 18 is 0.67 and has no w.postgres module — instead we call
# POST /api/2.0/postgres/credentials directly with the bundled Config's auth.
_r = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--user",
                     "psycopg2-binary"],
                    check=False, capture_output=True, text=True)
if _r.returncode != 0:
    print("[deps] pip install failed:", _r.stdout[-500:], _r.stderr[-500:], flush=True)
import site
site.addsitedir(site.getusersitepackages())

import urllib.request

_LB_PG_HOST = w("lakebase_pg_host", "ep-winter-mud-d2jy4f8c.database.us-east-1.cloud.databricks.com")
_LB_EP_PATH = w("lakebase_endpoint_path",
                "projects/postman-rtm-demo/branches/production/endpoints/primary")
_LB_PG_USER = w("lakebase_pg_user", "aravinth.kalaiselvan@databricks.com")

_minted = {"token": None, "at": 0.0}

def _lb_token():
    if time.time() - _minted["at"] > 3000 or not _minted["token"]:
        from databricks.sdk.core import Config     # bundled 0.67 — auth only
        cfg = Config()
        req = urllib.request.Request(
            cfg.host.rstrip("/") + "/api/2.0/postgres/credentials",
            data=json.dumps({"endpoint": _LB_EP_PATH}).encode(),
            headers={"Content-Type": "application/json", **cfg.authenticate()},
            method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            _minted["token"] = json.loads(resp.read())["token"]
        _minted["at"] = time.time()
    return _minted["token"]

def _pg_conn():
    import psycopg2
    return psycopg2.connect(host=_LB_PG_HOST, dbname="databricks_postgres",
                            user=_LB_PG_USER, password=_lb_token(),
                            sslmode="require", connect_timeout=5)

def _metrics_insert(batch, progress):
    # This runtime has no progress["latencies"] — latency lives in
    # sink.metrics.flush_ms (JSON string of percentiles) and source metrics.
    def pctile(metrics, name, q):
        raw = (metrics or {}).get(name)
        if not raw:
            return None
        try:
            v = json.loads(raw).get(q)
            return v if isinstance(v, (int, float)) else None
        except (ValueError, TypeError):
            return None

    sink_m = (progress.get("sink") or {}).get("metrics") or {}
    src_m = ((progress.get("sources") or [{}])[0]).get("metrics") or {}
    state0 = ((progress.get("stateOperators") or [{}])[0]) or {}
    state_custom = state0.get("customMetrics") or {}
    try:
        conn = _pg_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO public.rtm_metrics "
                    "(batch, input_rps, flush_p50_ms, flush_p99_ms, get_conn_p99_ms, "
                    " offsets_behind, state_rows, dropped_dupes, raw) "
                    "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (batch, progress.get("inputRowsPerSecond"),
                     pctile(sink_m, "flush_ms", "P50"),
                     pctile(sink_m, "flush_ms", "P99"),
                     pctile(sink_m, "get_connection_ms", "P99"),
                     float(src_m.get("avgOffsetsBehindLatest") or 0),
                     state0.get("numRowsTotal"),
                     state_custom.get("numDroppedDuplicateRows"),
                     json.dumps(sink_m, default=str)[:1900]))
            conn.commit()
        finally:
            conn.close()
    except Exception as e:
        print(f"[rtm_metrics] insert failed (stream unaffected): {e}", flush=True)

def progress_logger():
    while True:
        time.sleep(15)
        p = rtm_query.lastProgress
        if not p:
            continue
        sink_m = (p.get("sink") or {}).get("metrics") or {}
        flush = sink_m.get("flush_ms")
        print(f"[rtm_dedup] batch={p.get('batchId')} "
              f"in={p.get('inputRowsPerSecond')} r/s flush_ms={flush}", flush=True)
        _metrics_insert(p.get("batchId"), p)

threading.Thread(target=progress_logger, daemon=True).start()

print("stream started:", json.dumps({"rtm_dedup_lakebase": rtm_query.id}),
      "| spark", spark.version, flush=True)

# Always await: the cell must stay alive — when a notebook cell finishes, the
# progress-logger thread dies with it (the JVM stream itself survives, but its
# metrics stop). Cancelling the cell is also how you stop the stream.
rtm_query.awaitTermination()

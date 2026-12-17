#!/usr/bin/env python3
"""Postman RTM demo — Lakebase writer for the serverless leg (06).

Runs ON the 05 broker machine. Consumes rtm-events-serverless-clean over the
loopback INTERNAL listener and lands rows in Lakebase with batched multi-row
upserts. Kafka offsets are committed only after the DB commit (at-least-once;
the ON CONFLICT upsert on event_id makes re-delivery idempotent).

Pattern adapted from rt-apple-runner's batched writer: the cap is statements
per record, not transactions — so one multi-row INSERT per batch via
execute_values, plus one metrics row per batch into writer_metrics.

Config via environment (see install.sh / writer.service):
  KAFKA_BOOTSTRAP      127.0.0.1:9095
  KAFKA_TOPIC          rtm-events-serverless-clean
  KAFKA_GROUP          postman-writer-serverless
  KAFKA_SASL_USER      admin
  KAFKA_SASL_PASSWORD  (broker SCRAM password)
  PGHOST, PGDATABASE, PGUSER, PGPASSWORD  (Lakebase writer role)
  BATCH_MAX_ROWS       500
  BATCH_MAX_MS         100
"""

import json
import os
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer, TopicPartition

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC = os.environ.get("KAFKA_TOPIC", "rtm-events-serverless-clean")
GROUP = os.environ.get("KAFKA_GROUP", "postman-writer-serverless")
BATCH_MAX_ROWS = int(os.environ.get("BATCH_MAX_ROWS", "500"))
BATCH_MAX_MS = int(os.environ.get("BATCH_MAX_MS", "100"))
LEG = os.environ.get("LEG", "serverless")

UPSERT_SQL = """
INSERT INTO public.events_dedup_serverless
  (schema_version, run_id, player_id, session_id, event_id,
   event_type, object_id, player_seq, client_ts, event_time)
VALUES %s
ON CONFLICT (event_id) DO UPDATE SET
  schema_version = EXCLUDED.schema_version,
  run_id = EXCLUDED.run_id,
  player_id = EXCLUDED.player_id,
  session_id = EXCLUDED.session_id,
  event_type = EXCLUDED.event_type,
  object_id = EXCLUDED.object_id,
  player_seq = EXCLUDED.player_seq,
  client_ts = EXCLUDED.client_ts,
  event_time = EXCLUDED.event_time
"""

METRICS_SQL = """
INSERT INTO public.writer_metrics
  (leg, rows, receive_to_commit_p50_ms, receive_to_commit_p99_ms, kafka_end_lag)
VALUES (%s, %s, %s, %s, %s)
"""


def pg_conn():
    return psycopg2.connect(
        host=os.environ["PGHOST"], dbname=os.environ.get("PGDATABASE", "databricks_postgres"),
        user=os.environ["PGUSER"], password=os.environ["PGPASSWORD"],
        port=os.environ.get("PGPORT", "5432"), sslmode="require", connect_timeout=10)


def to_row(ev):
    # event_time comes through as ISO (from the 04 flow); client_ts is epoch ms text
    et = ev.get("event_time")
    if not et:
        et = datetime.fromtimestamp(int(ev["client_ts"]) / 1000, tz=timezone.utc).isoformat()
    return (ev.get("schema_version"), ev.get("run_id"), ev.get("player_id"),
            ev.get("session_id"), ev.get("event_id"), ev.get("event_type"),
            ev.get("object_id"), ev.get("player_seq"), ev.get("client_ts"), et)


def pct(vals, q):
    if not vals:
        return None
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(q * len(vals)))]


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BOOTSTRAP],
        group_id=GROUP,
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_plain_username=os.environ["KAFKA_SASL_USER"],
        sasl_plain_password=os.environ["KAFKA_SASL_PASSWORD"],
        ssl_cafile=os.environ.get("KAFKA_CA_FILE", "/etc/kafka/tls/broker-cert.pem"),
        auto_offset_reset="latest",
        enable_auto_commit=False,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        consumer_timeout_ms=100,           # lets the time-based flush fire promptly
    )
    db = pg_conn()
    print(f"[writer] consuming {TOPIC} from {BOOTSTRAP} -> {os.environ['PGHOST']} "
          f"(batch {BATCH_MAX_ROWS} rows / {BATCH_MAX_MS} ms)", flush=True)

    buf, t0, recv_marks = [], time.monotonic(), []
    while True:
        try:
            for msg in consumer:
                recv_marks.append(msg.timestamp)   # broker log-append time (ms)
                buf.append(to_row(msg.value))
                # flush on row cap OR dwell since batch start — the dwell must be
                # checked inside the loop, otherwise a steady stream only flushes
                # when the (large) row cap fills
                if len(buf) >= BATCH_MAX_ROWS or (time.monotonic() - t0) * 1000 >= BATCH_MAX_MS:
                    break
            now = time.monotonic()
            if buf and (len(buf) >= BATCH_MAX_ROWS or (now - t0) * 1000 >= BATCH_MAX_MS):
                now_ms = time.time() * 1000
                lat = [now_ms - m for m in recv_marks]   # broker-append -> DB commit
                with db.cursor() as cur:
                    psycopg2.extras.execute_values(cur, UPSERT_SQL, buf, page_size=len(buf))
                    lag = 0
                    try:
                        ends = consumer.end_offsets(list(consumer.assignment()))
                        for tp, end in ends.items():
                            lag += max(0, end - consumer.position(tp))
                    except Exception:
                        pass
                    cur.execute(METRICS_SQL, (LEG, len(buf), pct(lat, 0.5), pct(lat, 0.99), lag))
                db.commit()
                consumer.commit()
                print(f"[writer] committed {len(buf)} rows "
                      f"(recv->commit p50 {pct(lat, 0.5):.0f} ms, lag {lag})", flush=True)
                buf, recv_marks = [], []
                t0 = time.monotonic()
        except Exception as e:
            print(f"[writer] error, reconnecting in 2 s: {e}", flush=True)
            try:
                db.close()
            except Exception:
                pass
            time.sleep(2)
            db = pg_conn()
            buf, recv_marks = [], []
            t0 = time.monotonic()


if __name__ == "__main__":
    main()

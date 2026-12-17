"""Postman RTM demo — load generator + live latency monitor (classic vs serverless).

One page: pick total events, events/sec, sessions, duplicate factor -> start.
A producer thread sends events to Kafka (rtm-events) until the total. A
monitor thread polls BOTH Lakebase tables every 2 s for this run_id:

  classic leg:    public.events_dedup            (native RTM sink, 03)
  serverless leg: public.events_dedup_serverless (04 flow -> 05 broker -> 06 writer)

plus the classic stream's own RTM metrics (public.rtm_metrics) and the
serverless writer's hop metrics (public.writer_metrics), so both legs' numbers
are on screen side by side.

Lakebase auth: mint a short-lived DB credential via the app SP (SDK).
Event contract: 9 fields, event_id = run:session:type:object, key = run:session.
Every duplicate_factor-th send replays a recent event.
"""
import json
import os
import random
import string
import tempfile
import threading
import time

import psycopg2
from databricks.sdk import WorkspaceClient
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from kafka import KafkaProducer
from pydantic import BaseModel, Field

BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ.get("KAFKA_TOPIC", "rtm-events")
SASL_USER = os.environ.get("KAFKA_SASL_USERNAME", "admin")

_CA_FILE = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False)
_CA_FILE.write(os.environ["KAFKA_CA_PEM"])
_CA_FILE.close()

app = FastAPI(title="Postman RTM loadgen")


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[BOOTSTRAP],
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_plain_username=SASL_USER,
        sasl_plain_password=os.environ["KAFKA_SASL_PASSWORD"],
        ssl_cafile=_CA_FILE.name,
        acks="all",
        linger_ms=50,
        batch_size=131072,
        max_in_flight_requests_per_connection=5,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode(),
    )


# --- Lakebase auth: mint a DB credential with the app's SP identity ---------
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


def _pg():
    return psycopg2.connect(
        host=os.environ["PGHOST"], dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"], password=_lb_token(),
        port=os.environ.get("PGPORT", "5432"), sslmode="require",
        connect_timeout=5)


def leg_stats(cur, run_id: str, table: str):
    """count, freshness, e2e p50/p95/p99 (last 5000 rows) for one leg's table."""
    cur.execute(
        f"SELECT count(*), extract(epoch from (now() - max(event_time)))::float "
        f"FROM public.{table} WHERE run_id = %s", (run_id,))
    n, age = cur.fetchone()
    p50 = p90 = p95 = p99 = None
    if n:
        cur.execute(
            f"SELECT percentile_cont(0.5)  WITHIN GROUP (ORDER BY lat),"
            f"       percentile_cont(0.90) WITHIN GROUP (ORDER BY lat),"
            f"       percentile_cont(0.95) WITHIN GROUP (ORDER BY lat),"
            f"       percentile_cont(0.99) WITHIN GROUP (ORDER BY lat) "
            f"FROM (SELECT extract(epoch from (ingested_at - event_time)) AS lat "
            f"      FROM public.{table} "
            f"      WHERE run_id = %s AND ingested_at IS NOT NULL "
            f"      ORDER BY ingested_at DESC LIMIT 5000) t", (run_id,))
        p50, p90, p95, p99 = cur.fetchone()
    return {"landed": n, "age_s": age, "p50_s": p50, "p90_s": p90,
            "p95_s": p95, "p99_s": p99}


def lakebase_poll(run_id: str):
    """One connection, all four reads: both legs + classic RTM + writer hop."""
    conn = _pg()
    try:
        with conn.cursor() as cur:
            classic = leg_stats(cur, run_id, "events_dedup")
            serverless = leg_stats(cur, run_id, "events_dedup_serverless")
            cur.execute(
                "SELECT flush_p50_ms, flush_p99_ms, dropped_dupes, "
                "extract(epoch from (now() - ts))::float "
                "FROM public.rtm_metrics WHERE flush_p50_ms IS NOT NULL "
                "ORDER BY ts DESC LIMIT 1")
            row = cur.fetchone()
            if row and row[3] is not None and row[3] < 90:
                classic["flush_p50_ms"], classic["flush_p99_ms"] = row[0], row[1]
                classic["dropped_dupes"] = row[2]
            cur.execute(
                "SELECT receive_to_commit_p50_ms, kafka_end_lag, "
                "fetch_p50_ms, dwell_ms, commit_ms, rtm_p50_ms, rtm_p90_ms, rtm_p95_ms, "
                "extract(epoch from (now() - ts))::float "
                "FROM public.writer_metrics WHERE leg = 'serverless' "
                "ORDER BY ts DESC LIMIT 1")
            row = cur.fetchone()
            if row and row[8] is not None and row[8] < 90:
                serverless["writer_p50_ms"], serverless["writer_lag"] = row[0], row[1]
                serverless["writer_fetch_ms"], serverless["writer_dwell_ms"], \
                    serverless["writer_commit_ms"] = row[2], row[3], row[4]
                serverless["rtm_p50_ms"], serverless["rtm_p90_ms"], \
                    serverless["rtm_p95_ms"] = row[5], row[6], row[7]
            return classic, serverless
    finally:
        conn.close()


class StartRequest(BaseModel):
    events_per_second: int = Field(ge=1, le=1000)
    sessions: int = Field(default=4, ge=1, le=30)
    duplicate_factor: int = Field(default=5, ge=1)
    total_events: int = Field(default=100000, ge=1000, le=5000000)


class LegView:
    def __init__(self):
        self.landed = 0
        self.age_s = None
        self.p50_s = self.p90_s = self.p95_s = self.p99_s = None
        self.rate = 0.0
        self.flush_p50_ms = self.flush_p99_ms = None   # classic: sink flush, stream-reported
        self.dropped_dupes = None                      # classic: dedup counter from state store
        self.writer_p50_ms = self.writer_lag = None    # serverless: writer hop
        self.writer_fetch_ms = self.writer_dwell_ms = self.writer_commit_ms = None
        self.rtm_p50_ms = self.rtm_p90_ms = self.rtm_p95_ms = None  # serverless: pipeline-only
        self.drained_at = None


class Job:
    """One producing thread + one monitor thread watching both legs."""

    def __init__(self, req: StartRequest):
        self.req = req
        self.run_id = "run" + time.strftime("%Y%m%d%H%M%S") + "".join(
            random.choices(string.hexdigits.lower()[:16], k=8))
        self.sessions = ["s" + "".join(random.choices(string.hexdigits.lower()[:16], k=24))
                         for _ in range(req.sessions)]
        self.stop_flag = threading.Event()
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.mon_thread = threading.Thread(target=self._monitor, daemon=True)
        self.sent = 0
        self.duplicates = 0
        self.errors = 0
        self.started_at = time.time()
        self.finished_sending_at = None
        self.classic = LegView()
        self.serverless = LegView()
        self.db_error = None
        self.series = []   # [{t, uniq, c_land, s_land, c_age, s_age, c_rate, s_rate}]

    def start(self):
        self.producer = make_producer()
        self.thread.start()
        self.mon_thread.start()

    def stop(self):
        self.stop_flag.set()
        self.thread.join(timeout=10)
        self.producer.close()

    def _event(self, session, seq):
        etype = "apple_collected" if seq % 2 == 0 else "hurdle_cleared"
        return {
            "schema_version": 1,
            "run_id": self.run_id,
            "player_id": "loadgen",
            "session_id": session,
            "event_id": f"{self.run_id}:{session}:{etype}:obj-{seq}",
            "event_type": etype,
            "object_id": f"obj-{seq}",
            "player_seq": seq,
            "client_ts": str(time.time_ns() // 1_000_000),
        }

    def _on_delivery_error(self, exc):
        self.errors += 1

    def _loop(self):
        recent = []
        seqs = {s: 0 for s in self.sessions}
        tick = 0.05
        credit = 0.0
        next_tick = time.monotonic()
        while not self.stop_flag.is_set() and self.sent < self.req.total_events:
            next_tick += tick
            credit += self.req.events_per_second * tick
            for _ in range(int(credit)):
                if self.stop_flag.is_set() or self.sent >= self.req.total_events:
                    break
                session = random.choice(self.sessions)
                if recent and self.req.duplicate_factor > 1 and self.sent % self.req.duplicate_factor == 0:
                    ev = random.choice(recent)
                    self.duplicates += 1
                else:
                    ev = self._event(session, seqs[session])
                    seqs[session] += 1
                    recent.append(ev)
                    if len(recent) > 200:
                        recent.pop(0)
                try:
                    f = self.producer.send(TOPIC, key=f"{ev['run_id']}:{ev['session_id']}", value=ev)
                    f.add_errback(self._on_delivery_error)
                    self.sent += 1
                except Exception:
                    self.errors += 1
            credit -= int(credit)
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
        self.producer.flush()
        self.finished_sending_at = time.time()

    def _monitor(self):
        prev = {"c": (0, time.time()), "s": (0, time.time())}
        while not self.stop_flag.is_set():
            time.sleep(2)
            try:
                c, s = lakebase_poll(self.run_id)
                now = time.time()
                for leg, view, key in ((c, self.classic, "c"), (s, self.serverless, "s")):
                    view.landed = leg["landed"]
                    view.age_s = leg["age_s"]
                    view.p50_s, view.p90_s, view.p95_s, view.p99_s = \
                        leg["p50_s"], leg["p90_s"], leg["p95_s"], leg["p99_s"]
                    view.flush_p50_ms = leg.get("flush_p50_ms")
                    view.flush_p99_ms = leg.get("flush_p99_ms")
                    view.dropped_dupes = leg.get("dropped_dupes")
                    view.writer_p50_ms = leg.get("writer_p50_ms")
                    view.writer_lag = leg.get("writer_lag")
                    view.writer_fetch_ms = leg.get("writer_fetch_ms")
                    view.writer_dwell_ms = leg.get("writer_dwell_ms")
                    view.writer_commit_ms = leg.get("writer_commit_ms")
                    view.rtm_p50_ms = leg.get("rtm_p50_ms")
                    view.rtm_p90_ms = leg.get("rtm_p90_ms")
                    view.rtm_p95_ms = leg.get("rtm_p95_ms")
                    pn, pt = prev[key]
                    view.rate = (view.landed - pn) / max(0.001, now - pt)
                    prev[key] = (view.landed, now)
                    expected = self.sent - self.duplicates
                    if (view.drained_at is None and self.finished_sending_at
                            and expected > 0 and view.landed >= expected):
                        view.drained_at = now
                self.db_error = None
            except Exception as e:
                self.db_error = str(e)[:200]
            self.series.append({
                "t": round(time.time() - self.started_at, 1),
                "uniq": self.sent - self.duplicates,
                "c_land": self.classic.landed, "s_land": self.serverless.landed,
                "c_age": self.classic.age_s, "s_age": self.serverless.age_s,
                "c_rate": round(self.classic.rate, 1), "s_rate": round(self.serverless.rate, 1),
            })
            both = self.classic.drained_at and self.serverless.drained_at
            if both and time.time() - max(self.classic.drained_at, self.serverless.drained_at) > 10:
                break

    def status(self):
        elapsed = max(0.001, time.time() - self.started_at)
        if self.thread.is_alive():
            state = "running"
        elif self.stop_flag.is_set():
            state = "stopped"
        elif self.classic.drained_at and self.serverless.drained_at:
            state = "done"
        else:
            state = "draining"
        def leg(v: LegView):
            return {
                "landed": v.landed, "lag": (self.sent - self.duplicates) - v.landed,
                "age_s": v.age_s, "p50_s": v.p50_s, "p90_s": v.p90_s,
                "p95_s": v.p95_s, "p99_s": v.p99_s,
                "rate": round(v.rate, 1),
                "flush_p50_ms": v.flush_p50_ms, "flush_p99_ms": v.flush_p99_ms,
                "dropped_dupes": v.dropped_dupes,
                "writer_p50_ms": v.writer_p50_ms, "writer_lag": v.writer_lag,
                "writer_fetch_ms": v.writer_fetch_ms, "writer_dwell_ms": v.writer_dwell_ms,
                "writer_commit_ms": v.writer_commit_ms,
                "rtm_p50_ms": v.rtm_p50_ms, "rtm_p90_ms": v.rtm_p90_ms, "rtm_p95_ms": v.rtm_p95_ms,
                "drain_s": (round(v.drained_at - self.started_at, 1) if v.drained_at else None),
            }
        return {
            "state": state,
            "run_id": self.run_id,
            "sessions": len(self.sessions),
            "target_eps": self.req.events_per_second,
            "total_events": self.req.total_events,
            "duplicate_factor": self.req.duplicate_factor,
            "sent": self.sent,
            "unique": self.sent - self.duplicates,
            "duplicates": self.duplicates,
            "errors": self.errors,
            "elapsed_s": round(elapsed, 1),
            "actual_eps": round(self.sent / elapsed, 1),
            "produce_s": (round(self.finished_sending_at - self.started_at, 1)
                          if self.finished_sending_at else None),
            "classic": leg(self.classic),
            "serverless": leg(self.serverless),
            "db_error": self.db_error,
            "series": self.series[-900:],
        }


JOB = None
LOCK = threading.Lock()

PAGE = """<!doctype html><html><head><title>Postman RTM demo</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
:root{
  --orange:#EA580C; --orange-dark:#C2410C; --orange-tint:#FFF3EB;
  --green:#16A34A; --green-dark:#14532D; --green-mid:#166534;
  --green-tint:#ECFDF3; --ink:#1C2B22; --muted:#5B6B60; --line:#E4EAE5;
  --blue:#1D4ED8; --blue-tint:#EFF6FF;
}
*{box-sizing:border-box}
body{font-family:system-ui,-apple-system,sans-serif;margin:0;min-height:100vh;color:var(--ink);
  background:
    radial-gradient(900px 300px at 85% -10%, #FDEEE3 0%, transparent 60%),
    radial-gradient(700px 300px at -10% 110%, #E9F7EE 0%, transparent 55%),
    #FFFFFF;}
.wrap{max-width:1100px;margin:0 auto;padding:36px 20px 60px}
header{display:flex;align-items:center;gap:14px;margin-bottom:24px}
.mark{width:40px;height:40px;border-radius:10px;flex:none;
  background:linear-gradient(135deg,var(--orange) 0%,#F59E0B 100%);
  box-shadow:0 6px 14px rgba(234,88,12,.25)}
.mark i{display:block;width:12px;height:12px;border-radius:3px;background:#fff;
  margin:14px 0 0 10px;transform:rotate(45deg)}
h1{font-size:19px;margin:0;color:var(--green-dark);letter-spacing:-.01em}
h1 span{display:block;font-size:12.5px;font-weight:500;color:var(--muted);margin-top:3px;letter-spacing:.02em}
.card{background:#fff;border:1px solid var(--line);border-radius:16px;padding:22px;
  box-shadow:0 8px 24px rgba(20,83,45,.06);margin-bottom:20px}
.card h2{font-size:13px;text-transform:uppercase;letter-spacing:.08em;color:var(--green-mid);margin:0 0 16px}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px}
label{display:block;font-size:12px;font-weight:600;color:var(--muted);margin:0 0 6px;letter-spacing:.02em}
input,select{width:100%;padding:10px 12px;font-size:16px;border:1.5px solid var(--line);
  border-radius:9px;background:#fff;color:var(--ink);transition:border .15s, box-shadow .15s}
input:focus,select:focus{outline:none;border-color:var(--orange);box-shadow:0 0 0 3px rgba(234,88,12,.14)}
.actions{display:flex;gap:10px;margin-top:20px}
button{flex:1;padding:13px;font-size:15px;font-weight:700;border-radius:10px;cursor:pointer;
  border:0;transition:transform .1s, filter .15s}
button:active{transform:translateY(1px)}
#start{background:linear-gradient(135deg,var(--orange),var(--orange-dark));color:#fff;
  box-shadow:0 6px 16px rgba(234,88,12,.3)}
#stop{background:#fff;color:var(--green-dark);border:1.5px solid var(--green-dark)}
.badge{display:inline-flex;align-items:center;gap:8px;font-size:12.5px;font-weight:700;
  padding:6px 14px;border-radius:99px;margin-bottom:18px}
.badge .dot{width:8px;height:8px;border-radius:50%;background:var(--green);animation:pulse 1.6s infinite}
.badge.run{background:var(--green-tint);color:var(--green-mid)}
.badge.done{background:var(--orange-tint);color:var(--orange-dark)}
.badge.done .dot{background:var(--orange);animation:none}
.badge.idle{background:#F3F5F4;color:var(--muted)}
.badge.idle .dot{background:#9AA89E;animation:none}
@keyframes pulse{0%,100%{box-shadow:0 0 0 0 rgba(22,163,74,.35)}50%{box-shadow:0 0 0 6px rgba(22,163,74,0)}}
.legs{display:grid;grid-template-columns:1fr 1fr;gap:16px}
.leg{border:1px solid var(--line);border-radius:14px;padding:16px;background:#FDFEFE}
.leg h3{margin:0 0 12px;font-size:14px;color:var(--green-dark)}
.leg h3 small{display:block;font-size:11px;color:var(--muted);font-weight:500;margin-top:2px}
.leg.classic h3{border-left:4px solid var(--orange);padding-left:8px}
.leg.serverless h3{border-left:4px solid var(--blue);padding-left:8px}
.tiles{display:grid;grid-template-columns:repeat(3,1fr);gap:10px}
.tile{background:#fff;border:1px solid var(--line);border-radius:10px;padding:10px}
.tile .k{font-size:10px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.05em}
.tile .v{font-size:19px;font-weight:800;margin-top:2px;letter-spacing:-.02em;font-variant-numeric:tabular-nums}
.tile .sub{font-size:10px;color:var(--muted);margin-top:2px}
.t-orange .v{color:var(--orange)} .t-green .v{color:var(--green-mid)} .t-dark .v{color:var(--green-dark)}
.t-blue .v{color:var(--blue)} .t-plain .v{color:var(--ink)}
.prod-tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:16px}
canvas{width:100%;height:220px;display:block}
.legend{display:flex;flex-wrap:wrap;gap:8px 18px;font-size:12px;color:var(--muted);margin-top:8px}
.legend b{display:inline-block;width:18px;height:3px;border-radius:2px;vertical-align:middle;margin-right:6px}
.meta{display:flex;flex-wrap:wrap;gap:8px 22px;margin-top:14px;font-size:12.5px;color:var(--muted)}
.meta b{color:var(--ink);font-weight:600}
.mono{font-family:ui-monospace,Menlo,monospace;font-size:11.5px}
.err{color:var(--orange-dark);font-size:12.5px;margin-top:10px;display:none}
.done-banner{background:var(--green-tint);border:1px solid #BBF0D0;color:var(--green-dark);
  border-radius:10px;padding:12px 16px;font-size:13.5px;margin-top:14px;display:none}
@media(max-width:860px){.legs{grid-template-columns:1fr}.prod-tiles{grid-template-columns:repeat(2,1fr)}}
</style></head><body><div class="wrap">
<header><div class="mark"><i></i></div>
<h1>Postman RTM demo — classic vs serverless
<span>One producer, two real-time legs into Lakebase, live comparison</span></h1></header>

<div class="card">
  <h2>Run settings</h2>
  <div class="grid">
    <div><label for="total">Total events</label>
      <input id="total" type="number" value="100000" min="1000" max="5000000" step="1000"></div>
    <div><label for="eps">Events / second</label>
      <input id="eps" type="number" value="500" min="1" max="1000"></div>
    <div><label for="sessions">Sessions</label>
      <input id="sessions" type="number" value="4" min="1" max="30"></div>
    <div><label for="factor">Duplicates</label>
      <select id="factor"><option value="5">1 in 5 sends</option>
      <option value="1">None</option></select></div>
  </div>
  <div class="actions">
    <button id="start" onclick="startJob()">Start run</button>
    <button id="stop" onclick="stopJob()">Stop</button>
  </div>
  <div class="err" id="err"></div>
  <div class="done-banner" id="doneBanner"></div>
</div>

<div class="card">
  <h2>Producer (shared input — both legs read the same topic)</h2>
  <div id="badgeBox"><div class="badge idle"><span class="dot"></span>Idle</div></div>
  <div class="prod-tiles">
    <div class="tile t-orange"><div class="k">Produced</div><div class="v" id="tvSent">—</div><div class="sub" id="tsSent"></div></div>
    <div class="tile t-plain"><div class="k">Produce rate</div><div class="v" id="tvEps">—</div><div class="sub" id="tsEps"></div></div>
    <div class="tile t-plain"><div class="k">Dupes filtered</div><div class="v" id="tvDup">—</div><div class="sub">by each leg</div></div>
    <div class="tile t-plain"><div class="k">Errors</div><div class="v" id="tvErr">—</div><div class="sub">producer send failures</div></div>
  </div>
  <div class="meta"><span>Run <b class="mono" id="mRun">—</b></span><span>Elapsed <b id="mEl">—</b></span></div>
</div>

<div class="legs">
  <div class="leg classic">
    <h3>Classic RTM <small>classic compute · native Lakebase sink (one hop)</small></h3>
    <div class="tiles">
      <div class="tile t-green"><div class="k">In Lakebase</div><div class="v" id="cLand">—</div><div class="sub">rows</div></div>
      <div class="tile t-dark"><div class="k">Lag</div><div class="v" id="cLag">—</div><div class="sub">rows behind</div></div>
      <div class="tile t-green"><div class="k">Freshness</div><div class="v" id="cAge">—</div><div class="sub">newest event</div></div>
      <div class="tile t-plain"><div class="k">Ingest rate</div><div class="v" id="cRate">—</div><div class="sub">rows/s</div></div>
      <div class="tile t-dark"><div class="k">Sink flush p50 / p99</div><div class="v" id="cRtm">—</div><div class="sub">Lakebase write, stream-reported</div></div>
      <div class="tile t-dark"><div class="k">e2e p50</div><div class="v" id="cP50">—</div><div class="sub" id="cP50Sub">event &rarr; Lakebase</div></div>
      <div class="tile t-dark"><div class="k">e2e p90</div><div class="v" id="cP90">—</div><div class="sub">event &rarr; Lakebase</div></div>
      <div class="tile t-dark"><div class="k">e2e p95</div><div class="v" id="cP95">—</div><div class="sub">event &rarr; Lakebase</div></div>
    </div>
  </div>
  <div class="leg serverless">
    <h3>Serverless RTM <small>SDP on RTM &rarr; clean topic &rarr; writer (two hops)</small></h3>
    <div class="tiles">
      <div class="tile t-green"><div class="k">In Lakebase</div><div class="v" id="sLand">—</div><div class="sub">rows</div></div>
      <div class="tile t-dark"><div class="k">Lag</div><div class="v" id="sLag">—</div><div class="sub">rows behind</div></div>
      <div class="tile t-green"><div class="k">Freshness</div><div class="v" id="sAge">—</div><div class="sub">newest event</div></div>
      <div class="tile t-plain"><div class="k">Ingest rate</div><div class="v" id="sRate">—</div><div class="sub">rows/s</div></div>
      <div class="tile t-blue"><div class="k">Writer hop p50</div><div class="v" id="sWriter">—</div><div class="sub" id="sWriterSub">broker &rarr; DB commit</div></div>
      <div class="tile t-blue"><div class="k">RTM p50 / p95</div><div class="v" id="sRtm">—</div><div class="sub">pipeline only: 01-append &rarr; 05-append</div></div>
      <div class="tile t-dark"><div class="k">e2e p50</div><div class="v" id="sP50">—</div><div class="sub">event &rarr; Lakebase</div></div>
      <div class="tile t-dark"><div class="k">e2e p90</div><div class="v" id="sP90">—</div><div class="sub">event &rarr; Lakebase</div></div>
      <div class="tile t-dark"><div class="k">e2e p95</div><div class="v" id="sP95">—</div><div class="sub">event &rarr; Lakebase</div></div>
    </div>
  </div>
</div>

<div class="card">
  <h2>Ingest rate into Lakebase (rows/s, per leg)</h2>
  <canvas id="ch1" width="1040" height="220"></canvas>
  <div class="legend">
    <span><b style="background:var(--orange)"></b>produce rate (unique/s)</span>
    <span><b style="background:var(--green)"></b>classic ingest</span>
    <span><b style="background:var(--blue)"></b>serverless ingest</span>
    <span><b style="background:#C9D4CC"></b>target unique rate</span>
  </div>
</div>

<div class="card">
  <h2>Lag — rows each leg is behind (lower is better)</h2>
  <canvas id="ch2" width="1040" height="200"></canvas>
  <div class="legend">
    <span><b style="background:var(--green)"></b>classic</span>
    <span><b style="background:var(--blue)"></b>serverless</span>
  </div>
</div>

<div class="card">
  <h2>Freshness — age of newest event per leg (lower is better)</h2>
  <canvas id="ch3" width="1040" height="200"></canvas>
  <div class="legend">
    <span><b style="background:var(--green)"></b>classic</span>
    <span><b style="background:var(--blue)"></b>serverless</span>
  </div>
</div>
</div>
<script>
const fmt = n => (n==null||isNaN(n)) ? '—' : Math.round(n).toLocaleString();
const ms  = v => v==null?'—':Math.round(v)+' ms';
const sec = v => v==null?'—':(+v).toFixed(1)+' s';

async function startJob(){
  err.style.display='none'; doneBanner.style.display='none';
  const r = await fetch('/api/start',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({events_per_second:+eps.value,sessions:+sessions.value,
      duplicate_factor:+factor.value,total_events:+total.value})});
  if(!r.ok){err.textContent='Start failed: '+(await r.text());err.style.display='block';}
}
async function stopJob(){ await fetch('/api/stop',{method:'POST'}); }

function niceMax(v){
  if(v<=0) return 1;
  const p = Math.pow(10, Math.floor(Math.log10(v))), m = v/p;
  return (m<=1?1: m<=2?2: m<=5?5:10) * p;
}
function drawChart(cv, xs, lines, opts){
  opts = opts || {};
  const c = cv.getContext('2d'), W=cv.width, H=cv.height;
  const ML=70, MR=12, MT=10, MB=24;
  const pw=W-ML-MR, ph=H-MT-MB;
  c.clearRect(0,0,W,H);
  const maxY = niceMax(opts.maxY || 1);
  const maxT = Math.max(1, ...xs);
  const X = t => ML + pw * (t/maxT);
  const Y = v => MT + ph * (1 - v/maxY);
  const fmtY = opts.fmtY || (v=>v.toLocaleString());
  c.font='11px system-ui'; c.fillStyle='#8A968D'; c.textAlign='right';
  for(let i=0;i<=4;i++){
    const v = maxY*i/4, y = Y(v);
    c.strokeStyle = i? '#EEF2EF':'#C9D4CC'; c.lineWidth=1;
    c.beginPath(); c.moveTo(ML,y); c.lineTo(W-MR,y); c.stroke();
    c.fillText(fmtY(v), ML-8, y+4);
  }
  c.textAlign='center';
  c.fillText('0 s', X(0), H-8);
  c.fillText(Math.round(maxT*0.5)+' s', X(maxT*0.5), H-8);
  c.textAlign='right';
  c.fillText(Math.round(maxT)+' s', W-MR, H-8);
  for(const ln of lines){
    c.setLineDash(ln.dash?[5,4]:[]);
    c.strokeStyle=ln.color; c.lineWidth=2; c.beginPath();
    ln.ys.forEach((v,i)=>{
      const x=X(xs[i]), y=Y(v);
      i?c.lineTo(x,y):c.moveTo(x,y);
    });
    c.stroke();
  }
  c.setLineDash([]);
}
function renderCharts(s){
  const ser = s.series||[]; if(!ser.length) return;
  const xs = ser.map(p=>p.t);
  const prodRate = ser.map((p,i)=> i? Math.max(0,(p.uniq-ser[i-1].uniq)/Math.max(0.1, p.t-ser[i-1].t)) : p.uniq/Math.max(0.1,p.t||2));
  const cRate = ser.map(p=>p.c_rate||0), sRate = ser.map(p=>p.s_rate||0);
  const tgtRate = (s.target_eps||0) * (1 - (s.duplicate_factor>1 ? 1/s.duplicate_factor : 0));
  drawChart(ch1, xs, [
    {ys: prodRate, color:'#EA580C'},
    {ys: cRate, color:'#16A34A'},
    {ys: sRate, color:'#1D4ED8'},
    {ys: xs.map(()=>tgtRate), color:'#B9C4BC', dash:true},
  ], {maxY: Math.max(10, tgtRate*1.2, ...prodRate, ...cRate, ...sRate), fmtY: v=>v.toFixed(0)+'/s'});
  const cLag = ser.map(p=>Math.max(0, p.uniq-p.c_land)), sLag = ser.map(p=>Math.max(0, p.uniq-p.s_land));
  drawChart(ch2, xs, [{ys: cLag, color:'#16A34A'}, {ys: sLag, color:'#1D4ED8'}],
    {maxY: Math.max(10, ...cLag, ...sLag), fmtY: v=>v.toLocaleString()});
  const cAge = ser.map(p=>p.c_age==null?0:p.c_age), sAge = ser.map(p=>p.s_age==null?0:p.s_age);
  drawChart(ch3, xs, [{ys: cAge, color:'#16A34A'}, {ys: sAge, color:'#1D4ED8'}],
    {maxY: Math.max(1, ...cAge, ...sAge), fmtY: v=>v.toFixed(1)+' s'});
}

async function poll(){
  let s; try{ s = await (await fetch('/api/status')).json(); }catch(e){ return; }
  if(s.state==='idle'){ return; }
  const cls = s.state==='running'?'run':(s.state==='done'?'done':'idle');
  const lbl = s.state==='running'?'Producing':(s.state==='draining'?'Draining':
              (s.state==='done'?'Run complete':'Stopped'));
  badgeBox.innerHTML = '<div class="badge '+cls+'"><span class="dot"></span>'+lbl+'</div>';
  tvSent.textContent = fmt(s.unique); tsSent.textContent = fmt(s.sent)+' sent, '+fmt(s.duplicates)+' dupes';
  tvEps.textContent = (s.actual_eps||0).toFixed(1); tsEps.textContent='target '+s.target_eps+'/s';
  tvDup.textContent = fmt(s.duplicates); tvErr.textContent = fmt(s.errors);
  mRun.textContent = s.run_id||'—'; mEl.textContent = (s.elapsed_s||0).toFixed(1)+' s';
  const C = s.classic||{}, S = s.serverless||{};
  cLand.textContent = fmt(C.landed); cLag.textContent = fmt(C.lag); cAge.textContent = sec(C.age_s);
  cRate.textContent = (C.rate||0).toFixed(0);
  cRtm.textContent = (C.flush_p50_ms==null)?'—':ms(C.flush_p50_ms)+' / '+ms(C.flush_p99_ms);
  cP50.textContent = (C.p50_s==null)?'—':ms(C.p50_s*1000);
  cP50Sub.textContent = (C.p50_s==null)?'event → Lakebase':
    'processing ≈ '+Math.max(0, C.p50_s*1000 - (C.flush_p50_ms||0)).toFixed(0)+' ms';
  cP90.textContent = (C.p90_s==null)?'—':ms(C.p90_s*1000);
  cP95.textContent = (C.p95_s==null)?'—':ms(C.p95_s*1000);
  sLand.textContent = fmt(S.landed); sLag.textContent = fmt(S.lag); sAge.textContent = sec(S.age_s);
  sRate.textContent = (S.rate||0).toFixed(0);
  sWriter.textContent = (S.writer_p50_ms==null)?'—':ms(S.writer_p50_ms);
  sWriterSub.textContent = (S.writer_fetch_ms==null)?'broker → DB commit':
    'fetch '+Math.round(S.writer_fetch_ms)+' + dwell '+Math.round(S.writer_dwell_ms)+
    ' + write '+Math.round(S.writer_commit_ms)+' ms';
  sP50.textContent = (S.p50_s==null)?'—':ms(S.p50_s*1000);
  sP90.textContent = (S.p90_s==null)?'—':ms(S.p90_s*1000);
  sP95.textContent = (S.p95_s==null)?'—':ms(S.p95_s*1000);
  sRtm.textContent = (S.rtm_p50_ms==null)?'—':ms(S.rtm_p50_ms)+' / '+ms(S.rtm_p95_ms);
  if(s.state==='done'){
    doneBanner.style.display='block';
    doneBanner.innerHTML = 'Run complete: <b>'+fmt(s.unique)+'</b> unique events produced in <b>'+
      (s.produce_s||s.elapsed_s||0).toFixed(1)+' s</b> &nbsp;·&nbsp; classic fully landed in <b>'+
      (C.drain_s||'—')+' s</b> &nbsp;·&nbsp; serverless fully landed in <b>'+(S.drain_s||'—')+' s</b> (from run start).';
  }
  renderCharts(s);
}
setInterval(poll, 2000); poll();
</script></body></html>"""


@app.get("/", response_class=HTMLResponse)
def page():
    return PAGE


@app.post("/api/start")
def start(req: StartRequest):
    global JOB
    with LOCK:
        if JOB and JOB.thread.is_alive():
            return {"error": "already running", "run_id": JOB.run_id}
        JOB = Job(req)
        JOB.start()
        return {"ok": True, "run_id": JOB.run_id}


@app.post("/api/stop")
def stop():
    global JOB
    with LOCK:
        if JOB and JOB.thread.is_alive():
            JOB.stop()
        return {"ok": True}


@app.get("/api/status")
def status():
    if JOB is None:
        return {"state": "idle"}
    return JOB.status()

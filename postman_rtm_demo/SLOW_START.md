# Slow-start analysis — RTM vs Flink

Question from the POC (local laptop, OSS Spark 4.3 vs Flink 2.3.1): Flink's
first output appeared after ~320 ms; Spark RTM's after ~3 s. Is that real, and
does it matter?

## What we measured (this demo, 2026-12-17)

Method: `slow-start-test.sh` fires 200 ev/s at an **idle but running** stream
and records (a) seconds from run start to the first row visible in Lakebase,
(b) per-event e2e latency (`ingested_at − event_time`) for the first 200 rows
(the ramp) vs the last 5,000 (steady state). Run twice, consistent.

| Leg | First row lands | Ramp p50 (first 200 rows) | Steady p50 | Steady p99 |
|---|---|---|---|---|
| Classic RTM (native Lakebase sink) | 1.9–2.1 s | ~400 ms | **182–194 ms** | ~490 ms |
| Serverless RTM (SDP → writer) | 4.2–4.5 s | ~1,600 ms | **487 ms** | ~1,900 ms |

## Reading it

1. **The slow start is real.** A running-but-idle RTM stream shows first-row
   latency of ~2 s (classic) — roughly 10x its own steady state. The customer's
   ~3 s local observation is the same effect, amplified by local-mode init.
2. **It decays fast.** Within ~200 events (1 s of traffic at 200/s) the ramp
   is over; steady state is sub-500 ms on both legs.
3. **It is a startup/wake artifact, not throughput behavior.** Under
   continuous load (the 100k-event runs) p50 stays ~170–250 ms classic.
4. **Flink's ~320 ms was also measured warm.** A cold Flink job (cluster
   start, checkpoint restore) pays a similar or larger startup cost; the fair
   comparison is steady state vs steady state, and cold-start vs cold-start.

Contributors to RTM's first-row delay: Kafka consumer init + offset setup,
state-store (RocksDB) load, sink connection init, and the first long-running
batch's scheduling. The serverless leg adds its pipeline's own startup plus
the writer's batch dwell (~100–500 ms depending on fill rate).

## What we fixed while measuring

- Writer batch-dwell bug: flush condition only evaluated on consumer-loop
  exit → 500-row batches at 200/s = 2.5 s added latency. Fixed (dwell inside
  the loop); serverless steady p50 dropped 1,743 ms → 487 ms.
- `install.sh` used `systemctl enable --now` (does not restart a running
  service) → fixed to `systemctl restart`.

## One-line answer for Postman

"RTM has a ~2 s first-row ramp on an idle stream that decays to ~200 ms
steady within a second of traffic; Flink's ramp is shorter, so for
stop-start micro-bursts Flink starts faster — for continuous streams the
difference disappears after the first second."

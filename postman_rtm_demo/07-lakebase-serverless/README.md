# 07 — Lakebase for the serverless leg

Tables and role in the shared Lakebase project `postman-rtm-demo`
(same project as the classic leg, separate tables so the legs can be compared).

## Objects

| Object | Purpose |
|---|---|
| `public.events_dedup_serverless` | Serverless leg landing table (PK `event_id`, `ingested_at DEFAULT now()`, indexes on `run_id`, `(run_id, ingested_at DESC)`, `event_time DESC`) |
| `public.writer_metrics` | Per-batch writer hop metrics (rows, receive→commit p50/p99, Kafka end-lag) |
| `postman_writer` role | Legacy (v1 EC2 writer). The current 06 writer app authenticates as its own service principal via SDK-minted credentials — this role is unused and can be dropped |

## One-time setup done here (2026-12-17)

1. `enable_pg_native_login: true` on project `postman-rtm-demo` (needed for the
   writer role's password auth — the default is OAuth-only)
2. Tables + role created as the project owner (the SQL is in 06's history;
   rerun via psql if the project is recreated)
3. Workspace IP access list ALLOW entry for the 05 broker's public IP
   (34.216.207.183/32) — needed by the v1 EC2 writer; the current writer app
   connects from Databricks Apps infrastructure and does not rely on it

## Notes

- The 02 app reads both tables; its SP gets SELECT via default privileges in
  `public` (granted during the classic build)
- `events_dedup_serverless` is append-mostly: each `event_id` is unique after
  dedup, so ON CONFLICT only fires on rare re-deliveries (restart replay)

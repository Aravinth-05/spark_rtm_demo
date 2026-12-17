#!/usr/bin/env bash
# Slow-start test: how fast does each leg show the FIRST rows of a new run?
#
# Fires a run at $EPS ev/s, then polls Lakebase every ~0.3 s until the first
# row for the run appears in each leg's table. Reports:
#   - seconds from run start to first row (per leg)
#   - per-event e2e latency (ingested_at - event_time) for the first 200 rows
#     (the ramp) vs the last 5000 (steady state)
#
# Usage: ./slow-start-test.sh [eps] [total]
set -euo pipefail
cd "$(dirname "$0")"
EPS=${1:-200}
TOTAL=${2:-20000}
PROFILE=fevm-aravinth-classic
EP=projects/postman-rtm-demo/branches/production/endpoints/primary

HOST=$(databricks postgres get-endpoint $EP --profile $PROFILE -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['status']['hosts']['host'])")
PTOKEN=$(databricks postgres generate-database-credential $EP --profile $PROFILE -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['token'])")
DTOKEN=$(databricks auth token $PROFILE -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")
APP=https://rtm-loadgen-aravinth-7474649352757042.aws.databricksapps.com

psqlc() { PGPASSWORD="$PTOKEN" psql -t -A "host=$HOST user=aravinth.kalaiselvan@databricks.com dbname=databricks_postgres sslmode=require" -c "$1"; }

echo "== starting run: $EPS ev/s x $TOTAL"
RESP=$(curl -s -X POST -H "Authorization: Bearer $DTOKEN" -H "Content-Type: application/json" \
  -d "{\"events_per_second\":$EPS,\"sessions\":4,\"duplicate_factor\":5,\"total_events\":$TOTAL}" $APP/api/start)
RUN_ID=$(echo "$RESP" | python3 -c "import json,sys; print(json.load(sys.stdin)['run_id'])")
T0=$(python3 -c "import time; print(time.time())")
echo "run_id: $RUN_ID"

echo "== polling for first rows (per leg)..."
C_T="" ; S_T=""
while [ -z "$C_T" ] || [ -z "$S_T" ]; do
  IFS='|' read -r C N <<<"$(psqlc "
    SELECT (SELECT count(*) FROM public.events_dedup WHERE run_id='$RUN_ID'),
           (SELECT count(*) FROM public.events_dedup_serverless WHERE run_id='$RUN_ID');" 2>/dev/null)"
  C=${C:-0}; N=${N:-0}
  NOW=$(python3 -c "import time; print(f'{time.time()-$T0:.2f}')")
  if [ -z "$C_T" ] && [ "$C" -gt 0 ]; then C_T=$NOW; fi
  if [ -z "$S_T" ] && [ "$N" -gt 0 ]; then S_T=$NOW; fi
  sleep 0.3
done
echo "classic    first row at ${C_T}s"
echo "serverless first row at ${S_T}s"

echo "== ramp vs steady-state latency (ms)"
for T in events_dedup events_dedup_serverless; do
  echo "-- $T"
  psqlc "
    WITH first_rows AS (
      SELECT extract(epoch from (ingested_at - event_time))*1000 AS lat
      FROM public.$T WHERE run_id='$RUN_ID' ORDER BY ingested_at ASC LIMIT 200),
    steady AS (
      SELECT extract(epoch from (ingested_at - event_time))*1000 AS lat
      FROM public.$T WHERE run_id='$RUN_ID' ORDER BY ingested_at DESC LIMIT 5000)
    SELECT 'first200  p50=' || round(percentile_cont(0.5) WITHIN GROUP (ORDER BY lat)::numeric,0)
                        || '  p99=' || round(percentile_cont(0.99) WITHIN GROUP (ORDER BY lat)::numeric,0)
                        || '  max=' || round(max(lat)::numeric,0) FROM first_rows
    UNION ALL
    SELECT 'last5000  p50=' || round(percentile_cont(0.5) WITHIN GROUP (ORDER BY lat)::numeric,0)
                         || '  p99=' || round(percentile_cont(0.99) WITHIN GROUP (ORDER BY lat)::numeric,0)
                         || '  max=' || round(max(lat)::numeric,0) FROM steady;"
done

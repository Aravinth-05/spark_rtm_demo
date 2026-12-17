#!/usr/bin/env bash
# Run the RTM pipeline notebook on the interactive cluster postman-rtm-dev.
# Uses the Command Execution API: the cell returns once the stream is started
# (await_termination=false); the stream keeps running on the cluster.
set -euo pipefail
cd "$(dirname "$0")"

PROFILE=fevm-aravinth-classic
CLUSTER=1217-095534-ii0214pc
HOST=$(databricks auth describe --profile "$PROFILE" -o json 2>/dev/null | python3 -c "import json,sys; print(json.load(sys.stdin)['details']['host'])")
TOKEN=$(databricks auth token "$PROFILE" -o json 2>/dev/null | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])")

# notebook source, but return from the cell instead of blocking
CMD=$(python3 -c "
src = open('src/pipeline.py').read()
src = src.replace('w(\"await_termination\", \"true\")', 'w(\"await_termination\", \"false\")')
import json
print(json.dumps(src))")

CTX=$(curl -sf -X POST "$HOST/api/1.2/contexts/create" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d "{\"clusterId\": \"$CLUSTER\", \"language\": \"python\"}" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])")
echo "context: $CTX"

CID=$(curl -sf -X POST "$HOST/api/1.2/commands/execute" \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d "{\"clusterId\": \"$CLUSTER\", \"contextId\": \"$CTX\", \"language\": \"python\", \"command\": $CMD}" \
  | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])")
echo "command: $CID — polling..."

while true; do
  sleep 10
  R=$(curl -sf "$HOST/api/1.2/commands/status?clusterId=$CLUSTER&contextId=$CTX&commandId=$CID" \
    -H "Authorization: Bearer $TOKEN")
  S=$(echo "$R" | python3 -c "import json,sys; print(json.load(sys.stdin)['status'])")
  echo "status: $S"
  if [ "$S" != "Running" ] && [ "$S" != "Queued" ]; then
    echo "$R" | python3 -c "
import json,sys
d=json.load(sys.stdin)
res=d.get('results') or {}
print('--- result ---')
print(str(res.get('data',''))[:2000])
print('--- cause ---')
print(str(res.get('cause',''))[:2000])"
    exit 0
  fi
done

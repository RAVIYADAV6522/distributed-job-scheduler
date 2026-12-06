#!/usr/bin/env bash
# Demo of every scenario section 12 asks for, against the running stack.
#
# Start the stack with short leases so the demo is quick:
#   LEASE_SECONDS=6 HEARTBEAT_SECONDS=2 BACKOFF_BASE_SECONDS=1 docker compose up --build -d
# Then:  ./scripts/demo.sh            (all scenarios)
#        ./scripts/demo.sh crash      (one scenario: normal|crash|zombie|fair|dlq|workflow)
# In a second terminal you can watch the story in the worker logs:
#   docker compose logs -f worker
set -euo pipefail

API=${API:-http://localhost:8000}
ALPHA=${ALPHA_KEY:-demo-key-alpha-change-me}
BETA=${BETA_KEY:-demo-key-beta-change-me}
GAMMA=${GAMMA_KEY:-demo-key-gamma-change-me}

bold() { printf '\n\033[1m=== %s ===\033[0m\n' "$*"; }
say() { printf '\033[36m> %s\033[0m\n' "$*"; }
post() { curl -sf -X POST "$API$2" -H "X-API-Key: $1" -H 'content-type: application/json' ${3:+-d "$3"}; }
get() { curl -sf "$API$2" -H "X-API-Key: $1"; }
field() { python3 -c "import sys,json; d=json.load(sys.stdin); print(eval(sys.argv[1], {}, {'d': d}))" "$1"; }
show() { get "$1" "/jobs/$2" | python3 -c "
import sys, json; d = json.load(sys.stdin)
keys = ['id','type','status','attempts','fencing_token','worker_id','result','last_error','canceled_by']
print(json.dumps({k: d.get(k) for k in keys}, indent=1))"; }
wait_status() { # key id status [timeout]
  local t=${4:-60}
  for _ in $(seq 1 $((t * 2))); do
    s=$(get "$1" "/jobs/$2" | field 'd["status"]')
    [ "$s" = "$3" ] && return 0
    sleep 0.5
  done
  echo "timed out waiting for $3 (last: $s)"; return 1
}

normal() {
  bold "1. Normal job run"
  id=$(post "$ALPHA" /jobs '{"type":"echo","payload":{"hello":"world"}}' | field 'd["id"]')
  say "created echo job $id"
  wait_status "$ALPHA" "$id" succeeded
  show "$ALPHA" "$id"
}

crash() {
  bold "2. Worker killed mid-job, job finishes on another worker"
  id=$(post "$ALPHA" /jobs '{"type":"sleep","payload":{"seconds":8}}' | field 'd["id"]')
  wait_status "$ALPHA" "$id" running
  victim=$(get "$ALPHA" "/jobs/$id" | field 'd["worker_id"]')
  say "job $id is running on worker $victim (token 1). Killing it with SIGKILL..."
  docker kill --signal SIGKILL "$victim" >/dev/null
  say "waiting for the lease to expire and another worker to take over..."
  wait_status "$ALPHA" "$id" succeeded 90
  show "$ALPHA" "$id"
  say "attempts=2, fencing_token=2, different worker_id. Restarting the killed container:"
  docker start "$victim" >/dev/null && say "restarted $victim"
}

zombie() {
  bold "3. Zombie worker rejected by its fencing token"
  id=$(post "$ALPHA" /jobs '{"type":"sleep","payload":{"seconds":10}}' | field 'd["id"]')
  wait_status "$ALPHA" "$id" running
  z=$(get "$ALPHA" "/jobs/$id" | field 'd["worker_id"]')
  say "job $id running on $z with token 1. Freezing that worker (docker pause = SIGSTOP)..."
  docker pause "$z" >/dev/null
  say "while it is frozen, its lease expires and another worker claims the job with token 2"
  wait_status "$ALPHA" "$id" succeeded 120
  show "$ALPHA" "$id"
  say "now waking the zombie up; its next heartbeat/finish carries token 1 and is rejected:"
  docker unpause "$z" >/dev/null
  sleep 4
  docker logs --since 10s "$z" 2>&1 | grep -E "lease lost|rejected" || docker logs --tail 5 "$z"
  say "the stored result is still the new owner's:"
  show "$ALPHA" "$id"
}

fair() {
  bold "4. Fair sharing between tenants (weights alpha=1, beta=1, gamma=3)"
  jobs=$(python3 -c "import json; print(json.dumps({'jobs':[{'key':f'j{i}','type':'sleep','payload':{'seconds':0.2}} for i in range(150)]}))")
  for k in "$ALPHA" "$BETA" "$GAMMA"; do post "$k" /workflows "$jobs" >/dev/null; done
  say "each tenant submitted 150 jobs at once; sampling succeeded counts while all are backlogged:"
  for _ in 1 2 3 4; do
    sleep 3
    a=$(get "$ALPHA" /stats | field 'd["counts"]["succeeded"]')
    b=$(get "$BETA" /stats | field 'd["counts"]["succeeded"]')
    g=$(get "$GAMMA" /stats | field 'd["counts"]["succeeded"]')
    python3 -c "a,b,g=$a,$b,$g; t=max(a+b+g,1); print(f'alpha={a:4d} ({a/t:4.0%})  beta={b:4d} ({b/t:4.0%})  gamma={g:4d} ({g/t:4.0%})')"
  done
  say "(cumulative counts include earlier demo jobs; the ratio converges to ~20/20/60)"
}

dlq() {
  bold "5. Retries with backoff reach the dead-letter queue, then replay"
  id=$(post "$BETA" /jobs '{"type":"fail","payload":{"message":"downstream is broken"},"max_attempts":3}' | field 'd["id"]')
  say "job $id always fails; max_attempts=3"
  wait_status "$BETA" "$id" dead 120
  get "$BETA" "/jobs/$id" | python3 -c "
import sys, json; d = json.load(sys.stdin)
print('status:', d['status'], ' attempts:', d['attempts'])
for e in d['errors']: print('  ', e['at'], 'attempt', e['attempt'], e['worker_id'], '-', e['message'])"
  say "GET /dlq:"
  get "$BETA" /dlq | field '[(j["id"], j["status"]) for j in d["items"]][:5]'
  say "replay it (attempt count resets, history and token are kept):"
  post "$BETA" "/dlq/$id/replay" | field '{k: d[k] for k in ("status","attempts","fencing_token","replay_count")}'
  say "a second replay is rejected with 409 and creates no extra work:"
  curl -s -o /dev/null -w '%{http_code}\n' -X POST "$API/dlq/$id/replay" -H "X-API-Key: $BETA"
}

workflow() {
  bold "6. Workflow with a failed parent (cancel / hold / continue)"
  wf='{"jobs":[
    {"key":"extract","type":"fail","payload":{"permanent":true,"message":"source missing"}},
    {"key":"transform","type":"echo","depends_on":["extract"]},
    {"key":"load","type":"echo","depends_on":["transform"]},
    {"key":"audit","type":"echo","depends_on":["extract"],"on_parent_failure":"continue"},
    {"key":"report","type":"echo","depends_on":["extract"],"on_parent_failure":"hold"}]}'
  out=$(post "$GAMMA" /workflows "$wf")
  echo "$out" | python3 -m json.tool
  ext=$(echo "$out" | field 'd["jobs"]["extract"]')
  wait_status "$GAMMA" "$ext" dead
  sleep 2
  for k in extract transform load audit report; do
    jid=$(echo "$out" | field "d['jobs']['$k']")
    get "$GAMMA" "/jobs/$jid" | python3 -c "
import sys, json; d = json.load(sys.stdin)
print(f\"{'$k':10s} {d['status']:10s} policy={d['on_parent_failure']:8s} canceled_by={d['canceled_by']}\")"
  done
  say "transform+load canceled by cascade, audit ran anyway (continue), report held (blocked)"
}

case "${1:-all}" in
  all) normal; crash; zombie; fair; dlq; workflow ;;
  *) "$1" ;;
esac

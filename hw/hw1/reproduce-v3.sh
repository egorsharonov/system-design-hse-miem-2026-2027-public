#!/usr/bin/env bash
# Запускается в WSL/Linux на свежем full-стенде соответствующего коммита.
set -euo pipefail

step=${1:?укажите имя прогона, например baseline}
[[ $step =~ ^[a-zA-Z0-9_-]+$ ]] || exit 2
root=$(git rev-parse --show-toplevel)
out="$root/hw/hw1/evidence/v3/$step"
mkdir -p "$(dirname "$out")"
mkdir "$out"
cd "$root/soldout"

export COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME:-sysdis-hw1}
export SEED_SEATS_PER_EVENT=80000
compose=(docker compose -f docker-compose.yml -f compose/lesson-02.yml -f compose/lesson-04.yml --profile obs --profile cdc)
psql=("${compose[@]}" exec -T postgres psql -U soldout -d soldout -v ON_ERROR_STOP=1)
app_url=${APP_URL:-http://localhost:8080}

{
  git rev-parse "${BENCH_GIT_REF:-HEAD}"
  date -u '+%Y-%m-%dT%H:%M:%SZ'
  printf 'group_rate=%s group_duration=%s\n' "${GROUP_RATE:-60}" "${GROUP_DURATION:-60s}"
  if [[ -n ${K6_NATIVE:-} ]]; then
    "$K6_NATIVE" version
    sha256sum "$K6_NATIVE"
    echo 'load_generator=native k6 against published HTTP port'
  else
    echo 'load_generator=course k6 Compose service'
  fi
  docker inspect --format '{{.Name}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.Image}}' \
    $("${compose[@]}" ps -q postgres soldout)
  curl -fsS "$app_url/readyz"
  echo
  curl -fsS http://localhost:8083/connectors/soldout-outbox/status
  echo
} > "$out/environment.txt"

make LESSON=04 group-holds-fixture > "$out/fixture.txt" 2>&1
"${psql[@]}" > "$out/explain.txt" <<'SQL'
EXPLAIN (ANALYZE, BUFFERS)
SELECT seat_id FROM holds
WHERE event_id = '10000000-0000-4000-8000-000000000002' AND status IN ('active', 'confirmed');

EXPLAIN (ANALYZE, BUFFERS)
SELECT seat_id FROM holds
WHERE event_id = '10000000-0000-4000-8000-000000000002' AND status IN ('active', 'confirmed')
  AND seat_id BETWEEN 85001 AND 86000;
SQL

start=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
if [[ -n ${K6_NATIVE:-} ]]; then
  (
    make LESSON=04 pg-reset
    export BASE_URL="$app_url" EVENT_ID=10000000-0000-4000-8000-000000000002 EVENT_NO=2
    export SEATS_PER_EVENT="$SEED_SEATS_PER_EVENT"
    export K6_PROMETHEUS_RW_SERVER_URL=${K6_PROMETHEUS_RW_SERVER_URL:-http://localhost:9090/api/v1/write}
    export K6_PROMETHEUS_RW_TREND_STATS='p(50),p(95),p(99),avg,max'
    export GROUP_RATE=${GROUP_RATE:-60} GROUP_DURATION=${GROUP_DURATION:-60s}
    if [[ $K6_NATIVE == *.exe ]]; then
      export WSLENV=BASE_URL:EVENT_ID:EVENT_NO:SEATS_PER_EVENT:GROUP_RATE:GROUP_DURATION:K6_PROMETHEUS_RW_SERVER_URL:K6_PROMETHEUS_RW_TREND_STATS:${WSLENV:-}
    fi
    "$K6_NATIVE" run -o experimental-prometheus-rw \
      --summary-export="k6/results/group-holds-$step.json" k6/group-holds.js
  ) > "$out/k6.txt" 2>&1 &
else
  make LESSON=04 group-holds STEP="$step" > "$out/k6.txt" 2>&1 &
fi
load_pid=$!
(
  sleep 10
  make LESSON=04 pprof-top STEP="$step" > "$out/profile-collection.txt" 2>&1
  cp "k6/results/pprof-top-$step.txt" "$out/cpu.txt"
) &
profile_pid=$!
(
  sleep 20
  docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}' \
    $("${compose[@]}" ps -q postgres soldout) > "$out/docker-stats.txt"
  make LESSON=04 pg-activity > "$out/pg-activity.txt"
) &
activity_pid=$!
k6_rc=0
wait "$load_pid" || k6_rc=$?
wait "$profile_pid"
wait "$activity_pid"
printf 'k6_exit=%s\n' "$k6_rc" >> "$out/environment.txt"
cp "k6/results/group-holds-$step.json" "$out/k6.json"

make LESSON=04 pg-top > "$out/pg-top.txt"
"${psql[@]}" -At -F $'\t' > "$out/pg-group.tsv" <<'SQL'
SELECT substring(query from '/\* ([a-z_.]+) \*/'), calls, rows,
       round(total_exec_time::numeric, 3), round(mean_exec_time::numeric, 3),
       shared_blks_hit, shared_blks_read
FROM pg_stat_statements
WHERE query ~ '/\* booking\.(group_|lock_|find_group|insert_group)'
ORDER BY total_exec_time DESC;
SQL

"${compose[@]}" logs --no-log-prefix --since "$start" soldout > "k6/results/access-$step.jsonl"
trace=$(python3 - "k6/results/access-$step.jsonl" "$out/slowest-request.txt" <<'PY'
import json
import sys

with open(sys.argv[1], encoding='utf-8-sig') as lines:
    groups = []
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('method') == 'POST' and row.get('route') == '/v1/holds/group' and row.get('trace_id'):
            groups.append(row)
if not groups:
    sys.exit('В access log нет групповых запросов с trace_id')
slow = max(groups, key=lambda row: row['duration_ms'])
with open(sys.argv[2], 'w', encoding='utf-8') as out:
    print(f"matched_requests={len(groups)}", file=out)
    print(json.dumps({key: slow[key] for key in ('time', 'method', 'route', 'status', 'duration_ms', 'trace_id')}), file=out)
print(slow['trace_id'])
PY
)
make LESSON=04 traces-slow Q='{ name = "POST /v1/holds/group" }' > "$out/tempo-search.txt"
for _ in {1..10}; do
  if make LESSON=04 trace-json TRACE="$trace" > /dev/null 2>&1; then
    cp "k6/results/trace-$trace.json" "$out/trace.json"
    break
  fi
  sleep 2
done

# I6 требует пустой шины, I5 — доставки записей из Kafka после фиксации оплат.
pending_sql="SELECT (SELECT count(*) FROM orders WHERE status='paid') - (SELECT count(*) FROM notifications WHERE kind='tickets_issued');"
for _ in {1..90}; do
  queue=$(curl -fsS "$app_url/metrics" | awk '/^eventbus_queue_depth[ {]/ {sum += $NF} END {print sum+0}')
  pending=$("${psql[@]}" -Atc "$pending_sql" | tr -d '\r')
  if [[ $queue == 0 && $pending == 0 ]]; then break; fi
  sleep 1
done
curl -fsS "$app_url/metrics" | awk '/^eventbus_(queue_depth|dropped_total)[ {]/' > "$out/eventbus.txt"
make LESSON=04 invariants > "$out/invariants.txt" 2>&1
test -s "$out/trace.json"
grep -q ' flat ' "$out/cpu.txt"
exit "$k6_rc"

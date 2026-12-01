#!/usr/bin/env bash
# Run from the repository root. Use Bash (Linux, macOS, WSL or Git Bash).
set -euo pipefail
mode=${1:-local}
case "$mode" in
 local) dc=(docker compose --profile spark --profile storage);;
 cluster) dc=(docker compose -f compose.cluster.yaml --profile cluster --profile storage);;
 *) echo 'Usage: bash scripts/integration.sh [local|cluster]' >&2; exit 2;;
esac
run="it-$(date +%s)-$$-$RANDOM"
log=$(mktemp)
trap 'rm -f "$log"' EXIT
export MSYS_NO_PATHCONV=1
"${dc[@]}" config --quiet
"${dc[@]}" up -d --build
"${dc[@]}" build client
# Wait for PostgreSQL and migrate existing volumes as well as fresh volumes.
for i in {1..60}; do
  if "${dc[@]}" exec -T postgres pg_isready -U retail -d retail >/dev/null 2>&1; then break; fi
  sleep 2
done
"${dc[@]}" exec -T postgres psql -X -v ON_ERROR_STOP=1 -U retail -d retail -f /docker-entrypoint-initdb.d/02-final.sql
publish() { "${dc[@]}" run --rm -T client python -m kafka.scenario_producer --scenario final --run "$run" --stage "$1"; }
process() { "${dc[@]}" exec -T -e LAB_AVAILABLE_NOW=1 -e LAB_FAIL_AFTER_COMMIT="$1" spark bash /opt/lab/examples/run.sh final "$run"; }
check() {
  local actual
  actual=$("${dc[@]}" exec -T postgres psql -X -At -v ON_ERROR_STOP=1 -U retail -d retail -c "SELECT coalesce(string_agg(store_id||':'||to_char(window_start AT TIME ZONE 'UTC','HH24:MI')||':'||revenue_cents||':'||order_count, ',' ORDER BY store_id,window_start),'') FROM final_revenue WHERE run_id='$run';" | tr -d '\r')
  [[ "$actual" == "$1" ]] || { echo "Expected $1; got $actual" >&2; exit 1; }
  local count
  count=$("${dc[@]}" exec -T postgres psql -X -At -v ON_ERROR_STOP=1 -U retail -d retail -c "SELECT count(*) FROM final_orders WHERE run_id='$run';" | tr -d '\r')
  [[ "$count" == "$2" ]] || { echo "Expected $2 orders; got $count" >&2; exit 1; }
  echo "PASS: $actual; ledger=$count"
}
publish 1
if process 1 >"$log" 2>&1; then cat "$log"; echo 'Expected failure did not occur' >&2; exit 1; fi
cat "$log"
grep -q FINAL_INJECTED_POST_COMMIT_FAILURE "$log"
check 'A:10:00:17000:2' 2
process 0 | tee "$log"
grep -q FINAL_SUCCESS "$log"
check 'A:10:00:17000:2' 2
publish 2
process 0 | tee "$log"
grep -q FINAL_SUCCESS "$log"
check 'A:10:00:20000:3,B:10:15:9000:1' 4
publish 2
process 0 | tee "$log"
grep -q FINAL_SUCCESS "$log"
check 'A:10:00:20000:3,B:10:15:9000:1' 4
echo "INTEGRATION PASS — run_id=$run; data and services retained for inspection"

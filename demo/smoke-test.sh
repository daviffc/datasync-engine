#!/usr/bin/env bash
# Waits for the runs started by the seeded demo pipelines and prints what they did.
# Usage: docker compose up -d --build && ./demo/smoke-test.sh
set -euo pipefail
cd "$(dirname "$0")/.."

BASE_URL=${BASE_URL:-http://localhost:8080}
PIPELINES=(customers-api orders-csv shop-products)

latest_run() {
  curl -fsS "$BASE_URL/api/pipelines/$1/runs?limit=1"
}

wait_for_success() {
  local pipeline=$1 run
  for _ in $(seq 1 90); do
    run=$(latest_run "$pipeline" || true)
    if grep -q '"status":"SUCCEEDED"' <<<"$run"; then
      echo "$run"
      return 0
    fi
    if grep -q '"status":"FAILED"' <<<"$run"; then
      echo "Run of $pipeline failed: $run" >&2
      return 1
    fi
    sleep 2
  done
  echo "Timed out waiting for a run of $pipeline" >&2
  return 1
}

echo "Waiting for $BASE_URL/actuator/health ..."
for attempt in $(seq 1 90); do
  if curl -fsS "$BASE_URL/actuator/health" >/dev/null 2>&1; then
    break
  fi
  if [ "$attempt" -eq 90 ]; then
    echo "The engine did not become healthy" >&2
    exit 1
  fi
  sleep 2
done

echo
echo "\$ curl -s $BASE_URL/api/pipelines | grep -o '\"name\":\"[^\"]*\"' | sort -u"
curl -fsS "$BASE_URL/api/pipelines" | grep -o '"name":"[^"]*"' | sort -u

for pipeline in "${PIPELINES[@]}"; do
  echo
  echo "\$ curl -s $BASE_URL/api/pipelines/$pipeline/runs?limit=1"
  wait_for_success "$pipeline"
done

echo
echo "\$ curl -s $BASE_URL/api/pipelines/orders-csv/dead-letters"
curl -fsS "$BASE_URL/api/pipelines/orders-csv/dead-letters"
echo

echo
echo "\$ curl -s $BASE_URL/api/pipelines/customers-api/dead-letters"
curl -fsS "$BASE_URL/api/pipelines/customers-api/dead-letters"
echo

echo
echo "\$ curl -s -X POST $BASE_URL/api/pipelines/shop-products/runs"
curl -sS -X POST "$BASE_URL/api/pipelines/shop-products/runs" -w '\nHTTP %{http_code}\n'

sleep 3
echo "\$ curl -s $BASE_URL/api/pipelines/shop-products/runs?limit=1"
wait_for_success shop-products

echo
echo "\$ docker compose exec -T postgres psql -U datasync -d datasync -c \"select ...\""
docker compose exec -T postgres psql -U datasync -d datasync -c \
  "select id, full_name, country, display_name from analytics.customers order by id"
docker compose exec -T postgres psql -U datasync -d datasync -c \
  "select order_id, customer, status, total from analytics.orders order by order_id"
docker compose exec -T postgres psql -U datasync -d datasync -c \
  "select pipeline_name, cursor_field, watermark from datasync.sync_state order by pipeline_name"

echo
echo "\$ curl -s $BASE_URL/actuator/prometheus | grep '^datasync_rows'"
curl -fsS "$BASE_URL/actuator/prometheus" | grep '^datasync_rows' || true

echo
echo "Smoke test passed."

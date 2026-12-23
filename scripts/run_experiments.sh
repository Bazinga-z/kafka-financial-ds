#!/usr/bin/env bash
set -euo pipefail

PF_PID=""
cleanup() {
  if [ -n "${PF_PID}" ] && kill -0 "${PF_PID}" 2>/dev/null; then
    kill "${PF_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if [ -n "${1:-}" ]; then
  PRODUCER_URL="$1"
elif [ -z "${PRODUCER_URL:-}" ]; then
  TARGET_PORT=$(kubectl get svc producer-service -o jsonpath='{.spec.ports[0].port}' 2>/dev/null || echo "8000")
  LOCAL_PORT=18000
  kubectl port-forward --address 127.0.0.1 svc/producer-service "${LOCAL_PORT}:${TARGET_PORT}" >/tmp/pf_producer.log 2>&1 &
  PF_PID=$!

  PRODUCER_URL=""
  for _ in $(seq 1 20); do
    if curl -fsS --max-time 2 "http://127.0.0.1:${LOCAL_PORT}/health" >/dev/null 2>&1 \
      || curl -fsS --max-time 2 "http://127.0.0.1:${LOCAL_PORT}/" >/dev/null 2>&1; then
      PRODUCER_URL="http://127.0.0.1:${LOCAL_PORT}"
      break
    fi
    sleep 0.5
  done

  if [ -z "${PRODUCER_URL}" ]; then
    echo "ERROR: Could not reach producer-service via port-forward. Check /tmp/pf_producer.log" >&2
    exit 1
  fi
fi
echo "Producer URL: $PRODUCER_URL"

echo "=== Experiment 1 & 4: Parallel Processing & Partition Ordering ==="
for i in 1 2 3 4 5; do
  curl -s -X POST "$PRODUCER_URL/transaction" -H "Content-Type: application/json" \
    -d "{\"event_id\": \"EXP1-ACC-100-${i}\", \"account_id\": \"ACC-100\", \"event_type\": \"DEPOSIT\", \"amount\": 100}" > /dev/null
  curl -s -X POST "$PRODUCER_URL/transaction" -H "Content-Type: application/json" \
    -d "{\"event_id\": \"EXP1-ACC-200-${i}\", \"account_id\": \"ACC-200\", \"event_type\": \"DEPOSIT\", \"amount\": 500}" > /dev/null
  curl -s -X POST "$PRODUCER_URL/transaction" -H "Content-Type: application/json" \
    -d "{\"event_id\": \"EXP1-ACC-300-${i}\", \"account_id\": \"ACC-300\", \"event_type\": \"DEPOSIT\", \"amount\": 15000}" > /dev/null
done

for _ in $(seq 1 20); do
  DESC_OUT=$(kubectl exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka-0.kafka-headless:9092 --group analytics-group --describe 2>/dev/null || true)
  if echo "$DESC_OUT" | awk '$3 == "financial-transactions" && $5 > 0 { if ($4 == "-" || $6 != "0") bad=1 } END { exit (bad ? 1 : 0) }'; then
    break
  fi
  sleep 1
done
sleep 1

kubectl exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless:9092 --group analytics-group --describe

echo "=== Experiment 2: Consumer Pod Failure & Rebalance ==="
VICTIM_POD=$(kubectl get pods -l app=consumer-analytics -o jsonpath='{.items[0].metadata.name}')
kubectl delete pod "$VICTIM_POD" --wait=false
sleep 10
kubectl exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-0.kafka-headless:9092 --group analytics-group --describe

echo "=== Experiment 3: Repeated Event / Replay (Idempotency) ==="
DUP_ID="DUP-TEST-999"
curl -s -X POST "$PRODUCER_URL/transaction" -H "Content-Type: application/json" \
  -d "{\"event_id\": \"$DUP_ID\", \"account_id\": \"ACC-DUP\", \"event_type\": \"DEPOSIT\", \"amount\": 1000}" > /dev/null
curl -s -X POST "$PRODUCER_URL/transaction" -H "Content-Type: application/json" \
  -d "{\"event_id\": \"$DUP_ID\", \"account_id\": \"ACC-DUP\", \"event_type\": \"DEPOSIT\", \"amount\": 1000}" > /dev/null
sleep 3
kubectl exec deployment/postgres -- psql -U postgres -d finance_db -c "SELECT * FROM account_balances WHERE account_id='ACC-DUP';"

echo "=== Experiment 5: Invalid Event & DLQ ==="
curl -s -X POST "$PRODUCER_URL/transaction" -H "Content-Type: application/json" \
  -d '{"account_id": "ACC-BAD", "event_type": "DEPOSIT", "amount": 100, "corrupt_payload": true}' > /dev/null
sleep 3
kubectl exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-0.kafka-headless:9092 --topic financial-transactions-dlq --from-beginning --timeout-ms 5000 || true

echo "=== Experiment 6: Offset Restart ==="
kubectl scale deployment consumer-analytics --replicas=0
kubectl wait --for=delete pod -l app=consumer-analytics --timeout=90s 2>/dev/null || true

GROUP_READY=0
for _ in $(seq 1 30); do
  GROUP_STATE=$(kubectl exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka-0.kafka-headless:9092 --group analytics-group --describe --state 2>/dev/null || true)
  if echo "$GROUP_STATE" | grep -qE '\bEmpty\b'; then
    GROUP_READY=1
    break
  fi
  sleep 2
done

if [ "$GROUP_READY" -eq 1 ]; then
  kubectl exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server kafka-0.kafka-headless:9092 --group analytics-group \
    --topic financial-transactions --reset-offsets --to-earliest --execute
else
  echo "WARNING: analytics-group did not reach Empty state in time; skipping offset reset." >&2
fi

kubectl scale deployment consumer-analytics --replicas=2
kubectl rollout status deployment/consumer-analytics --timeout=120s
sleep 5
kubectl exec deployment/postgres -- psql -U postgres -d finance_db -c "SELECT * FROM account_balances;"

echo "=== BONUS: Continuous Produce + Broker Failure & Recovery ==="
LOG_FILE="/tmp/bonus_continuous_produce.log"
: > "$LOG_FILE"
kubectl exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-0.kafka-headless:9092 --describe --topic financial-transactions

(
  for i in $(seq 1 60); do
    BODY=$(curl -s -w "\n%{http_code}" -X POST "$PRODUCER_URL/transaction" \
      -H "Content-Type: application/json" \
      -d "{\"event_id\":\"BONUS-${i}\",\"account_id\":\"ACC-BONUS\",\"event_type\":\"DEPOSIT\",\"amount\":10}")
    CODE=$(echo "$BODY" | tail -n1)
    echo "seq=${i} http=${CODE} ts=$(date +%s)" >> "$LOG_FILE"
    sleep 0.5
  done
) &
PROD_PID=$!

sleep 5
kubectl delete pod kafka-2 --wait=false
sleep 10
kubectl exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-0.kafka-headless:9092 --describe --topic financial-transactions

kubectl wait --for=condition=ready pod kafka-2 --timeout=180s
wait "$PROD_PID" || true
sleep 5

kubectl exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-0.kafka-headless:9092 --describe --topic financial-transactions

ACK_COUNT=$(grep -c "http=200" "$LOG_FILE" || true)
DB_COUNT=$(kubectl exec deployment/postgres -- psql -U postgres -d finance_db -t -A \
  -c "SELECT COUNT(*) FROM processed_events WHERE event_id LIKE 'BONUS-%';")
echo "Acknowledged by producer: ${ACK_COUNT} | Persisted in DB: ${DB_COUNT}"
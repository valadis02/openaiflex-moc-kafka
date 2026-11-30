#!/usr/bin/env bash
# Full demo: mock OET core -> our services -> replay data -> request envelopes.
# Run from the repo root:  bash scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== 1/4 mock OET core (Kafka + topics + measurement service)"
docker compose up -d --build
for i in $(seq 1 60); do
  [ -n "$(docker compose ps -q --status running measurement-service)" ] && break
  sleep 3
done
docker compose ps -a

echo "== 2/4 our services (flex-household, nilm)"
docker compose -f compose.openaiflex.yaml up -d --build
sleep 10   # let the consumers join their groups

echo "== 3/4 Lane 1 producer: 60 days, 3 houses -> Measurement.Raw"
# --build: the producer image is not rebuilt by "up --build" (it has a manual profile)
docker compose -f compose.openaiflex.yaml run --rm --build producer | tee /tmp/producer.log
N=$(grep -o 'done, [0-9]*' /tmp/producer.log | grep -o '[0-9]*$')
docker compose -f compose.openaiflex.yaml run --rm --build tools python tools/wait_stored.py "$N"

echo "== 4/4 day-ahead envelopes for 2026-03-01"
docker compose -f compose.openaiflex.yaml run --rm --build tools python tools/request_flex.py 2026-03-01

echo
echo "== logs (last lines)"
docker compose -f compose.openaiflex.yaml logs --tail 5 flex-household nilm
docker compose logs --tail 3 measurement-service
echo
echo "Stop everything: docker compose -f compose.openaiflex.yaml down && docker compose down -v"

#!/usr/bin/env bash
# Sourced only by the disposable multi-node check. The outer EXIT trap
# removes the fixture, including its Iceberg catalog, on any failure.
(
  set -euo pipefail
  [[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
  [[ $file == compose.multi-node.yaml ]]
  declare -F compose >/dev/null

  scheduler=$(compose ps -q lakespace-worker-scheduler)
  gateway=$(compose ps -q lakespace-gateway)
  mapfile -t executors < <(compose ps -q lakespace-executor)
  [[ -n $scheduler && -n $gateway && ${#executors[@]} == 2 ]]
  started() {
    docker inspect -f '{{.Id}} {{.State.StartedAt}} {{.State.Running}}' "$@"
  }
  original=$(started "$gateway" "${executors[@]}")
  previous=$(started "$scheduler")

  scan() {
    docker exec "$gateway" curl -fsS --max-time 5 http://127.0.0.1:32011/ready >/dev/null
    compose exec -T lakespace-web timeout 60 python - "$1" <<'PY'
import sys
from pathlib import Path
from app.sql_frontend.engine.assertion import load_assertion_key, sign_assertion
from app.sql_frontend.engine.gateway import GatewayClient

key = load_assertion_key(Path("/run/secrets/assertion_signing_key").read_text().strip(), "lakespace-app-1")
client = GatewayClient("grpc+tls://lakespace-gateway:32010",
                       tls_root_certs=Path("/lakespace-engine/tls/ca.crt").read_bytes())
attempt = int(sys.argv[1])
token = sign_assertion(key, principal="compose_check", role="checker",
                       security_context_version=1, session=f"scheduler-{attempt}")
table = "lake.scheduler_ci.orders"
with client.open_session(token) as session:
    if attempt == 0:
        session.update("CREATE SCHEMA lake.scheduler_ci")
        session.update(f"CREATE TABLE {table} (id BIGINT)")
        # Separate commits give the scan two independent data files.
        session.update(f"INSERT INTO {table} VALUES (1), (2)")
        session.update(f"INSERT INTO {table} VALUES (3), (4)")
    sql = f"SELECT COUNT(*), SUM(id) FROM {table} WHERE id > -{attempt + 1}"
    rows = [tuple(row.values()) for batch in session.query(sql).batches for row in batch.to_pylist()]
    if rows != [(4, 10)]:
        raise SystemExit("Scheduler probe returned incomplete or duplicate results")
PY
  }

  clear_scans() {
    local executor
    for executor in "${executors[@]}"; do
      docker exec "$executor" sh -ec ': > /tmp/scans.jsonl'
    done
  }

  # The gateway can return the right answer locally. Require fresh work
  # from each original executor on the same scan, even after a retry.
  both_scanned() {
    local executor
    for executor in "${executors[@]}"; do
      docker exec "$executor" cat /tmp/scans.jsonl || exit 1
    done | python3 -c '
import json, sys
scans = [json.loads(line) for line in sys.stdin]
ok = (len({s["executor"] for s in scans}) == 2
      and {s["partition"] for s in scans} == set(range(len(scans)))
      and {s["partitions"] for s in scans} == {len(scans)}
      and len({s["snapshot_id"] for s in scans}) == 1
      and sum(s["rows"] for s in scans) == 4
      and all(s["table"] == "scheduler_ci.orders" and s["works"] and s["rows"] > 0
              for s in scans))
sys.exit(0 if ok else 1)
'
  }

  distributed_scan() {
    local attempt=$1 deadline=$((SECONDS + 90))
    while (( SECONDS < deadline )); do
      clear_scans
      scan "$attempt"
      if both_scanned; then return 0; fi
      attempt=$((attempt + 1))
      sleep 2
    done
    echo "Both executors must finish a fresh scan of the same snapshot" >&2
    return 1
  }

  echo "Checking both executors before scheduler loss"
  distributed_scan 0
  clear_scans
  docker stop --timeout 5 "$scheduler" >/dev/null
  [[ $(docker inspect -f '{{.State.Running}}' "$scheduler") == false ]]
  echo "Checking the gateway read during scheduler loss"
  scan 100
  for executor in "${executors[@]}"; do
    docker exec "$executor" test ! -s /tmp/scans.jsonl
  done
  docker start "$scheduler" >/dev/null
  [[ $(started "$scheduler") != "$previous" ]]
  echo "Checking both executors after scheduler restart"
  distributed_scan 200
  [[ $(started "$gateway" "${executors[@]}") == "$original" ]] || {
    echo "The gateway or an executor restarted during scheduler recovery" >&2
    exit 1
  }
)

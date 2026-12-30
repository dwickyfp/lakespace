#!/usr/bin/env bash
# Runs only on the disposable CI host. The synthetic epoch exercises startup
# after cutover, without certifying an import or publishing a real epoch.
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
here=$(cd "$(dirname "$0")" && pwd)
# compose.yaml (single node) or compose.multi-node.yaml.
file=${1:-compose.yaml}
work=$(mktemp -d)
compose() { docker compose -p "full-stack-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}" -f "$work/compose.yaml" "$@"; }
cleanup() {
  result=$?
  compose ps -a || true
  if (( result != 0 )); then
    # Only traceback locations, exception class names and the startup checks'
    # refusals (which name a setting, never its value) enter the CI log.
    compose logs --no-color --no-log-prefix --tail 100 lakespace-web lakespace-proxy lakespace-scheduler lakespace-outbox-worker lakespace-engine-bootstrap lakespace-gateway lakespace-server |
      sed -nE '/^lakespace: /p; /^[[:space:]]*File "[/[:alnum:]_.-]+", line [0-9]+, in [[:alnum:]_<>]+$/p; s/^([[:alnum:]_.]*(Error|Exception|Mismatch|Denied|Failed))(:.*)?$/\1/p' |
      tail -80 || true
  fi
  compose down -v --remove-orphans || true
  sudo rm -rf "$work"
}
trap cleanup EXIT
epoch=$(cat /proc/sys/kernel/random/uuid)
gateway_ip=$(docker run --rm --add-host h:host-gateway alpine:3.21 sh -c "getent hosts h | cut -d' ' -f1")
schema=$(docker run --rm --network none --entrypoint python lakespace-backend:ci -c \
  'from app.core.metadata_schema import load_migrations; print(len(load_migrations()))')
# Hosted runners can already have a listener on 443. Let Docker reserve
# the host port atomically for this CI copy. Keep the edge listener and TLS.
sed -f "$here/check-scheduler.sed" \
    -e '/LAKESPACE_PROCESS_ROLE: query$/a\      LAKESPACE_TRACE_SAMPLE_PERCENT: "100"' \
    -e 's/"4406:4406"/"127.0.0.1::4406"/' \
    -e 's/"443:8443"/"127.0.0.1::8443"/' \
    -e 's/:__REQUIRED__/:ci/g' \
    -e 's/&public-host __REQUIRED__/\&public-host localhost/' \
    -e "s/LAKESPACE_PROXY_TLS_NAMES: __REQUIRED__,/LAKESPACE_PROXY_TLS_NAMES: localhost,$gateway_ip,/" \
    -e "s/&schema-version __REQUIRED__/\&schema-version '$schema'/" \
    -e "s/LAKESPACE_METADATA_EPOCH: __REQUIRED__/LAKESPACE_METADATA_EPOCH: $epoch/g" \
    -e "s/LAKESPACE_METADATA_BOOTSTRAP_DEPLOYMENT_ID: __REQUIRED__/LAKESPACE_METADATA_BOOTSTRAP_DEPLOYMENT_ID: $epoch/" \
    -e "s/LAKESPACE_RELEASE: __REQUIRED__/LAKESPACE_RELEASE: $GITHUB_SHA/" \
    -e "s/NOTEBOOK_PROXY_ADDRESS: __REQUIRED__/NOTEBOOK_PROXY_ADDRESS: $gateway_ip/" \
    -e "s/&metadata-database lakespace_control/\&metadata-database ${LAKESPACE_METADATA_DATABASE:-lakespace_control}/" \
    -e 's/WORKER_IMPERSONATION_USER: __REQUIRED__/WORKER_IMPERSONATION_USER: compose_check/' \
    -e 's/WORKER_IMPERSONATION_ROLE: __REQUIRED__/WORKER_IMPERSONATION_ROLE: checker/' \
    -e 's/{"users": \[\], "roles": \[\]}/{"users":[{"name":"compose_check"},{"name":"compose_reader"},{"name":"compose_monitor"}],"roles":[]}/' \
    "$here/$file" > "$work/compose.yaml"
sudo sh "$here/init-secrets.sh" "$work"
sudo openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
  -subj /CN=localhost -addext subjectAltName=DNS:localhost \
  -keyout "$work/secrets/edge_tls_key" -out "$work/secrets/edge_tls_cert" 2>/dev/null
openssl rand -hex 32 | sudo tee "$work/secrets/worker_impersonation_password" >/dev/null

compose up lakespace-config --exit-code-from lakespace-config
compose up -d --wait lakespace-metadata-db
compose run --rm lakespace-metadata-migrate
compose exec -T lakespace-metadata-db sh -ec \
  'export PGPASSWORD=$(cat /run/secrets/metadata_admin_password); exec psql -U lakespace_control_admin -d "$POSTGRES_DB" -v ON_ERROR_STOP=1' <<SQL
UPDATE lakespace_meta.deployment_state SET metadata_epoch='$epoch', maintenance=false;
-- The policy store alone grants roles (W5 R2): the policy file names the
-- check's identity and the store holds its role, written before the gateway
-- starts, as a fixture (triggers off, so no audit event or principal).
SET session_replication_role=replica;
INSERT INTO lakespace_meta.lakespace_roles (role_name,created_by,updated_by)
VALUES ('checker','compose-check','compose-check');
INSERT INTO lakespace_meta.lakespace_users (user_name,default_role,locked,created_by,updated_by)
VALUES ('compose_check','checker',false,'compose-check','compose-check');
INSERT INTO lakespace_meta.lakespace_user_roles (user_name,role_name,granted_by)
VALUES ('compose_check','checker','compose-check');
INSERT INTO lakespace_meta.lakespace_scope_privileges
  (scope,database_name,privilege,grantee_role,granted_by)
VALUES ('database','lake','USAGE','checker','compose-check'),
       ('database','lake','CREATE SCHEMA','checker','compose-check');
SET session_replication_role=origin;
SQL
# Seed both identities before the gateway first reads the role grants.
# Use the same actor-bound user repository as the web service. Fixture
# passwords reach only that process and the TLS client, both via stdin.
reader_password=7$(openssl rand -hex 24)
monitor_password=7$(openssl rand -hex 24)
printf '%s\n' "$reader_password" "$monitor_password" | \
  compose run --rm --no-deps -T lakespace-web python -c '
import asyncio
import sys
from app.core.metadata_process import close_process_metadata, open_process_metadata
from app.modules.access_control.security_context import SecurityContext
from app.modules.auth.user_store import LakeSpaceUserRepository

async def provision():
    db = await open_process_metadata("web")
    actor = SecurityContext("compose_fixture", "ACCOUNTADMIN", session_id="ci-provision")
    try:
        async with db.transaction(actor) as connection:
            users = LakeSpaceUserRepository(connection, actor)
            for name, role in [("compose_reader", "checker"), ("compose_monitor", "accountadmin")]:
                password = sys.stdin.readline().strip()
                if len(password) != 49:
                    raise SystemExit("Incomplete fixture input")
                await users.create_user(name, roles=[role], default_role=role,
                                        password=password, must_change_password=False)
    finally:
        await close_process_metadata(db, "web")

asyncio.run(provision())
'
compose up -d --wait --wait-timeout 600
address=$(compose port lakespace-edge 8443)
[[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]] || { echo "Missing CI edge port" >&2; exit 1; }
edge="https://localhost:${address##*:}"
curl -fsS --cacert "$work/secrets/edge_tls_cert" "$edge/" >/dev/null
python3 "$here/check-private-network.py" "full-stack-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}" "$file"
printf '%s\n' "$reader_password" "$monitor_password" | \
  python3 "$here/check-requests.py" "$edge" "$work/secrets/edge_tls_cert" >"$work/trace-query-id"
unset reader_password monitor_password
source "$here/check-traces.sh"
# lakespace-server forwards the API and keeps internal routes private.
# Without a session the web role refuses with its own JSON 401.
status=$(curl -sS -o /dev/null -w '%{http_code}' --cacert "$work/secrets/edge_tls_cert" \
  "$edge/api/v1/system/info")
[[ $status == 401 ]] || { echo "the API answered $status through the edge" >&2; exit 1; }
status=$(curl -sS -o /dev/null -w '%{http_code}' --cacert "$work/secrets/edge_tls_cert" \
  "$edge/api/v1/internal/llm/functions/complete")
[[ $status == 404 ]] || { echo "internal route answered $status through the edge" >&2; exit 1; }
# Check the app's structured refusal too. An unrelated HTTP 404 maps to
# the same gateway status and would otherwise make the SQL probe ambiguous.
body='{"user":"compose_check","role":"checker","query_id":"smoke","rows":[["startup check"]]}'
compose exec -T lakespace-gateway sh -ec '
  { printf "X-LakeSpace-Internal-Token: "; cat /run/secrets/gateway_internal_token; } |
    curl -sS --max-time 15 --header @- --json "$1" \
      http://lakespace-web:8000/api/v1/internal/llm/functions/complete
' sh "$body" | python3 -c 'import json,sys; assert json.load(sys.stdin)["error"]["message"] == "The AI function has no model configured"'
# An empty registry must answer with the gateway's mapped no-model error.
# This exercises registration, TLS login, caller identity, peer and token.
compose exec -T lakespace-web python - <<'PY'
from pathlib import Path
from app.sql_frontend.engine.assertion import load_assertion_key, sign_assertion
from app.sql_frontend.engine.gateway import GatewayClient, GatewayFailure
key = load_assertion_key(Path("/run/secrets/assertion_signing_key").read_text().strip(), "lakespace-app-1")
client = GatewayClient("grpc+tls://lakespace-gateway:32010", tls_root_certs=Path("/lakespace-engine/tls/ca.crt").read_bytes())
with client.open_session(sign_assertion(key, principal="compose_check", role="checker", security_context_version=1, session="compose-ci")) as session:
    try:
        list(session.query("SELECT AI_COMPLETE('startup check')").batches)
    except GatewayFailure as error:
        # The gateway names the function and repeats the app's refusal.
        if "AI_COMPLETE is not set up: The AI function has no model configured" not in str(error):
            raise
    else:
        raise AssertionError("empty registry unexpectedly returned a model response")
    # Python UDFs remain deferred. Require an explicit language refusal.
    try:
        session.update("CREATE FUNCTION m6_python_probe() RETURNS INT LANGUAGE PYTHON AS '1'")
    except GatewayFailure as error:
        if error.code != "LAKESPACE_FEATURE_UNSUPPORTED":
            raise AssertionError("unexpected UDF outcome " + str(error.code)) from None
    else:
        raise AssertionError("unsupported Python function was accepted")
    print("Gateway refused Python UDF creation")
PY
if [[ $file == compose.multi-node.yaml ]]; then
  # The distributed engine came up with the stack and stays up: the
  # scheduler and both executors run (an executor that cannot reach the
  # scheduler or load its configuration exits), and the gateway's
  # configuration names the scheduler.
  sleep 30
  running=$(compose ps --status running --format '{{.Service}}' | sort | uniq -c)
  grep -Eq '^ *1 lakespace-worker-scheduler$' <<<"$running" || { echo "the scheduler is not running" >&2; exit 1; }
  grep -Eq '^ *2 lakespace-executor$' <<<"$running" || { echo "two executors are not running" >&2; exit 1; }
  compose exec -T lakespace-gateway sh -ec \
    'grep -q "\"scheduler\": *\"lakespace-worker-scheduler:50050\"" /lakespace-engine/gateway.json'
  source "$here/check-scheduler.sh"
fi
source "$here/check-canary.sh"

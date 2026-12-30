#!/usr/bin/env bash
# Sourced by check-full-stack.sh. Both front doors use the same CI build,
# application roles and epoch. Only the temporary edge accepts cohort headers.
(
  set -euo pipefail
  [[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
  declare -F compose >/dev/null
  config="$work/canary"
  mkdir -m 755 "$config"
  candidate=
  router=
  cleanup_canary() {
    if [[ -n $router ]]; then docker stop "$router" >/dev/null || true; fi
    if [[ -n $candidate ]]; then docker stop "$candidate" >/dev/null || true; fi
  }
  trap cleanup_canary EXIT

  wait_healthy() {
    local id=$1
    shift
    for _ in {1..30}; do
      if docker exec "$id" "$@" http://127.0.0.1:8080/healthz >/dev/null 2>&1; then return 0; fi
      sleep 1
    done
    echo "Canary container failed readiness" >&2
    return 1
  }

  # Each server has only the front network. A one-off container has no
  # service alias, so the existing edge keeps its original upstream.
  upstream() {
    local ip
    ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1")
    [[ $ip =~ ^[0-9]+(\.[0-9]+){3}$ ]] || return 1
    echo "$ip:8000"
  }
  stable=$(upstream "$(compose ps -q lakespace-server)")
  candidate=$(compose run --rm -T -d --no-deps lakespace-server)
  wait_healthy "$candidate" curl -fsS --max-time 3
  trial=$(upstream "$candidate")
  [[ $trial != "$stable" ]]

  compose exec -T lakespace-edge cat /lakespace/edge-nginx.conf |
    sed -e '/upstream lakespace_server {/a\    include /canary/cohorts.conf;' \
        -e '/add_header Strict-Transport-Security/a\      add_header X-CI-Upstream $upstream_addr always;' \
        -e 's|proxy_pass http://lakespace_server;|proxy_pass http://$ci_route;|' > "$config/nginx.conf"
  cohorts() {
    printf 'map $http_x_ci_cohort $ci_route { default lakespace_server; 0 %s; }\n' "$1" > "$config/next"
    chmod 644 "$config/next"
    mv "$config/next" "$config/cohorts.conf"
  }
  chmod 644 "$config/nginx.conf"
  cohorts "$trial"
  router=$(compose run --rm -T -d --no-deps -p 127.0.0.1::8443 -v "$config:/canary:ro" \
    lakespace-edge nginx -c /canary/nginx.conf -g 'daemon off;')
  wait_healthy "$router" wget -q -O /dev/null
  address=$(docker port "$router" 8443/tcp)
  [[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]]
  probe() {
    curl -sS --max-time 10 --cacert "$work/secrets/edge_tls_cert" \
      -H "X-CI-Cohort: $1" -o /dev/null -w '%{http_code} %header{x-ci-upstream}' \
      "https://localhost:${address##*:}/api/v1/system/info"
  }

  expect_refusal() {
    local result
    result=$(probe "$1")
    [[ $result == "401 $2" ]] || { echo "Unexpected API status or upstream for cohort $1" >&2; return 1; }
  }

  # The health endpoint is local to nginx. Wait for Docker DNS to
  # resolve the stable upstream before measuring the cohort split.
  for _ in {1..15}; do
    [[ $(probe 1) == "401 $stable" ]] && break
    sleep 1
  done
  for cohort in {1..9}; do expect_refusal "$cohort" "$stable"; done
  expect_refusal 0 "$trial"
  echo "Canary TLS API split verified (9 stable, 1 candidate, all refused anonymous access)"

  docker stop "$candidate" >/dev/null
  candidate=
  failure=$(probe 0)
  [[ $failure == "502 $trial" || $failure == "504 $trial" ]] || {
    echo "Stopped candidate did not produce an isolated upstream failure" >&2
    exit 1
  }
  expect_refusal 1 "$stable"
  echo "Edge reported ${failure%% *} while stable served its cohort. Rolling back."
  cohorts lakespace_server
  docker exec "$router" nginx -t -c /canary/nginx.conf
  docker exec "$router" nginx -s reload -c /canary/nginx.conf
  # Reload is asynchronous. Old workers can finish in-flight requests.
  for _ in {1..10}; do
    [[ $(probe 0) == "401 $stable" ]] && break
    sleep 1
  done
  for cohort in {0..9}; do expect_refusal "$cohort" "$stable"; done
  [[ $(curl -sS --max-time 10 --cacert "$work/secrets/edge_tls_cert" -o /dev/null \
    -w '%{http_code}' "$edge/api/v1/system/info") == 401 ]]
  echo "Canary rollback verified (10 stable, original edge still serving)"
)

#!/usr/bin/env bash
# Sourced by check-full-stack.sh after the disposable edge query.
(
  set -euo pipefail
  [[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
  traces="$work/traces"
  mkdir -m 700 "$traces" "$traces/output"
  check_trace_records() { python3 "$here/check-traces.py" "$work/trace-query-id" "$traces" "$1"; }

  # The API exporter writes asynchronously. Keep both raw streams off disk.
  query=$(compose ps -q lakespace-query)
  gateway=$(compose ps -q lakespace-gateway)
  for attempt in {1..15}; do
    if docker logs --tail 500 "$query" 2>/dev/null | check_trace_records select; then
      break
    fi
    sleep 1
  done
  [[ -s "$traces/input.jsonl" ]] || { echo "Missing or invalid query trace" >&2; exit 1; }
  docker logs --tail 500 "$gateway" 2>&1 >/dev/null | check_trace_records audit

  cat > "$traces/collector.yaml" <<'YAML'
receivers:
  otlpjsonfile:
    include: [/input.jsonl]
    start_at: beginning
    include_file_name: false
exporters:
  file:
    path: /output/received.jsonl
service:
  pipelines:
    traces:
      receivers: [otlpjsonfile]
      exporters: [file]
YAML
  # Only the two validated OTLP records cross the collector boundary.
  collector=$(docker run -d --rm --network none --read-only --cap-drop ALL \
    --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --memory 256m --cpus 1 --pids-limit 64 --log-driver none \
    -v "$traces/collector.yaml:/collector.yaml:ro" \
    -v "$traces/input.jsonl:/input.jsonl:ro" -v "$traces/output:/output" \
    otel/opentelemetry-collector-contrib:0.140.0@sha256:ffc818ee108d0b934fd14207fd87ff247c9b64f344ed349d0b66c166c18a2312 \
    --config=/collector.yaml)
  trap 'docker stop -t 5 "$collector" >/dev/null 2>&1 || true' EXIT
  for attempt in {1..20}; do
    if check_trace_records received; then
      echo "Collector exported the edge HTTP and SQL spans linked to the Flight statement audit"
      exit 0
    fi
    sleep 1
  done
  echo "Collector did not export the correlated query spans" >&2
  exit 1
)

# Only the disposable multi-node fixture. With one slot per executor a
# two-partition scan needs both replicas. Keep credentials on private tmpfs.
s/LAKESPACE_ENGINE_CLUSTER_PARTITIONS: "16"/LAKESPACE_ENGINE_CLUSTER_PARTITIONS: "2"/
/^  lakespace-executor:$/,/^  [a-z]/ {
  /^    entrypoint:/c\
    entrypoint: ["sh", "-ec"]
  /^    command:/c\
    command:\
      - |\
        umask 077\
        sed '1s|^{|{"vcores":1,"evidence_file":"/tmp/scans.jsonl",|' /lakespace-engine/executor.json > /tmp/executor.json\
        exec /usr/local/bin/lakespace-worker executor --config /tmp/executor.json
}

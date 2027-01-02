#!/usr/bin/env bash
# Copy a verified checkpoint to a separate object store, lose the host's copy
# and the table's objects, then fetch, reload, restore and read (W5 R13).
# The copy store is its own object store server, with its own generated
# credentials and its own data, standing in for another host's store.
set -euo pipefail
source "$(dirname "$0")/service-loss-common.sh"

src_store=$("${compose[@]}" ps -q object-store)
init=$("${compose[@]}" ps -aq object-store-init)
[[ -n $src_store && -n $init ]]
store_image=$(docker inspect -f '{{.Image}}' "$src_store")
client_image=$(docker inspect -f '{{.Image}}' "$init")

work=$(mktemp -d "$RUNNER_TEMP/lakespace-dr-offhost.XXXXXXXX")
copy_store=
cleanup() {
    local status=$?
    if [[ -n $copy_store ]]; then docker rm -f "$copy_store" >/dev/null || status=1; fi
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT

LAKESPACE_DR_COPY_ACCESS_KEY_ID=dr$(openssl rand -hex 8)
LAKESPACE_DR_COPY_SECRET_ACCESS_KEY=$(openssl rand -hex 24)
export LAKESPACE_DR_COPY_ACCESS_KEY_ID LAKESPACE_DR_COPY_SECRET_ACCESS_KEY
export LAKESPACE_DR_COPY_BUCKET=lakespace-dr-copies
copy_store=$(RUSTFS_ACCESS_KEY=$LAKESPACE_DR_COPY_ACCESS_KEY_ID \
    RUSTFS_SECRET_KEY=$LAKESPACE_DR_COPY_SECRET_ACCESS_KEY \
    docker run -d --rm --publish 127.0.0.1::9000 \
    --tmpfs "/data:rw,size=${LAKESPACE_DR_COPY_STORE_SIZE:-1g},uid=10001,gid=10001" \
    -e RUSTFS_ACCESS_KEY -e RUSTFS_SECRET_KEY \
    -e RUSTFS_CONSOLE_ENABLE=false -e RUSTFS_REGION=us-east-1 -e RUSTFS_OBS_LOG_DIRECTORY= \
    --health-cmd 'curl -fsS http://localhost:9000/health/ready' --health-interval 1s \
    "$store_image")
ready "$copy_store"
listener=$(docker port "$copy_store" 9000/tcp)
[[ $listener =~ ^127\.0\.0\.1:[0-9]+$ ]]
export LAKESPACE_DR_COPY_ENDPOINT="http://$listener"
docker run --rm --network "container:$copy_store" -e RC_CONFIG_DIR=/tmp/rc \
    -e LAKESPACE_DR_COPY_ACCESS_KEY_ID -e LAKESPACE_DR_COPY_SECRET_ACCESS_KEY \
    -e LAKESPACE_DR_COPY_BUCKET --entrypoint /bin/sh "$client_image" -ec '
        rc alias set copy http://localhost:9000 "$LAKESPACE_DR_COPY_ACCESS_KEY_ID" "$LAKESPACE_DR_COPY_SECRET_ACCESS_KEY" >/dev/null
        rc bucket create "copy/$LAKESPACE_DR_COPY_BUCKET" >/dev/null
    '

# Leave a day for the interval between the first upload and the last marker.
export LAKESPACE_DR_LOCKED_BUCKET=lakespace-dr-locked
uv run --locked --project ../backend python - <<'PYTHON'
import os

import boto3
from botocore.config import Config

bucket = os.environ["LAKESPACE_DR_LOCKED_BUCKET"]
client = boto3.client(
    "s3",
    endpoint_url=os.environ["LAKESPACE_DR_COPY_ENDPOINT"],
    aws_access_key_id=os.environ["LAKESPACE_DR_COPY_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["LAKESPACE_DR_COPY_SECRET_ACCESS_KEY"],
    region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}, proxies={}),
)
client.create_bucket(Bucket=bucket, ObjectLockEnabledForBucket=True)
client.put_object_lock_configuration(
    Bucket=bucket,
    ObjectLockConfiguration={
        "ObjectLockEnabled": "Enabled",
        "Rule": {"DefaultRetention": {"Mode": "COMPLIANCE", "Days": 91}},
    },
)
PYTHON

export LAKESPACE_DR_EVIDENCE_DIR="$work"
test_phase offhost_copy::a_checkpoint_survives_host_loss_through_an_off_host_copy
jq -e '
    .retention.status == "VERIFIED" and .retention.required_days == 90 and
    .retention.checkpoint_id == .checkpoint_id and
    .retention.compliance_versions == .retention.versions_checked and
    (.retention.earliest_expiry_ms - .retention.last_write_ms) >= (90 * 86400000 + 1000) and
    .unlocked_bucket_refused == true and .incident_source == "recorded" and
    .rpo_ms == (.incident_at_ms - .recovery_point_ms) and
    .rpo_ms >= .recovery_point_age_at_copy_ms and
    .rpo_met == true and .rpo_ms <= .rpo_target_ms and
    .restore_rto_ms > 0 and .copy_ms > 0 and .fetch_ms > 0 and
    .recovery_from_copy_ms >= (.fetch_ms + .object_reload_ms + .restore_rto_ms) and
    .loss_to_native_read_ms >= .recovery_from_copy_ms
' "$work/offhost-copy.json" >/dev/null
{
    echo "### W5 R13 off-host copy drill"
    echo
    echo 'Recovery used the locked bucket. The unlocked control failed the retention check as expected. Timing ends at a verified native read. The drill does not measure write resumption.'
    echo
    echo '```json'
    cat "$work/offhost-copy.json"
    echo
    echo '```'
} >>"${GITHUB_STEP_SUMMARY:-/dev/null}"
cat "$work/offhost-copy.json"
echo "The copy store held a verified checkpoint; after host loss it was fetched, reloaded, restored VERIFIED and read natively."

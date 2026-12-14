#!/bin/sh
# Runs inside lakespace-lake-init (the `rc` client of the object store image)
# of docker/docker-compose-engine.yml. Idempotent.
#
# The app's buckets and its user, whose policy covers only those buckets.
# With Polaris's storage key set (profile `lakespace-engine`), also the lake
# bucket and Polaris's storage user, from the catalog-stack template.
set -eu
export RC_CONFIG_DIR="$(mktemp -d)"
rc alias set lake http://lakespace-lake:9000 \
  "$LAKESPACE_OBJECT_STORE_ROOT_USER" "$LAKESPACE_OBJECT_STORE_ROOT_PASSWORD" >/dev/null
for bucket in stages exports temp; do
  rc bucket create "lake/$bucket" --ignore-existing >/dev/null
done
cat > /tmp/app.json <<P
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":["arn:aws:s3:::stages/*","arn:aws:s3:::exports/*","arn:aws:s3:::temp/*"]},
 {"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation","s3:ListBucketMultipartUploads"],"Resource":["arn:aws:s3:::stages","arn:aws:s3:::exports","arn:aws:s3:::temp"]}]}
P
rc admin policy create lake/ lakespace-app /tmp/app.json >/dev/null
rc admin user add lake/ "$LAKESPACE_OBJECT_STORE_ACCESS_KEY" "$LAKESPACE_OBJECT_STORE_SECRET_KEY" >/dev/null
rc admin policy attach lake/ lakespace-app --user "$LAKESPACE_OBJECT_STORE_ACCESS_KEY" >/dev/null
echo "lakespace-lake-init: app buckets and user ready"

if [ -n "${POLARIS_S3_ACCESS_KEY:-}" ]; then
  # The template talks to `object-store`; here the store is `lakespace-lake`.
  sed 's#http://object-store:9000#http://lakespace-lake:9000#' /object-store-init.sh | sh
fi

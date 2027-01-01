#!/usr/bin/env bash
# CI check for backup-secrets.sh and init-secrets.sh (OPS-2), on a throwaway
# deployment directory: a second init-secrets.sh run keeps every key it
# made; a backup opens with its passphrase and matches the deployment; a
# wrong passphrase or a damaged archive is refused; a lost notification or
# cache key comes back with its owner and mode; a key that differs from the
# backup stops the restore before anything is written. No secret is printed.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
run() { if [ "$(id -u)" -eq 0 ]; then "$@"; else sudo "$@"; fi; }
work=$(mktemp -d)
cleanup() { run rm -rf "$work"; }
trap cleanup EXIT
deploy="$work/deploy"
pass="$work/passphrase"
archive="$work/secrets.enc"
od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$pass"
chmod 600 "$pass"
backup() { run env LAKESPACE_BACKUP_PASSPHRASE_FILE="$1" sh "$here/backup-secrets.sh" "${@:2}"; }
expect() {
  local want=$1 got=0
  shift
  "$@" >"$work/out" 2>&1 || got=$?
  if [ "$got" -ne "$want" ]; then
    echo "check-backup-secrets: expected exit $want, got $got from: $*" >&2
    cat "$work/out" >&2
    exit 1
  fi
}
sums() { run sh -c 'cd "$1" && sha256sum gateway_notification_key gateway_cache_key' sh "$deploy/secrets"; }

echo "check-backup-secrets: init-secrets.sh twice keeps the keys"
run sh "$here/init-secrets.sh" "$deploy" >/dev/null
first=$(sums)
run sh "$here/init-secrets.sh" "$deploy" >/dev/null
[ "$(sums)" = "$first" ] || { echo "init-secrets.sh replaced a key" >&2; exit 1; }
for k in gateway_notification_key gateway_cache_key; do
  [ "$(run stat -c '%u %a' "$deploy/secrets/$k")" = "10010 600" ] || {
    echo "$k has the wrong owner or mode" >&2; exit 1; }
done

echo "check-backup-secrets: backup, then verify against the deployment"
expect 0 backup "$pass" backup "$deploy" "$archive"
expect 73 backup "$pass" backup "$deploy" "$archive"
expect 0 backup "$pass" verify "$archive" "$deploy"
grep -q '^same     gateway_notification_key$' "$work/out"
# Neither the archive nor any output holds a key in the clear.
for k in gateway_notification_key gateway_cache_key; do
  value=$(run cat "$deploy/secrets/$k")
  ! run grep -qF "$value" "$archive"
  ! grep -qF "$value" "$work/out"
done

echo "check-backup-secrets: a wrong passphrase and a damaged archive are refused"
wrong="$work/wrong"
od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$wrong"
expect 65 backup "$wrong" verify "$archive"
damaged="$work/damaged.enc"
run cp "$archive" "$damaged"
run cp "$archive.sha256" "$damaged.sha256"
run dd if=/dev/urandom of="$damaged" bs=1 count=16 seek=64 conv=notrunc status=none
expect 65 backup "$pass" verify "$damaged"
run rm "$damaged.sha256"
expect 65 backup "$pass" verify "$damaged"

echo "check-backup-secrets: lost keys come back"
run rm "$deploy/secrets/gateway_notification_key" "$deploy/secrets/gateway_cache_key"
expect 2 backup "$pass" verify "$archive" "$deploy"
grep -q '^missing  gateway_notification_key$' "$work/out"
expect 0 backup "$pass" restore "$archive" "$deploy"
[ "$(sums)" = "$first" ] || { echo "restored keys differ" >&2; exit 1; }
for k in gateway_notification_key gateway_cache_key; do
  [ "$(run stat -c '%u %a' "$deploy/secrets/$k")" = "10010 600" ] || {
    echo "restored $k has the wrong owner or mode" >&2; exit 1; }
done

echo "check-backup-secrets: a different key stops the restore"
run rm "$deploy/secrets/gateway_notification_key"
openssl rand -hex 32 | run tee "$deploy/secrets/gateway_cache_key" >/dev/null
expect 75 backup "$pass" restore "$archive" "$deploy"
[ ! -e "$deploy/secrets/gateway_notification_key" ] || {
  echo "the refused restore wrote a file" >&2; exit 1; }
expect 2 backup "$pass" verify "$archive" "$deploy"
grep -q '^differs  gateway_cache_key$' "$work/out"
echo "check-backup-secrets: passed"

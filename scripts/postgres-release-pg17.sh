#!/usr/bin/env bash
# Release one PostgreSQL 17 volume that scripts/postgres-upgrade.sh left as
# the copy to go back to, once the stack has run on its PostgreSQL 18 copy.
# This deletes the 17 volume: run it only when the owner has agreed to.
#
#   POSTGRES_RELEASE_OLD_VOLUME=lakespace_metadata_db \
#   POSTGRES_RELEASE_NEW_VOLUME=lakespace_metadata_db_pg18 \
#   POSTGRES_RELEASE_ARCHIVE=/backups/metadata_db-pg17.tar.enc \
#   LAKESPACE_BACKUP_PASSPHRASE_FILE=/root/lakespace-backup-pass \
#     sudo -E scripts/postgres-release-pg17.sh
#
# Without POSTGRES_RELEASE_CONFIRM it only checks and says what it would do.
# With POSTGRES_RELEASE_CONFIRM set to the 17 volume's name, it:
#   1. checks that the 17 volume holds a PostgreSQL 17 cluster, the 18 volume
#      a cleanly shut down PostgreSQL 18 cluster, and that no container (not
#      even a stopped one: run `docker compose down` without -v first) uses
#      either volume;
#   2. writes the 17 volume into POSTGRES_RELEASE_ARCHIVE, encrypted
#      (AES-256-CBC, PBKDF2, 600000 iterations) with the passphrase file, and
#      a .sha256 beside it, then reads the archive back and checks that it
#      holds the cluster;
#   3. removes the 17 volume.
# The archive is the last copy of the PostgreSQL 17 data: keep it off the
# host until the 18 cluster is in a verified backup. Compose creates the 17
# volume again empty at the next start, which the start check ignores.
#
# To bring the 17 data back from the archive into a new volume:
#   LAKESPACE_BACKUP_PASSPHRASE_FILE=... POSTGRES_RELEASE_ARCHIVE=... \
#   POSTGRES_RELEASE_RESTORE_VOLUME=lakespace_metadata_db_pg17_restored \
#     sudo -E scripts/postgres-release-pg17.sh restore
#
# Exit status: 0 done (or the restore finished), 1 a check failed, 2 a
# setting is missing, 3 every check passed but nothing was removed because
# POSTGRES_RELEASE_CONFIRM is not the 17 volume's name.
set -euo pipefail

# The image postgres-upgrade.sh uses: it has the 17 and 18 binaries.
IMAGE="tianon/postgres-upgrade:17-to-18@sha256:5811df7a81b72fa8a5cea3b659ecd0bf8ec9f67114182a2ad371a81404923808"
ITER=600000
say() { echo "postgres-release-pg17: $*"; }
fail() { echo "postgres-release-pg17: $2" >&2; exit "$1"; }
need() { [ -n "${!1:-}" ] || fail 2 "set $1"; }

command -v openssl >/dev/null || fail 2 "OpenSSL 1.1.1 or later is required"
need POSTGRES_RELEASE_ARCHIVE
need LAKESPACE_BACKUP_PASSPHRASE_FILE
pass=$LAKESPACE_BACKUP_PASSPHRASE_FILE
[ -s "$pass" ] || fail 2 "the passphrase file is missing or empty"
[ "$(wc -c <"$pass")" -ge 16 ] || fail 2 "the passphrase must be at least 16 characters"
archive=$POSTGRES_RELEASE_ARCHIVE
[ -d "$(dirname "$archive")" ] || fail 2 "the archive's directory does not exist"

decrypt() { openssl enc -d -aes-256-cbc -pbkdf2 -iter "$ITER" -pass "file:$pass" -in "$archive"; }
digest() { sha256sum "$1" | cut -d' ' -f1; }

if [ "${1:-}" = restore ]; then
  need POSTGRES_RELEASE_RESTORE_VOLUME
  target=$POSTGRES_RELEASE_RESTORE_VOLUME
  [ -f "$archive" ] || fail 1 "no archive at $archive"
  [ -f "$archive.sha256" ] || fail 1 "no $archive.sha256 beside the archive"
  [ "$(digest "$archive")" = "$(cut -d' ' -f1 "$archive.sha256")" ] \
    || fail 1 "$archive does not match $archive.sha256"
  if docker volume inspect "$target" >/dev/null 2>&1; then
    fail 1 "volume $target exists; name a new one"
  fi
  docker volume create "$target" >/dev/null
  decrypt | docker run --rm -i --network none --entrypoint tar -v "$target:/v" "$IMAGE" \
    -xpf - -C /v --numeric-owner
  say "the PostgreSQL 17 data is back in volume $target"
  exit 0
fi

need POSTGRES_RELEASE_OLD_VOLUME
need POSTGRES_RELEASE_NEW_VOLUME
old=$POSTGRES_RELEASE_OLD_VOLUME
new=$POSTGRES_RELEASE_NEW_VOLUME
[ "$old" != "$new" ] || fail 2 "the 17 and 18 volumes must differ"
for v in "$old" "$new"; do
  docker volume inspect "$v" >/dev/null 2>&1 || fail 1 "volume $v does not exist"
done
probe() {
  docker run --rm --network none --entrypoint sh -v "$1:/v:ro" "$IMAGE" -c "cat /v/$2 2>/dev/null || true"
}
[ "$(probe "$old" PG_VERSION)" = 17 ] || fail 1 "$old holds no PostgreSQL 17 cluster"
[ "$(probe "$new" 18/docker/PG_VERSION)" = 18 ] || fail 1 "$new holds no PostgreSQL 18 cluster: upgrade first"
state=$(docker run --rm --network none --entrypoint sh -v "$new:/v:ro" "$IMAGE" -c \
  '/usr/lib/postgresql/18/bin/pg_controldata /v/18/docker | sed -n "s/^Database cluster state: *//p"')
[ "$state" = "shut down" ] \
  || fail 1 "the PostgreSQL 18 cluster in $new is not cleanly shut down (state: ${state:-unknown}); stop the stack"
for v in "$old" "$new"; do
  users=$(docker ps -a --filter "volume=$v" --format '{{.Names}}' | tr '\n' ' ')
  [ -z "${users// /}" ] || fail 1 "containers use $v (${users% }): run 'docker compose down' (without -v) first"
done
[ ! -e "$archive" ] || fail 1 "$archive exists; choose a new name"
say "checks passed: $old holds PostgreSQL 17, $new a cleanly stopped PostgreSQL 18, and no container uses either"

if [ "${POSTGRES_RELEASE_CONFIRM:-}" != "$old" ]; then
  say "nothing removed. To archive $old into $archive and remove it, set POSTGRES_RELEASE_CONFIRM=$old"
  exit 3
fi

say "archiving $old into $archive"
umask 077
docker run --rm --network none --entrypoint tar -v "$old:/v:ro" "$IMAGE" -C /v --numeric-owner -cf - . \
  | openssl enc -aes-256-cbc -pbkdf2 -iter "$ITER" -salt -pass "file:$pass" -out "$archive.tmp"
mv "$archive.tmp" "$archive"
printf '%s  %s\n' "$(digest "$archive")" "$(basename "$archive")" >"$archive.sha256"
# The archive must read back as the cluster before anything is removed.
version=$(decrypt | tar -xOf - ./PG_VERSION) || fail 1 "the archive cannot be read back; $old was kept"
[ "$version" = 17 ] || fail 1 "the archive does not hold the PostgreSQL 17 cluster; $old was kept"
say "archive checked ($(du -h "$archive" | cut -f1)); removing $old"
docker volume rm "$old" >/dev/null
say "$old removed; its data is in $archive (keep it off the host)"

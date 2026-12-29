#!/usr/bin/env bash
# Upgrade one PostgreSQL 17 data volume to PostgreSQL 18 in a new volume.
#
# pg_upgrade runs in copy mode: the PostgreSQL 17 volume is read and left as
# it is, the copy to go back to, and the cluster is written into the new
# volume under 18/docker, where the postgres:18 image keeps it. Roles,
# passwords, databases, grants and planner statistics move with it. Run it
# with the stack stopped, once for each database volume:
#
#   POSTGRES_UPGRADE_OLD_VOLUME=lakespace_metadata_db \
#   POSTGRES_UPGRADE_NEW_VOLUME=lakespace_metadata_db_pg18 \
#   POSTGRES_UPGRADE_SUPERUSER=lakespace_control_admin \
#   POSTGRES_UPGRADE_PASSWORD_FILE=/srv/lakespace/secrets/metadata_admin_password \
#     sudo -E scripts/postgres-upgrade.sh
#
# Settings (environment). The password is read from its file and never
# printed or passed as an argument:
#   POSTGRES_UPGRADE_OLD_VOLUME     the PostgreSQL 17 volume (its data at the top)
#   POSTGRES_UPGRADE_NEW_VOLUME     the PostgreSQL 18 volume; created if missing
#   POSTGRES_UPGRADE_SUPERUSER      the cluster's bootstrap superuser (POSTGRES_USER)
#   POSTGRES_UPGRADE_PASSWORD_FILE  file holding that superuser's password
#
# Exit status 0 means the new volume holds the upgraded cluster, or already
# held one. Nothing is deleted.
set -euo pipefail

# pg_upgrade from 17 to 18 with both releases' binaries
# (github.com/tianon/docker-postgres-upgrade), only to run the upgrade.
UPGRADE_IMAGE="tianon/postgres-upgrade:17-to-18@sha256:5811df7a81b72fa8a5cea3b659ecd0bf8ec9f67114182a2ad371a81404923808"

need() { [ -n "${!1:-}" ] || { echo "postgres-upgrade: set $1" >&2; exit 2; }; }
for v in OLD_VOLUME NEW_VOLUME SUPERUSER PASSWORD_FILE; do
  need "POSTGRES_UPGRADE_$v"
done
old=$POSTGRES_UPGRADE_OLD_VOLUME
new=$POSTGRES_UPGRADE_NEW_VOLUME
user=$POSTGRES_UPGRADE_SUPERUSER
case $user in *[!A-Za-z0-9_]*|'') echo "postgres-upgrade: the superuser name must be letters, digits and _" >&2; exit 2;; esac
pw=$(cd "$(dirname "$POSTGRES_UPGRADE_PASSWORD_FILE")" && pwd)/$(basename "$POSTGRES_UPGRADE_PASSWORD_FILE")
[ -e "$pw" ] || { echo "postgres-upgrade: the password file does not exist" >&2; exit 2; }
docker volume inspect "$old" >/dev/null 2>&1 || { echo "postgres-upgrade: volume $old does not exist" >&2; exit 2; }

probe() { docker run --rm --entrypoint sh -v "$1:/v:ro" "$UPGRADE_IMAGE" -c "cat /v/$2 2>/dev/null || true"; }

docker volume create "$new" >/dev/null
if [ "$(probe "$new" 18/docker/PG_VERSION)" = 18 ]; then
  echo "postgres-upgrade: $new already holds a PostgreSQL 18 cluster; nothing to do"
  exit 0
fi
version=$(probe "$old" PG_VERSION)
[ "$version" = 17 ] || { echo "postgres-upgrade: $old holds no PostgreSQL 17 cluster (PG_VERSION: ${version:-none})" >&2; exit 1; }
if [ -n "$(docker run --rm --entrypoint sh -v "$new:/v:ro" "$UPGRADE_IMAGE" -c 'ls -A /v')" ]; then
  echo "postgres-upgrade: $new is not empty and holds no finished upgrade; remove it or name another volume" >&2
  exit 1
fi
if docker ps --filter "volume=$old" --format '{{.Names}}' | grep -q .; then
  echo "postgres-upgrade: a running container uses $old; stop the stack first" >&2
  exit 1
fi

suffix=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
secret_volume="postgres-upgrade-secret-$suffix"
cleanup() { docker volume rm "$secret_volume" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# The password reaches the upgrade only as a file readable by its postgres
# user: initdb takes it for the new superuser and libpq for both servers.
docker volume create "$secret_volume" >/dev/null
docker run --rm --entrypoint sh -v "$pw:/in:ro" -v "$secret_volume:/s" "$UPGRADE_IMAGE" \
  -c 'umask 077; cat /in > /s/password; chown -R postgres:postgres /s; chmod 700 /s'

# The old cluster's settings decide the new one's: the same superuser,
# encoding, locale and SCRAM authentication, and data checksums only if the
# old cluster had them (PostgreSQL 18 turns them on by default; pg_upgrade
# needs both to match).
checksums=$(docker run --rm --entrypoint sh -v "$old:/var/lib/postgresql/17/data:ro" "$UPGRADE_IMAGE" \
  -c '/usr/lib/postgresql/17/bin/pg_controldata /var/lib/postgresql/17/data | sed -n "s/^Data page checksum version: *//p"')
if [ "$checksums" = 0 ]; then checksum_arg=--no-data-checksums; else checksum_arg=--data-checksums; fi

run_upgrade() {
  docker run --rm --network none \
    -v "$new:/var/lib/postgresql" \
    -v "$old:/var/lib/postgresql/17/data" \
    -v "$secret_volume:/run/upgrade-secret:ro" \
    -e PGDATAOLD=/var/lib/postgresql/17/data \
    -e PGDATANEW=/var/lib/postgresql/18/docker \
    -e PGUSER="$user" \
    -e POSTGRES_INITDB_ARGS="-U $user --pwfile=/run/upgrade-secret/password --auth-local=scram-sha-256 --auth-host=scram-sha-256 $checksum_arg" \
    --entrypoint sh "$UPGRADE_IMAGE" -c \
    'export PGPASSWORD="$(cat /run/upgrade-secret/password)"; exec docker-upgrade pg_upgrade "$@"' sh "$@"
}

echo "postgres-upgrade: checking $old against PostgreSQL 18"
run_upgrade --check
echo "postgres-upgrade: copying $old into $new"
run_upgrade
echo "postgres-upgrade: $new holds the PostgreSQL 18 cluster; $old is unchanged and stays as the copy to go back to"

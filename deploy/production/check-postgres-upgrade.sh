#!/usr/bin/env bash
# CI check for scripts/postgres-upgrade.sh on throwaway volumes: a
# PostgreSQL 17 cluster set up as compose.yaml sets up its databases (SCRAM,
# a named superuser, a second login, data with a text index) is upgraded into
# a new volume; PostgreSQL 18 then serves the same data and passwords, the 17
# volume is unchanged, and the production entrypoint guard refuses to start
# PostgreSQL 18 on an empty volume beside unupgraded 17 data.
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
compose="$repo/deploy/production/compose.yaml"
# The release the stack ran before PostgreSQL 18.
pg17=postgres:17.12-bookworm@sha256:b05ed042e6779f57c6a9b67eb475035c254a7ac8b6dfb1280491aa5bd83da3b8
pg18=$(grep -m1 -o 'postgres:18[^ ]*' "$compose")
suffix=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
old="pgup-check-old-$suffix" new="pgup-check-new-$suffix" net="pgup-check-$suffix"
work=$(mktemp -d)
cleanup() {
  docker rm -f "pgup17-$suffix" "pgup18-$suffix" "pgupguard-$suffix" >/dev/null 2>&1 || true
  docker volume rm "$old" "$new" "pgup-check-empty-$suffix" "pgup-check-restored-$suffix" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

admin_pw=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
app_pw=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
printf '%s' "$admin_pw" > "$work/admin_password"
docker network create "$net" >/dev/null

wait_ready() {
  for _ in $(seq 60); do
    docker exec "$1" pg_isready -h 127.0.0.1 -U check_admin -d checkdb >/dev/null 2>&1 && return 0
    sleep 1
  done
  docker logs "$1" >&2; return 1
}
sql() { docker exec -e PGPASSWORD="$admin_pw" "$1" psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U check_admin -d checkdb -Atc "$2"; }

echo "check-postgres-upgrade: PostgreSQL 17 with data"
docker run -d --name "pgup17-$suffix" --network "$net" \
  -e POSTGRES_DB=checkdb -e POSTGRES_USER=check_admin -e POSTGRES_PASSWORD="$admin_pw" \
  -e POSTGRES_INITDB_ARGS="--auth-local=scram-sha-256 --auth-host=scram-sha-256" \
  -v "$old:/var/lib/postgresql/data" "$pg17" postgres -c password_encryption=scram-sha-256 >/dev/null
wait_ready "pgup17-$suffix"
sql "pgup17-$suffix" "CREATE ROLE check_app LOGIN PASSWORD '$app_pw';
  CREATE TABLE notes (id int PRIMARY KEY, body text NOT NULL);
  CREATE INDEX notes_body ON notes (body);
  INSERT INTO notes SELECT g, 'note ' || g FROM generate_series(1, 5000) g;
  GRANT SELECT ON notes TO check_app;
  ANALYZE notes;" >/dev/null
before=$(sql "pgup17-$suffix" "SELECT count(*), md5(string_agg(body, ',' ORDER BY id)) FROM notes")
docker stop "pgup17-$suffix" >/dev/null

echo "check-postgres-upgrade: the entrypoint guard refuses PostgreSQL 18 beside unupgraded data"
guard=$(python3 - "$compose" <<'PY'
import sys, yaml
entry = yaml.safe_load(open(sys.argv[1]))["services"]["lakespace-catalog-db"]["entrypoint"]
print(entry[4].replace("$$", "$"))
PY
)
if docker run --name "pgupguard-$suffix" -e POSTGRES_PASSWORD=x \
     -v "pgup-check-empty-$suffix:/var/lib/postgresql" -v "$old:/lakespace-pg17:ro" \
     --entrypoint sh "$pg18" -c "$guard" docker-entrypoint.sh postgres >"$work/guard.log" 2>&1; then
  echo "check-postgres-upgrade: PostgreSQL 18 started beside unupgraded 17 data" >&2; exit 1
fi
grep -q "not upgraded yet" "$work/guard.log" || { cat "$work/guard.log" >&2; exit 1; }

echo "check-postgres-upgrade: upgrade"
POSTGRES_UPGRADE_OLD_VOLUME="$old" POSTGRES_UPGRADE_NEW_VOLUME="$new" \
POSTGRES_UPGRADE_SUPERUSER=check_admin POSTGRES_UPGRADE_PASSWORD_FILE="$work/admin_password" \
  bash "$repo/scripts/postgres-upgrade.sh"
# A second run finds the finished upgrade and changes nothing.
POSTGRES_UPGRADE_OLD_VOLUME="$old" POSTGRES_UPGRADE_NEW_VOLUME="$new" \
POSTGRES_UPGRADE_SUPERUSER=check_admin POSTGRES_UPGRADE_PASSWORD_FILE="$work/admin_password" \
  bash "$repo/scripts/postgres-upgrade.sh" | grep -q "nothing to do"

echo "check-postgres-upgrade: PostgreSQL 18 serves the same data and passwords"
docker run -d --name "pgup18-$suffix" --network "$net" -e POSTGRES_PASSWORD=unused \
  -v "$new:/var/lib/postgresql" "$pg18" postgres -c password_encryption=scram-sha-256 >/dev/null
wait_ready "pgup18-$suffix"
[ "$(sql "pgup18-$suffix" "SHOW server_version_num" | cut -c1-2)" = 18 ]
after=$(sql "pgup18-$suffix" "SELECT count(*), md5(string_agg(body, ',' ORDER BY id)) FROM notes")
[ "$before" = "$after" ] || { echo "check-postgres-upgrade: data differs: $before vs $after" >&2; exit 1; }
# The index answers: psql 18 prints every result of a multi-statement -c, so
# the setting goes in PGOPTIONS rather than a SET.
[ "$(docker exec -e PGPASSWORD="$admin_pw" -e PGOPTIONS='-c enable_seqscan=off' "pgup18-$suffix" \
     psql -v ON_ERROR_STOP=1 -h 127.0.0.1 -U check_admin -d checkdb -Atc "SELECT count(*) FROM notes WHERE body = 'note 42'")" = 1 ]
[ "$(docker exec -e PGPASSWORD="$app_pw" "pgup18-$suffix" psql -h 127.0.0.1 -U check_app -d checkdb -Atc 'SELECT count(*) FROM notes')" = 5000 ]
if docker exec -e PGPASSWORD=wrong "pgup18-$suffix" psql -h 127.0.0.1 -U check_app -d checkdb -Atc 'SELECT 1' >/dev/null 2>&1; then
  echo "check-postgres-upgrade: a wrong password was accepted" >&2; exit 1
fi
[ "$(docker run --rm --entrypoint cat -v "$old:/v:ro" "$pg18" /v/PG_VERSION)" = 17 ]

echo "check-postgres-upgrade: releasing the 17 volume waits for a stopped stack and a confirmation"
od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$work/passphrase"
release() {
  local want=$1 got=0
  shift
  env POSTGRES_RELEASE_OLD_VOLUME="$old" POSTGRES_RELEASE_NEW_VOLUME="$new" \
    POSTGRES_RELEASE_ARCHIVE="$work/pg17.tar.enc" LAKESPACE_BACKUP_PASSPHRASE_FILE="$work/passphrase" \
    "$@" bash "$repo/scripts/postgres-release-pg17.sh" >"$work/release.log" 2>&1 || got=$?
  [ "$got" -eq "$want" ] || { echo "release: expected exit $want, got $got" >&2; cat "$work/release.log" >&2; exit 1; }
}
# PostgreSQL 18 still runs on the new volume.
release 1 POSTGRES_RELEASE_CONFIRM="$old"
docker stop "pgup18-$suffix" >/dev/null
# Stopped containers still hold both volumes.
release 1 POSTGRES_RELEASE_CONFIRM="$old"
grep -q "docker compose down" "$work/release.log"
docker rm "pgup17-$suffix" "pgup18-$suffix" "pgupguard-$suffix" >/dev/null
# Every check passes, but without the volume's name nothing is removed.
release 3
release 3 POSTGRES_RELEASE_CONFIRM=wrong
docker volume inspect "$old" >/dev/null
[ ! -e "$work/pg17.tar.enc" ]
release 0 POSTGRES_RELEASE_CONFIRM="$old"
if docker volume inspect "$old" >/dev/null 2>&1; then
  echo "check-postgres-upgrade: the 17 volume was not removed" >&2; exit 1
fi
! grep -aq "note 42" "$work/pg17.tar.enc"
echo "check-postgres-upgrade: the archive brings the 17 cluster back"
env POSTGRES_RELEASE_ARCHIVE="$work/pg17.tar.enc" LAKESPACE_BACKUP_PASSPHRASE_FILE="$work/passphrase" \
  POSTGRES_RELEASE_RESTORE_VOLUME="pgup-check-restored-$suffix" \
  bash "$repo/scripts/postgres-release-pg17.sh" restore >/dev/null
docker run -d --name "pgup17-$suffix" --network "$net" \
  -v "pgup-check-restored-$suffix:/var/lib/postgresql/data" "$pg17" >/dev/null
wait_ready "pgup17-$suffix"
restored=$(sql "pgup17-$suffix" "SELECT count(*), md5(string_agg(body, ',' ORDER BY id)) FROM notes")
[ "$restored" = "$before" ] || { echo "check-postgres-upgrade: restored data differs" >&2; exit 1; }
echo "check-postgres-upgrade: ok"

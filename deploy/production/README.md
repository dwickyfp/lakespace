# LakeSpace production Compose (W5 R12)

[`compose.yaml`](compose.yaml) is the single-host production deployment for
after the W5 cutover. Governed SQL runs on the LakeSpace engine through
`lakespace-gateway`. Polaris is the Iceberg
catalog, RustFS is the object store, and PostgreSQL 18 holds the metadata
database (`lakespace_control`) and the engine database. The file has no
StarRocks and no Ranger.

The file in Git is a credential-free template. The deployment copy lives
outside Git, in a directory only the operator can read, next to its
`secrets/` directory:

```text
/srv/lakespace/            mode 700, root
├── compose.yaml           this template, with every __REQUIRED__ replaced
└── secrets/               mode 711; one file per secret (init-secrets.sh)
```

Status: CI checks that the file resolves, follows the rules under
[What CI checks](#what-ci-checks), refuses to start without its secrets, and
starts its infrastructure from generated secrets. The application roles, the
gateway, Polaris and OpenSandbox have not yet started together from this file
on a production host: see [Open items](#open-items).

## Single node or multi-node

Two files, the same deployment:

| File | Engine | Use it when |
|---|---|---|
| [`compose.yaml`](compose.yaml) | The gateway plans and runs every query itself | One host, the default |
| [`compose.multi-node.yaml`](compose.multi-node.yaml) | The gateway sends large reads to `lakespace-worker-scheduler`, which splits them over `lakespace-executor` containers | Reads are large enough to share between engine nodes |

The multi-node file is written from `compose.yaml` by
[`multi-node.py`](multi-node.py): it adds the scheduler and two executors
and names the scheduler to the engine bootstrap. Edit `compose.yaml`, then
run `python3 multi-node.py`; CI fails when the generated file is out of
date. Everything below applies to both files.

- Add executors without a restart:
  `docker compose -f compose.multi-node.yaml up -d --scale lakespace-executor=4`.
- All engine nodes run on one Docker host. Traffic between the gateway, the
  scheduler and executors is plain gRPC and Flight on the internal catalog
  network; executors on other hosts need TLS between them, which is not
  built ([distributed workers](../../docs/architecture/native-engine/DISTRIBUTED_WORKERS.md)).
- The scheduler's and executors' health checks show only that the process is
  alive.
- The application roles (web, query, proxy, workers) stay one container each
  in both files: they are not proven safe as replicas.

To try either file on one machine, see [Run it on one machine](#run-it-on-one-machine);
`LAKESPACE_LOCAL_COMPOSE=compose.multi-node.yaml scripts/prod-local-up.sh up`
starts the multi-node one.

## Services

| Service | Role | Network |
|---|---|---|
| `lakespace-config` | One-shot on every start: writes the inline configuration files at the end of `compose.yaml` into the `config` volume, which other services mount read-only. Compose cannot place an inline config in a read-only container | none |
| `lakespace-edge` | nginx: HTTPS on 443 (everything to `lakespace-server`) and the MySQL protocol on 4406. The only published ports | front |
| `lakespace-server` | The HTTP front door ([`engine/crates/lakespace-server`](../../engine/crates/lakespace-server)): `/` to the frontend, `/api` to the web, query and execution roles by its [route manifest](../../engine/crates/lakespace-server/routes.json); internal and management paths answer 404 | front |
| `lakespace-frontend` | The single-page app ([`docker/frontend.Dockerfile`](../../docker/frontend.Dockerfile)) | front |
| `lakespace-web`, `lakespace-query`, `lakespace-proxy` | The API's web and query roles and the MySQL proxy | front, app, egress |
| `lakespace-scheduler`, `lakespace-*-worker` | The scheduler and one container per worker role | app, egress |
| `lakespace-metadata-db` | PostgreSQL 18, the metadata database, TLS only | app |
| `lakespace-metadata-bootstrap`, `lakespace-metadata-migrate` | One-shot: the metadata database's logins ([PG_BOOTSTRAP.md](../../docs/architecture/production-refactor/PG_BOOTSTRAP.md)) and its schema ([PG_MIGRATIONS.md](../../docs/architecture/production-refactor/PG_MIGRATIONS.md)) | app |
| `lakespace-redis` | Critical state: sessions, locks, wakeups, consent, runtime state and cache epochs; append-only, no eviction | app |
| `lakespace-redis-cache` | Cached answers only (catalog visibility, News proofs); evicts least recently used keys, nothing on disk | app |
| `lakespace-lake`, `lakespace-lake-init` | RustFS, the object store: the lake bucket, the app's bucket and their storage users | app, catalog |
| `lakespace-catalog-db` | PostgreSQL 18: the Polaris database and the engine database | catalog |
| `lakespace-polaris-bootstrap`, `lakespace-polaris` | The Iceberg REST catalog | catalog |
| `lakespace-engine-bootstrap` | One-shot ([`bootstrap.py`](../../docker/lakespace-engine/bootstrap.py)): engine database migrations, engine principals, the engine's TLS and the gateway configuration with the stage vendor | catalog |
| `lakespace-gateway` | The engine's Flight SQL gateway | app, catalog |
| `lakespace-opensandbox` | Notebook runtimes. The only container with the Docker socket | app, egress |

`app` and `catalog` are internal networks with no route to the host or the
internet. PostgreSQL, Redis, Polaris and the object store publish no port.

Every service has a memory and CPU limit, a process limit, rotated logs and
`no-new-privileges`. Long-running services have a health check and
`restart: unless-stopped`. No health check imports the application: a worker's
check only reads the small status file the worker keeps in its `/tmp`, so
checks cost almost no CPU or memory on any machine. Services run as an unprivileged user on a
read-only root file system, except these:

- The two PostgreSQL services and Redis start as root and switch to their
  image's user.
- The configuration, volume, lake and engine one-shots run as root, with
  few capabilities, to write files and hand them to their readers.
- OpenSandbox holds the Docker socket.

## Upgrading an existing project

The engine's TLS set lives in its own `engine_tls` volume and the catalog
database's first-start script in `catalog_initdb`; neither is a subpath of
another volume, because some Docker runtimes ignore volume subpaths. A
deployment that kept its engine certificates under `engine_state/tls` copies
them into `engine_tls` before the upgrade, or the engine bootstrap issues a
new set.

The gateway keeps a disk copy of Iceberg table metadata (metadata files,
manifest lists and manifests, never table data) in the
`gateway_metadata_cache` volume, at most 1 GiB, so a restarted gateway
does not read it again from the object store. An upgrade creates the volume
empty. It holds manifest statistics (column minimums and maximums), so every
entry is encrypted with AES-256-GCM under the `gateway_cache_key` secret;
the directory is readable only by the gateway user. An entry is served for
at most a day, and a dropped table's entries go at once. It can be deleted
while the gateway is stopped; it is not part of a backup. Without the key,
the gateway makes a random one at start and empties the directory, so the
cache lasts only as long as the process.

Table data blocks that do not fit the memory cache go to the
`gateway_data_cache` volume, at most 16 GiB
(`LAKESPACE_GATEWAY_DATA_DISK_CACHE_BYTES`, 0 turns it off), so a working set
larger than memory is read from local disk instead of the object store. Each
block is encrypted with AES-256-GCM under the same `gateway_cache_key`, and
the same age limit and drops apply. Give the volume's disk at least that much
free space; it can be deleted while the gateway is stopped and is not part
of a backup. In the multi-node file each executor keeps its own, emptied at
every start.

The gateway charges its memory caches and disk write buffers to the
`default` pool. Without a `LAKESPACE_GATEWAY_DATA_CACHE_BYTES` override,
the data cache takes the larger of these two amounts.

- One tenth of the pool, capped at 512 MiB.
- Half of the memory above 2 GiB.

For example, an 8 GiB pool reserves 3 GiB for data. Set the override to
zero to disable the memory data cache. The gateway refuses to start if
the caches would consume more than half the pool. See the
[engine settings](../../engine/README.md#run-the-gateway) for the other limits.

A deployment created before `LAKESPACE_METADATA_DATABASE` existed has its
metadata in `nova_control`. Set that name on the setting's line in the new <!-- rebrand-r7: keep, rebrand-r8d: keep -->
file:

```yaml
  LAKESPACE_METADATA_DATABASE: &metadata-database nova_control  # rebrand-r7: keep, rebrand-r8d: keep
```

Its secrets already name that database, and nothing renames it.

A deployment created before `LAKESPACE_POLARIS_REALM` existed has its catalog
in the Polaris realm `nova`, which cannot be renamed. Set that name on the <!-- rebrand-r8d: keep, rebrand-r8: keep -->
setting's line in the new file, or Polaris starts an empty realm:

```yaml
      LAKESPACE_POLARIS_REALM: &polaris-realm nova  # rebrand-r8d: keep, rebrand-r8: keep
```

A release that brings new metadata revisions migrates only in maintenance
([PG_MIGRATIONS.md](../../docs/architecture/production-refactor/PG_MIGRATIONS.md));
on a published deployment the migrator otherwise refuses with
`MetadataSchemaMismatch`. Close writes, migrate, and reopen them on the same
epoch:

```sh
docker compose exec -T lakespace-metadata-db sh -c 'PGPASSWORD="$(cat /run/secrets/metadata_admin_password)" psql -U lakespace_control_admin -d "$POSTGRES_DB" -c "UPDATE lakespace_meta.deployment_state SET maintenance = true"'
docker compose run --rm lakespace-metadata-migrate
docker compose exec -T lakespace-metadata-db sh -c 'PGPASSWORD="$(cat /run/secrets/metadata_admin_password)" psql -U lakespace_control_admin -d "$POSTGRES_DB" -c "UPDATE lakespace_meta.deployment_state SET maintenance = false"'
```

The migration is one transaction: if it fails the schema is unchanged, and
writes can reopen on the old release.

Start the new release with `docker compose up -d --wait --remove-orphans`.
When a release drops a service (for example the ingestion worker), this stops
and removes its container; without it the old container keeps running the
previous image. It removes no volume.

A deployment installed before the metadata schema was named `lakespace_meta`
upgrades the same way, using the earlier schema name in the two `UPDATE`
statements. Rerun `init-secrets.sh` first; it renames the logins in the
existing secret files and keeps every password. The bootstrap then renames the
roles, and the migrator renames the schema
([PG_MIGRATIONS.md](../../docs/architecture/production-refactor/PG_MIGRATIONS.md)).
Close writes even when the release brings no new revisions, since the rename
runs only in maintenance. The previous release cannot run on the renamed
roles, so going back to it needs a restore from backup.

An engine database from before the engine schema was named `lakespace_engine`
needs no step of its own. `lakespace-engine-bootstrap` keeps the database's
name, renames its two logins and its schema, and the new gateway starts on
them; the old gateway fails from the rename until it is replaced
([engine database names](../../docker/lakespace-engine/README.md#engine-database-names)).
The previous release cannot run on the renamed schema either.

The Polaris engine principals need no step either. The engine bootstrap
creates the current ones (`lakespace_planner`, `lakespace_writer`,
`lakespace_maintenance`), grants each the catalog roles its earlier principal
held in every catalog, removes the earlier principals and drops their
credentials. The lake catalog keeps its name: the bootstrap finds the one the
deployment has ([Polaris names](../../docker/lakespace-engine/README.md#polaris-names)).

Keep the original Compose project name. Each volume declares its physical name from
that project name and its original suffix. Compare the resolved volume definitions
of the deployed file and its replacement before switching. Existing engine certificates
must cover the configured service names. Follow the [offline certificate rotation
procedure](../../docker/lakespace-engine/README.md#offline-certificate-rotation) if bootstrap
refuses the saved TLS set.

### From PostgreSQL 17 to 18

Both databases run PostgreSQL 18, which keeps its cluster under `18/docker`
in the new `metadata_db_pg18` and `catalog_db_pg18` volumes. The PostgreSQL
17 volumes, `metadata_db` and `catalog_db`, stay mounted read-only for one
reason: a database service refuses to start while its 18 volume is empty and
its 17 volume holds a cluster, so an upgrade cannot start on empty databases
by mistake.

Before the first start with this file, stop the stack and copy each database
with [`scripts/postgres-upgrade.sh`](../../scripts/postgres-upgrade.sh):

```sh
docker compose stop
POSTGRES_UPGRADE_OLD_VOLUME=lakespace_metadata_db \
POSTGRES_UPGRADE_NEW_VOLUME=lakespace_metadata_db_pg18 \
POSTGRES_UPGRADE_SUPERUSER=lakespace_control_admin \
POSTGRES_UPGRADE_PASSWORD_FILE=/srv/lakespace/secrets/metadata_admin_password \
  sudo -E scripts/postgres-upgrade.sh
POSTGRES_UPGRADE_OLD_VOLUME=lakespace_catalog_db \
POSTGRES_UPGRADE_NEW_VOLUME=lakespace_catalog_db_pg18 \
POSTGRES_UPGRADE_SUPERUSER=catalog_admin \
POSTGRES_UPGRADE_PASSWORD_FILE=/srv/lakespace/secrets/catalog_db_admin_password \
  sudo -E scripts/postgres-upgrade.sh
```

It runs `pg_upgrade --check` and then `pg_upgrade` in copy mode, with no
network: roles, passwords, databases, grants and planner statistics move into
the new volume, and the 17 volume is read but not changed. A second run finds
the finished upgrade and does nothing. Then start the new release as usual.

The 17 volumes are the copy to go back to: the previous release, started on
them, runs as before. Keep them until the stack has run on PostgreSQL 18 and
the owner agrees to release them. Then run `docker compose down` (without
`-v`) and release each one with
[`scripts/postgres-release-pg17.sh`](../../scripts/postgres-release-pg17.sh):

```sh
POSTGRES_RELEASE_OLD_VOLUME=lakespace_metadata_db \
POSTGRES_RELEASE_NEW_VOLUME=lakespace_metadata_db_pg18 \
POSTGRES_RELEASE_ARCHIVE=/backups/metadata_db-pg17.tar.enc \
LAKESPACE_BACKUP_PASSPHRASE_FILE=/root/lakespace-backup-pass \
  sudo -E scripts/postgres-release-pg17.sh          # checks only, exit 3
# ... the same with POSTGRES_RELEASE_CONFIRM=lakespace_metadata_db to release it
```

It checks that the 17 volume holds PostgreSQL 17, the 18 volume a cleanly
stopped PostgreSQL 18 cluster and that no container uses either. Only with
`POSTGRES_RELEASE_CONFIRM` set to the volume's name does it write the 17
volume into an encrypted archive, read the archive back and then remove the
volume. `scripts/postgres-release-pg17.sh restore` brings an archive back
into a new volume. Compose creates the 17 volumes again empty, which the
start check ignores. `scripts/prod-local-up.sh upgrade` does the upgrade for
the local stack.

### RustFS 1.1.0

Back up the object store before upgrading in place. Downgrading the
upgraded volume is unsupported. To roll back, restore the pre-upgrade copy.
Without `ListBucket`, a missing key may return HTTP 403. Check the deployment
policy before diagnosing missing objects.

### From MinIO to RustFS

The object store is RustFS on the `object_store_data` volume; MinIO used
`lake_data`, which this file no longer mounts. Before the first start with this
file, stop the stack, run `init-secrets.sh` again (it gives `lake_root_password`
to RustFS's user, 10001), start `lakespace-lake` and `lakespace-lake-init`, then
copy every bucket and object with
[`scripts/object-store-migrate.sh`](../../scripts/object-store-migrate.sh):

```sh
OBJECT_STORE_MIGRATE_SOURCE_VOLUME=lakespace_lake_data \
OBJECT_STORE_MIGRATE_SOURCE_ROOT_USER=lakespace-lake-root \
OBJECT_STORE_MIGRATE_SOURCE_PASSWORD_FILE=/srv/lakespace/secrets/lake_root_password \
OBJECT_STORE_MIGRATE_NETWORK=lakespace_catalog \
OBJECT_STORE_MIGRATE_TARGET_ENDPOINT=http://lakespace-lake:9000 \
OBJECT_STORE_MIGRATE_TARGET_ROOT_USER=lakespace-lake-root \
OBJECT_STORE_MIGRATE_TARGET_PASSWORD_FILE=/srv/lakespace/secrets/lake_root_password \
  sudo -E scripts/object-store-migrate.sh
```

It starts the old MinIO image on the old volume with no published port,
copies into RustFS, compares every object and stops with an error unless all
of them match. Running it again copies only what is missing. The buckets,
object paths and access keys stay the same, so Polaris's table locations need
no change. Keep `lake_data` until the stack has run on RustFS; then remove it
with `docker volume rm lakespace_lake_data`. `scripts/prod-local-up.sh upgrade`
does all of this for the local stack.

### Redis 8

`lakespace-redis` runs Redis 8. On its first start it loads the append-only
file that Redis 7.4 wrote in `redis_data`, with no step of your own. Redis 7.4
cannot read a file that Redis 8 has rewritten, so going back to the previous
release needs a copy of the volume taken before the upgrade. With the stack
stopped:

```sh
docker run --rm -v lakespace_redis_data:/data:ro -v "$PWD":/backup alpine \
  tar -C /data -czf /backup/redis_data-before-redis8.tar.gz .
```

The archive holds sessions and caches in the clear; keep it on encrypted
storage and delete it once the stack runs on Redis 8.

### Critical and cache Redis

Critical state and cached answers run in two Redis instances. `lakespace-redis`
keeps what must not be lost (sessions, locks, wakeups, consent, runtime state
and the epochs that retire cached answers), never evicts and writes its
append-only file to `redis_data`. `lakespace-redis-cache` holds only answers
the app recomputes on a miss; it evicts under memory pressure and keeps
nothing on disk. An access epoch therefore never disappears, so a cached
answer it retired cannot be used again.

A deployment created before the split upgrades without a data step:

1. Run `sudo sh init-secrets.sh <deployment directory>`. It only adds the
   missing files, `redis_cache_password` and `app_redis_cache_url`; every
   existing secret stays as it is.
2. Start the stack as usual (`docker compose -f compose.yaml up -d`). The new
   service starts empty; `lakespace-redis` keeps `redis_data` and everything
   in it.

Cached answers already in `lakespace-redis` are no longer read and expire on
their own (catalog visibility after `CATALOG_VISIBILITY_CACHE_SECONDS`, News
proofs after `NEWS_PROOF_CACHE_SECONDS`). Nothing needs to be deleted. Going
back to the previous release needs no data step either: it reads only
`lakespace-redis`, and the cache service can be left running or stopped.

Redis 8 is offered under AGPLv3, RSALv2 or SSPLv1 (Redis 7.4 under RSALv2 or
SSPLv1). LakeSpace runs the unmodified official image as its own service and
links none of its code.

## Settings the owner fills in

Replace every `__REQUIRED__` in the deployment copy. A container whose
environment still holds one exits with code 78 and names the variable.

| Setting | Where | Value |
|---|---|---|
| `lakespace-backend:__REQUIRED__`, `lakespace-frontend:__REQUIRED__`, `lakespace-gateway:__REQUIRED__` | `image:` | The release tag of each image built from this repository: `docker/backend.Dockerfile`, `docker/frontend.Dockerfile`, `docker/lakespace-gateway.Dockerfile` |
| `NOTEBOOK_RUNTIME_IMAGE` | `x-app-environment` | The notebook runtime image and tag (`docker/notebook-runtime`) |
| `PROXY_PUBLIC_HOST` | `x-app-environment` | The host name users connect to for the app and for MySQL clients. It also goes on the MySQL proxy's certificate |
| `LAKESPACE_PROXY_TLS_NAMES` | `lakespace-engine-bootstrap` | The names on the MySQL proxy's certificate: replace `__REQUIRED__` with the `PROXY_PUBLIC_HOST` value and the `NOTEBOOK_PROXY_ADDRESS` IP, and keep `host.docker.internal`. `check-compose.py` refuses a file that leaves any out |
| `NOTEBOOK_PROXY_ADDRESS` | `x-app-environment` | The IP notebook runtimes reach the edge's port 4406 at: Docker's host gateway as a container sees it (`docker run --rm --add-host h:host-gateway alpine getent hosts h`). Not a name: a sandbox's network policy refuses names |
| `WORKER_IMPERSONATION_USER`, `WORKER_IMPERSONATION_ROLE` | `x-app-environment` | The dedicated account and role that scheduled work runs through, impersonating each owner. Never an administrator |
| `LAKESPACE_METADATA_SCHEMA_VERSION`, `LAKESPACE_METADATA_EPOCH` (the epoch three times: the app, the outbox worker and `lakespace-engine-bootstrap`, the same value in all three) | `x-app-environment`, `lakespace-outbox-worker`, `lakespace-engine-bootstrap` | The metadata schema revision and the epoch this release serves; the gateway's policy store refuses any other epoch. See [First start](#first-start) |
| `LAKESPACE_POLARIS_REALM` | `lakespace-polaris-bootstrap` (`&polaris-realm`) | The Polaris realm, `lakespace` by default. Polaris, its bootstrap and the engine bootstrap take it from this line. A deployment keeps the realm it was created with: changing it later starts an empty one. A deployment created before this setting keeps `nova` | <!-- rebrand-r8d: keep, rebrand-r8: keep -->
| `LAKESPACE_METADATA_DATABASE` | `x-app-environment` (`&metadata-database`) | The metadata database's name, `lakespace_control` by default. Set once: every service that reaches the database, its `POSTGRES_DB` and the connection strings `init-secrets.sh` writes take it from this line, so run `init-secrets.sh` after it is set. A deployment keeps the name it was created with; changing it later does not rename the database. A deployment created before this setting keeps `nova_control` | <!-- rebrand-r7: keep, rebrand-r8d: keep -->
| `LAKESPACE_METADATA_BOOTSTRAP_DEPLOYMENT_ID` | `lakespace-metadata-bootstrap` | A random UUID, generated once and kept for the life of the deployment |
| `LAKESPACE_RELEASE` | `lakespace-metadata-migrate` | The release commit, recorded with the schema |

Capacity (`mem_limit`, `cpus`, `pids_limit`, `tmpfs` sizes) and the
`lakespace-engine-policy` users and roles are adjustable in the same file.
So are the gateway's limits, set on `lakespace-engine-bootstrap`, which
writes them into the gateway configuration:

| Setting | Value in the template | What it limits |
| --- | --- | --- |
| `LAKESPACE_AI_BATCH_ROWS`, `_CONCURRENCY`, `_TIMEOUT_SECS`, `_MAX_ROWS`, `_MAX_TOKENS` | 16, 4, 60, 10000, 1000000 | AI functions in SQL, per statement: rows per call to the app, calls in flight, seconds per call, rows and tokens per statement |
| `LAKESPACE_ML_BATCH_ROWS`, `_CONCURRENCY`, `_TIMEOUT_SECS`, `_MAX_ROWS` | 1000, 4, 120, 1000000 | ML prediction functions in SQL, the same way |
| `LAKESPACE_GATEWAY_POOL_MAX_CONCURRENT`, `_QUEUE_LEN`, `_QUEUE_TIMEOUT_MS` | 16, 64, 30000 | Statements running at once, waiting, and how long one waits |
| `LAKESPACE_GATEWAY_POOL_MEMORY_BYTES`, `_SPILL_BYTES` | 3 GiB, 3 GiB | Query memory, and spill files in the gateway's `/tmp` |
| `LAKESPACE_GATEWAY_POOL_STATEMENT_TIMEOUT_MS` | 0 (none) | The longest a statement runs |
| `LAKESPACE_GATEWAY_DRAIN_SECS` | 45 | How long a stopping gateway lets running statements finish |

The gateway's `/tmp` is a `tmpfs` and counts against its `mem_limit`, so
query memory, spill and 1 GiB of headroom must fit in it, and the spill must
fit in `/tmp`. The drain must end before Compose's `stop_grace_period`.
`check-compose.py` refuses a file where any of these does not hold.

## Secrets

Each secret is a file in `secrets/`, mounted read-only at
`/run/secrets/<name>` in the services that use it, and nowhere else.
`docker compose config` shows file paths, never values.

```sh
sudo sh init-secrets.sh /srv/lakespace
```

[`init-secrets.sh`](init-secrets.sh) needs OpenSSL 1.1.1 or later. It
writes every secret that can be random. Each file belongs to the one
container user that reads it and is mode 600; certificates are mode 644. It
never prints a value and never replaces an existing file. Keep the directory
in the deployment's off-host backup: a lost key cannot be recovered.

### Back up the secrets

No database dump or checkpoint holds `secrets/`. Back it up with every
off-host checkpoint ([engine README](../../engine/README.md#keep-a-copy-off-the-host)),
above all `gateway_notification_key`, without which the webhook URLs in the
engine database stay sealed, and `gateway_cache_key`:

```sh
# A passphrase of 16 characters or more, kept apart from the archives.
sudo LAKESPACE_BACKUP_PASSPHRASE_FILE=/root/lakespace-backup-pass \
  sh backup-secrets.sh backup /srv/lakespace /backups/secrets-$(date +%F).enc
# Checks the archive opens and matches the running deployment (exit 2 names
# each file that is missing or differs).
sudo LAKESPACE_BACKUP_PASSPHRASE_FILE=/root/lakespace-backup-pass \
  sh backup-secrets.sh verify /backups/secrets-<date>.enc /srv/lakespace
# After losing the host: puts back every missing file with its owner and mode.
sudo LAKESPACE_BACKUP_PASSPHRASE_FILE=/root/lakespace-backup-pass \
  sh backup-secrets.sh restore /backups/secrets-<date>.enc /srv/lakespace
```

[`backup-secrets.sh`](backup-secrets.sh) encrypts the archive (AES-256,
PBKDF2) and records each file's owner, mode and SHA-256; a wrong
passphrase or a damaged archive is refused. It never prints a secret.
`restore` only adds missing files: a file that differs from the backup stops
it before anything is written. Restore the secrets before running
`init-secrets.sh` on a new host, because `init-secrets.sh` creates a new
random key for every missing file and never replaces one that exists.
Take the archive in the same maintenance window as the checkpoint, so the
notification key matches the engine database it restores with.

| Secret | Owner (uid) | Holds |
|---|---|---|
| `app_secret_key`, `app_fernet_key` | 10001 | Session signing and the encryption key for stored credentials |
| `assertion_signing_key` | 10001 | The Ed25519 key the app signs identity assertions to the gateway with; the engine bootstrap gives the gateway its public half |
| `app_redis_url` | 10001 | `redis://:<redis_password>@lakespace-redis:6379/0` |
| `app_redis_cache_url` | 10001 | `redis://:<redis_cache_password>@lakespace-redis-cache:6379/0` |
| `app_s3_secret_key` | 10001 | The app's storage user `lakespace-app` (its own bucket only) |
| `opensandbox_api_key` | 10001 | The notebook runtime server's API key |
| `worker_impersonation_password` | 10001 | **Owner supplies.** The password of `WORKER_IMPERSONATION_USER` |
| `metadata_bootstrap_dsn`, `metadata_role_passwords`, `metadata_migrator_dsn` | 10001 | Metadata database administration: the bootstrap's DSN and login passwords, and the migrator's DSN |
| `metadata_policy_store_dsn` | 0 | The engine gateway's metadata login (`lakespace_meta_engine`) for the policy store; the engine bootstrap writes it into the gateway's configuration |
| `metadata_login_<role>` | 10001 | One JSON file per workload with only that workload's metadata password |
| `metadata_tls_ca` | 10001, 644 | The CA that metadata database clients verify against |
| `metadata_tls_cert`, `metadata_tls_key` | 0 | The metadata database's server certificate (for `lakespace-metadata-db`) and key |
| `metadata_admin_password`, `redis_password`, `redis_cache_password` | 0 | The metadata database's superuser and the passwords of the critical and the cache Redis |
| `catalog_db_admin_password`, `engine_db_owner_password`, `engine_db_app_password` | 0 | The catalog database's admin and the engine database's owner and gateway logins |
| `polaris_owner_password`, `polaris_app_password`, `polaris_root_secret`, `polaris_token_key`, `polaris_s3_secret_key` | 10020 | Polaris's schema owner, server login, realm root, token signing key and storage user |
| `lake_root_password` | 10001 | The object store's root login |
| `stage_vendor_secret_key` | 10010 | The gateway's stage vendor (W5 R17): a storage user limited to the lake's `_stages/` folder |
| `gateway_cache_key` | 10010 | Seals every entry of the gateway's metadata and data disk caches (AES-256-GCM). Replacing it makes the cached entries unreadable; they are then read again from the store |
| `gateway_notification_key` | 10010 | Seals the webhook URL of every notification integration (AES-256-GCM). Back it up with the database: a new key leaves each stored URL unreadable until an administrator sets it again with `ALTER NOTIFICATION INTEGRATION ... SET URL` |
| `edge_tls_cert`, `edge_tls_key` | 101 | **Owner supplies.** The public HTTPS certificate chain and key for `PROXY_PUBLIC_HOST` |

`init-secrets.sh` writes `__REQUIRED__` into the three files the owner
supplies. A service whose secret is missing, empty or still `__REQUIRED__`
exits with code 78 and names the secret.

## Encrypted disks

LakeSpace seals the gateway's disk cache tiers itself, but it writes the
`metadata_db`, `catalog_db`, `redis_data`, `object_store_data`,
`engine_state` and `opensandbox_data` volumes in the clear. Put Docker's
volume directory (or these volumes) on storage that the host encrypts at
rest, such as a LUKS volume or an encrypted cloud disk, before the first
start (SEC-044). The object store does not encrypt objects itself, so the lake
is protected by that same disk encryption and there is no object store key to
back up. The cache Redis keeps nothing on disk.

## First start

1. Build and tag the three images for the release and set their tags. Copy
   the filled-in `compose.yaml` into the deployment directory before the next
   step: `init-secrets.sh` reads `LAKESPACE_METADATA_DATABASE` from it.
2. Run `init-secrets.sh`, then replace the three owner-supplied secrets.
   On a deployment created before the engine gateway's login, a rerun adds
   `lakespace_meta_engine` to `metadata_role_passwords` and writes
   `metadata_policy_store_dsn`; the next bootstrap creates the login.
3. Start the metadata store and install its schema:

   ```sh
   docker compose up -d --wait lakespace-metadata-db
   docker compose run --rm lakespace-metadata-migrate
   ```

   The bootstrap provisions the logins first. The migrator then installs the
   schema and leaves the deployment in maintenance with no epoch.
4. Set `LAKESPACE_METADATA_SCHEMA_VERSION` (the number of metadata
   migrations the image carries) and `LAKESPACE_METADATA_EPOCH` (a new UUID),
   then publish that epoch. A fresh install has nothing to import, so it
   publishes the epoch and opens writes in one journalled step:

   ```sh
   docker compose run --rm lakespace-metadata-migrate sh -c \
     'exec python -m app.core.metadata_cutover initialize-epoch --epoch <epoch> \
        --app-version <release SHA> --operator <name> --reason "First start"'
   ```

   It refuses a store that was ever frozen, published or imported into; a
   rerun's `epoch_already_published` means it is done. A deployment that
   imports existing metadata publishes through the cutover procedure instead
   ([`metadata_cutover`](../../backend/app/core/metadata_cutover.py),
   [W5 runbook](../../docs/architecture/native-engine/W5_CUTOVER_PLAN.md)).
   Application roles refuse to become ready without a published epoch that
   matches.
5. Start everything: `docker compose up -d --wait`.
6. Create the first administrator. Its temporary password goes to a new
   mode-600 file and must be changed at the first sign-in:

   ```sh
   docker compose exec lakespace-web sh /lakespace/secret-env.sh \
     python -m app.modules.auth.first_admin --user <name> --password-out /tmp/first-admin
   docker compose exec lakespace-web sh -c 'cat /tmp/first-admin && rm /tmp/first-admin' > admin-password
   ```

7. Sign in as that administrator and create `WORKER_IMPERSONATION_USER` with
   its own role (never an administrator role) and the password in
   `secrets/worker_impersonation_password`.

## Run it on one machine

[`scripts/prod-local-up.sh`](../../scripts/prod-local-up.sh) runs this file
unchanged on a laptop, with every owner value generated locally. It is for
trying the product through its UI, not a production deployment.

```sh
scripts/prod-local-up.sh up       # first time
LAKESPACE_IMAGES_RUN=<run id> scripts/prod-local-up.sh upgrade   # new images, data kept
scripts/prod-local-up.sh status
scripts/prod-local-up.sh check
scripts/prod-local-up.sh stop     # data stays in the volumes
scripts/prod-local-up.sh start
scripts/prod-local-up.sh destroy --yes   # deletes every volume and all data
scripts/prod-local-up.sh restore-secrets # puts back the secret files a broken upgrade left
```

What `up` does:

- Images: loads the four images for the machine's architecture from the
  newest successful [Release images](../../.github/workflows/images.yml) run
  on `main` (the workflow runs there and on demand), or from
  `LAKESPACE_IMAGES_RUN=<run id>`, tagged with that run's commit, or from a
  release, `LAKESPACE_VERSION=vX.Y.Z` (see [RELEASING.md](../../RELEASING.md)),
  whose four images are pulled by their version tag. Each
  image is pulled from the GitHub Container Registry
  (`ghcr.io/<owner>/lakespace-<image>:<commit>`; public packages, like the
  repository, built without credentials), which downloads only the layers
  the machine does not have yet. When the pull fails, or for a run from
  before the registry push, the run's artifact (the whole image) is
  downloaded instead. `up --build` builds them locally instead; the gateway is
  a release Rust build that needs several GiB of build cache, pruned after
  each image. It stops when free disk would drop under 10 GiB
  (`LAKESPACE_LOCAL_MIN_FREE_GIB`). When Docker has under 12 GiB of
  memory the gateway compiles one crate at a time, since two of the largest
  at once run out of memory (`LAKESPACE_LOCAL_CARGO_JOBS` overrides).
- Image commit: every image carries the commit it was built from
  (`org.opencontainers.image.revision`). The script refuses images from
  another commit when a build input listed in `images.yml` changed between
  that commit and the script's, because the script would then run steps
  the images do not support. Images from an older commit that differs only
  in other files run. `--allow-image-commit-mismatch` runs mismatched
  images anyway with a warning.
- The deployment directory, outside Git: `~/.local/share/lakespace/prod-local`
  (`LAKESPACE_LOCAL_DIR`), mode 700. It holds the rendered `compose.yaml`,
  `secrets/` from `init-secrets.sh` (run as root in a throwaway container),
  `local-ca/` with a local CA and the self-signed edge certificate it
  signs, `local.state` (image tag, epoch, deployment ID and the metadata
  database name: `lakespace_control` for a new install, `nova_control` for a <!-- rebrand-r7: keep, rebrand-r8d: keep -->
  stack created before the setting; the Polaris realm: `lakespace` for a new
  install, `nova` for a stack created before the setting; both kept on every <!-- rebrand-r8d: keep, rebrand-r8: keep -->
  upgrade) and `admin-password`.
- The rendered file ([`local/render.py`](local/render.py)) fills every
  `__REQUIRED__`, publishes the edge on `127.0.0.1` only (HTTPS on 8443,
  `LAKESPACE_LOCAL_HTTPS_PORT`, and MySQL on 4406), caps each service's CPUs
  at the Docker VM's count and gives the gateway 1 GiB of query memory and
  1 GiB of spill in a 3 GiB container. Nothing else changes.
- First start: the schema, the epoch (`initialize-epoch`, or a direct update
  on images that predate it), every service healthy, the first administrator
  `admin`, and the worker account `lakespace_worker` with its own role.
- Upgrade: the same steps on the existing volumes. When the new images bring
  metadata revisions, or the deployment still has the metadata schema's
  earlier name, writes close for the migration and reopen after it on the
  same epoch (reopened also when the migration fails). Services the new
  release no longer defines are stopped and removed (`--remove-orphans`);
  volumes stay.
- Secret files: before `init-secrets.sh` runs, the script keeps a hard-linked
  copy of `secrets/` in `secrets.before/`, with each file's owner and mode.
  `init-secrets.sh` may change the files, for example to rename the metadata
  logins. If any later step up to the metadata migration fails, the script
  puts every earlier file back with its earlier bytes, owner and mode,
  removes files the upgrade added and reports it. The running services keep
  reading the same files. After a successful migration the copy is deleted.
  If the script is killed before it can restore them, `secrets.before/` stays
  and the next `up` or `upgrade` refuses to start until `restore-secrets`
  puts it back.
- `check`: every service healthy, the UI and the API answer through the
  edge, and a governed gateway session runs `SELECT 1`.

Notebook runtimes start in OpenSandbox on the same Docker VM; on a VM with
two CPUs the first start can take three minutes and may need a second
**Start runtime**.

The UI is at `https://lakespace.localhost:8443` (`LAKESPACE_LOCAL_HOST`).
Sign in as `admin` with the password in `admin-password`, then choose a new
one. To trust the certificate, add the local CA to the login keychain once:

```sh
security add-trusted-cert -r trustRoot -k ~/Library/Keychains/login.keychain-db \
  ~/.local/share/lakespace/prod-local/local-ca/ca.crt
```

AI features (LakeStudio chat, the assistant, AI functions in SQL, AI Search
embeddings) need a model provider. Add one in AI providers with its key; the
local run configures none.

## What CI checks

The `Production Compose` job runs on every change under `deploy/`:

- `docker compose config` resolves the file without `.env`.
- [`check-compose.py`](check-compose.py) checks the resolved file:
  - Only `lakespace-edge` publishes ports, and only 443 and 4406.
  - The state services sit on internal networks only.
  - Every service has limits, rotated logs and `no-new-privileges`. Each
    long-running service has a health check and a restart policy.
  - No health check imports the application.
  - Services run as non-root on a read-only file system, apart from the
    exceptions listed above.
  - Third-party images are pinned by digest. This repository's images carry
    the `__REQUIRED__` tag.
  - No credential is written in the environment, and every secret a service
    loads is mounted in it.
  - Only OpenSandbox gets the Docker socket.
  - The gateway's limits are whole numbers, its query memory and spill fit
    its `mem_limit` and `/tmp`, its caches take at most half its query
    memory, and its drain ends within its stop grace period.
  - The frontend serves only the built app. It joins only the `front`
    network and gets no secret, volume, config or setting other than
    `LAKESPACE_STUDIO_MAPCN_ENABLED`. The edge sends `/` to the frontend and
    `/api/` to the app, never to the frontend.
  - The gateway reads the policy store: only `lakespace-engine-bootstrap`
    gets `metadata_policy_store_dsn`, with the app's epoch; the gateway
    mounts `metadata_tls_ca`, shares a network with the metadata store and
    starts after `lakespace-metadata-migrate`.
- [`check-startup.sh`](check-startup.sh) runs containers, in CI only:
  - Without secret files, startup is refused.
  - With every secret still `__REQUIRED__`, each infrastructure service and
    the edge exit 78 at once, naming the secret.
  - An environment value left `__REQUIRED__` stops the container, naming the
    variable.
  - With secrets from `init-secrets.sh`, the following start healthy:
    PostgreSQL (TLS only, verified against the CA), Redis (password
    required, not on a command line), the lake with its storage users, and
    the catalog database.
  - No secret value appears in the logs.

The same job also checks that `compose.multi-node.yaml` is what
`multi-node.py` writes and that it passes the same rules.

The [full-stack CI job](check-full-stack.sh) runs each profile on its own
disposable host with a synthetic epoch. The job checks both published ports
are loopback-only, verifies the internal network membership of running state
services and requires the gateway to reject Python UDF creation. With an
empty registry, `AI_COMPLETE` must return the app’s no-model refusal.

Two fixture users sign in over HTTPS. The reader runs `SELECT 42`, and
Cluster Monitor must refuse that reader while reporting the query to the
administrator. A short-lived OpenTelemetry Collector reads the two selected
OTLP JSON records offline. The check matches the SQL span, HTTP span and
gateway audit to the query ID. Only the CI query process samples every request.

On the multi-node profile, each executor gets one slot and a private scan
log. The test requires both executors to read the same snapshot, then stops
the scheduler. The gateway must return the same aggregate locally. After
restart both original executors must read it again.

The [canary rehearsal](check-canary.sh) uses a second TLS listener and a
second Rust front door on the same build and metadata epoch. One of ten
cohorts uses the candidate. Stopping it must leave the stable cohort serving.
The test reloads stable-only routing and checks all ten cohorts again.
This covers traffic rollback on a single host. It leaves image downgrades,
schema rollback and production rollout for a separate rehearsal.

The gateway calls the web role on the private app network. The web role trusts
the gateway’s fixed address there. Choose an unused subnet at deployment and
keep its gateway address inside it. The app and gateway read identical tokens
from separate mode-600 files owned by their respective users. Rotate
`web_internal_token` and `gateway_internal_token` together and restart both
services after rotation.

## Open items

- Acceptance on the production host is part of the W5 go decision.
- Backups: `lakespace-dr` copies the catalog and engine databases and the
  lake off the host and restores them ([engine README](../../engine/README.md#run-a-recovery-drill));
  `backup-secrets.sh` backs up `secrets/`. The metadata database still needs
  its own off-host dump (`backend/scripts/verify_metadata_restore_drill.py`
  checks a restore), and a timed restore at production size on a separate
  host is still open (TASK_ENHANCEMENT OPS-7).


### Upgrading writable gateway catalogs

Before restarting the gateway, apply the engine migrations and configure
`coordinator.db` with the engine application login and `coordinator.name` with
the persistent instance name. A gateway configured with a DDL or maintenance
credential refuses startup if the coordinator is missing. The production
bootstrap already supplies both settings. Deployments that only read external
catalogs can continue using their existing configuration.

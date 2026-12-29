//! Freshness targets of tables in the engine database (migration
//! `0046_table_freshness.sql`): what `ALTER TABLE ... SET FRESHNESS` sets,
//! the checks that read each table's last commit, and the one message a
//! table that turns late queues.
use super::*;
use datafusion::common::TableReference;

/// A table whose freshness check is due, claimed for a minute.
#[derive(Debug, Clone)]
pub struct FreshnessCheck {
    pub id: String,
    pub name: TableReference,
    pub target_seconds: i64,
    lease_until: SystemTime,
}

/// How long a claimed check holds its table before another gateway may
/// check it, and how often a late table is checked.
const LATE_RECHECK_SECONDS: f64 = 60.0;
/// The longest an on-time table goes without a check.
const ON_TIME_RECHECK_SECONDS: f64 = 300.0;

fn not_set(table: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::InvalidProperty,
        format!("table {table} has no FRESHNESS"),
    )
    .with_hint("set one first: ALTER TABLE ... SET FRESHNESS = 1 HOUR")
}

impl ObjectCatalog {
    fn freshness_table(&self) -> String {
        format!("{}.engine_table_freshness", self.schema)
    }

    /// Sets, changes or unsets the freshness target of the table `id`
    /// (`table` names it in errors). A new or changed target, or a new
    /// integration, starts from on time and is checked at once, so a table
    /// still late under its new target is reported again, once.
    pub async fn set_freshness(
        &self,
        id: &str,
        table: &str,
        target: Option<Option<i64>>,
        integration: Option<Option<String>>,
        role: &str,
    ) -> Result<()> {
        let client = self.client().await?;
        let sql = match target {
            Some(None) => {
                client
                    .execute(
                        &format!(
                            "DELETE FROM {} WHERE object_id = $1::text::uuid",
                            self.freshness_table()
                        ),
                        &[&id],
                    )
                    .await
                    .map_err(pg)?;
                return Ok(());
            }
            Some(Some(_)) => format!(
                "INSERT INTO {f} AS f (object_id, target_seconds, integration_name, set_role) \
                 VALUES ($1::text::uuid, $2, CASE WHEN $3::bool THEN $4::text END, $5) \
                 ON CONFLICT (object_id) DO UPDATE SET target_seconds = EXCLUDED.target_seconds, \
                   integration_name = CASE WHEN $3 THEN $4 ELSE f.integration_name END, \
                   set_role = EXCLUDED.set_role, late_since = NULL, checked_at = NULL, \
                   set_at = CASE WHEN f.target_seconds <> EXCLUDED.target_seconds \
                                 THEN clock_timestamp() ELSE f.set_at END, \
                   next_check_at = clock_timestamp() \
                 WHERE f.target_seconds <> EXCLUDED.target_seconds OR f.set_role <> EXCLUDED.set_role \
                    OR ($3 AND f.integration_name IS DISTINCT FROM $4)",
                f = self.freshness_table()
            ),
            None => format!(
                "UPDATE {f} SET target_seconds = COALESCE($2, target_seconds), \
                   integration_name = CASE WHEN $3 THEN $4 ELSE integration_name END, \
                   set_role = $5, \
                   late_since = CASE WHEN integration_name IS NOT DISTINCT FROM $4 AND set_role = $5 THEN late_since END, \
                   next_check_at = clock_timestamp() \
                 WHERE object_id = $1::text::uuid",
                f = self.freshness_table()
            ),
        };
        let target = target.flatten();
        let given = integration.is_some();
        let integration = integration.flatten();
        let changed = client
            .execute(&sql, &[&id, &target, &given, &integration, &role])
            .await
            .map_err(pg)?;
        if changed == 0 && target.is_none() {
            return Err(not_set(table));
        }
        Ok(())
    }

    /// The freshness targets of the live tables of `database`.
    pub async fn freshness(
        &self,
        database: &str,
    ) -> Result<Vec<lakespace_sql::plan::freshness::FreshnessStatus>> {
        let rows = self
            .reader()
            .await?
            .query(
                &format!(
                    "SELECT f.object_id::text, o.schema_name, o.object_name, f.target_seconds, \
                            f.integration_name, f.set_role, f.set_at, f.last_commit_at, \
                            f.checked_at, f.late_since \
                     FROM {f} f JOIN {o} o ON o.object_id = f.object_id \
                     WHERE o.database_name = $1 AND o.dropped_at IS NULL AND o.kind = 'table' \
                     ORDER BY o.schema_name, o.object_name",
                    f = self.freshness_table(),
                    o = self.objects()
                ),
                &[&database],
            )
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| {
                let get = |i: usize| r.try_get::<_, String>(i).map_err(|_| unreadable());
                Ok(lakespace_sql::plan::freshness::FreshnessStatus {
                    id: get(0)?,
                    name: TableReference::full(database.to_owned(), get(1)?, get(2)?),
                    target_seconds: r.try_get(3).map_err(|_| unreadable())?,
                    integration: r.try_get(4).map_err(|_| unreadable())?,
                    set_role: get(5)?,
                    set_at: r.try_get(6).map_err(|_| unreadable())?,
                    last_commit_at: r.try_get(7).map_err(|_| unreadable())?,
                    checked_at: r.try_get(8).map_err(|_| unreadable())?,
                    late_since: r.try_get(9).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }

    /// Claims up to `limit` live tables of `database` whose check is due:
    /// each is held for a minute, so gateways checking at once take
    /// different tables.
    pub async fn claim_freshness(&self, database: &str, limit: i64) -> Result<Vec<FreshnessCheck>> {
        let rows = self
            .client()
            .await?
            .query(
                &format!(
                    "WITH due AS ( \
                       SELECT f.object_id FROM {f} f JOIN {o} o ON o.object_id = f.object_id \
                       WHERE o.database_name = $1 AND o.dropped_at IS NULL AND o.kind = 'table' \
                         AND f.next_check_at <= clock_timestamp() \
                       ORDER BY f.next_check_at LIMIT $2 FOR UPDATE OF f SKIP LOCKED), \
                     held AS ( \
                       UPDATE {f} f SET next_check_at = clock_timestamp() + $3::float8 * interval '1 second' \
                       FROM due WHERE f.object_id = due.object_id \
                       RETURNING f.object_id, f.target_seconds, f.next_check_at) \
                     SELECT held.object_id::text, o.schema_name, o.object_name, held.target_seconds, held.next_check_at \
                     FROM held JOIN {o} o ON o.object_id = held.object_id",
                    f = self.freshness_table(),
                    o = self.objects()
                ),
                &[&database, &limit, &LATE_RECHECK_SECONDS],
            )
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| {
                let get = |i: usize| r.try_get::<_, String>(i).map_err(|_| unreadable());
                Ok(FreshnessCheck {
                    id: get(0)?,
                    name: TableReference::full(database.to_owned(), get(1)?, get(2)?),
                    target_seconds: r.try_get(3).map_err(|_| unreadable())?,
                    lease_until: r.try_get(4).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }

    /// A changed target or a new claim supersedes an in-flight catalog read.
    pub async fn finish_freshness(
        &self,
        check: &FreshnessCheck,
        last_commit: Option<SystemTime>,
    ) -> Result<bool> {
        let target = lakespace_sql::plan::freshness::target_text(check.target_seconds);
        self.record_freshness(&check.id, last_commit, &target, Some(check.lease_until))
            .await
    }

    /// Records that the table `id` was last committed at `last_commit`
    /// (`None`: never). A table whose last commit, or before its first
    /// commit the moment its target was set, is older than its target is
    /// late; the statement that turns it late queues one message to its
    /// integration as the role that set it. The row lock serializes transitions.
    /// A deadline can recur after recovery, so it cannot identify an episode.
    pub async fn record_freshness(
        &self,
        id: &str,
        last_commit: Option<SystemTime>,
        target: &str,
        lease_until: Option<SystemTime>,
    ) -> Result<bool> {
        let sql = format!(
            "WITH cur AS ( \
               SELECT f.object_id, f.late_since AS was_late, \
                      COALESCE($2::timestamptz, f.set_at) + f.target_seconds * interval '1 second' AS deadline, \
                      o.database_name || '.' || o.schema_name || '.' || o.object_name AS table_name \
               FROM {f} f JOIN {o} o ON o.object_id = f.object_id \
               WHERE f.object_id = $1::text::uuid AND o.dropped_at IS NULL AND o.kind = 'table' \
                 AND ($6::timestamptz IS NULL OR f.next_check_at = $6) FOR UPDATE OF f), \
             up AS ( \
               UPDATE {f} f SET last_commit_at = $2, checked_at = clock_timestamp(), \
                 late_since = CASE WHEN cur.deadline <= clock_timestamp() \
                                   THEN COALESCE(cur.was_late, cur.deadline) END, \
                 next_check_at = CASE WHEN cur.deadline <= clock_timestamp() \
                                   THEN clock_timestamp() + $4::float8 * interval '1 second' \
                                   ELSE LEAST(cur.deadline, clock_timestamp() + $5::float8 * interval '1 second') END \
               FROM cur WHERE f.object_id = cur.object_id \
               RETURNING f.object_id, f.late_since, cur.was_late, f.integration_name, f.set_role, \
                 f.set_at, f.last_commit_at, cur.table_name), \
             queued AS ( \
               INSERT INTO {n} (notification_id, integration_id, source, source_id, message, details) \
               SELECT gen_random_uuid(), i.integration_id, 'freshness', up.table_name, \
                 'LakeSpace table ' || up.table_name || ' is late: ' || \
                   CASE WHEN up.last_commit_at IS NULL \
                     THEN 'no commit since its freshness target was set at ' \
                          || to_char(up.set_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') \
                     ELSE 'last commit at ' \
                          || to_char(up.last_commit_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') END \
                   || ' UTC, target ' || $3::text || '.', \
                 jsonb_build_object('table', up.table_name, 'target', $3::text, \
                   'last_commit_at', up.last_commit_at, 'late_since', up.late_since) \
               FROM up JOIN {i} i ON i.integration_name = up.integration_name \
               WHERE up.late_since IS NOT NULL \
                 AND up.was_late IS NULL \
                 AND (lower(up.set_role) = 'accountadmin' OR lower(up.set_role) = ANY (i.allowed_roles)) \
               RETURNING 1) \
             SELECT count(*) FROM queued",
            f = self.freshness_table(),
            o = self.objects(),
            n = self.notifications_table(),
            i = self.integrations_table()
        );
        let row = self
            .client()
            .await?
            .query_one(
                &sql,
                &[
                    &id,
                    &last_commit,
                    &target,
                    &LATE_RECHECK_SECONDS,
                    &ON_TIME_RECHECK_SECONDS,
                    &lease_until,
                ],
            )
            .await
            .map_err(pg)?;
        Ok(row.try_get::<_, i64>(0).map_err(|_| unreadable())? > 0)
    }
}

//! Notification integrations and their outbox in the engine database
//! (migration `0044_notifications.sql`). This layer stores sealed URLs as
//! it is given them and never sees a URL in the clear; sealing and delivery
//! are [`crate::notifications`].
use super::*;

/// The columns an integration row is read with, its delivery state included.
const INTEGRATION_COLUMNS: &str = "i.integration_id::text, i.integration_name, \
    i.integration_type, i.host, i.allowed_roles, i.owner_role, i.comment, i.created_at, \
    (SELECT count(*) FROM {n} WHERE integration_id = i.integration_id \
       AND state IN ('pending', 'sending')), \
    (SELECT count(*) FROM {n} WHERE integration_id = i.integration_id AND state = 'failed'), \
    (SELECT max(sent_at) FROM {n} WHERE integration_id = i.integration_id), \
    (SELECT last_error FROM {n} WHERE integration_id = i.integration_id \
       AND last_error IS NOT NULL ORDER BY created_at DESC LIMIT 1), \
    i.from_address, i.allowed_recipients";

/// An integration as stored, without its URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredIntegration {
    pub id: String,
    pub name: String,
    pub integration_type: String,
    pub host: String,
    pub allowed_roles: Vec<String>,
    pub owner_role: Option<String>,
    pub comment: Option<String>,
    pub created_at: Option<SystemTime>,
    pub pending: i64,
    pub failed: i64,
    pub last_sent_at: Option<SystemTime>,
    pub last_error: Option<String>,
    /// `EMAIL`: the sender.
    pub from_address: Option<String>,
    /// `EMAIL`: the only addresses its messages go to.
    pub allowed_recipients: Vec<String>,
}

/// What delivering a message to an integration needs: its sealed secret,
/// and for an email integration its sender and allowed recipients.
pub struct DeliveryTarget {
    pub name: String,
    pub integration_type: String,
    pub sealed: SealedUrl,
    pub from_address: Option<String>,
    pub allowed_recipients: Vec<String>,
}

/// A sealed URL and the digest of the key that sealed it.
pub struct SealedUrl {
    pub host: String,
    pub sealed: Vec<u8>,
    pub key_id: String,
}

/// A message claimed for delivery. `attempt` fences the claim: only the
/// claim with the current attempt may finish it.
#[derive(Debug, Clone)]
pub struct ClaimedNotification {
    pub id: String,
    pub integration_id: String,
    pub source: String,
    pub source_id: String,
    pub message: String,
    pub details: serde_json::Value,
    pub attempt: i32,
    pub created_at: SystemTime,
}

/// How one delivery attempt ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery {
    Sent,
    /// Tried again after the delay, with this fixed reason.
    Retry(Duration, String),
    /// Failed for good, with this fixed reason.
    Failed(String),
}

fn read_integration(row: &Row) -> Result<StoredIntegration> {
    Ok(StoredIntegration {
        id: row.try_get(0).map_err(|_| unreadable())?,
        name: row.try_get(1).map_err(|_| unreadable())?,
        integration_type: row.try_get(2).map_err(|_| unreadable())?,
        host: row.try_get(3).map_err(|_| unreadable())?,
        allowed_roles: row.try_get(4).map_err(|_| unreadable())?,
        owner_role: row.try_get(5).map_err(|_| unreadable())?,
        comment: row.try_get(6).map_err(|_| unreadable())?,
        created_at: row.try_get(7).map_err(|_| unreadable())?,
        pending: row.try_get(8).map_err(|_| unreadable())?,
        failed: row.try_get(9).map_err(|_| unreadable())?,
        last_sent_at: row.try_get(10).map_err(|_| unreadable())?,
        last_error: row.try_get(11).map_err(|_| unreadable())?,
        from_address: row.try_get(12).map_err(|_| unreadable())?,
        allowed_recipients: row.try_get(13).map_err(|_| unreadable())?,
    })
}

fn integration_not_found(name: &str) -> LakeSpaceError {
    not_found(&format!("notification integration {name}"))
}

impl ObjectCatalog {
    pub(crate) fn integrations_table(&self) -> String {
        format!("{}.engine_notification_integrations", self.schema)
    }

    pub(crate) fn notifications_table(&self) -> String {
        format!("{}.engine_notifications", self.schema)
    }

    /// Creates the integration `name`, or replaces the live one of that
    /// name (keeping its ID and queued messages) when `replace`.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_integration(
        &self,
        id: &str,
        name: &str,
        integration_type: &str,
        url: &SealedUrl,
        allowed_roles: &[String],
        owner_role: Option<&str>,
        comment: Option<&str>,
        email: Option<&lakespace_sql::plan::notifications::EmailSettings>,
        replace: bool,
    ) -> Result<()> {
        let table = self.integrations_table();
        let client = self.client().await?;
        let sql = if replace {
            format!(
                "INSERT INTO {table} AS i (integration_id, integration_name, integration_type, host, \
                   url_sealed, key_id, allowed_roles, owner_role, comment, from_address, \
                   allowed_recipients) \
                 VALUES ($1::text::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) \
                 ON CONFLICT (integration_name) DO UPDATE SET integration_type = EXCLUDED.integration_type, \
                   host = EXCLUDED.host, url_sealed = EXCLUDED.url_sealed, key_id = EXCLUDED.key_id, \
                   allowed_roles = EXCLUDED.allowed_roles, owner_role = EXCLUDED.owner_role, \
                   comment = EXCLUDED.comment, from_address = EXCLUDED.from_address, \
                   allowed_recipients = EXCLUDED.allowed_recipients, \
                   altered_at = now(), revision = i.revision + 1"
            )
        } else {
            format!(
                "INSERT INTO {table} (integration_id, integration_name, integration_type, host, \
                   url_sealed, key_id, allowed_roles, owner_role, comment, from_address, \
                   allowed_recipients) \
                 VALUES ($1::text::uuid, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)"
            )
        };
        match client
            .execute(
                &sql,
                &[
                    &id,
                    &name,
                    &integration_type,
                    &url.host,
                    &url.sealed,
                    &url.key_id,
                    &allowed_roles,
                    &owner_role,
                    &comment,
                    &email.map(|e| e.from_address.as_str()),
                    &email
                        .map(|e| e.allowed_recipients.clone())
                        .unwrap_or_default(),
                ],
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if unique_violation(&e) => Err(LakeSpaceError::new(
                ErrorCode::ObjectExists,
                format!("notification integration {name} already exists"),
            )),
            Err(e) => Err(pg(e)),
        }
    }

    /// Drops the integration `name` and its undelivered messages.
    pub async fn drop_integration(&self, name: &str) -> Result<()> {
        let client = self.client().await?;
        let n = client
            .execute(
                &format!(
                    "DELETE FROM {} WHERE integration_name = $1",
                    self.integrations_table()
                ),
                &[&name],
            )
            .await
            .map_err(pg)?;
        if n == 0 {
            return Err(integration_not_found(name));
        }
        Ok(())
    }

    /// Changes the integration `name`: each `Some` replaces that property.
    pub async fn alter_integration(
        &self,
        name: &str,
        url: Option<&SealedUrl>,
        allowed_roles: Option<&[String]>,
        comment: Option<Option<&str>>,
        from_address: Option<&str>,
        allowed_recipients: Option<&[String]>,
    ) -> Result<()> {
        let client = self.client().await?;
        let n = client
            .execute(
                &format!(
                    "UPDATE {} SET host = COALESCE($2, host), \
                       url_sealed = COALESCE($3, url_sealed), key_id = COALESCE($4, key_id), \
                       allowed_roles = COALESCE($5, allowed_roles), \
                       comment = CASE WHEN $6 THEN $7 ELSE comment END, \
                       from_address = COALESCE($8, from_address), \
                       allowed_recipients = COALESCE($9, allowed_recipients), \
                       altered_at = now(), revision = revision + 1 \
                     WHERE integration_name = $1",
                    self.integrations_table()
                ),
                &[
                    &name,
                    &url.map(|u| u.host.as_str()),
                    &url.map(|u| u.sealed.as_slice()),
                    &url.map(|u| u.key_id.as_str()),
                    &allowed_roles,
                    &comment.is_some(),
                    &comment.flatten(),
                    &from_address,
                    &allowed_recipients,
                ],
            )
            .await
            .map_err(pg)?;
        if n == 0 {
            return Err(integration_not_found(name));
        }
        Ok(())
    }

    /// The integration `name`, or every integration, by name.
    pub async fn integrations(&self, name: Option<&str>) -> Result<Vec<StoredIntegration>> {
        let client = self.reader().await?;
        let columns = INTEGRATION_COLUMNS.replace("{n}", &self.notifications_table());
        let rows = client
            .query(
                &format!(
                    "SELECT {columns} FROM {} i WHERE $1::text IS NULL OR i.integration_name = $1 \
                     ORDER BY i.integration_name",
                    self.integrations_table()
                ),
                &[&name],
            )
            .await
            .map_err(pg)?;
        rows.iter().map(read_integration).collect()
    }

    /// The newest `limit` messages of every integration, newest first:
    /// where each delivery stands, never its text.
    pub async fn deliveries(
        &self,
        limit: usize,
    ) -> Result<Vec<lakespace_sql::plan::notifications::DeliveryEvent>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = self
            .reader()
            .await?
            .query(
                &format!(
                    "SELECT n.notification_id::text, i.integration_name, n.source, n.source_id, n.state, \
                            n.attempts::bigint, n.created_at, n.sent_at, n.last_error \
                     FROM {} n JOIN {} i ON i.integration_id = n.integration_id \
                     ORDER BY n.created_at DESC, n.notification_id DESC LIMIT $1",
                    self.notifications_table(),
                    self.integrations_table()
                ),
                &[&limit],
            )
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| {
                Ok(lakespace_sql::plan::notifications::DeliveryEvent {
                    id: r.try_get(0).map_err(|_| unreadable())?,
                    integration: r.try_get(1).map_err(|_| unreadable())?,
                    source: r.try_get(2).map_err(|_| unreadable())?,
                    source_id: r.try_get(3).map_err(|_| unreadable())?,
                    state: r.try_get(4).map_err(|_| unreadable())?,
                    attempts: r.try_get(5).map_err(|_| unreadable())?,
                    created_at: r.try_get(6).map_err(|_| unreadable())?,
                    sent_at: r.try_get(7).map_err(|_| unreadable())?,
                    last_error: r.try_get(8).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }

    /// What delivering to the integration with `id` needs; `None` once
    /// dropped.
    pub async fn delivery_target(&self, id: &str) -> Result<Option<DeliveryTarget>> {
        let client = self.reader().await?;
        let row = client
            .query_opt(
                &format!(
                    "SELECT integration_name, host, url_sealed, key_id, integration_type, \
                       from_address, allowed_recipients FROM {} \
                     WHERE integration_id = $1::text::uuid",
                    self.integrations_table()
                ),
                &[&id],
            )
            .await
            .map_err(pg)?;
        row.map(|r| {
            Ok(DeliveryTarget {
                name: r.try_get(0).map_err(|_| unreadable())?,
                sealed: SealedUrl {
                    host: r.try_get(1).map_err(|_| unreadable())?,
                    sealed: r.try_get(2).map_err(|_| unreadable())?,
                    key_id: r.try_get(3).map_err(|_| unreadable())?,
                },
                integration_type: r.try_get(4).map_err(|_| unreadable())?,
                from_address: r.try_get(5).map_err(|_| unreadable())?,
                allowed_recipients: r.try_get(6).map_err(|_| unreadable())?,
            })
        })
        .transpose()
    }

    /// Claims up to `limit` due messages for `lease`: pending ones whose
    /// time came, and sending ones whose claim lapsed (a worker that
    /// stopped mid-delivery: the message may have arrived, so the receiver
    /// deduplicates by its ID).
    pub async fn claim_notifications(
        &self,
        limit: i64,
        lease: Duration,
    ) -> Result<Vec<ClaimedNotification>> {
        let table = self.notifications_table();
        let client = self.client().await?;
        let rows = client
            .query(
                &format!(
                    "UPDATE {table} n SET state = 'sending', attempts = n.attempts + 1, \
                       lease_until = clock_timestamp() + make_interval(secs => $2::double precision) \
                     WHERE n.notification_id IN ( \
                       SELECT notification_id FROM {table} \
                       WHERE (state = 'pending' AND next_attempt_at <= clock_timestamp()) \
                          OR (state = 'sending' AND lease_until < clock_timestamp()) \
                       ORDER BY next_attempt_at LIMIT $1 FOR UPDATE SKIP LOCKED) \
                     RETURNING n.notification_id::text, n.integration_id::text, n.source, \
                       n.source_id, n.message, n.details, n.attempts, n.created_at"
                ),
                &[&limit, &lease.as_secs_f64()],
            )
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| {
                Ok(ClaimedNotification {
                    id: r.try_get(0).map_err(|_| unreadable())?,
                    integration_id: r.try_get(1).map_err(|_| unreadable())?,
                    source: r.try_get(2).map_err(|_| unreadable())?,
                    source_id: r.try_get(3).map_err(|_| unreadable())?,
                    message: r.try_get(4).map_err(|_| unreadable())?,
                    details: r.try_get(5).map_err(|_| unreadable())?,
                    attempt: r.try_get(6).map_err(|_| unreadable())?,
                    created_at: r.try_get(7).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }

    /// Records how the claim `attempt` of message `id` ended. `false` when
    /// the claim was no longer its own (the lease lapsed and another worker
    /// took the message).
    pub async fn finish_notification(
        &self,
        id: &str,
        attempt: i32,
        outcome: &Delivery,
    ) -> Result<bool> {
        let (state, delay, reason) = match outcome {
            Delivery::Sent => ("sent", 0.0, None),
            Delivery::Retry(d, why) => ("pending", d.as_secs_f64(), Some(why.as_str())),
            Delivery::Failed(why) => ("failed", 0.0, Some(why.as_str())),
        };
        let client = self.client().await?;
        let n = client
            .execute(
                &format!(
                    "UPDATE {} SET state = $3, lease_until = NULL, \
                       sent_at = CASE WHEN $3 = 'sent' THEN clock_timestamp() END, \
                       next_attempt_at = clock_timestamp() + make_interval(secs => $4::double precision), \
                       last_error = COALESCE($5, last_error) \
                     WHERE notification_id = $1::text::uuid AND attempts = $2 AND state = 'sending'",
                    self.notifications_table()
                ),
                &[&id, &attempt, &state, &delay, &reason],
            )
            .await
            .map_err(pg)?;
        Ok(n == 1)
    }

    /// Queues `message` to the integration `name` when `role` may use it,
    /// and returns its ID; `None` when there is no such integration the
    /// role may use. A message whose `dedup` key was queued before is not
    /// queued again: the earlier one's ID is returned.
    #[allow(clippy::too_many_arguments)]
    pub async fn queue_notification(
        &self,
        name: &str,
        role: &str,
        source: &str,
        source_id: &str,
        message: &str,
        details: &serde_json::Value,
        dedup: Option<&str>,
    ) -> Result<Option<String>> {
        let client = self.client().await?;
        let row = client
            .query_opt(
                &format!(
                    "WITH queued AS ( \
                       INSERT INTO {notifications} \
                         (notification_id, integration_id, source, source_id, message, details, dedup_key) \
                       SELECT gen_random_uuid(), integration_id, $3, $4, $5, $6, $7 FROM {integrations} \
                       WHERE integration_name = $1 \
                         AND (lower($2) = 'accountadmin' OR lower($2) = ANY (allowed_roles)) \
                       ON CONFLICT (dedup_key) DO NOTHING \
                       RETURNING notification_id::text AS id) \
                     SELECT id FROM queued \
                     UNION ALL \
                     SELECT n.notification_id::text FROM {notifications} n \
                       JOIN {integrations} i ON i.integration_id = n.integration_id \
                     WHERE $7::text IS NOT NULL AND n.dedup_key = $7 AND i.integration_name = $1 \
                       AND (lower($2) = 'accountadmin' OR lower($2) = ANY (i.allowed_roles)) \
                     LIMIT 1",
                    notifications = self.notifications_table(),
                    integrations = self.integrations_table()
                ),
                &[&name, &role, &source, &source_id, &message, &details, &dedup],
            )
            .await
            .map_err(pg)?;
        if let Some(row) = row {
            return row.try_get(0).map(Some).map_err(|_| unreadable());
        }
        let Some(key) = dedup else {
            return Ok(None);
        };
        // Another statement queued the key after this one's snapshot: it
        // waited for that one to commit, so a new statement sees its row.
        let row = client
            .query_opt(
                &format!(
                    "SELECT n.notification_id::text FROM {notifications} n \
                       JOIN {integrations} i ON i.integration_id = n.integration_id \
                     WHERE n.dedup_key = $3 AND i.integration_name = $1 \
                       AND (lower($2) = 'accountadmin' OR lower($2) = ANY (i.allowed_roles))",
                    notifications = self.notifications_table(),
                    integrations = self.integrations_table()
                ),
                &[&name, &role, &key],
            )
            .await
            .map_err(pg)?;
        row.map(|r| r.try_get(0).map_err(|_| unreadable()))
            .transpose()
    }

    /// Deletes delivered and failed messages older than `keep`.
    pub async fn prune_notifications(&self, keep: Duration) -> Result<u64> {
        let client = self.client().await?;
        client
            .execute(
                &format!(
                    "DELETE FROM {} WHERE state IN ('sent', 'failed') \
                       AND created_at < clock_timestamp() - make_interval(secs => $1::double precision)",
                    self.notifications_table()
                ),
                &[&keep.as_secs_f64()],
            )
            .await
            .map_err(pg)
    }
}

//! Durable claims and publication receipts for dynamic-table refresh.
use super::*;
use crate::dynamic_refresh::PreparedRefresh;
use lakespace_iceberg_write::producer::RefreshBase;

/// A published dynamic table's name, its definition, and each table it reads
/// by the name as written and its current name.
pub type PublishedDefinition = (
    ObjectName,
    String,
    std::collections::BTreeMap<String, ObjectName>,
);

#[derive(Debug, Clone)]
pub struct Definition {
    pub creator: String,
    pub role: String,
    pub service_purpose: Option<String>,
    pub query: String,
    pub columns: serde_json::Value,
    pub target_template: serde_json::Value,
    pub sources: std::collections::BTreeMap<String, String>,
    pub lag_seconds: Option<i64>,
    pub requested_mode: String,
    pub chosen_mode: String,
    pub initialize: String,
    /// A stream pipeline's options; `None` for a dynamic table.
    pub pipeline: Option<lakespace_sql::plan::dynamic::PipelineOptions>,
}

pub(super) async fn reject_live_readers(
    tx: &Transaction<'_>,
    schema: &str,
    source: &str,
) -> Result<()> {
    let sql=format!("SELECT o.database_name,o.schema_name,o.object_name FROM {schema}.engine_dynamic_sources dep
        JOIN {schema}.engine_objects o ON o.object_id=dep.object_id WHERE dep.source_id=$1::text::uuid AND o.dropped_at IS NULL
        ORDER BY o.database_name,o.schema_name,o.object_name LIMIT 1");
    if let Some(row) = tx.query_opt(&sql, &[&source]).await.map_err(pg)? {
        let name = ObjectName::new(row.get(0), row.get(1), row.get(2));
        return Err(LakeSpaceError::new(
            ErrorCode::DependentObjects,
            format!("dynamic table {name} still reads this source"),
        ));
    }
    Ok(())
}

pub(super) async fn reserve_definition(
    tx: &Transaction<'_>,
    schema: &str,
    id: &str,
    definition: &Definition,
) -> Result<()> {
    let insert=format!("INSERT INTO {schema}.engine_dynamic_tables
        (object_id,creator,run_role,service_purpose,definition,output_columns,lifecycle,target_lag_seconds,
         requested_mode,chosen_mode,initialize,target_template,pipeline)
        VALUES ($1::text::uuid,$2,$3,$4,$5,$6,'provisioning',$7,$8,$9,$10,$11,$12)");
    let pipeline = definition
        .pipeline
        .as_ref()
        .map(serde_json::to_value)
        .transpose()
        .map_err(|_| unreadable())?;
    tx.execute(
        &insert,
        &[
            &id,
            &definition.creator,
            &definition.role,
            &definition.service_purpose,
            &definition.query,
            &definition.columns,
            &definition.lag_seconds,
            &definition.requested_mode,
            &definition.chosen_mode,
            &definition.initialize,
            &definition.target_template,
            &pipeline,
        ],
    )
    .await
    .map_err(pg)?;
    for (written, source) in &definition.sources {
        let sql=format!("WITH bound AS (SELECT object_id FROM {schema}.engine_objects WHERE object_id=$3::text::uuid AND dropped_at IS NULL AND (kind='table' OR (kind='dynamic_table' AND NOT EXISTS
            (SELECT 1 FROM {schema}.engine_dynamic_tables d WHERE d.object_id=$3::text::uuid AND d.lifecycle='dropping'))) FOR SHARE)
            INSERT INTO {schema}.engine_dynamic_sources(object_id,written_name,source_id) SELECT $1::text::uuid,$2,bound.object_id FROM bound");
        if tx
            .execute(&sql, &[&id, &written, &source])
            .await
            .map_err(pg)?
            != 1
        {
            return Err(not_found("a bound dynamic table source"));
        }
    }
    Ok(())
}

pub struct RefreshClaim {
    pub id: String,
    /// Why the occurrence runs: `create`, `manual`, `lag`, `downstream`,
    /// or for a stream pipeline `change`, `compact`, `evolve` or `replay`.
    pub reason: String,
    /// A `replay` run: the instant (milliseconds since the Unix epoch)
    /// from which the sources' changes are applied again.
    pub replay_from_ms: Option<i64>,
    pub object_id: String,
    pub revision: i64,
    pub fence: i64,
    pub owner: String,
    pub role: String,
    pub purpose: Option<String>,
    pub name: ObjectName,
}

pub struct RefreshDefinition {
    pub query: String,
    pub columns: serde_json::Value,
    pub sources: std::collections::BTreeMap<String, String>,
    pub requested: String,
    pub chosen: String,
    pub pipeline: Option<lakespace_sql::plan::dynamic::PipelineOptions>,
}

/// A stream pipeline whose sources are due to be checked.
pub struct DuePipeline {
    pub object_id: String,
    pub revision: i64,
    pub options: lakespace_sql::plan::dynamic::PipelineOptions,
    pub commits_since_compaction: i64,
    last_compaction_failed: bool,
    /// The source snapshots the visible publication read.
    pub previous:
        Option<std::collections::BTreeMap<String, crate::dynamic_refresh::SourceSnapshot>>,
    /// Each source's object ID and current name.
    pub sources: Vec<(String, ObjectName)>,
}

impl DuePipeline {
    /// Give a waiting publication a turn after a failed compaction. When
    /// sources are idle, keep retrying the outstanding maintenance work.
    pub fn next_reason(&self, moved: bool) -> Option<&'static str> {
        let compact = self.options.auto_compact
            && self.commits_since_compaction >= self.options.compact_every;
        if compact && !(moved && self.last_compaction_failed) {
            Some("compact")
        } else if moved {
            Some("change")
        } else {
            None
        }
    }
}

pub struct UncertainRefresh {
    pub claim: RefreshClaim,
    pub target_name: ObjectName,
    pub target_uuid: String,
}

impl ObjectCatalog {
    pub(super) fn refreshes(&self) -> String {
        format!("{}.engine_dynamic_refreshes", self.schema)
    }
    pub(super) fn dynamic_tables(&self) -> String {
        format!("{}.engine_dynamic_tables", self.schema)
    }

    /// The newest `limit` refreshes of the live dynamic tables and stream
    /// pipelines of `database` whose object IDs are `ids`, newest first.
    pub async fn dynamic_refreshes(
        &self,
        database: &str,
        ids: &[String],
        limit: usize,
    ) -> Result<Vec<lakespace_sql::plan::dynamic::RefreshEvent>> {
        if ids.is_empty() || limit == 0 {
            return Ok(vec![]);
        }
        let sql = format!(
            "SELECT r.run_id::text, o.object_id::text, o.schema_name, o.object_name, r.reason, r.state,
                    r.refresh_mode, r.owner_principal, r.run_role, r.requested_by, r.created_at,
                    r.started_at, r.finished_at, r.error_code, r.expectation_failures,
                    r.source_lag_ms
             FROM {runs} r JOIN {objects} o ON o.object_id = r.object_id
             WHERE o.database_name = $1 AND o.dropped_at IS NULL
               AND r.object_id = ANY($2::text[]::uuid[])
             ORDER BY r.created_at DESC, r.run_id DESC
             LIMIT $3",
            runs = self.refreshes(),
            objects = self.objects()
        );
        let ids = ids.to_vec();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = self
            .reader()
            .await?
            .query(&sql, &[&database, &ids, &limit])
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| {
                let get = |i: usize| r.try_get::<_, String>(i).map_err(|_| unreadable());
                Ok(lakespace_sql::plan::dynamic::RefreshEvent {
                    run_id: get(0)?,
                    id: get(1)?,
                    name: datafusion::common::TableReference::full(
                        database.to_owned(),
                        get(2)?,
                        get(3)?,
                    ),
                    reason: get(4)?,
                    state: get(5)?,
                    mode: r.try_get(6).map_err(|_| unreadable())?,
                    run_as_user: get(7)?,
                    run_as_role: get(8)?,
                    requested_by: r.try_get(9).map_err(|_| unreadable())?,
                    created_at: r.try_get(10).map_err(|_| unreadable())?,
                    started_at: r.try_get(11).map_err(|_| unreadable())?,
                    finished_at: r.try_get(12).map_err(|_| unreadable())?,
                    error_code: r.try_get(13).map_err(|_| unreadable())?,
                    expectations: expectation_counts(
                        r.try_get::<_, Option<serde_json::Value>>(14)
                            .map_err(|_| unreadable())?,
                    ),
                    lag_ms: r.try_get(15).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }

    pub async fn dynamic_status(
        &self,
        database: &str,
        name: Option<&ObjectName>,
    ) -> Result<Vec<lakespace_sql::plan::dynamic::DynamicStatus>> {
        let sql=format!("SELECT o.object_id::text,o.schema_name,o.object_name,d.lifecycle,d.suspended,d.requested_mode,d.chosen_mode,
            d.target_lag_seconds,d.visible_snapshot,CASE WHEN d.source_changed_at IS NULL AND d.visible_snapshot IS NULL THEN NULL WHEN d.source_changed_at IS NULL THEN 0 ELSE greatest(0,extract(epoch FROM clock_timestamp()-d.source_changed_at)::bigint) END,
            d.sla_breach_count,last.state,last.reason,last.refresh_mode,d.pipeline FROM {definitions} d JOIN {objects} o ON o.object_id=d.object_id
            LEFT JOIN LATERAL (SELECT state,reason,refresh_mode FROM {runs} r WHERE r.object_id=d.object_id ORDER BY created_at DESC,run_id DESC LIMIT 1) last ON true
            WHERE o.database_name=$1 AND o.dropped_at IS NULL AND ($2::text IS NULL OR (o.schema_name=$2 AND o.object_name=$3)) ORDER BY o.schema_name,o.object_name",
            definitions=self.dynamic_tables(),objects=self.objects(),runs=self.refreshes());
        let client = self.client().await?;
        Ok(client
            .query(
                &sql,
                &[
                    &database,
                    &name.map(|n| n.schema.as_str()),
                    &name.map(|n| n.name.as_str()),
                ],
            )
            .await
            .map_err(pg)?
            .into_iter()
            .map(|r| lakespace_sql::plan::dynamic::DynamicStatus {
                id: r.get(0),
                name: datafusion::common::TableReference::full(
                    database,
                    r.get::<_, String>(1),
                    r.get::<_, String>(2),
                ),
                lifecycle: r.get(3),
                suspended: r.get(4),
                requested: r.get(5),
                chosen: r.get(6),
                target_lag: r.get(7),
                visible: r.get(8),
                effective_lag: r.get(9),
                breaches: r.get(10),
                last_state: r.get(11),
                last_reason: r.get(12),
                last_mode: r.get(13),
                pipeline: r
                    .get::<_, Option<serde_json::Value>>(14)
                    .and_then(|v| serde_json::from_value(v).ok()),
            })
            .collect())
    }

    pub async fn suspend_dynamic(&self, object: &Object, suspend: bool) -> Result<()> {
        let definitions = self.dynamic_tables();
        let objects = self.objects();
        let runs = self.refreshes();
        let change=format!("UPDATE {definitions} d SET suspended=$2,next_check_at=CASE WHEN NOT $2 AND target_lag_seconds IS NOT NULL THEN clock_timestamp() END
            FROM {objects} o WHERE o.object_id=$1::text::uuid AND d.object_id=o.object_id AND o.dropped_at IS NULL AND o.revision=$3 AND d.lifecycle IN ('provisioning','active')");
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        if tx
            .execute(&change, &[&object.id, &suspend, &object.revision])
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        if suspend {
            let cancel = format!(
                "UPDATE {runs} SET state='cancelled',finished_at=clock_timestamp() WHERE object_id=$1::text::uuid AND state='pending' AND reason IN ('lag','downstream')"
            );
            tx.execute(&cancel, &[&object.id]).await.map_err(pg)?;
        }
        tx.commit().await.map_err(pg)
    }

    pub async fn reserve_dynamic_drop(&self, object: &Object) -> Result<Option<String>> {
        let schema = self.schema.clone();
        let object = object.clone();
        self.serializable(|tx| {
            let schema=schema.clone();
            let object=object.clone();
            Box::pin(async move {
                let objects=format!("{schema}.engine_objects");
                let current=locked_live(tx,&objects,&object.id).await?;
                if current.kind != Kind::DynamicTable || current.revision != object.revision {
                    return Err(conflict());
                }
                reject_live_readers(tx,&schema,&object.id).await?;
                let views=format!("SELECT 1 FROM {schema}.engine_view_dependencies dep
                    JOIN {objects} o ON o.object_id=dep.view_id
                    WHERE dep.source_id=$1::text::uuid AND o.dropped_at IS NULL LIMIT 1");
                if tx.query_opt(&views,&[&object.id]).await.map_err(pg)?.is_some() {
                    return Err(LakeSpaceError::new(ErrorCode::DependentObjects,"a view still reads this dynamic table"));
                }
                let runs=format!("{schema}.engine_dynamic_refreshes");
                let reserve=format!("UPDATE {schema}.engine_dynamic_tables d
                    SET lifecycle='dropping',suspended=true,next_check_at=NULL
                    WHERE object_id=$1::text::uuid AND NOT EXISTS (
                        SELECT 1 FROM {runs} r WHERE r.object_id=d.object_id AND r.state IN ('running','reconciling'))
                    RETURNING target_uuid::text");
                // A running refresh holds the table: the caller waits for it.
                let row=tx.query_opt(&reserve,&[&object.id]).await.map_err(pg)?.ok_or_else(super::refreshing)?;
                let cancel=format!("UPDATE {runs} SET state='cancelled',finished_at=clock_timestamp()
                    WHERE object_id=$1::text::uuid AND state='pending'");
                tx.execute(&cancel,&[&object.id]).await.map_err(pg)?;
                Ok(row.get(0))
            })
        }).await
    }

    /// Selects the proof written by the latest occurrence that published
    /// this snapshot (a run that changed nothing publishes the snapshot it
    /// found). Nested reads name the historical source snapshot explicitly.
    pub async fn publication(
        &self,
        id: &str,
        target: &str,
        snapshot: Option<i64>,
        schema_id: i32,
    ) -> Result<(i64, Vec<crate::dynamic_refresh::SourceSnapshot>)> {
        let sql=format!("SELECT r.published_snapshot,r.source_snapshots FROM {definitions} d JOIN {runs} r ON d.object_id=r.object_id
            JOIN {objects} o ON o.object_id=d.object_id
            WHERE d.object_id=$1::text::uuid AND d.target_uuid=$2::text::uuid AND o.dropped_at IS NULL AND d.lifecycle='active'
            AND r.definition_revision=o.revision AND r.target_uuid=d.target_uuid AND r.state='succeeded'
            AND r.published_snapshot=COALESCE($3,d.visible_snapshot) AND r.target_schema_id=$4
            AND NOT EXISTS (SELECT 1 FROM {sources} dep WHERE dep.object_id=d.object_id AND NOT r.source_snapshots ? dep.source_id::text)
            AND NOT EXISTS (SELECT 1 FROM jsonb_object_keys(r.source_snapshots) k WHERE NOT EXISTS
            (SELECT 1 FROM {sources} dep WHERE dep.object_id=d.object_id AND dep.source_id::text=k))
            ORDER BY r.finished_at DESC LIMIT 1",
            definitions=self.dynamic_tables(),runs=self.refreshes(),objects=self.objects(),sources=format_args!("{}.engine_dynamic_sources",self.schema));
        let client = self.client().await?;
        let row = client
            .query_opt(&sql, &[&id, &target, &snapshot, &schema_id])
            .await
            .map_err(pg)?
            .ok_or_else(crate::dynamic_refresh::unverifiable)?;
        let records: std::collections::BTreeMap<String, crate::dynamic_refresh::SourceSnapshot> =
            serde_json::from_value(row.get(1))
                .map_err(|_| crate::dynamic_refresh::unverifiable())?;
        if records
            .iter()
            .any(|(id, r)| id != &r.object_id || r.policy_digest.is_empty())
        {
            return Err(crate::dynamic_refresh::unverifiable());
        }
        Ok((row.get(0), records.into_values().collect()))
    }

    /// Claim one abandoned reservation for another provisioning attempt. An
    /// unavailable catalog delays only this object's next turn.
    pub async fn next_provision(&self, database: &str) -> Result<Option<String>> {
        let definitions = self.dynamic_tables();
        let objects = self.objects();
        let sql = format!("WITH due AS (
            SELECT d.object_id FROM {definitions} d JOIN {objects} o USING(object_id)
            WHERE o.database_name=$1 AND o.dropped_at IS NULL AND d.lifecycle='provisioning'
              AND d.target_uuid IS NULL AND COALESCE(d.next_check_at,o.created_at)<=clock_timestamp()
            ORDER BY COALESCE(d.next_check_at,o.created_at),d.object_id LIMIT 1 FOR UPDATE OF d SKIP LOCKED)
            UPDATE {definitions} d SET next_check_at=clock_timestamp()+interval '30 seconds'
            FROM due WHERE d.object_id=due.object_id RETURNING d.object_id::text");
        let client = self.client().await?;
        Ok(client
            .query_opt(&sql, &[&database])
            .await
            .map_err(pg)?
            .map(|r| r.get(0)))
    }

    /// Serialize creation against competing gateways and DROP. A lost catalog
    /// response leaves the reservation for verification under the same marker.
    pub async fn provision_target<F, Fut>(&self, object: &Object, verify: F) -> Result<bool>
    where
        F: FnOnce(serde_json::Value) -> Fut,
        Fut: std::future::Future<Output = Result<String>>,
    {
        let definitions = self.dynamic_tables();
        let runs = self.refreshes();
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        let live = locked_live(&tx, &self.objects(), &object.id).await?;
        if live.revision != object.revision || live.kind != Kind::DynamicTable {
            return Err(conflict());
        }
        let sql = format!(
            "SELECT target_uuid::text, target_template, initialize FROM {definitions} WHERE object_id=$1::text::uuid AND lifecycle IN ('provisioning','active') FOR UPDATE"
        );
        let row = tx
            .query_opt(&sql, &[&object.id])
            .await
            .map_err(pg)?
            .ok_or_else(conflict)?;
        let provisioned = row.get::<_, Option<String>>(0).is_none();
        if provisioned {
            let uuid = verify(row.get(1)).await?;
            let attach=format!("UPDATE {definitions} SET target_uuid=$2::text::uuid,
                next_check_at=CASE WHEN target_lag_seconds IS NOT NULL THEN clock_timestamp()+GREATEST(1,LEAST(target_lag_seconds/2,60))*interval '1 second' END
                WHERE object_id=$1::text::uuid");
            tx.execute(&attach, &[&object.id, &uuid])
                .await
                .map_err(pg)?;
            if row.get::<_, &str>(2) == "on_create" {
                let enqueue=format!("INSERT INTO {runs}(run_id,object_id,definition_revision,reason,owner_principal,run_role,policy_revision,state)
                    SELECT gen_random_uuid(),object_id,$2,'create',creator,run_role,'awaiting admission','pending' FROM {definitions} WHERE object_id=$1::text::uuid");
                tx.execute(&enqueue, &[&object.id, &object.revision])
                    .await
                    .map_err(pg)?;
            }
        }
        tx.commit().await.map_err(pg)?;
        Ok(provisioned)
    }

    /// A retry of a request joins the outstanding occurrence. No replacement
    /// starts while a prior publication still needs reconciliation.
    pub async fn request_refresh(
        &self,
        object: &Object,
        actor: Option<&str>,
        reason: &str,
        policy_revision: &str,
    ) -> Result<String> {
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        let objects = self.objects();
        let locked = locked_live(&tx, &objects, &object.id).await?;
        if locked.revision != object.revision || locked.kind != Kind::DynamicTable {
            return Err(conflict());
        }
        let runs = self.refreshes();
        let definitions = self.dynamic_tables();
        let sql = format!(
            "SELECT run_id::text FROM {runs} WHERE object_id=$1::text::uuid AND state IN ('pending','running','reconciling')"
        );
        if let Some(row) = tx.query_opt(&sql, &[&object.id]).await.map_err(pg)? {
            tx.commit().await.map_err(pg)?;
            return Ok(row.get(0));
        }
        let id = uuid::Uuid::now_v7().to_string();
        let sql=format!("INSERT INTO {runs}(run_id,object_id,definition_revision,reason,requested_by,owner_principal,run_role,policy_revision,state)
           SELECT $1::text::uuid,object_id,$3,$4,$5,creator,run_role,$6,'pending'
           FROM {definitions} WHERE object_id=$2::text::uuid AND target_uuid IS NOT NULL AND lifecycle IN ('active','provisioning')");
        if tx
            .execute(
                &sql,
                &[
                    &id,
                    &object.id,
                    &object.revision,
                    &reason,
                    &actor,
                    &policy_revision,
                ],
            )
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        tx.commit().await.map_err(pg)?;
        Ok(id)
    }

    /// `ALTER STREAM PIPELINE ... REPLAY FROM TIMESTAMP`: a `replay` run
    /// from `from_ms`. A run that waits to start becomes that replay (from
    /// the earlier instant of the two); while one runs, the replay is
    /// refused and can be asked again once it ends.
    pub async fn request_replay(
        &self,
        object: &Object,
        actor: &str,
        policy_revision: &str,
        from_ms: i64,
    ) -> Result<String> {
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        let objects = self.objects();
        let locked = locked_live(&tx, &objects, &object.id).await?;
        if locked.revision != object.revision || locked.kind != Kind::DynamicTable {
            return Err(conflict());
        }
        let runs = self.refreshes();
        let definitions = self.dynamic_tables();
        let sql = format!(
            "SELECT run_id::text, state FROM {runs} WHERE object_id=$1::text::uuid \
             AND state IN ('pending','running','reconciling') FOR UPDATE"
        );
        let from = from_ms as f64 / 1000.0;
        if let Some(row) = tx.query_opt(&sql, &[&object.id]).await.map_err(pg)? {
            let (id, state): (String, String) = (row.get(0), row.get(1));
            if state != "pending" {
                return Err(LakeSpaceError::new(
                    ErrorCode::SerializationConflict,
                    "the stream pipeline is running a refresh",
                )
                .with_hint("run the REPLAY again once the refresh ends"));
            }
            let sql = format!(
                "UPDATE {runs} SET reason='replay',requested_by=$2,policy_revision=$3,\
                 replay_from=least(coalesce(replay_from,to_timestamp($4::float8)),to_timestamp($4::float8)) \
                 WHERE run_id=$1::text::uuid"
            );
            tx.execute(&sql, &[&id, &actor, &policy_revision, &from])
                .await
                .map_err(pg)?;
            tx.commit().await.map_err(pg)?;
            return Ok(id);
        }
        let id = uuid::Uuid::now_v7().to_string();
        let sql=format!("INSERT INTO {runs}(run_id,object_id,definition_revision,reason,requested_by,owner_principal,run_role,policy_revision,state,replay_from)
           SELECT $1::text::uuid,object_id,$3,'replay',$4,creator,run_role,$5,'pending',to_timestamp($6::float8)
           FROM {definitions} WHERE object_id=$2::text::uuid AND pipeline IS NOT NULL AND target_uuid IS NOT NULL AND lifecycle IN ('active','provisioning')");
        if tx
            .execute(
                &sql,
                &[
                    &id,
                    &object.id,
                    &object.revision,
                    &actor,
                    &policy_revision,
                    &from,
                ],
            )
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        tx.commit().await.map_err(pg)?;
        Ok(id)
    }

    pub async fn claim_refresh(
        &self,
        database: &str,
        lease_seconds: i32,
    ) -> Result<Option<RefreshClaim>> {
        let runs = self.refreshes();
        let objects = self.objects();
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        let sql=format!("UPDATE {runs} r SET state=CASE WHEN r.target_uuid IS NULL THEN 'pending' ELSE 'reconciling' END,lease_until=NULL
             FROM {objects} o WHERE o.object_id=r.object_id AND o.database_name=$1 AND state='running' AND lease_until<=clock_timestamp()");
        tx.execute(&sql, &[&database]).await.map_err(pg)?;
        let sql=format!("UPDATE {runs} r SET state='cancelled',finished_at=clock_timestamp() FROM {objects} o
            WHERE o.object_id=r.object_id AND o.database_name=$1 AND r.state='pending' AND (o.dropped_at IS NOT NULL OR o.revision<>r.definition_revision)");
        tx.execute(&sql, &[&database]).await.map_err(pg)?;
        let definitions = self.dynamic_tables();
        let waits = format!("{}.engine_dynamic_waits", self.schema);
        let sources = format!("{}.engine_dynamic_sources", self.schema);
        let unmet=format!("FROM {runs} child JOIN {objects} co ON co.object_id=child.object_id
            JOIN {sources} dep ON dep.object_id=child.object_id JOIN {definitions} p ON p.object_id=dep.source_id
            JOIN {objects} po ON po.object_id=p.object_id WHERE co.database_name=$1 AND child.state='pending' AND p.target_lag_seconds IS NULL
              AND NOT EXISTS(SELECT 1 FROM {waits} w WHERE w.run_id=child.run_id AND w.source_object_id=p.object_id)");
        let sql=format!("INSERT INTO {runs}(run_id,object_id,definition_revision,reason,owner_principal,run_role,policy_revision,state)
            SELECT gen_random_uuid(),need.object_id,need.revision,'downstream',need.creator,need.run_role,'awaiting admission','pending'
            FROM (SELECT DISTINCT p.object_id,po.revision,p.creator,p.run_role {unmet} AND NOT p.suspended AND po.dropped_at IS NULL
              AND p.target_uuid IS NOT NULL AND p.lifecycle IN ('active','provisioning')) need ORDER BY need.object_id ON CONFLICT DO NOTHING");
        tx.execute(&sql, &[&database]).await.map_err(pg)?;
        let sql=format!("INSERT INTO {waits}(run_id,source_object_id,source_run_id) SELECT DISTINCT child.run_id,p.object_id,up.run_id
            FROM {runs} child JOIN {objects} co ON co.object_id=child.object_id JOIN {sources} dep ON dep.object_id=child.object_id
            JOIN {definitions} p ON p.object_id=dep.source_id JOIN {runs} up ON up.object_id=p.object_id AND up.state IN ('pending','running','reconciling')
            WHERE co.database_name=$1 AND child.state='pending' AND p.target_lag_seconds IS NULL ON CONFLICT DO NOTHING");
        tx.execute(&sql, &[&database]).await.map_err(pg)?;
        let sql=format!("UPDATE {runs} child SET state='failed',error_code='UPSTREAM_UNAVAILABLE',finished_at=clock_timestamp()
            FROM {objects} co WHERE co.object_id=child.object_id AND co.database_name=$1 AND child.state='pending' AND (
                EXISTS(SELECT 1 FROM {waits} w JOIN {runs} up ON up.run_id=w.source_run_id WHERE w.run_id=child.run_id AND up.state IN ('cancelled','failed'))
                OR EXISTS(SELECT 1 FROM {sources} dep JOIN {definitions} p ON p.object_id=dep.source_id JOIN {objects} po ON po.object_id=p.object_id
                   WHERE dep.object_id=child.object_id AND p.target_lag_seconds IS NULL AND (p.suspended OR po.dropped_at IS NOT NULL OR p.lifecycle='dropping')))");
        tx.execute(&sql, &[&database]).await.map_err(pg)?;
        let sql=format!("WITH candidate AS (SELECT r.run_id,o.schema_name,o.object_name,d.service_purpose FROM {runs} r JOIN {objects} o ON o.object_id=r.object_id JOIN {definitions} d ON d.object_id=o.object_id
            WHERE o.database_name=$1 AND r.state='pending' AND (NOT d.suspended OR r.reason IN ('manual','create','replay')) AND o.dropped_at IS NULL AND o.revision=r.definition_revision AND d.lifecycle IN ('provisioning','active')
            AND NOT EXISTS(SELECT 1 FROM {sources} dep JOIN {definitions} p ON p.object_id=dep.source_id WHERE dep.object_id=r.object_id AND p.target_lag_seconds IS NULL
              AND NOT EXISTS(SELECT 1 FROM {waits} w JOIN {runs} up ON up.run_id=w.source_run_id WHERE w.run_id=r.run_id AND w.source_object_id=p.object_id AND up.state IN ('succeeded','up_to_date')))
            ORDER BY r.created_at,r.run_id LIMIT 1 FOR UPDATE OF r SKIP LOCKED)
            UPDATE {runs} r SET state='running',fence=fence+1,started_at=clock_timestamp(),
                lease_until=clock_timestamp()+$2::integer*interval '1 second' FROM candidate c WHERE r.run_id=c.run_id
            RETURNING r.run_id::text,r.object_id::text,r.definition_revision,r.fence,r.owner_principal,r.run_role,c.schema_name,c.object_name,c.service_purpose,r.reason,
                (extract(epoch FROM r.replay_from)*1000)::bigint");
        let row = tx
            .query_opt(&sql, &[&database, &lease_seconds])
            .await
            .map_err(pg)?;
        tx.commit().await.map_err(pg)?;
        Ok(row.map(|r| RefreshClaim {
            id: r.get(0),
            reason: r.get(9),
            replay_from_ms: r.get(10),
            object_id: r.get(1),
            revision: r.get(2),
            fence: r.get(3),
            owner: r.get(4),
            role: r.get(5),
            name: ObjectName::new(database, r.get(6), r.get(7)),
            purpose: r.get(8),
        }))
    }

    /// Every published dynamic table and stream pipeline of `database`:
    /// its name, its definition, and each table it reads by the name as
    /// written and its current full name. One with a dropped source is left out.
    pub async fn published_definitions(
        &self,
        database: &str,
    ) -> Result<
        Vec<(
            ObjectName,
            String,
            std::collections::BTreeMap<String, ObjectName>,
        )>,
    > {
        let sql=format!("SELECT d.object_id::text,o.schema_name,o.object_name,d.definition,dep.written_name,s.database_name,s.schema_name,s.object_name
            FROM {definitions} d JOIN {objects} o ON o.object_id=d.object_id
            LEFT JOIN {schema}.engine_dynamic_sources dep ON dep.object_id=d.object_id
            LEFT JOIN {objects} s ON s.object_id=dep.source_id AND s.dropped_at IS NULL
            WHERE o.database_name=$1 AND o.dropped_at IS NULL AND d.lifecycle='active'
              AND d.target_uuid IS NOT NULL AND d.visible_snapshot IS NOT NULL
            ORDER BY d.object_id",
            definitions=self.dynamic_tables(),objects=self.objects(),schema=self.schema);
        let client = self.client().await?;
        let rows = client.query(&sql, &[&database]).await.map_err(pg)?;
        // The definition's object ID, the definition, and whether every source is there.
        let mut out: Vec<(String, PublishedDefinition, bool)> = vec![];
        for row in rows {
            let id: String = row.get(0);
            if out.last().is_none_or(|last| last.0 != id) {
                out.push((
                    id,
                    (
                        ObjectName::new(database, row.get::<_, &str>(1), row.get::<_, &str>(2)),
                        row.get(3),
                        Default::default(),
                    ),
                    true,
                ));
            }
            let entry = out.last_mut().expect("pushed above");
            match (
                row.get::<_, Option<String>>(4),
                row.get::<_, Option<String>>(5),
            ) {
                (Some(written), Some(db)) => {
                    entry.1.2.insert(
                        written,
                        ObjectName::new(&db, row.get::<_, &str>(6), row.get::<_, &str>(7)),
                    );
                }
                (Some(_), None) => entry.2 = false,
                _ => {}
            }
        }
        Ok(out
            .into_iter()
            .filter(|e| e.2)
            .map(|(_, definition, _)| definition)
            .collect())
    }

    pub async fn refresh_definition(&self, claim: &RefreshClaim) -> Result<RefreshDefinition> {
        let definitions = self.dynamic_tables();
        let sql=format!("SELECT d.definition,d.output_columns,dep.written_name,dep.source_id::text,d.requested_mode,d.chosen_mode,d.pipeline FROM {definitions} d JOIN {objects} o ON o.object_id=d.object_id
            LEFT JOIN {schema}.engine_dynamic_sources dep ON dep.object_id=d.object_id WHERE d.object_id=$1::text::uuid AND o.dropped_at IS NULL AND o.revision=$2",
            objects=self.objects(),schema=self.schema);
        let client = self.client().await?;
        let rows = client
            .query(&sql, &[&claim.object_id, &claim.revision])
            .await
            .map_err(pg)?;
        let first = rows.first().ok_or_else(conflict)?;
        let bound = rows
            .iter()
            .filter_map(|row| {
                row.get::<_, Option<String>>(2)
                    .map(|name| (name, row.get(3)))
            })
            .collect();
        Ok(RefreshDefinition {
            query: first.get(0),
            columns: first.get(1),
            sources: bound,
            requested: first.get(4),
            chosen: first.get(5),
            pipeline: first
                .get::<_, Option<serde_json::Value>>(6)
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| unreadable())?,
        })
    }

    pub async fn schedule_refreshes(&self, database: &str) -> Result<u64> {
        let sql=format!("WITH due AS (SELECT d.object_id,d.creator,d.run_role,o.revision FROM {definitions} d JOIN {objects} o ON o.object_id=d.object_id
             WHERE o.database_name=$1 AND o.dropped_at IS NULL AND NOT d.suspended AND d.target_uuid IS NOT NULL AND d.next_check_at<=clock_timestamp() AND d.pipeline IS NULL
             AND NOT EXISTS(SELECT 1 FROM {runs} r WHERE r.object_id=d.object_id AND r.state IN ('pending','running','reconciling'))
             ORDER BY d.next_check_at LIMIT 32 FOR UPDATE OF d SKIP LOCKED),
             moved AS (UPDATE {definitions} d SET next_check_at=clock_timestamp()+GREATEST(1,LEAST(target_lag_seconds/2,60))*interval '1 second' FROM due WHERE d.object_id=due.object_id)
             INSERT INTO {runs}(run_id,object_id,definition_revision,reason,owner_principal,run_role,policy_revision,state)
             SELECT gen_random_uuid(),object_id,revision,'lag',creator,run_role,'awaiting admission','pending' FROM due ON CONFLICT DO NOTHING",definitions=self.dynamic_tables(),objects=self.objects(),runs=self.refreshes());
        let client = self.client().await?;
        client.execute(&sql, &[&database]).await.map_err(pg)
    }

    pub async fn previous_inputs(
        &self,
        object_id: &str,
    ) -> Result<Option<std::collections::BTreeMap<String, crate::dynamic_refresh::SourceSnapshot>>>
    {
        let sql=format!("SELECT r.source_snapshots FROM {runs} r JOIN {definitions} d ON d.object_id=r.object_id AND r.published_snapshot=d.visible_snapshot
            WHERE r.object_id=$1::text::uuid AND r.state='succeeded' AND r.target_uuid=d.target_uuid
            ORDER BY r.finished_at DESC LIMIT 1",runs=self.refreshes(),definitions=self.dynamic_tables());
        let client = self.client().await?;
        client
            .query_opt(&sql, &[&object_id])
            .await
            .map_err(pg)?
            .map(|r| serde_json::from_value(r.get(0)).map_err(|_| unreadable()))
            .transpose()
    }

    pub async fn observe_change(&self, claim: &RefreshClaim, source_ms: i64) -> Result<()> {
        let sql=format!("{held} UPDATE {definitions} d SET source_changed_at=least(d.source_changed_at,greatest(o.created_at,to_timestamp($3::bigint / 1000.0)))
            FROM held,{runs} r,{objects} o WHERE r.run_id=held.run_id AND r.lease_until>clock_timestamp() AND d.object_id=r.object_id AND o.object_id=d.object_id",held=self.lock_refresh(),runs=self.refreshes(),definitions=self.dynamic_tables(),objects=self.objects());
        let client = self.client().await?;
        if client
            .execute(&sql, &[&claim.id, &claim.fence, &source_ms])
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub async fn skip_unchanged(
        &self,
        claim: &RefreshClaim,
        prepared: &PreparedRefresh,
    ) -> Result<bool> {
        let runs = self.refreshes();
        let stamps = serde_json::to_value(&prepared.sources).map_err(|_| unreadable())?;
        let sql=format!("{held} UPDATE {runs} r SET state='up_to_date',source_snapshots=$3,policy_revision=$4,finished_at=clock_timestamp(),lease_until=NULL
            FROM held,{definitions} d WHERE r.run_id=held.run_id AND r.lease_until>clock_timestamp() AND d.object_id=r.object_id AND r.reason IN ('lag','downstream')
            AND EXISTS(SELECT 1 FROM {runs} prior WHERE prior.object_id=r.object_id AND prior.state='succeeded' AND prior.definition_revision=r.definition_revision
              AND prior.published_snapshot=d.visible_snapshot AND prior.target_uuid=d.target_uuid AND prior.source_snapshots=$3 AND prior.policy_revision=$4)",
            held=self.lock_refresh(),definitions=self.dynamic_tables());
        let client = self.client().await?;
        Ok(client
            .execute(
                &sql,
                &[&claim.id, &claim.fence, &stamps, &prepared.context.2],
            )
            .await
            .map_err(pg)?
            == 1)
    }

    /// Stream pipelines due for a look at their sources, at most `limit`.
    /// Each one's next check moves on by its interval. A pipeline whose
    /// last occurrence failed in the past 30 seconds waits.
    pub async fn due_pipelines(&self, database: &str, limit: i64) -> Result<Vec<DuePipeline>> {
        let (definitions, objects, runs) =
            (self.dynamic_tables(), self.objects(), self.refreshes());
        let sources = format!("{}.engine_dynamic_sources", self.schema);
        let sql = format!("WITH due AS (SELECT d.object_id,o.revision,d.pipeline,d.commits_since_compaction,d.visible_snapshot,d.target_uuid
              FROM {definitions} d JOIN {objects} o ON o.object_id=d.object_id
              WHERE o.database_name=$1 AND o.dropped_at IS NULL AND NOT d.suspended AND d.pipeline IS NOT NULL
                AND d.target_uuid IS NOT NULL AND d.lifecycle='active' AND d.next_check_at<=clock_timestamp()
                AND NOT EXISTS(SELECT 1 FROM {runs} r WHERE r.object_id=d.object_id AND r.state IN ('pending','running','reconciling'))
                AND NOT EXISTS(SELECT 1 FROM {runs} r WHERE r.object_id=d.object_id AND r.state='failed'
                  AND r.finished_at>clock_timestamp()-interval '30 seconds')
              ORDER BY d.next_check_at LIMIT $2 FOR UPDATE OF d SKIP LOCKED),
            moved AS (UPDATE {definitions} d SET next_check_at=clock_timestamp()+GREATEST(1,d.target_lag_seconds)*interval '1 second'
              FROM due WHERE d.object_id=due.object_id)
            SELECT due.object_id::text,due.revision,due.pipeline,due.commits_since_compaction,prior.source_snapshots,
              COALESCE((SELECT jsonb_agg(jsonb_build_array(dep.source_id::text,so.schema_name,so.object_name))
                FROM {sources} dep JOIN {objects} so ON so.object_id=dep.source_id WHERE dep.object_id=due.object_id AND so.dropped_at IS NULL),'[]'::jsonb),
              COALESCE((SELECT r.reason='compact' AND r.state='failed' FROM {runs} r
                WHERE r.object_id=due.object_id ORDER BY r.created_at DESC,r.run_id DESC LIMIT 1),false)
            FROM due LEFT JOIN LATERAL (SELECT r.source_snapshots FROM {runs} r WHERE r.object_id=due.object_id AND r.state='succeeded'
              AND r.published_snapshot=due.visible_snapshot AND r.target_uuid=due.target_uuid ORDER BY r.finished_at DESC LIMIT 1) prior ON true");
        let client = self.client().await?;
        let rows = client.query(&sql, &[&database, &limit]).await.map_err(pg)?;
        let mut due = Vec::with_capacity(rows.len());
        for r in rows {
            let options = serde_json::from_value(r.get(2)).map_err(|_| unreadable())?;
            let previous = r
                .get::<_, Option<serde_json::Value>>(4)
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| unreadable())?;
            let listed: Vec<(String, String, String)> =
                serde_json::from_value(r.get(5)).map_err(|_| unreadable())?;
            due.push(DuePipeline {
                object_id: r.get(0),
                revision: r.get(1),
                options,
                commits_since_compaction: r.get(3),
                last_compaction_failed: r.get(6),
                previous,
                sources: listed
                    .into_iter()
                    .map(|(id, schema, name)| (id, ObjectName::new(database, &schema, &name)))
                    .collect(),
            });
        }
        Ok(due)
    }

    /// Queues an occurrence of the pipeline `object_id` for `reason`
    /// (`change` or `compact`), unless one is open. `false` when none was
    /// queued.
    pub async fn request_pipeline_run(
        &self,
        object_id: &str,
        revision: i64,
        reason: &str,
    ) -> Result<bool> {
        let sql = format!("INSERT INTO {runs}(run_id,object_id,definition_revision,reason,owner_principal,run_role,policy_revision,state)
            SELECT gen_random_uuid(),d.object_id,o.revision,$3,d.creator,d.run_role,'awaiting admission','pending'
            FROM {definitions} d JOIN {objects} o ON o.object_id=d.object_id
            WHERE d.object_id=$1::text::uuid AND o.revision=$2 AND o.dropped_at IS NULL AND d.pipeline IS NOT NULL
              AND d.lifecycle='active' AND NOT d.suspended
            ON CONFLICT DO NOTHING",
            runs=self.refreshes(),definitions=self.dynamic_tables(),objects=self.objects());
        let client = self.client().await?;
        Ok(client
            .execute(&sql, &[&object_id, &revision, &reason])
            .await
            .map_err(pg)?
            == 1)
    }

    /// `ALTER STREAM PIPELINE ... SET`: records the pipeline's new options.
    pub async fn set_pipeline(
        &self,
        object: &Object,
        options: &lakespace_sql::plan::dynamic::PipelineOptions,
    ) -> Result<()> {
        let value = serde_json::to_value(options).map_err(|_| unreadable())?;
        let sql = format!("UPDATE {definitions} d SET pipeline=$2,target_lag_seconds=$3,next_check_at=clock_timestamp()
            FROM {objects} o WHERE o.object_id=$1::text::uuid AND d.object_id=o.object_id AND o.dropped_at IS NULL AND o.revision=$4
              AND d.pipeline IS NOT NULL AND d.lifecycle IN ('provisioning','active')",
            definitions=self.dynamic_tables(),objects=self.objects());
        let client = self.client().await?;
        if client
            .execute(
                &sql,
                &[
                    &object.id,
                    &value,
                    &options.check_interval,
                    &object.revision,
                ],
            )
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        Ok(())
    }

    /// Ends a held pipeline occurrence that writes nothing (a compaction
    /// with nothing to rewrite): its row is removed, and with `compacted`
    /// the count of commits since the last compaction starts again.
    pub async fn finish_pipeline_run(&self, claim: &RefreshClaim, compacted: bool) -> Result<()> {
        let sql = format!(
            "{held} DELETE FROM {runs} r USING held WHERE r.run_id=held.run_id AND r.target_uuid IS NULL",
            held = self.lock_refresh(),
            runs = self.refreshes()
        );
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        if tx
            .execute(&sql, &[&claim.id, &claim.fence])
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        if compacted {
            let sql = format!(
                "UPDATE {} SET commits_since_compaction=0 WHERE object_id=$1::text::uuid",
                self.dynamic_tables()
            );
            tx.execute(&sql, &[&claim.object_id]).await.map_err(pg)?;
        }
        tx.commit().await.map_err(pg)
    }

    /// Records the output columns a pipeline gained by schema evolution,
    /// while the occurrence holds its lease.
    pub async fn evolve_columns(
        &self,
        claim: &RefreshClaim,
        columns: &serde_json::Value,
    ) -> Result<()> {
        let sql = format!("{held} UPDATE {definitions} d SET output_columns=$3 FROM held,{runs} r
            WHERE r.run_id=held.run_id AND r.lease_until>clock_timestamp() AND d.object_id=r.object_id AND d.pipeline IS NOT NULL",
            held=self.lock_refresh(),definitions=self.dynamic_tables(),runs=self.refreshes());
        let client = self.client().await?;
        if client
            .execute(&sql, &[&claim.id, &claim.fence, columns])
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        Ok(())
    }

    fn lock_refresh(&self) -> String {
        format!(
            "WITH held AS MATERIALIZED (SELECT run_id FROM {} WHERE run_id=$1::text::uuid AND fence=$2 AND state='running' FOR UPDATE SKIP LOCKED)",
            self.refreshes()
        )
    }

    pub async fn renew_refresh(&self, claim: &RefreshClaim, lease_seconds: i32) -> Result<bool> {
        let sql = format!(
            "{} UPDATE {} r SET lease_until=clock_timestamp()+$3::integer*interval '1 second'
            FROM held WHERE r.run_id=held.run_id AND r.lease_until>clock_timestamp()",
            self.lock_refresh(),
            self.refreshes()
        );
        let client = self.client().await?;
        Ok(client
            .execute(&sql, &[&claim.id, &claim.fence, &lease_seconds])
            .await
            .map_err(pg)?
            == 1)
    }

    /// A writer may already have dispatched once its expected parent was saved.
    pub async fn fail_refresh(&self, claim: &RefreshClaim, code: ErrorCode) -> Result<bool> {
        let sql=format!("{} UPDATE {} r SET state=CASE WHEN r.target_uuid IS NULL THEN 'failed' ELSE 'reconciling' END,
            lease_until=NULL,error_code=$3,finished_at=CASE WHEN r.target_uuid IS NULL THEN clock_timestamp() END
            FROM held WHERE r.run_id=held.run_id AND r.lease_until>clock_timestamp()",self.lock_refresh(),self.refreshes());
        let client = self.client().await?;
        Ok(client
            .execute(&sql, &[&claim.id, &claim.fence, &code.as_str()])
            .await
            .map_err(pg)?
            == 1)
    }

    /// Persist the exact read vector before the writer can publish any files.
    pub async fn prepare_refresh_write(
        &self,
        claim: &RefreshClaim,
        prepared: &PreparedRefresh,
        base: &RefreshBase,
        mode: &str,
    ) -> Result<()> {
        let (actor, role, revision) = &prepared.context;
        if actor != &claim.owner || role != &claim.role {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the refresh principal or role changed",
            ));
        }
        let snapshots = serde_json::to_value(&prepared.sources).map_err(|_| unreadable())?;
        let sql=format!("{held} UPDATE {runs} r SET source_snapshots=$3,target_uuid=$4::text::uuid,expected_snapshot=$5,target_schema_id=$6,policy_revision=$7,refresh_mode=$8
            FROM held,{definitions} d,{objects} o WHERE r.run_id=held.run_id AND r.lease_until>clock_timestamp() AND r.target_uuid IS NULL
              AND d.object_id=r.object_id AND o.object_id=r.object_id AND o.revision=r.definition_revision AND o.dropped_at IS NULL
              AND d.target_uuid=$4::text::uuid AND d.visible_snapshot IS NOT DISTINCT FROM $5 AND d.lifecycle IN ('active','provisioning')",
            held=self.lock_refresh(),runs=self.refreshes(),definitions=self.dynamic_tables(),objects=self.objects());
        let client = self.client().await?;
        if client
            .execute(
                &sql,
                &[
                    &claim.id,
                    &claim.fence,
                    &snapshots,
                    &base.table_uuid,
                    &base.snapshot_id,
                    &base.schema_id,
                    revision,
                    &mode,
                ],
            )
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub async fn uncertain_refreshes(
        &self,
        database: &str,
        limit: i64,
    ) -> Result<Vec<UncertainRefresh>> {
        let sql = format!(
            "SELECT r.run_id::text,r.object_id::text,r.definition_revision,r.fence,
                r.owner_principal,r.run_role,r.target_uuid::text,o.schema_name,o.object_name,r.reason
            FROM {runs} r JOIN {objects} o ON o.object_id=r.object_id
            WHERE o.database_name=$1 AND r.state='reconciling'
            ORDER BY r.started_at,r.run_id LIMIT $2",
            runs = self.refreshes(),
            objects = self.objects()
        );
        let client = self.client().await?;
        Ok(client
            .query(&sql, &[&database, &limit])
            .await
            .map_err(pg)?
            .into_iter()
            .map(|row| UncertainRefresh {
                claim: RefreshClaim {
                    id: row.get(0),
                    reason: row.get(9),
                    replay_from_ms: None,
                    object_id: row.get(1),
                    revision: row.get(2),
                    fence: row.get(3),
                    owner: row.get(4),
                    role: row.get(5),
                    name: ObjectName::new(database, row.get(7), row.get(8)),
                    purpose: None,
                },
                target_uuid: row.get(6),
                target_name: ObjectName::new(database, row.get(7), row.get(8)),
            })
            .collect())
    }

    /// Only a terminal writer record can close an uncertain occurrence.
    pub async fn resolve_refresh(
        &self,
        run: &UncertainRefresh,
        writer: &lakespace_iceberg_write::txn::Coordinator,
    ) -> Result<bool> {
        use lakespace_iceberg_write::intent::TxnState;
        let name = format!("{}.{}", run.target_name.schema, run.target_name.name);
        let occurrence = uuid::Uuid::parse_str(&run.claim.id).map_err(|_| unreadable())?;
        let report = lakespace_iceberg_write::actions::reconcile_refresh(
            writer,
            &name,
            &run.target_uuid,
            occurrence,
        )
        .await
        .map_err(|_| {
            LakeSpaceError::new(
                ErrorCode::StorageUnavailable,
                "the refresh writer receipt could not be verified",
            )
        })?;
        match report.state {
            TxnState::Done | TxnState::Committed => {
                self.publish(
                    &run.claim,
                    &report.txn_id,
                    report.snapshot_id.ok_or_else(conflict)?,
                    true,
                )
                .await?;
                Ok(true)
            }
            TxnState::Aborted => {
                let sql=format!("UPDATE {} SET state='failed',write_txn_id=$3,finished_at=clock_timestamp(),error_code=COALESCE(error_code,'WRITER_ABORTED')
                    WHERE run_id=$1::text::uuid AND fence=$2 AND state='reconciling' AND target_uuid=$4::text::uuid",self.refreshes());
                let client = self.client().await?;
                Ok(client
                    .execute(
                        &sql,
                        &[
                            &run.claim.id,
                            &run.claim.fence,
                            &report.txn_id,
                            &run.target_uuid,
                        ],
                    )
                    .await
                    .map_err(pg)?
                    == 1)
            }
            TxnState::Open | TxnState::Committing | TxnState::Unknown => Ok(false),
        }
    }

    /// Record the writer's verified snapshot and expose it in one PG commit.
    /// Records how many result rows the running refresh `claim` found
    /// failing each of its pipeline's expectations (migration 0049).
    pub async fn record_expectations(
        &self,
        claim: &RefreshClaim,
        counts: &[(String, &'static str, u64)],
    ) -> Result<()> {
        if counts.is_empty() {
            return Ok(());
        }
        let value = serde_json::Value::Array(
            counts
                .iter()
                .map(|(name, action, rows)| {
                    serde_json::json!({"name": name, "action": action, "rows": rows})
                })
                .collect(),
        );
        let sql = format!(
            "UPDATE {} SET expectation_failures=$3 \
             WHERE run_id=$1::text::uuid AND object_id=$2::text::uuid",
            self.refreshes()
        );
        self.client()
            .await?
            .execute(&sql, &[&claim.id, &claim.object_id, &value])
            .await
            .map_err(pg)?;
        Ok(())
    }

    pub async fn publish_refresh(
        &self,
        claim: &RefreshClaim,
        txn: &str,
        snapshot: i64,
    ) -> Result<()> {
        self.publish(claim, txn, snapshot, false).await
    }

    async fn publish(
        &self,
        claim: &RefreshClaim,
        txn: &str,
        snapshot: i64,
        reconciled: bool,
    ) -> Result<()> {
        let (runs, definitions, objects) =
            (self.refreshes(), self.dynamic_tables(), self.objects());
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        let row = locked_live(&tx, &objects, &claim.object_id).await?;
        if row.revision != claim.revision {
            return Err(conflict());
        }
        let sql=format!("SELECT state,fence,lease_until>clock_timestamp() AS live,target_uuid::text,expected_snapshot,write_txn_id,published_snapshot
            FROM {runs} WHERE run_id=$1::text::uuid AND object_id=$2::text::uuid AND source_snapshots IS NOT NULL FOR UPDATE");
        let row = tx
            .query_opt(&sql, &[&claim.id, &claim.object_id])
            .await
            .map_err(pg)?
            .ok_or_else(conflict)?;
        if row.get::<_, &str>("state") == "succeeded" {
            if row.get::<_, Option<&str>>("write_txn_id") == Some(txn)
                && row.get::<_, Option<i64>>("published_snapshot") == Some(snapshot)
            {
                tx.commit().await.map_err(pg)?;
                return Ok(());
            }
            return Err(conflict());
        }
        let required_state = if reconciled { "reconciling" } else { "running" };
        if row.get::<_, &str>("state") != required_state
            || row.get::<_, i64>("fence") != claim.fence
            || (!reconciled && row.get::<_, Option<bool>>("live") != Some(true))
        {
            return Err(conflict());
        }
        let target = row.get::<_, String>("target_uuid");
        let expected = row.get::<_, Option<i64>>("expected_snapshot");
        // How far behind its sources the publication was: from the oldest
        // source change it had not yet applied.
        let sql = format!(
            "SELECT (extract(epoch FROM clock_timestamp()-source_changed_at)*1000)::bigint \
             FROM {definitions} WHERE object_id=$1::text::uuid"
        );
        let lag_ms: Option<i64> = tx
            .query_opt(&sql, &[&claim.object_id])
            .await
            .map_err(pg)?
            .and_then(|r| r.get(0));
        // A pipeline counts its publications since its target was last
        // rewritten whole (a compaction or a full refresh).
        let sql=format!("UPDATE {definitions} SET lifecycle='active',visible_snapshot=$2,published_at=clock_timestamp(),
            sla_breach_count=sla_breach_count+CASE WHEN clock_timestamp()-source_changed_at > target_lag_seconds*interval '1 second' THEN 1 ELSE 0 END,source_changed_at=NULL,
            commits_since_compaction=CASE WHEN (SELECT refresh_mode FROM {runs} WHERE run_id=$5::text::uuid) IN ('compact','full') THEN 0 ELSE commits_since_compaction+1 END
            WHERE object_id=$1::text::uuid AND target_uuid=$3::text::uuid AND visible_snapshot IS NOT DISTINCT FROM $4");
        if tx
            .execute(
                &sql,
                &[&claim.object_id, &snapshot, &target, &expected, &claim.id],
            )
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        let sql=format!("UPDATE {runs} SET state='succeeded',write_txn_id=$2,published_snapshot=$3,lease_until=NULL,finished_at=clock_timestamp(),source_lag_ms=$6
            WHERE run_id=$1::text::uuid AND fence=$4 AND state=$5 AND (state='reconciling' OR lease_until>clock_timestamp())");
        if tx
            .execute(
                &sql,
                &[
                    &claim.id,
                    &txn,
                    &snapshot,
                    &claim.fence,
                    &required_state,
                    &lag_ms,
                ],
            )
            .await
            .map_err(pg)?
            != 1
        {
            return Err(conflict());
        }
        tx.execute(&format!("UPDATE {} SET n=n+1", self.clock()), &[])
            .await
            .map_err(pg)?;
        tx.commit().await.map_err(pg)
    }
}

/// The recorded expectation counts of a refresh: name, action, rows.
fn expectation_counts(value: Option<serde_json::Value>) -> Vec<(String, String, i64)> {
    value
        .as_ref()
        .and_then(|v| v.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|i| {
                    Some((
                        i["name"].as_str()?.to_owned(),
                        i["action"].as_str()?.to_owned(),
                        i["rows"].as_i64()?,
                    ))
                })
                .collect()
        })
        .unwrap_or_default()
}

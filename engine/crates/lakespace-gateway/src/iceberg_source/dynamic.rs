use super::*;
use crate::dynamic_refresh::unverifiable;
use lakespace_iceberg::legacy;
use lakespace_iceberg_write::producer::DYNAMIC_OBJECT;
use lakespace_sql::plan::materialized::{PublishedTable, SourceAccess};

#[derive(serde::Serialize, serde::Deserialize)]
struct TargetTemplate {
    schema: iceberg::spec::Schema,
    partition_spec: Option<iceberg::spec::UnboundPartitionSpec>,
    properties: HashMap<String, String>,
}

fn incremental_unsupported() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::FeatureUnsupported,
        "incremental refresh needs a row-local query over one base table and a verified append-only source range",
    )
}

/// Verification attempts for one read of a dynamic table. Every publication
/// and object change moves the catalog clock, so a read that overlaps one is
/// verified again against fresh metadata rather than refused.
const PUBLISHED_ATTEMPTS: u64 = 5;

impl IcebergSource {
    pub(super) async fn published(
        &self,
        namespace: &str,
        name: &str,
        loaded: &iceberg::table::Table,
        id: &str,
    ) -> LakeSpaceResult<Arc<dyn TableProvider>> {
        let catalog = &self.writer.as_ref().ok_or_else(unverifiable)?.objects;
        let mut reloaded = None;
        for attempt in 0.. {
            let clock = catalog.change_counter().await?;
            let table = reloaded.as_ref().unwrap_or(loaded);
            let error = match self.published_once(namespace, name, table, id, clock).await {
                Ok(provider) => return Ok(provider),
                Err(e) => e,
            };
            if attempt + 1 >= PUBLISHED_ATTEMPTS || catalog.change_counter().await? == clock {
                return Err(error);
            }
            tokio::time::sleep(std::time::Duration::from_millis(20 * (attempt + 1))).await;
            let fresh = self
                .load(namespace, name)
                .await
                .map_err(|_| unverifiable())?
                .ok_or_else(unverifiable)?;
            if legacy::get(fresh.metadata().properties(), DYNAMIC_OBJECT) != Some(&id.to_string()) {
                return Err(unverifiable());
            }
            reloaded = Some(fresh);
        }
        unreachable!("the attempt loop returns")
    }

    async fn published_once(
        &self,
        namespace: &str,
        name: &str,
        loaded: &iceberg::table::Table,
        id: &str,
        clock: i64,
    ) -> LakeSpaceResult<Arc<dyn TableProvider>> {
        let catalog = &self.writer.as_ref().ok_or_else(unverifiable)?.objects;
        let target = catalog
            .get(&ObjectName::new(&self.database, namespace, name))
            .await?
            .filter(|o| o.kind == Kind::DynamicTable && o.id == id)
            .ok_or_else(unverifiable)?;
        let uuid = loaded.metadata().uuid().to_string();
        let (snapshot, direct) = catalog
            .publication(
                &target.id,
                &uuid,
                None,
                loaded.metadata().current_schema_id(),
            )
            .await?;
        // A refresh may publish between the table load and the publication
        // read: the published snapshot is then in newer metadata.
        let reloaded;
        let loaded = if loaded.metadata().snapshot_by_id(snapshot).is_none() {
            reloaded = self
                .load(namespace, name)
                .await
                .map_err(|_| unverifiable())?
                .ok_or_else(unverifiable)?;
            if reloaded.metadata().uuid().to_string() != uuid {
                return Err(unverifiable());
            }
            &reloaded
        } else {
            loaded
        };
        let location = loaded.metadata_location().ok_or_else(unverifiable)?;
        let pinned = self
            .bind_at(
                &format!("{namespace}.{name}"),
                location,
                &BindOptions {
                    snapshot_id: Some(snapshot),
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| unverifiable())?;
        if pinned.binding().table_uuid != uuid
            || pinned.binding().snapshot_id != snapshot
            || pinned.binding().schema_id != loaded.metadata().current_schema_id()
        {
            return Err(unverifiable());
        }
        let mut sources = vec![];
        let mut seen = BTreeSet::new();
        enum Visit {
            /// A source, and whether the definition reads it directly.
            Source(crate::dynamic_refresh::SourceSnapshot, bool),
            Leave(String),
        }
        let mut pending: Vec<_> = direct.into_iter().map(|s| Visit::Source(s, true)).collect();
        let mut ancestors = BTreeSet::from([target.id.clone()]);
        while let Some(visit) = pending.pop() {
            let (stamp, is_direct) = match visit {
                Visit::Leave(id) => {
                    ancestors.remove(&id);
                    continue;
                }
                Visit::Source(stamp, is_direct) => (stamp, is_direct),
            };
            if ancestors.contains(&stamp.object_id) {
                return Err(unverifiable());
            }
            if !seen.insert((
                is_direct,
                stamp.object_id.clone(),
                stamp.table_uuid.clone(),
                stamp.schema_id,
                stamp.snapshot_id,
                stamp.policy_digest.clone(),
            )) {
                continue;
            }
            let object = catalog
                .by_id(&stamp.object_id)
                .await?
                .filter(|o| o.dropped_at.is_none() && o.name.database == self.database)
                .ok_or_else(unverifiable)?;
            let current = self
                .load(&object.name.schema, &object.name.name)
                .await
                .map_err(|_| unverifiable())?
                .ok_or_else(unverifiable)?;
            let metadata = current.metadata();
            if metadata.uuid().to_string() != stamp.table_uuid
                || metadata.current_schema_id() != stamp.schema_id
                || stamp
                    .snapshot_id
                    .is_some_and(|id| metadata.snapshot_by_id(id).is_none())
            {
                return Err(unverifiable());
            }
            match object.kind {
                Kind::DynamicTable
                    if legacy::get(metadata.properties(), DYNAMIC_OBJECT) == Some(&object.id) =>
                {
                    let nested = stamp.snapshot_id.ok_or_else(unverifiable)?;
                    let (_, dependencies) = catalog
                        .publication(&object.id, &stamp.table_uuid, Some(nested), stamp.schema_id)
                        .await?;
                    ancestors.insert(object.id.clone());
                    pending.push(Visit::Leave(object.id.clone()));
                    pending.extend(dependencies.into_iter().map(|s| Visit::Source(s, false)));
                }
                Kind::Table
                    if object.table_uuid.as_deref() == Some(stamp.table_uuid.as_str())
                        && !legacy::contains(metadata.properties(), DYNAMIC_OBJECT) => {}
                _ => return Err(unverifiable()),
            }
            let schema = iceberg::arrow::schema_to_arrow_schema(metadata.current_schema())
                .map_err(|_| unverifiable())?;
            let name =
                TableReference::full(object.name.database, object.name.schema, object.name.name);
            self.readable
                .see(&name.to_string(), &Arc::new(schema.clone()));
            sources.push(SourceAccess {
                name,
                schema: Arc::new(schema),
                digest: stamp.policy_digest,
                dynamic: object.kind == Kind::DynamicTable,
                read: is_direct.then(|| lakespace_sql::plan::materialized::SourceRead {
                    table_uuid: stamp.table_uuid.clone(),
                    snapshot_id: stamp.snapshot_id,
                    schema_id: stamp.schema_id,
                }),
            });
        }
        if clock != catalog.change_counter().await? {
            return Err(unverifiable());
        }
        let published =
            PublishedTable::new(Arc::new(pinned.with_catalog_object_id(target.id)), sources);
        self.readable.see(
            &format!("{}.{namespace}.{name}", self.database),
            &published.schema(),
        );
        Ok(Arc::new(published))
    }
}

impl IcebergDdl {
    async fn refresh_bindings(
        &self,
        names: &BTreeMap<String, TableReference>,
    ) -> LakeSpaceResult<(
        BTreeMap<String, String>,
        BTreeMap<TableReference, crate::dynamic_refresh::BoundSource>,
    )> {
        let mut ids = BTreeMap::new();
        let mut expected = BTreeMap::new();
        for (written, name) in names {
            let (writer, ident) = self.writer(name)?;
            let writer = &*writer;
            let (object, uuid) = match writer.objects.get(&object_name(name)).await? {
                Some(o) if o.kind == Kind::DynamicTable => {
                    let target = writer
                        .coordinator
                        .load(&ident)
                        .await
                        .map_err(|_| unverifiable())?;
                    if legacy::get(target.metadata().properties(), DYNAMIC_OBJECT) != Some(&o.id) {
                        return Err(unverifiable());
                    }
                    (o, target.metadata().uuid().to_string())
                }
                _ => {
                    let o = record(writer, name, &ident).await?;
                    let uuid = o.table_uuid.clone().ok_or_else(unverifiable)?;
                    (o, uuid)
                }
            };
            ids.insert(written.clone(), object.id.clone());
            expected.insert(
                name.clone(),
                crate::dynamic_refresh::BoundSource {
                    object_id: object.id,
                    table_uuid: uuid,
                    dynamic: object.kind == Kind::DynamicTable,
                },
            );
        }
        Ok((ids, expected))
    }

    pub(super) async fn reserve_dynamic(
        &self,
        target: &TableReference,
        session: &lakespace_sql::plan::LakeSpaceSession,
        mut new: lakespace_sql::plan::dynamic::DynamicDefinition,
        if_absent: bool,
    ) -> LakeSpaceResult<()> {
        let (writer, ident) = self.writer(target)?;
        let writer = &*writer;
        if let Some(existing) = writer.objects.get(&object_name(target)).await? {
            if if_absent && existing.kind == Kind::DynamicTable {
                return self.provision_dynamic(&existing).await;
            }
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectExists,
                format!("{target} already exists"),
            ));
        }
        if writer
            .catalog
            .table_exists(&ident)
            .await
            .map_err(|_| unavailable("check the dynamic table name"))?
        {
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectExists,
                format!("{target} already exists"),
            ));
        }
        let (sources, expected) = self.refresh_bindings(&new.sources).await?;
        let mut prepared = crate::dynamic_refresh::prepare(session, &new.query, &expected).await?;
        // An APPLY CHANGES target holds the fold of the query's change rows.
        let changes = match new.pipeline.as_ref().and_then(|o| o.changes.as_ref()) {
            Some(spec) => {
                let strategy = super::pipeline::analyze_changes(&prepared.plan, spec, &expected)?;
                prepared.plan = lakespace_sql::plan::changes::fold(&prepared.plan, spec).await?;
                Some(strategy)
            }
            None => None,
        };
        let incremental = expected.len() == 1
            && expected.values().all(|s| !s.dynamic)
            && crate::dynamic_refresh::append_local(&prepared.plan);
        if new.mode == "incremental" && !incremental {
            return Err(incremental_unsupported());
        }
        let mut chosen = if incremental && new.mode != "full" {
            "incremental"
        } else {
            "full"
        };
        let mut hidden = vec![];
        if let Some(options) = &new.pipeline {
            // Each EXPECT compiles over the target's columns, or CREATE fails.
            if !options.expectations.is_empty() {
                let fields = session.dynamic_output_fields(&prepared.plan)?;
                if fields.len() != new.table.columns.len() {
                    return Err(unverifiable());
                }
                let schema = Arc::new(arrow::datatypes::Schema::new(
                    fields
                        .iter()
                        .zip(&new.table.columns)
                        .map(|(f, c)| {
                            arrow::datatypes::Field::new(&c.name, f.data_type().clone(), true)
                        })
                        .collect::<Vec<_>>(),
                ));
                super::expect::Expectations::compile(&options.expectations, &schema).await?;
                self.check_quarantine_tables(&options.expectations, &schema)
                    .await?;
            }
            let names: Vec<&str> = new.table.columns.iter().map(|c| c.name.as_str()).collect();
            let key: Vec<usize> = options
                .primary_key
                .iter()
                .filter_map(|k| names.iter().position(|n| n == k))
                .collect();
            let strategy = match changes {
                Some(strategy) => strategy,
                None => super::pipeline::analyze(&prepared.plan, &key, &expected),
            };
            if let super::pipeline::Strategy::Full(reason) = &strategy
                && new.mode == "incremental"
            {
                return Err(LakeSpaceError::new(
                    ErrorCode::FeatureUnsupported,
                    format!("the stream pipeline cannot apply changes incrementally: {reason}"),
                )
                .with_hint("use REFRESH_MODE = AUTO to recompute it on each change"));
            }
            if new.mode != "full" {
                chosen = strategy.mode();
            }
            // A GROUP BY of sums, counts, extremes and a HAVING over them
            // keeps running totals in hidden target columns (unless an
            // EXPECT may leave a group out, which would lose its totals); with SCHEMA_EVOLUTION a new column would land
            // after them, so it stays grouped.
            if new.mode != "full"
                && !options.schema_evolution
                && options.expectations.is_empty()
                && matches!(strategy, super::pipeline::Strategy::Grouped { .. })
                && let Some((depth, kinds)) = super::pipeline::state::stateful(&prepared.plan)
            {
                let augmented = super::pipeline::state::augment(&prepared.plan, depth, &kinds)?;
                let fields = session.dynamic_output_fields(&augmented)?;
                let names = super::pipeline::state::hidden_columns(&kinds);
                let visible = new.table.columns.len();
                if fields.len() != visible + names.len() {
                    return Err(unverifiable());
                }
                for (field, name) in fields[visible..].iter().zip(names) {
                    let data_type = lakespace_sql::plan::types::lakespace_type(field)
                        .ok_or_else(unverifiable)?;
                    hidden.push(lakespace_sql::plan::ddl::NewColumn {
                        name,
                        data_type,
                        nullable: true,
                        comment: None,
                        default: None,
                    });
                }
                chosen = "aggregate";
            }
            // From now on every LakeSpace commit to a source publishes its
            // changes; the property is set under the table's commit gate.
            for (name, source) in &expected {
                if source.dynamic {
                    continue;
                }
                let (_, source_ident) = self.writer(name)?;
                let loaded = writer
                    .coordinator
                    .load(&source_ident)
                    .await
                    .map_err(|_| unavailable("load the stream pipeline source"))?;
                if !lakespace_iceberg_write::changes::tracked(loaded.metadata()) {
                    set_properties(
                        &writer.coordinator,
                        &format!(
                            "{}.{}",
                            source_ident.namespace().join("."),
                            source_ident.name()
                        ),
                        &BTreeMap::from([(
                            lakespace_iceberg_write::changes::CHANGE_TRACKING.to_owned(),
                            "true".to_owned(),
                        )]),
                    )
                    .await
                    .map_err(|_| unavailable("turn on change tracking of the source table"))?;
                }
            }
        }
        new.table.columns.extend(hidden);
        let physical = creation(&writer.lake_root, &ident, ident.name(), &new.table)?;
        let columns = new
            .table
            .columns
            .iter()
            .map(|column| {
                serde_json::json!({
                    "name": column.name,
                    "type": column.data_type.to_string(),
                    "nullable": column.nullable,
                })
            })
            .collect();
        let target_template = serde_json::to_value(TargetTemplate {
            schema: physical.schema,
            partition_spec: physical.partition_spec,
            properties: physical.properties,
        })
        .map_err(|_| unverifiable())?;
        for id in sources.values() {
            crate::lineage::read(crate::lineage::Endpoint::engine(id));
        }
        let id = crate::lineage::new_target(if new.pipeline.is_some() {
            "create_stream_pipeline"
        } else {
            "create_dynamic_table"
        })
        .await?;
        let object = writer
            .objects
            .create_with_id(
                &NewObject {
                    name: object_name(target),
                    kind: NewKind::DynamicTable(Box::new(lakespace_objects::dynamic::Definition {
                        creator: new.owner,
                        role: new.role.clone(),
                        service_purpose: new.purpose,
                        query: new.query,
                        columns,
                        target_template,
                        sources,
                        lag_seconds: new.lag,
                        requested_mode: new.mode,
                        chosen_mode: chosen.into(),
                        initialize: new.initialize,
                        pipeline: new.pipeline,
                    })),
                    owner_role: Some(new.role.clone()),
                    comment: new.table.comment,
                    retention_days: retention(new.table.retention_days),
                    created_at: None,
                },
                id,
            )
            .await?;
        self.provision_dynamic(&object).await
    }

    pub(crate) async fn provision_dynamic(
        &self,
        object: &lakespace_objects::Object,
    ) -> LakeSpaceResult<()> {
        let name = &object.name;
        let (writer, ident) = self.writer(&TableReference::full(
            name.database.clone(),
            name.schema.clone(),
            name.name.clone(),
        ))?;
        let writer = &*writer;
        let attached = writer
            .objects
            .provision_target(object, |template| async {
                let template: TargetTemplate =
                    serde_json::from_value(template).map_err(|_| unverifiable())?;
                let catalog = &writer.catalog;
                let lookup = async {
                    let loaded = match catalog.load_table(&ident).await {
                        Ok(loaded) => loaded,
                        Err(e) if e.kind() == ErrorKind::TableNotFound => {
                            let mut properties = template.properties;
                            properties.insert(DYNAMIC_OBJECT.into(), object.id.clone());
                            let physical = TableCreation::builder()
                                .name(ident.name().to_owned())
                                .location(format!(
                                    "{}/{}/dynamic-{}",
                                    writer.lake_root.trim_end_matches('/'),
                                    ident.namespace().join("/"),
                                    object.id
                                ))
                                .schema(template.schema)
                                .partition_spec_opt(template.partition_spec)
                                .properties(properties)
                                .build();
                            match catalog.create_table(ident.namespace(), physical).await {
                                Ok(loaded) => loaded,
                                Err(_) => catalog.load_table(&ident).await.map_err(|_| {
                                    unavailable("verify the reserved dynamic table")
                                })?,
                            }
                        }
                        Err(_) => return Err(unavailable("load the reserved dynamic table")),
                    };
                    if legacy::get(loaded.metadata().properties(), DYNAMIC_OBJECT)
                        != Some(&object.id)
                    {
                        return Err(unverifiable());
                    }
                    Ok(loaded.metadata().uuid().to_string())
                };
                tokio::time::timeout(std::time::Duration::from_secs(10), lookup)
                    .await
                    .map_err(|_| unavailable("verify the reserved dynamic table"))?
            })
            .await?;
        if attached {
            writer
                .grant_on_create(&object.id, object.owner_role.as_deref())
                .await;
        }
        Ok(())
    }

    pub(crate) async fn write_refresh(
        &self,
        session: &lakespace_sql::plan::LakeSpaceSession,
        claim: &lakespace_objects::dynamic::RefreshClaim,
    ) -> LakeSpaceResult<()> {
        let name = &claim.name;
        let target = TableReference::full(
            name.database.clone(),
            name.schema.clone(),
            name.name.clone(),
        );
        session.authorize_refresh_owner(&target).await?;
        let (writer, ident) = self.writer(&target)?;
        let writer = &*writer;
        let mut definition = writer.objects.refresh_definition(claim).await?;
        let bindings = definition.sources.clone();
        for id in bindings.values() {
            crate::lineage::read(crate::lineage::Endpoint::engine(id));
        }
        crate::lineage::bind(&claim.object_id, "refresh_dynamic_table").await?;
        let mut current = BTreeMap::new();
        for (written, id) in &bindings {
            let o = writer
                .objects
                .by_id(id)
                .await?
                .filter(|o| o.dropped_at.is_none())
                .ok_or_else(unverifiable)?;
            current.insert(
                written.clone(),
                TableReference::full(o.name.database, o.name.schema, o.name.name),
            );
        }
        let (actual, expected) = self.refresh_bindings(&current).await?;
        if actual != bindings {
            return Err(unverifiable());
        }
        let query = lakespace_sql::plan::tasks::render_statement(
            &definition.query,
            &current.into_iter().collect(),
        )?;
        let mut prepared = crate::dynamic_refresh::prepare(session, &query, &expected).await?;
        let mut force_full = false;
        if let Some(options) = definition.pipeline.clone() {
            if claim.reason == "compact" {
                return self
                    .compact_pipeline(session, claim, writer, &ident, &prepared)
                    .await;
            }
            // A target that keeps aggregate state is written with its
            // hidden columns, by every kind of run.
            let declared = definition.columns.as_array().ok_or_else(unverifiable)?;
            if super::pipeline::state::keeps_state(declared) {
                let (depth, kinds) =
                    super::pipeline::state::stateful(&prepared.plan).ok_or_else(|| {
                        LakeSpaceError::new(
                            ErrorCode::TypeMismatch,
                            "the stream pipeline query no longer keeps its aggregate state",
                        )
                    })?;
                prepared.plan = super::pipeline::state::augment(&prepared.plan, depth, &kinds)?;
            }
            // An APPLY CHANGES query keeps columns its target leaves out;
            // its fold is compared with the declared columns below.
            force_full = options.changes.is_none()
                && self
                    .evolve_pipeline(
                        session,
                        claim,
                        writer,
                        &ident,
                        &mut definition,
                        &mut prepared,
                        &options,
                    )
                    .await?;
        }
        let table = writer
            .coordinator
            .load(&ident)
            .await
            .map_err(|_| unavailable("load the refresh target"))?;
        if legacy::get(table.metadata().properties(), DYNAMIC_OBJECT) != Some(&claim.object_id) {
            return Err(unverifiable());
        }
        let base = lakespace_iceberg_write::producer::RefreshBase {
            table_uuid: table.metadata().uuid().to_string(),
            schema_id: table.metadata().current_schema_id(),
            snapshot_id: table.metadata().current_snapshot_id(),
        };
        let output = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema())
                .map_err(|_| unverifiable())?,
        );
        // An APPLY CHANGES run finds the touched keys in the change query,
        // and writes its fold.
        let folded = match definition
            .pipeline
            .as_ref()
            .and_then(|o| o.changes.as_ref())
        {
            Some(spec) => Some(lakespace_sql::plan::changes::fold(&prepared.plan, spec).await?),
            None => None,
        };
        let fields = session.dynamic_output_fields(folded.as_ref().unwrap_or(&prepared.plan))?;
        let declared = definition.columns.as_array().ok_or_else(unverifiable)?;
        if output.fields().len() != fields.len()
            || declared.len() != fields.len()
            || declared.iter().zip(&fields).any(|(column, field)| {
                column["type"].as_str() != Some(&lakespace_sql::plan::types::type_name(field))
            })
        {
            return Err(LakeSpaceError::new(
                ErrorCode::TypeMismatch,
                "the dynamic table query no longer produces its declared schema",
            ));
        }
        if writer.objects.skip_unchanged(claim, &prepared).await? {
            return Ok(());
        }
        let previous = writer
            .objects
            .previous_inputs(&claim.object_id)
            .await?
            .unwrap_or_default();
        // A replay reads the sources' changes again from their snapshots at
        // its instant; only a keyed or grouped run applies them, anything
        // else recomputes in full.
        let replay = claim.reason == "replay";
        let previous = match claim.replay_from_ms.filter(|_| replay) {
            Some(from_ms) => {
                self.replay_inputs(writer, &expected, &prepared, previous, from_ms)
                    .await?
            }
            None => previous,
        };
        // A keyed run measures its lag from the oldest change it applies,
        // as a full one does below.
        if definition.pipeline.is_some() {
            let mut oldest: Option<i64> = None;
            for (name, source) in &expected {
                let stamp = prepared
                    .sources
                    .get(&source.object_id)
                    .ok_or_else(unverifiable)?;
                let prior = previous.get(&source.object_id).and_then(|s| s.snapshot_id);
                if stamp.snapshot_id == prior {
                    continue;
                }
                let (_, id) = self.writer(name)?;
                let input = writer
                    .coordinator
                    .load(&id)
                    .await
                    .map_err(|_| unavailable("read the refresh source watermark"))?;
                if let Some(ms) = oldest_change(input.metadata(), stamp.snapshot_id, prior) {
                    oldest = Some(oldest.map_or(ms, |t| t.min(ms)));
                }
            }
            if let Some(ms) = oldest {
                writer.objects.observe_change(claim, ms).await?;
            }
        }
        if let Some(options) = &definition.pipeline
            && !force_full
            && definition.requested != "full"
            && claim.reason != "evolve"
            && base.snapshot_id.is_some()
            && self
                .keyed_pipeline_run(
                    session, claim, writer, &ident, &prepared, &previous, &expected, &base,
                    &output, options, declared, replay,
                )
                .await?
        {
            return Ok(());
        }
        if let Some(folded) = folded {
            prepared.plan = folded;
        }
        let try_delta = !force_full
            && !replay
            && base.snapshot_id.is_some()
            && definition.requested != "full"
            && expected.len() == 1
            && expected.values().all(|s| !s.dynamic)
            && crate::dynamic_refresh::append_local(&prepared.plan);
        let mut files = None;
        let mut oldest = None;
        for (name, source) in &expected {
            let stamp = prepared
                .sources
                .get(&source.object_id)
                .ok_or_else(unverifiable)?;
            let prior = previous.get(&source.object_id).and_then(|s| s.snapshot_id);
            let equivalent = previous.get(&source.object_id).is_some_and(|old| {
                old.table_uuid == stamp.table_uuid
                    && old.schema_id == stamp.schema_id
                    && old.policy_digest == stamp.policy_digest
            });
            if stamp.snapshot_id == prior {
                if try_delta && equivalent {
                    files = Some(Vec::new());
                }
                continue;
            }
            let (_, id) = self.writer(name)?;
            let input = writer
                .coordinator
                .load(&id)
                .await
                .map_err(|_| unavailable("read the refresh source watermark"))?;
            let metadata = input.metadata();
            if metadata.uuid().to_string() != stamp.table_uuid {
                return Err(unverifiable());
            }
            if try_delta
                && equivalent
                && let Some(end) = stamp.snapshot_id
            {
                files = changes::appended_data_files(&input, prior, end)
                    .await
                    .map_err(|_| unavailable("verify the incremental source manifests"))?;
            }
            if let Some(ms) = oldest_change(metadata, stamp.snapshot_id, prior) {
                oldest = Some(oldest.map_or(ms, |t: i64| t.min(ms)));
            }
        }
        if let Some(ms) = oldest {
            writer.objects.observe_change(claim, ms).await?;
        }
        use lakespace_iceberg_write::actions::RefreshWrite;
        let mode = if let Some(files) = files {
            prepared.plan = crate::dynamic_refresh::restrict_to_appends(prepared.plan, files)?;
            RefreshWrite::Append
        } else if definition.requested == "incremental" && base.snapshot_id.is_some() {
            return Err(incremental_unsupported());
        } else {
            RefreshWrite::Overwrite
        };
        writer
            .objects
            .prepare_refresh_write(
                claim,
                &prepared,
                &base,
                match mode {
                    RefreshWrite::Append => "incremental",
                    RefreshWrite::Overwrite => "full",
                },
            )
            .await?;
        let expectations = Arc::new(
            super::expect::Expectations::compile(
                definition
                    .pipeline
                    .as_ref()
                    .map(|p| p.expectations.as_slice())
                    .unwrap_or_default(),
                &output,
            )
            .await?,
        );
        // A `fail` expectation stops the write; its error, not the writer's,
        // is the run's.
        let refused: Arc<std::sync::Mutex<Option<LakeSpaceError>>> = Arc::default();
        let (checks, refusal) = (expectations.clone(), refused.clone());
        let ctx = prepared.context;
        let stream = session
            .context()
            .execute_logical_plan(prepared.plan)
            .await
            .map_err(engine_error)?
            .execute_stream()
            .await
            .map_err(engine_error)?;
        let rows = stream.map(|batch| {
            let invalid = |reason| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, reason);
            if session.refresh_context().ok().as_ref() != Some(&ctx) {
                return Err(invalid("refresh policy changed during execution"));
            }
            let batch = batch.map_err(|_| invalid("refresh source stream failed"))?;
            // The declared column list binds by position. Iceberg and DataFusion
            // can represent the same SQL type with different Arrow arrays.
            if batch.num_columns() != fields.len() {
                return Err(invalid("refresh result column count changed"));
            }
            let columns = batch
                .columns()
                .iter()
                .zip(output.fields())
                .map(|(column, field)| {
                    arrow::compute::cast_with_options(
                        column,
                        field.data_type(),
                        &arrow::compute::CastOptions {
                            safe: false,
                            ..Default::default()
                        },
                    )
                    .map_err(|_| invalid("refresh result column cannot be stored"))
                })
                .collect::<iceberg::Result<Vec<_>>>()?;
            let batch = arrow::record_batch::RecordBatch::try_new(output.clone(), columns)
                .map_err(|_| invalid("refresh result batch did not match target schema"))?;
            checks.check(&batch).map_err(|e| {
                *refusal.lock().expect("expectation refusal") = Some(e);
                invalid("a result row failed an expectation")
            })
        });
        let occurrence = uuid::Uuid::parse_str(&claim.id).map_err(|_| unverifiable())?;
        let report = lakespace_iceberg_write::actions::refresh_write(
            &writer.coordinator,
            &format!("{}.{}", ident.namespace().join("."), ident.name()),
            base,
            occurrence,
            rows,
            mode,
        )
        .await
        .map_err(|e| {
            refused
                .lock()
                .expect("expectation refusal")
                .take()
                .unwrap_or_else(|| write_failed(&e))
        })?;
        if session.refresh_context()? != ctx {
            return Err(unverifiable());
        }
        writer
            .objects
            .record_expectations(claim, &expectations.counts())
            .await?;
        // The failing rows streamed past the write; they reach their
        // quarantine tables before the refresh is published.
        self.write_quarantined(session, &claim.id, expectations.take_quarantined())
            .await?;
        if !matches!(
            report.state,
            lakespace_iceberg_write::intent::TxnState::Done
                | lakespace_iceberg_write::intent::TxnState::Committed
        ) {
            return Err(unavailable("verify the refresh commit"));
        }
        writer
            .objects
            .publish_refresh(
                claim,
                &report.txn_id,
                report.snapshot_id.ok_or_else(unverifiable)?,
            )
            .await
    }
    pub(crate) async fn reconcile_dynamic(
        &self,
        store: &ObjectCatalog,
        run: &lakespace_objects::dynamic::UncertainRefresh,
    ) -> LakeSpaceResult<bool> {
        let n = &run.target_name;
        let (writer, _) = self.writer(&TableReference::full(
            n.database.clone(),
            n.schema.clone(),
            n.name.clone(),
        ))?;
        let writer = &*writer;
        store.resolve_refresh(run, &writer.coordinator).await
    }
}

/// The commit time (ms) of the oldest snapshot after `prior` up to `current`
/// in `metadata`. Expired ancestry leaves the first observed change as an
/// upper bound.
fn oldest_change(
    metadata: &iceberg::spec::TableMetadata,
    current: Option<i64>,
    prior: Option<i64>,
) -> Option<i64> {
    let mut oldest = None;
    let mut cursor = current;
    while let Some(id) = cursor.filter(|id| Some(*id) != prior) {
        let Some(snapshot) = metadata.snapshot_by_id(id) else {
            break;
        };
        oldest = Some(snapshot.timestamp_ms());
        cursor = snapshot.parent_snapshot_id();
    }
    oldest
}

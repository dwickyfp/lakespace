//! Sources come from the physical bindings selected in this statement. External
//! Iceberg UUIDs live in a separate namespace from LakeSpace object IDs.
use std::cell::RefCell;
use std::collections::BTreeSet;

use lakespace_sql::error::Result;

pub(crate) use lakespace_sql::plan::travel::LineageEndpoint as Endpoint;

tokio::task_local! {
    pub(crate) static SOURCES: RefCell<BTreeSet<Endpoint>>;
    /// The column lineage of the statement's next write (grammar/ddl.md §7 (column lineage)).
    pub(crate) static COLUMNS: RefCell<Option<serde_json::Value>>;
}

/// Keeps the column lineage of a write the statement is about to make, with
/// each source table named by its lineage endpoint. A source whose table has
/// no endpoint (a stage read, a value list) is left out.
pub(crate) fn note_columns(
    columns: &lakespace_sql::plan::column_lineage::WriteColumns,
    scans: &[(
        datafusion::common::TableReference,
        std::sync::Arc<dyn datafusion::catalog::TableProvider>,
    )],
) {
    let endpoints: std::collections::BTreeMap<_, _> = scans
        .iter()
        .filter_map(|(name, provider)| endpoint(provider.as_ref()).map(|e| (name.clone(), e)))
        .collect();
    let value: Vec<serde_json::Value> = columns
        .iter()
        .map(|(column, sources)| {
            let sources: BTreeSet<_> = sources
                .iter()
                .filter_map(|(table, source)| {
                    endpoints.get(table).map(|e| (e.clone(), source.clone()))
                })
                .collect();
            let sources: Vec<_> = sources
                .into_iter()
                .map(|(endpoint, source)| serde_json::json!({"endpoint":endpoint,"column":source}))
                .collect();
            serde_json::json!({"column":column,"sources":sources})
        })
        .collect();
    let _ = COLUMNS.try_with(|c| *c.borrow_mut() = Some(serde_json::Value::Array(value)));
}

/// The lineage endpoint of a table a query scans.
fn endpoint(provider: &dyn datafusion::catalog::TableProvider) -> Option<Endpoint> {
    use lakespace_sql::plan::materialized::PublishedTable;
    if let Some(table) = provider.downcast_ref::<crate::iceberg_source::IcebergTable>() {
        return table.lineage.clone();
    }
    let provider = provider
        .downcast_ref::<PublishedTable>()
        .map_or(provider, |p| p.physical_provider());
    provider
        .downcast_ref::<lakespace_iceberg::provider::LakeSpaceIcebergTableProvider>()?
        .catalog_object_id()
        .map(Endpoint::engine)
}

/// The column lineage noted for the write being bound, taken so a second
/// write of the statement does not reuse it.
fn take_columns() -> Option<serde_json::Value> {
    COLUMNS.try_with(|c| c.borrow_mut().take()).ok().flatten()
}

pub(crate) fn read(source: Endpoint) {
    let _ = SOURCES.try_with(|sources| sources.borrow_mut().insert(source));
}

pub(crate) fn sources() -> BTreeSet<Endpoint> {
    SOURCES.try_with(|s| s.borrow().clone()).unwrap_or_default()
}

/// Save the physical binding as intent before dispatch. A successful terminal
/// query record publishes it, including an interrupted commit later verified.
pub(crate) async fn bind(target: &str, kind: &str) -> Result<()> {
    let Ok((journal, query_id)) =
        crate::merge_receipt::STATEMENT.try_with(|(journal, id, _)| (journal.clone(), *id))
    else {
        return Ok(());
    };
    if journal.has_records() {
        journal
            .bind_lineage(query_id, target, kind, &sources(), take_columns())
            .await?;
    }
    Ok(())
}

pub(crate) async fn new_target(operation: &str) -> Result<uuid::Uuid> {
    let id = uuid::Uuid::now_v7();
    bind(&id.to_string(), operation).await?;
    Ok(id)
}

pub(crate) type Edge = (Endpoint, bool, String, String, Option<String>);

/// One recorded column edge, with the other table by its endpoint.
pub(crate) struct ColumnEdge {
    pub(crate) column: String,
    pub(crate) other: Endpoint,
    pub(crate) other_column: String,
    pub(crate) statement_kind: String,
    pub(crate) last_seen_at: String,
}

/// The column lineage of `table` for `SHOW COLUMN LINEAGE` and `SHOW
/// IMPACT`: only tables the session's role may read are named.
pub(crate) async fn columns_of(
    session: &lakespace_sql::plan::LakeSpaceSession,
    journal: &crate::coordinator::Coordinator,
    table: &datafusion::common::TableReference,
    downstream: bool,
) -> Result<Vec<lakespace_sql::plan::column_lineage::ColumnEdge>> {
    use std::collections::BTreeMap;
    let mut visible = BTreeMap::new();
    let mut anchor = None;
    for listed in session
        .readable_tables_with_schema(crate::flight::listing_schema)
        .await?
    {
        let Some(value) = listed.columns.metadata().get("lakespace.lineage_endpoint") else {
            continue;
        };
        let Ok(key) = serde_json::from_str::<Endpoint>(value) else {
            continue;
        };
        let name = datafusion::common::TableReference::full(
            listed.database.clone(),
            listed.schema.clone(),
            listed.name.clone(),
        );
        if &name == table {
            anchor = Some(key.clone());
        }
        visible.insert(key, name);
    }
    let Some(anchor) = anchor else {
        return Ok(vec![]);
    };
    let keys: Vec<_> = visible.keys().collect();
    let edges = journal.column_lineage(&anchor, downstream, &keys).await?;
    Ok(edges
        .into_iter()
        .filter_map(|e| {
            visible
                .get(&e.other)
                .map(|name| lakespace_sql::plan::column_lineage::ColumnEdge {
                    column: e.column,
                    table: name.clone(),
                    other_column: e.other_column,
                    statement_kind: e.statement_kind,
                    last_seen_at: e.last_seen_at,
                })
        })
        .collect())
}

pub(crate) const ACTION: &str = "CatalogLineage";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    object_id: Option<uuid::Uuid>,
    name: Option<[String; 3]>,
    #[serde(default)]
    historical_endpoints: BTreeSet<uuid::Uuid>,
}

pub(crate) async fn lookup(
    session: &lakespace_sql::plan::LakeSpaceSession,
    journal: &crate::coordinator::Coordinator,
    body: &[u8],
) -> std::result::Result<serde_json::Value, tonic::Status> {
    use std::collections::BTreeMap;
    let bad = || tonic::Status::invalid_argument("invalid catalog lineage request");
    if body.len() > 65536 {
        return Err(bad());
    }
    let request: Request = serde_json::from_slice(body).map_err(|_| bad())?;
    if request.object_id.is_some() == request.name.is_some()
        || request.historical_endpoints.len() > 400
    {
        return Err(bad());
    }
    let tables = session
        .readable_tables_with_schema(crate::flight::listing_schema)
        .await
        .map_err(|e| crate::status::status(&e))?;
    let mut visible = BTreeMap::new();
    let mut anchor = None;
    for table in tables {
        let Some(value) = table.columns.metadata().get("lakespace.lineage_endpoint") else {
            continue;
        };
        let key: Endpoint = serde_json::from_str(value)
            .map_err(|_| tonic::Status::internal("invalid catalog identity"))?;
        let parts = [table.database, table.schema, table.name];
        let matches = request.name.as_ref() == Some(&parts)
            || request
                .object_id
                .is_some_and(|id| key == Endpoint::engine(&id.to_string()));
        if matches {
            anchor = Some(key.clone());
        }
        if visible.insert(key, parts).is_some() {
            return Err(tonic::Status::failed_precondition(
                "ambiguous catalog identity",
            ));
        }
    }
    for (id, name) in session
        .readable_stage_ids()
        .await
        .map_err(|e| crate::status::status(&e))?
    {
        let parts = [
            name.catalog().unwrap_or_default().to_owned(),
            name.schema().unwrap_or_default().to_owned(),
            name.table().to_owned(),
        ];
        let matches = request
            .object_id
            .is_some_and(|asked| asked.to_string() == id)
            || request.name.as_ref() == Some(&parts);
        let key = Endpoint::Stage { object_id: id };
        if matches && anchor.replace(key.clone()).is_some() {
            return Err(tonic::Status::failed_precondition(
                "ambiguous catalog identity",
            ));
        }
        visible.insert(key, parts);
    }
    let Some(anchor) = anchor else {
        return Ok(serde_json::json!({"found": false}));
    };
    let name = &visible[&anchor];
    let history: Vec<_> = request
        .historical_endpoints
        .into_iter()
        .filter_map(|id| {
            visible
                .get(&Endpoint::engine(&id.to_string()))
                .map(|parts| serde_json::json!({"id":id,"name":parts}))
        })
        .collect();
    let keys: Vec<_> = visible.keys().collect();
    let rows = journal
        .lineage(&anchor, &keys)
        .await
        .map_err(|e| crate::status::status(&e))?;
    let mut edges = vec![];
    for (key, upstream, kind, at, approved) in rows {
        if let Some(parts) = visible.get(&key) {
            let mapping = approved.and_then(|id| {
                visible
                    .get(&Endpoint::engine(&id))
                    .map(|name| serde_json::json!({"object_id":id,"name":name}))
            });
            edges.push(serde_json::json!({"mapping":mapping,"endpoint":key,"name":parts,"upstream":upstream,"statement_kind":kind,"last_seen_at":at}));
        }
    }
    Ok(serde_json::json!({"anchor":anchor,"name":name,"edges":edges,"history":history}))
}

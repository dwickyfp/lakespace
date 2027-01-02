//! Invoker authorization for a published dynamic-table snapshot.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, TableReference};
use datafusion::logical_expr::{Expr, ExprSchemable, TableType, Volatility};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion_proto::bytes::Serializeable;
use futures::TryStreamExt;
use sha2::{Digest, Sha256};

use super::LakeSpaceSession;
use super::policy::{PolicyProvider, TablePolicy, field_id};
use crate::error::{ErrorCode, LakeSpaceError, Result};

fn denied() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::PermissionDenied,
        "the dynamic table's published snapshot cannot be authorized for this reader",
    )
}

/// The gateway resolves each object ID to its current name and verifies its
/// Iceberg UUID before handing the provenance to the planner.
#[derive(Debug, Clone)]
pub struct SourceAccess {
    pub name: TableReference,
    pub schema: SchemaRef,
    pub digest: String,
    pub dynamic: bool,
    /// For a source the definition reads directly: the snapshot the
    /// published snapshot was computed from. `None` for the sources of a
    /// nested dynamic table.
    pub read: Option<SourceRead>,
}

/// One table snapshot: the one a refresh read, or the one a query is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRead {
    pub table_uuid: String,
    /// `None`: the table had no snapshot.
    pub snapshot_id: Option<i64>,
    pub schema_id: i32,
}

#[derive(Debug)]
pub struct PublishedTable {
    inner: Arc<dyn TableProvider>,
    sources: Vec<SourceAccess>,
    /// The columns readers see; `None` when they are all of `inner`'s.
    visible: Option<Arc<Visible>>,
}

/// The column of a stream pipeline target that counts each group's rows: a
/// target with it keeps aggregate state in columns named with
/// [`HIDDEN_PREFIX`], which no reader sees.
pub const STATE_ROWS: &str = "lakespace$rows";
pub const HIDDEN_PREFIX: &str = "lakespace$";

impl PublishedTable {
    pub fn new(inner: Arc<dyn TableProvider>, sources: Vec<SourceAccess>) -> Self {
        let schema = inner.schema();
        let visible = schema
            .fields()
            .iter()
            .any(|f| f.name() == STATE_ROWS)
            .then(|| {
                let indices: Vec<usize> = schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| !f.name().starts_with(HIDDEN_PREFIX))
                    .map(|(i, _)| i)
                    .collect();
                Arc::new(Visible {
                    schema: Arc::new(schema.project(&indices).expect("indices of the schema")),
                    indices,
                    inner: inner.clone(),
                })
            });
        Self {
            inner,
            sources,
            visible,
        }
    }
    /// The sources whose policies a reader is checked against.
    pub(crate) fn sources(&self) -> &[SourceAccess] {
        &self.sources
    }
    pub fn physical_provider(&self) -> &dyn TableProvider {
        self.inner.as_ref()
    }

    pub(super) fn authorize(
        &self,
        provider: &dyn PolicyProvider,
        role: &str,
        zone: &str,
    ) -> Result<Arc<dyn TableProvider>> {
        self.check_sources(provider, role, zone)?;
        Ok(match &self.visible {
            Some(visible) => visible.clone(),
            None => self.inner.clone(),
        })
    }

    pub(super) fn check_sources(
        &self,
        provider: &dyn PolicyProvider,
        role: &str,
        zone: &str,
    ) -> Result<()> {
        for source in &self.sources {
            let policy = if source.dynamic {
                provider.dynamic_table_policy(&source.name, role)
            } else {
                provider.table_policy(&source.name, role)
            }?;
            let digest = |domain: &[u8]| effective_digest(&policy, &source.schema, zone, domain);
            if digest(POLICY_DIGEST_DOMAIN)? != source.digest
                && digest(crate::legacy::EARLIER_POLICY_DIGEST_DOMAIN)? != source.digest
            {
                return Err(denied());
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl TableProvider for PublishedTable {
    fn schema(&self) -> SchemaRef {
        match &self.visible {
            Some(visible) => visible.schema.clone(),
            None => self.inner.schema(),
        }
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Err(datafusion::common::DataFusionError::External(Box::new(
            denied(),
        )))
    }
}

/// A published target without its hidden state columns.
#[derive(Debug)]
pub struct Visible {
    schema: SchemaRef,
    indices: Vec<usize>,
    inner: Arc<dyn TableProvider>,
}

#[async_trait::async_trait]
impl TableProvider for Visible {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
    {
        self.inner.supports_filters_pushdown(filters)
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let mapped: Vec<usize> = match projection {
            Some(p) => p.iter().map(|i| self.indices[*i]).collect(),
            None => self.indices.clone(),
        };
        self.inner.scan(state, Some(&mapped), filters, limit).await
    }
}

pub(super) fn contains_published(plan: &datafusion::logical_expr::LogicalPlan) -> Result<bool> {
    use datafusion::common::tree_node::TreeNodeRecursion;
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        if let datafusion::logical_expr::LogicalPlan::TableScan(scan) = node
            && datafusion::datasource::source_as_provider(&scan.source)
                .is_ok_and(|p| p.downcast_ref::<PublishedTable>().is_some())
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(super::engine_error)?;
    Ok(found)
}

/// Keeps the read guard attached when a caller retains a DataFrame or derives another plan from it.
#[derive(Debug)]
struct GuardedPartition {
    plan: Arc<dyn ExecutionPlan>,
    schema: SchemaRef,
    access: Option<super::result_cache::Access>,
    transaction: Option<super::transactions::TransactionRead>,
}

impl PartitionStream for GuardedPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<datafusion::execution::TaskContext>) -> SendableRecordBatchStream {
        let access = self.access.clone();
        let plan = self.plan.clone();
        let transaction = self.transaction.clone();
        let rows = futures::stream::once(async move {
            if let Some(access) = &access {
                access.check().map_err(super::semantics::lakespace)?;
            }
            if transaction.as_ref().is_some_and(|t| t.ended()) {
                return Err(super::semantics::lakespace(
                    super::transactions::TransactionRead::error(),
                ));
            }
            let input = datafusion::physical_plan::execute_stream(plan, ctx)?;
            let mut rows: super::RowStream = Box::pin(input.map_err(super::engine_error));
            if let Some(access) = access {
                rows = access.guard(rows);
            }
            if let Some(t) = transaction {
                rows = Box::pin(t.guard(rows, super::transactions::TransactionRead::error));
            }
            Ok::<_, datafusion::common::DataFusionError>(rows.map_err(super::semantics::lakespace))
        })
        .try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), rows))
    }
}

pub(super) async fn guarded_frame(
    session: &LakeSpaceSession,
    frame: datafusion::prelude::DataFrame,
    access: Option<super::result_cache::Access>,
    transaction: Option<super::transactions::TransactionRead>,
) -> Result<datafusion::prelude::DataFrame> {
    let plan = frame
        .create_physical_plan()
        .await
        .map_err(super::engine_error)?;
    let schema = plan.schema();
    let partition = Arc::new(GuardedPartition {
        plan,
        schema: schema.clone(),
        access,
        transaction,
    });
    let table = datafusion::catalog::streaming::StreamingTable::try_new(schema, vec![partition])
        .map_err(super::engine_error)?;
    session
        .context()
        .read_table(Arc::new(table))
        .map_err(super::engine_error)
}

impl LakeSpaceSession {
    /// The digest of the policies `source` is read under by the refresh's
    /// role, resolved as a scan of it is
    /// ([`read_policy`](super::policy::read_policy), or
    /// [`dynamic_read_policy`](super::policy::dynamic_read_policy) for a
    /// dynamic source): the provider's answer, or the table's policies for
    /// its owner or a role granted `SELECT` in the policy store.
    pub async fn source_policy_digest(
        &self,
        source: &TableReference,
        schema: &Schema,
        dynamic: bool,
    ) -> Result<String> {
        let (db, namespace) = self.current();
        let full = source.clone().resolve(&db, &namespace);
        let name = TableReference::full(full.catalog, full.schema, full.table);
        let (_, role, _) = self.refresh_context()?;
        let provider = self.policy.as_ref().ok_or_else(denied)?;
        let policy = if dynamic {
            super::policy::dynamic_read_policy(provider.as_ref(), &name, &role).await?
        } else {
            super::policy::read_policy(provider.as_ref(), &name, &role).await?
        };
        effective_digest(
            &policy,
            schema,
            self.time_zone().as_deref().unwrap_or("UTC"),
            POLICY_DIGEST_DOMAIN,
        )
    }
}

/// The domain tag of the policy digests LakeSpace records.
const POLICY_DIGEST_DOMAIN: &[u8] = b"lakespace.dynamic.policy.v2";

/// Role membership is already resolved in the effective expressions. Reject
/// expressions with ambient inputs or unrecognized function semantics.
fn effective_digest(
    policy: &TablePolicy,
    schema: &Schema,
    zone: &str,
    domain: &[u8],
) -> Result<String> {
    let mut hash = Sha256::new();
    let mut part = |bytes: &[u8]| {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    };
    part(domain);
    let types = DFSchema::try_from(schema.clone()).map_err(|_| denied())?;
    let mut bind_zone = false;
    let mut fields = BTreeSet::new();
    for column in &policy.bound {
        if field_id(schema.field_with_name(&column.name).map_err(|_| denied())?)
            != Some(column.field_id.ok_or_else(denied)?)
        {
            return Err(denied());
        }
        fields.insert(column.name.as_str());
    }
    let masks: BTreeMap<_, _> = policy
        .column_masks
        .iter()
        .map(|(name, expr)| (name.as_str(), expr))
        .collect();
    if masks.len() != policy.column_masks.len() {
        return Err(denied());
    }
    let exprs = policy
        .row_filter
        .iter()
        .map(|e| (b"row".as_slice(), "", e))
        .chain(masks.into_iter().map(|(n, e)| (b"mask".as_slice(), n, e)));
    for (kind, column, expr) in exprs {
        part(kind);
        part(column.as_bytes());
        if !column.is_empty() {
            fields.insert(column);
        }
        // A temporal coercion or a function with unknown zone semantics can read the session zone.
        bind_zone |= expr.exists(|node| {
            Ok(matches!(node, Expr::ScalarFunction(f) if !matches!(f.func.name(), "mask_hash" | "mask_shape" | "lower" | "upper"))
                || node.get_type(&types).map_or(true, |t| t.is_temporal()))
        }).map_err(|_| denied())?;
        let opaque = expr
            .exists(|e| {
                Ok(match e {
                    Expr::Column(_)
                    | Expr::Literal(_, _)
                    | Expr::BinaryExpr(_)
                    | Expr::Cast(_)
                    | Expr::TryCast(_)
                    | Expr::Between(_)
                    | Expr::Case(_)
                    | Expr::InList(_)
                    | Expr::IsNull(_)
                    | Expr::IsNotNull(_)
                    | Expr::Not(_)
                    | Expr::Negative(_)
                    | Expr::Like(_) => false,
                    Expr::ScalarFunction(f) => {
                        f.func.signature().volatility != Volatility::Immutable
                            || !crate::functions::lookup(f.func.name()).is_some_and(|f| {
                                f.policy && f.volatility == crate::functions::Volatility::Immutable
                            })
                    }
                    _ => true,
                })
            })
            .map_err(|_| denied())?;
        if opaque {
            return Err(denied());
        }
        for c in expr.column_refs() {
            fields.insert(c.name.as_str());
        }
        part(&expr.to_bytes().map_err(|_| denied())?);
    }
    if bind_zone {
        part(b"timezone");
        part(zone.as_bytes());
    }
    part(b"fields");
    for name in fields {
        let field = schema.field_with_name(name).map_err(|_| denied())?;
        part(name.as_bytes());
        part(&field_id(field).ok_or_else(denied)?.to_be_bytes());
    }
    Ok(hex::encode(hash.finalize()))
}

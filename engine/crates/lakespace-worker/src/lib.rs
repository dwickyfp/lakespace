//! LakeSpace distributed workers.
//!
//! One binary runs either a Ballista scheduler or a Ballista executor with
//! LakeSpace's plan codecs (LakeSpace functions, Iceberg scans and writes)
//! and the process's own storage profiles. Plans name a storage profile, never
//! a credential: every worker loads its own table-scoped credentials from the
//! catalog as the principal its configuration names.
//!
//! An executor registers with the scheduler when it starts, so an executor
//! added to a running cluster takes tasks without restarting the scheduler or
//! the other executors. Nothing here scales the cluster by itself.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use ballista_core::extension::SessionConfigExt;
use ballista_core::registry::BallistaFunctionRegistry;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::prelude::SessionConfig;
use lakespace_iceberg::catalog::RestCatalogConfig;
use lakespace_iceberg::evidence::{EvidenceSink, ExecutorIdentity};
use lakespace_iceberg::{StorageProfile, StorageProfiles};
use lakespace_iceberg_write::exec::{
    LakeSpaceWriteLogicalCodec, LakeSpaceWritePhysicalCodec, LakeSpaceWriteSliceableResolver,
};
use serde::Deserialize;

/// A worker's configuration file. Holds catalog credentials: keep it in a
/// secrets file, never print it. Errors name a setting, never a value.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    /// Address the gRPC (scheduler) or Flight (executor) service binds to.
    #[serde(default = "default_bind_host")]
    pub bind_host: String,
    /// Host name other cluster members reach this worker by (default: the
    /// `HOSTNAME` the process runs with, a container's own name).
    #[serde(default)]
    pub external_host: Option<String>,
    /// Scheduler: its gRPC port. Executor: its Flight (shuffle) port.
    pub port: u16,
    /// Executor: its gRPC port.
    #[serde(default)]
    pub grpc_port: Option<u16>,
    /// Executor: the scheduler, as `host:port`.
    #[serde(default)]
    pub scheduler: Option<String>,
    /// Executor: a name unique in the cluster (default: a new id).
    #[serde(default)]
    pub executor_id: Option<String>,
    /// Executor: task slots it offers (default: its CPUs).
    #[serde(default)]
    pub vcores: Option<usize>,
    /// Executor: directory for shuffle files.
    #[serde(default)]
    pub work_dir: Option<String>,
    /// Executor: memory for its tasks, in bytes (default: a share of the
    /// container's limit).
    #[serde(default)]
    pub memory_pool_bytes: Option<u64>,
    /// Executor: bytes of Parquet data blocks kept in memory (default: the
    /// smaller of 512 MiB and a tenth of `memory_pool_bytes`, or 512 MiB);
    /// 0 turns the data block cache off. With `memory_pool_bytes`, the caches
    /// are taken from it.
    #[serde(default)]
    pub data_cache_bytes: Option<u64>,
    /// Executor: bytes of the data cache's memory that hold decoded column
    /// chunks (default: three quarters of it); 0 keeps it all for blocks.
    #[serde(default)]
    pub decoded_cache_bytes: Option<u64>,
    /// Executor: bytes of disk for Parquet data blocks the memory tier
    /// evicts (default 0: off; at least 64 MiB when on), sealed like the
    /// gateway's.
    #[serde(default)]
    pub data_disk_cache_bytes: Option<u64>,
    /// Executor: the data block disk tier's directory (default
    /// `lakespace-iceberg-data` in the system's temporary directory).
    #[serde(default)]
    pub data_disk_cache_dir: Option<String>,
    /// Executor: seconds a cached file is served after it was read (default
    /// a day).
    #[serde(default)]
    pub cache_max_age_secs: Option<u64>,
    /// Executor: appends one line per scan partition it runs (its id, the
    /// table and files, no data or credentials), for acceptance checks.
    #[serde(default)]
    pub evidence_file: Option<String>,
    /// Executor: seconds between its heartbeats to the scheduler (default
    /// [`HEARTBEAT_SECS`]).
    #[serde(default)]
    pub heartbeat_secs: Option<u64>,
    /// Scheduler: seconds without a heartbeat after which an executor counts
    /// as lost and its running tasks run again elsewhere (default
    /// [`EXECUTOR_TIMEOUT_SECS`]). Keep it a few heartbeats long.
    #[serde(default)]
    pub executor_timeout_secs: Option<u64>,
    /// Storage profiles by the names plans use (the gateway's `lake.<database>`).
    pub profiles: BTreeMap<String, ProfileConfig>,
}

/// Default executor heartbeat interval. Ballista's own default is a minute,
/// with three minutes before a lost executor's tasks are retried: a query on
/// a killed executor then waits that long. Heartbeats are a small gRPC call.
pub const HEARTBEAT_SECS: u64 = 5;

/// Shuffle files of a job are kept at most this long after their last change.
const JOB_DATA_TTL_SECS: u64 = 24 * 3600;
/// How often an executor removes shuffle files older than [`JOB_DATA_TTL_SECS`].
const JOB_DATA_SWEEP_SECS: u64 = 3600;

/// Default time without a heartbeat before an executor counts as lost: four
/// missed heartbeats.
pub const EXECUTOR_TIMEOUT_SECS: u64 = 20;
const _: () = assert!(EXECUTOR_TIMEOUT_SECS >= 3 * HEARTBEAT_SECS);

impl fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("external_host", &self.external_host)
            .field("port", &self.port)
            .field("profiles", &self.profiles.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

/// One vended storage profile: the catalog and the principal this worker
/// loads table credentials as.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileConfig {
    pub uri: String,
    pub warehouse: String,
    /// `client_id:client_secret`. Never printed.
    pub credential: String,
    #[serde(default = "default_scope")]
    pub scope: String,
    /// Location every table of the profile lives under.
    pub lake_root: String,
    /// Non-secret storage settings: `s3.region`, `s3.endpoint`,
    /// `s3.path-style-access`.
    #[serde(default)]
    pub storage: BTreeMap<String, String>,
}

fn default_bind_host() -> String {
    "0.0.0.0".into()
}

fn default_scope() -> String {
    "PRINCIPAL_ROLE:ALL".into()
}

/// Storage keys a worker profile may not set: credentials are vended.
const SECRET_KEYS: [&str; 3] = [
    "s3.access-key-id",
    "s3.secret-access-key",
    "s3.session-token",
];

impl WorkerConfig {
    pub fn parse(text: &str) -> Result<Self, String> {
        let config: WorkerConfig = serde_json::from_str(text).map_err(|e| {
            // serde names the field and position, not the value.
            format!(
                "the worker configuration is not valid at line {} column {}",
                e.line(),
                e.column()
            )
        })?;
        let mut config = config;
        if config.external_host.is_none() {
            config.external_host = std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty());
        }
        if config.external_host.is_none() {
            return Err(
                "the worker configuration names no external_host and HOSTNAME is unset".into(),
            );
        }
        if config.profiles.is_empty() {
            return Err("the worker configuration names no storage profile".into());
        }
        if config.heartbeat_secs == Some(0) {
            return Err("heartbeat_secs must be at least 1".into());
        }
        if config.executor_timeout_secs.is_some_and(|t| t < 3) {
            return Err("executor_timeout_secs must be at least 3".into());
        }
        for (name, p) in &config.profiles {
            if let Some(k) = SECRET_KEYS.iter().find(|k| p.storage.contains_key(**k)) {
                return Err(format!(
                    "profile {name}: storage setting {k} is not allowed; credentials are vended"
                ));
            }
        }
        Ok(config)
    }

    /// The host other members reach this worker by (set by [`Self::parse`]).
    pub fn host(&self) -> &str {
        self.external_host.as_deref().unwrap_or_default()
    }

    /// The process's storage profiles: one vended profile each.
    pub fn storage_profiles(&self) -> StorageProfiles {
        let mut profiles = StorageProfiles::new();
        for (name, p) in &self.profiles {
            let mut profile = StorageProfile::vended(
                p.lake_root.clone(),
                RestCatalogConfig {
                    uri: p.uri.clone(),
                    warehouse: p.warehouse.clone(),
                    credential: p.credential.clone(),
                    scope: p.scope.clone(),
                },
            );
            for (k, v) in &p.storage {
                profile = profile.with_private_prop(k.clone(), v.clone());
            }
            profiles = profiles.with_profile(name, profile);
        }
        profiles
    }
}

/// The session configuration every cluster member shares: LakeSpace's
/// codecs, outermost first (LakeSpace functions, then Iceberg writes, which
/// wrap Iceberg scans, which wrap Ballista's), the partition resolver for
/// LakeSpace's scan and write nodes, and this process's storage profiles.
pub fn session_config(profiles: StorageProfiles) -> SessionConfig {
    let logical = lakespace_sql::plan::distributed::LakeSpaceLogicalCodec::new(Arc::new(
        LakeSpaceWriteLogicalCodec::default(),
    ));
    let physical = lakespace_sql::plan::distributed::LakeSpacePhysicalCodec::new(Arc::new(
        LakeSpaceWritePhysicalCodec::default(),
    ));
    SessionConfig::new_with_ballista()
        .with_ballista_logical_extension_codec(Arc::new(logical))
        .with_ballista_physical_extension_codec(Arc::new(physical))
        .with_ballista_partition_sliceable_resolver(Arc::new(LakeSpaceWriteSliceableResolver))
        .with_extension(Arc::new(profiles))
}

/// A session state from `config`, with this process's profiles added.
fn state(config: SessionConfig, profiles: &StorageProfiles) -> SessionState {
    SessionStateBuilder::new()
        .with_default_features()
        .with_config(config.with_extension(Arc::new(profiles.clone())))
        .build()
}

/// Runs a scheduler until SIGINT or SIGTERM.
pub async fn run_scheduler(config: WorkerConfig) -> Result<(), String> {
    use ballista_scheduler::cluster::BallistaCluster;
    use ballista_scheduler::config::SchedulerConfig;
    use ballista_scheduler::scheduler_process::start_server_with_shutdown;

    let profiles = config.storage_profiles();
    let base = session_config(profiles.clone());
    let producer = {
        let base = base.clone();
        Arc::new(move || base.clone())
    };
    let builder = {
        let profiles = profiles.clone();
        Arc::new(move |c: SessionConfig| Ok(state(c, &profiles)))
    };
    let scheduler = SchedulerConfig::default()
        .with_hostname(config.host().to_owned())
        .with_port(config.port)
        .with_override_config_producer(producer)
        .with_override_session_builder(builder)
        .with_partition_sliceable_resolver(Arc::new(LakeSpaceWriteSliceableResolver));
    let timeout = config
        .executor_timeout_secs
        .unwrap_or(EXECUTOR_TIMEOUT_SECS);
    let scheduler = SchedulerConfig {
        bind_host: config.bind_host.clone(),
        executor_timeout_seconds: timeout,
        // Checked a few times per timeout, so a lost executor is found soon
        // after it times out.
        expire_dead_executor_interval_seconds: (timeout / 4).max(1),
        // At least the liveness window (Ballista's own rule), so an executor
        // dropped by a transient failure can register again first.
        no_executors_grace_period_seconds: timeout,
        override_logical_codec: Some(base.ballista_logical_extension_codec()),
        override_physical_codec: Some(base.ballista_physical_extension_codec()),
        ..scheduler
    };
    let address = format!("{}:{}", config.bind_host, config.port)
        .parse()
        .map_err(|_| "bind_host and port do not form an address".to_owned())?;
    let cluster = BallistaCluster::new_from_config(&scheduler)
        .await
        .map_err(|_| "the scheduler state cannot start".to_owned())?;
    println!("lakespace-worker scheduler listening on {address}");
    start_server_with_shutdown(cluster, address, Arc::new(scheduler), shutdown)
        .await
        .map_err(|e| format!("the scheduler stopped: {e}"))
}

// Ballista's default registry omits the nested scalar functions the scheduler
// plans by name, including make_array for FLATTEN over ARRAY_CONSTRUCT.
fn executor_functions() -> BallistaFunctionRegistry {
    let state = SessionStateBuilder::new().with_default_features().build();
    BallistaFunctionRegistry::from(&state)
}

/// Runs an executor until SIGINT or SIGTERM (or the scheduler stops it).
pub async fn run_executor(config: WorkerConfig) -> Result<(), String> {
    use ballista_executor::executor_process::{ExecutorProcessConfig, start_executor_process};

    // The caches' memory comes out of the executor's pool when it is set.
    let data_disk = config.data_disk_cache_bytes.unwrap_or(0);
    let caches = lakespace_iceberg::io_cache::CacheBudget::for_memory(
        config.data_cache_bytes,
        config.memory_pool_bytes,
    )
    .with_decoded(config.decoded_cache_bytes)
    .with_data_disk(data_disk);
    lakespace_iceberg::io_cache::configure_data_disk(
        data_disk,
        config
            .data_disk_cache_dir
            .as_ref()
            .map(std::path::PathBuf::from),
    )?;
    let memory_pool_bytes = match config.memory_pool_bytes {
        Some(pool) => Some(caches.reserve_from(pool, "the executor's memory pool")?),
        None => None,
    };
    lakespace_iceberg::io_cache::configure(
        caches,
        config
            .cache_max_age_secs
            .unwrap_or(lakespace_iceberg::io_cache::MAX_AGE_SECS),
    )?;
    let scheduler = config
        .scheduler
        .as_deref()
        .ok_or_else(|| "an executor needs `scheduler` (host:port)".to_owned())?;
    let (scheduler_host, scheduler_port) = scheduler
        .rsplit_once(':')
        .and_then(|(h, p)| Some((h.to_owned(), p.parse::<u16>().ok()?)))
        .ok_or_else(|| "`scheduler` is not host:port".to_owned())?;
    let grpc_port = config
        .grpc_port
        .ok_or_else(|| "an executor needs `grpc_port`".to_owned())?;
    let defaults = ExecutorProcessConfig::default();
    let executor_id = config
        .executor_id
        .clone()
        .unwrap_or_else(|| defaults.executor_id.clone());
    let profiles = config.storage_profiles();
    let mut base = session_config(profiles).with_extension(Arc::new(ExecutorIdentity {
        label: executor_id.clone(),
    }));
    if let Some(path) = &config.evidence_file {
        base = base.with_extension(Arc::new(EvidenceSink::new(path)));
    }
    let producer = {
        let base = base.clone();
        Arc::new(move || base.clone())
    };
    let process = ExecutorProcessConfig {
        executor_id: executor_id.clone(),
        bind_host: config.bind_host.clone(),
        external_host: Some(config.host().to_owned()),
        port: config.port,
        grpc_port,
        scheduler_host,
        scheduler_port,
        vcores: config.vcores.unwrap_or(defaults.vcores),
        work_dir: config.work_dir.clone(),
        memory_pool_size: memory_pool_bytes,
        executor_heartbeat_interval_seconds: config.heartbeat_secs.unwrap_or(HEARTBEAT_SECS),
        // The scheduler removes a finished job's shuffle files; a job it
        // lost (a scheduler restart, an executor it could not reach then)
        // keeps them until this sweep, or the work folder fills.
        job_data_ttl_seconds: JOB_DATA_TTL_SECS,
        job_data_clean_up_interval_seconds: JOB_DATA_SWEEP_SECS,
        override_function_registry: Some(Arc::new(executor_functions())),
        override_config_producer: Some(producer),
        override_logical_codec: Some(base.ballista_logical_extension_codec()),
        override_physical_codec: Some(base.ballista_physical_extension_codec()),
        ..defaults
    };
    println!(
        "lakespace-worker executor {executor_id} on {}:{} joining {scheduler}",
        config.host(),
        config.port
    );
    start_executor_process(Arc::new(process))
        .await
        .map_err(|e| format!("the executor stopped: {e}"))
}

async fn shutdown() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(t) => t,
                Err(_) => {
                    let _ = ctrl_c.await;
                    return;
                }
            };
        tokio::select! {
            _ = ctrl_c => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

/// Freezes one input to the binding authorized for the statement.
pub type PinInput = fn(
    Arc<dyn datafusion::catalog::TableProvider>,
    usize,
) -> Option<Arc<dyn datafusion::catalog::TableProvider>>;

/// A gateway's connection to a cluster's scheduler: runs the reads a session
/// hands it ([`lakespace_sql::plan::cluster`]). Connects on first use and
/// again after a failure, so a scheduler that is down or restarting leaves
/// statements on the gateway instead of failing them.
pub struct ClusterClient {
    scheduler: String,
    partitions: usize,
    /// The storage profiles every worker has: only tables read through one
    /// of them go to the cluster.
    profiles: std::collections::BTreeSet<String>,
    pin: PinInput,
    ctx: tokio::sync::Mutex<Option<datafusion::prelude::SessionContext>>,
}

impl fmt::Debug for ClusterClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClusterClient")
            .field("scheduler", &self.scheduler)
            .finish_non_exhaustive()
    }
}

/// Ballista advertises the logical schema, but a physical UNION branch can
/// carry different field metadata or stricter nullability. Flight needs the
/// advertised schema on every batch. Keep the arrays, verifying column order,
/// types and non-null constraints before attaching that schema.
fn result_batch(schema: &SchemaRef, batch: RecordBatch) -> datafusion::error::Result<RecordBatch> {
    if schema == batch.schema_ref() {
        return Ok(batch);
    }
    let (actual, columns, rows) = batch.into_parts();
    if actual
        .fields()
        .iter()
        .zip(schema.fields())
        .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
    {
        return datafusion::common::exec_err!(
            "cluster result columns differ from the planned schema"
        );
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &options,
    )?)
}

impl ClusterClient {
    /// `scheduler` is `host:port`; `partitions` is the shuffle width of a
    /// distributed query; `profiles` are the storage profiles the workers
    /// have; `pin` freezes one input to its authorized binding.
    pub fn new(
        scheduler: String,
        partitions: usize,
        profiles: impl IntoIterator<Item = String>,
        pin: PinInput,
    ) -> Self {
        Self {
            scheduler,
            partitions,
            profiles: profiles.into_iter().collect(),
            pin,
            ctx: tokio::sync::Mutex::new(None),
        }
    }

    async fn start_stream(
        &self,
        ctx: &datafusion::prelude::SessionContext,
        physical: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    ) -> datafusion::error::Result<datafusion::physical_plan::SendableRecordBatchStream> {
        use futures::StreamExt;
        // A statement that is cancelled, times out or stops reading
        // drops this stream: the job is then cancelled on the cluster,
        // which would otherwise run it to the end on executor slots.
        let mut guard = CancelOnDrop {
            scheduler: self.scheduler.clone(),
            plan: physical.clone(),
            armed: true,
        };
        let mut stream = datafusion::physical_plan::execute_stream(physical, ctx.task_ctx())?;
        let schema = stream.schema();
        let first = match stream.next().await {
            Some(Ok(batch)) => Some(batch),
            Some(Err(e)) => {
                guard.armed = false;
                return Err(e);
            }
            None => {
                guard.armed = false;
                None
            }
        };
        let rest = Guarded {
            inner: futures::stream::iter(first.map(Ok)).chain(stream).boxed(),
            guard,
        };
        // Validate inside the returned stream so a malformed batch is an
        // error to the caller and cannot trigger local re-execution.
        let expected = schema.clone();
        let rest = rest.map(move |item| item.and_then(|batch| result_batch(&expected, batch)));
        Ok(
            Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, rest))
                as datafusion::physical_plan::SendableRecordBatchStream,
        )
    }

    async fn context(&self) -> datafusion::error::Result<datafusion::prelude::SessionContext> {
        use ballista::prelude::SessionContextExt;
        let mut ctx = self.ctx.lock().await;
        if let Some(c) = ctx.as_ref() {
            return Ok(c.clone());
        }
        // The gateway reads no table data for a distributed query: its
        // session carries no storage profile.
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(
                // Push tracking can withhold the job id until completion.
                // Pull tracking publishes it on submission so a pending
                // first batch can still be cancelled by the gateway.
                session_config(StorageProfiles::new())
                    .set_bool(ballista_core::config::BALLISTA_CLIENT_PULL, true)
                    .with_target_partitions(self.partitions),
            )
            .build();
        let c = datafusion::prelude::SessionContext::remote_with_state(
            &format!("df://{}", self.scheduler),
            state,
        )
        .await?;
        *ctx = Some(c.clone());
        Ok(c)
    }
}

#[async_trait::async_trait]
impl lakespace_sql::plan::cluster::Cluster for ClusterClient {
    fn pin(
        &self,
        provider: Arc<dyn datafusion::catalog::TableProvider>,
        partitions: usize,
    ) -> Option<Arc<dyn datafusion::catalog::TableProvider>> {
        let pinned = (self.pin)(provider, partitions)?;
        let table = pinned.downcast_ref::<lakespace_iceberg::LakeSpaceIcebergTableProvider>()?;
        self.profiles
            .contains(&table.binding().storage_profile)
            .then_some(pinned)
    }

    async fn execute(
        &self,
        plan: datafusion::logical_expr::LogicalPlan,
    ) -> datafusion::error::Result<datafusion::physical_plan::SendableRecordBatchStream> {
        // A distributed stream submits its job when first polled: wait for
        // the first batch (or the end), so a cluster that cannot take the
        // job refuses here, before any row reaches the client.
        let run = async {
            let ctx = self.context().await?;
            let physical = datafusion::dataframe::DataFrame::new(ctx.state(), plan)
                .create_physical_plan()
                .await?;
            self.start_stream(&ctx, physical).await
        };
        match run.await {
            Ok(stream) => Ok(stream),
            Err(e) => {
                // Connect again next time: the scheduler may have restarted.
                *self.ctx.lock().await = None;
                log::warn!(
                    "cluster {}: a query runs on the gateway instead: {e}",
                    self.scheduler
                );
                Err(e)
            }
        }
    }
}

/// Cancels a distributed query's job on its scheduler when dropped while
/// armed: before its results were read to their end.
struct CancelOnDrop {
    scheduler: String,
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    armed: bool,
}

/// The job a distributed query's plan submitted, once it has.
fn job_of(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> Option<String> {
    use ballista_core::execution_plans::DistributedQueryExec;
    plan.downcast_ref::<DistributedQueryExec<datafusion_proto::protobuf::LogicalPlanNode>>()?
        .job_id()
        .map(|id| id.to_string())
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Some(job_id) = job_of(self.plan.as_ref()) else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let url = format!("http://{}", self.scheduler);
        runtime.spawn(async move {
            use ballista_core::serde::protobuf::{
                CancelJobParams, scheduler_grpc_client::SchedulerGrpcClient,
            };
            let cancelled = async {
                let mut client = SchedulerGrpcClient::connect(url).await.ok()?;
                client
                    .cancel_job(CancelJobParams {
                        job_id: job_id.clone(),
                    })
                    .await
                    .ok()
            };
            match tokio::time::timeout(std::time::Duration::from_secs(10), cancelled).await {
                Ok(Some(_)) => log::info!("cluster job {job_id} cancelled: its statement stopped"),
                _ => log::warn!("cluster job {job_id} could not be cancelled"),
            }
        });
    }
}

/// A distributed query's rows, which keep the job's [`CancelOnDrop`] armed
/// until they end.
struct Guarded {
    inner: futures::stream::BoxStream<
        'static,
        datafusion::error::Result<datafusion::arrow::record_batch::RecordBatch>,
    >,
    guard: CancelOnDrop,
}

impl futures::Stream for Guarded {
    type Item = datafusion::error::Result<datafusion::arrow::record_batch::RecordBatch>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let next = self.inner.as_mut().poll_next(cx);
        if let std::task::Poll::Ready(None | Some(Err(_))) = &next {
            // Read to the end, or failed: nothing is left to cancel.
            self.guard.armed = false;
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const VALID: &str = r#"{
        "external_host": "executor-1", "port": 50051, "grpc_port": 50052,
        "scheduler": "scheduler:50050", "executor_id": "exec-1", "vcores": 2,
        "profiles": {"lake.sales": {
            "uri": "http://polaris:8181/api/catalog", "warehouse": "lakespace",
            "credential": "id:not-a-real-secret", "lake_root": "s3://lake/warehouse",
            "storage": {"s3.region": "us-east-1"}}}
    }"#;

    #[test]
    fn distributed_results_preserve_the_advertised_schema_and_arrays() {
        use datafusion::arrow::array::Int32Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};

        let schema =
            |name: &str, ty, nullable| Arc::new(Schema::new(vec![Field::new(name, ty, nullable)]));
        let expected = schema("id", DataType::Int32, true);
        let strict = schema("id", DataType::Int32, false);
        let values = Arc::new(Int32Array::from(vec![4]));
        let batch = RecordBatch::try_new(strict.clone(), vec![values]).unwrap();
        let result = result_batch(&expected, batch.clone()).unwrap();
        assert_eq!(result.schema(), expected);
        assert!(Arc::ptr_eq(batch.column(0), result.column(0)));
        let nulls =
            RecordBatch::try_new(expected, vec![Arc::new(Int32Array::from(vec![None]))]).unwrap();
        assert!(result_batch(&strict, nulls).is_err());
        assert!(result_batch(&schema("tax", DataType::Int32, true), batch.clone()).is_err());
        assert!(result_batch(&schema("id", DataType::Int64, true), batch).is_err());
    }

    #[test]
    fn executor_resolves_the_schedulers_builtin_scalars() {
        let registry = executor_functions();
        for function in datafusion::execution::SessionStateDefaults::default_scalar_functions() {
            assert!(
                registry.scalar_functions.contains_key(function.name()),
                "missing {}",
                function.name()
            );
        }
    }

    #[test]
    fn a_valid_configuration_builds_its_profiles() {
        let c = WorkerConfig::parse(VALID).unwrap();
        assert_eq!(c.bind_host, "0.0.0.0");
        let p = c.storage_profiles();
        assert!(p.root_uri("lake.sales").is_ok());
    }

    #[test]
    fn liveness_settings_default_short_and_refuse_zero() {
        let c = WorkerConfig::parse(VALID).unwrap();
        assert_eq!(c.heartbeat_secs, None);
        let set = VALID.replace(
            "\"vcores\": 2,",
            "\"vcores\": 2, \"heartbeat_secs\": 2, \"executor_timeout_secs\": 10,",
        );
        let c = WorkerConfig::parse(&set).unwrap();
        assert_eq!(
            (c.heartbeat_secs, c.executor_timeout_secs),
            (Some(2), Some(10))
        );
        for bad in ["\"heartbeat_secs\": 0,", "\"executor_timeout_secs\": 2,"] {
            let text = VALID.replace("\"vcores\": 2,", &format!("\"vcores\": 2, {bad}"));
            assert!(WorkerConfig::parse(&text).is_err(), "{bad}");
        }
    }

    #[test]
    fn debug_output_and_errors_never_carry_the_credential() {
        let c = WorkerConfig::parse(VALID).unwrap();
        assert!(!format!("{c:?}").contains("not-a-real-secret"));
        let bad = VALID.replace("\"port\": 50051", "\"port\": \"not-a-real-secret\"");
        let e = WorkerConfig::parse(&bad).unwrap_err();
        assert!(!e.contains("not-a-real-secret"), "{e}");
    }

    #[test]
    fn a_storage_key_in_the_configuration_is_refused() {
        let bad = VALID.replace(
            "\"s3.region\": \"us-east-1\"",
            "\"s3.secret-access-key\": \"x\"",
        );
        assert!(
            WorkerConfig::parse(&bad)
                .unwrap_err()
                .contains("credentials are vended")
        );
    }

    #[test]
    fn unknown_settings_and_missing_profiles_are_refused() {
        assert!(WorkerConfig::parse(&VALID.replace("\"vcores\"", "\"cores\"")).is_err());
        let none = r#"{"external_host": "h", "port": 1, "profiles": {}}"#;
        assert!(WorkerConfig::parse(none).is_err());
    }

    // Delay the first executor so the statement stays pending until dropped.
    // The scheduler must actually observe cancellation, not just lose a client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_pending_statement_cancels_its_ballista_job() {
        use ballista_core::serde::protobuf::{
            GetJobStatusParams, job_status::Status, scheduler_grpc_client::SchedulerGrpcClient,
        };
        use futures::StreamExt;
        use lakespace_testkit::cluster;
        use std::time::Duration;
        use tokio::time::{sleep, timeout};

        timeout(Duration::from_secs(30), async {
            let url = cluster::start_scheduler(StorageProfiles::new(), None)
                .await
                .unwrap();
            let scheduler = url.strip_prefix("http://").unwrap().to_owned();
            let client = ClusterClient::new(scheduler, 2, [], |_, _| None);
            let ctx = client.context().await.unwrap();
            let physical = ctx
                .sql("SELECT SUM(n) FROM (VALUES (1), (2)) AS t(n)")
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let mut pending = Box::pin(client.start_stream(&ctx, physical.clone()));
            let mut rpc = SchedulerGrpcClient::connect(url.clone()).await.unwrap();
            let id = loop {
                tokio::select! {
                    result = &mut pending => panic!("finished before cancellation: {:?}", result.err()),
                    _ = sleep(Duration::from_millis(5)) => {}
                }
                if let Some(id) = job_of(physical.as_ref()) {
                    break id;
                }
            };
            let request = GetJobStatusParams { job_id: id };
            let mut statement = Some(pending);
            loop {
                let state = rpc
                    .get_job_status(request.clone())
                    .await
                    .unwrap()
                    .into_inner()
                    .status
                    .and_then(|s| s.status);
                match state {
                    Some(Status::Running(_)) if statement.is_some() => {
                        drop(statement.take());
                    }
                    Some(Status::Failed(failure)) => {
                        assert!(statement.is_none());
                        assert!(failure.error.contains("Cancelled"), "{failure:?}");
                        break;
                    }
                    Some(Status::Successful(_)) => panic!("job completed before cancellation"),
                    _ => sleep(Duration::from_millis(5)).await,
                }
            }

            // The same scheduler and client can still use a single executor
            // slot after cancellation.
            cluster::start_executor(&url, StorageProfiles::new(), "cancel-test", &cluster::evidence_dir(), 1, None)
                .await.unwrap();
            let query = ctx.sql("SELECT SUM(n) FROM (VALUES (1), (2)) AS t(n)").await.unwrap();
            let mut result = lakespace_sql::plan::cluster::Cluster::execute(&client, query.into_unoptimized_plan()).await.unwrap();
            let batch = result.next().await.unwrap().unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(datafusion::scalar::ScalarValue::try_from_array(batch.column(0), 0).unwrap().to_string(), "3");
            assert!(result.next().await.is_none());
        })
        .await
        .expect("Ballista did not acknowledge cancellation");
    }
}

//! Process caches of what an Iceberg scan reads again and again.
//!
//! - **Metadata**: table metadata files (`*.metadata.json`), manifest lists
//!   and manifests, whole. Iceberg never rewrites these files: a path names
//!   one content for good, so an entry is never stale.
//! - **Parquet footers**: the footer probe of each data file (the first
//!   range read of an opened file, its tail), and for the DataFusion reader
//!   the decoded footer.
//!
//! Parquet data pages are never cached here: a data file is read by range,
//! straight from the store. Both caches are in memory and bounded by bytes
//! (least recently and least frequently used entries go first).
//!
//! Metadata also has a **disk tier** (foyer), which survives a restart and
//! a credential refresh. Footers and Parquet never go to disk. A disk entry
//! is keyed by the store's endpoint and the file's full path, without the
//! credential, so it needs its own authorization. Each storage carries what
//! its credential covers ([`COVERS_PROP`]): for a table's vended credential,
//! the table location the catalog returned for a table the statement was
//! authorized to read; for a profile's own key, the profile's root, which
//! that key reads anyway. A disk entry is served, and written, only for a
//! file under it. A storage that covers nothing (a local directory) uses the
//! memory tier only.
//!
//! The caches serve only reads made through a storage profile's `FileIO`,
//! which exists only while its credential is valid for the table, and only
//! after the statement was authorized. Every key starts with the storage's
//! [`Scope`]: a digest of its configuration and credentials. A hit is served
//! only to a storage holding the same credentials as the one that read the
//! file, so a credential vended for one table never reads another table's
//! cached files, and a refreshed credential starts its own entries. Paths
//! are full (`s3://bucket/...`), so two lakes never share an entry.

use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use datafusion::parquet::file::metadata::ParquetMetaData;
use iceberg::io::StorageConfig;
use moka::sync::Cache;

/// Bytes kept of metadata files, manifest lists and manifests.
pub const METADATA_CACHE_BYTES: u64 = 256 * 1024 * 1024;
/// Bytes kept of Parquet footers.
pub const FOOTER_CACHE_BYTES: u64 = 128 * 1024 * 1024;
/// Bytes kept on disk of metadata files, manifest lists and manifests.
pub const DISK_CACHE_BYTES: usize = 1024 * 1024 * 1024;
/// The directory of the disk tier; by default `lakespace-iceberg-metadata`
/// in the system's temporary directory. One process uses a directory at a
/// time: a process that finds it in use keeps metadata in memory only.
pub const DISK_CACHE_DIR_ENV: &str = "LAKESPACE_METADATA_CACHE_DIR";
/// The storage property naming the location a storage's credential covers:
/// a table's location for a vended credential, the root for a profile's own
/// key. Set by the storage profile, never by a plan.
pub const COVERS_PROP: &str = "lakespace.covers";

/// The credentials a cached read was made with, as a keyed digest. The key
/// is random per process, so the digest is no stable fingerprint of a
/// secret, and the secret itself is never kept in a cache key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Scope(u64);

/// The scope of reads made through a storage built from `config`.
pub fn scope(config: &StorageConfig) -> Scope {
    static KEYS: OnceLock<RandomState> = OnceLock::new();
    let mut h = KEYS.get_or_init(RandomState::new).build_hasher();
    let mut props: Vec<_> = config.props().iter().collect();
    props.sort();
    props.hash(&mut h);
    for credential in config.storage_credentials() {
        credential.prefix().hash(&mut h);
        let mut c: Vec<_> = credential.config().iter().collect();
        c.sort();
        c.hash(&mut h);
    }
    Scope(h.finish())
}

/// Metadata key: the scope and the file.
pub(crate) type MetadataKey = (Scope, String);

/// Footer key: the scope, the file and the range its probe read.
pub(crate) type FooterKey = (Scope, String, u64, u64);

fn weight(key_len: usize, value: &Bytes) -> u32 {
    u32::try_from(key_len + value.len()).unwrap_or(u32::MAX)
}

fn metadata() -> &'static Cache<MetadataKey, Bytes> {
    static METADATA: OnceLock<Cache<MetadataKey, Bytes>> = OnceLock::new();
    METADATA.get_or_init(|| {
        Cache::builder()
            .name("lakespace-iceberg-metadata")
            .max_capacity(METADATA_CACHE_BYTES)
            .weigher(|k: &MetadataKey, v: &Bytes| weight(k.1.len(), v))
            .build()
    })
}

fn footers() -> &'static Cache<FooterKey, Bytes> {
    static FOOTERS: OnceLock<Cache<FooterKey, Bytes>> = OnceLock::new();
    FOOTERS.get_or_init(|| {
        Cache::builder()
            .name("lakespace-parquet-footers")
            .max_capacity(FOOTER_CACHE_BYTES)
            .weigher(|k: &FooterKey, v: &Bytes| weight(k.1.len(), v))
            .build()
    })
}

/// A cached metadata file, manifest list or manifest.
pub(crate) fn metadata_get(scope: Scope, path: &str) -> Option<Bytes> {
    metadata().get(&(scope, path.to_string()))
}

pub(crate) fn metadata_put(scope: Scope, path: &str, bytes: Bytes) {
    metadata().insert((scope, path.to_string()), bytes);
}

pub(crate) fn footer_get(key: &FooterKey) -> Option<Bytes> {
    footers().get(key)
}

pub(crate) fn footer_put(key: FooterKey, bytes: Bytes) {
    footers().insert(key, bytes);
}

/// Decoded footer key: the scope, the file, and whether the column and
/// offset indexes were loaded with it.
pub(crate) type ParquetMetadataKey = (Scope, String, bool, bool);

fn parquet_metadata() -> &'static Cache<ParquetMetadataKey, Arc<ParquetMetaData>> {
    static DECODED: OnceLock<Cache<ParquetMetadataKey, Arc<ParquetMetaData>>> = OnceLock::new();
    DECODED.get_or_init(|| {
        Cache::builder()
            .name("lakespace-parquet-metadata")
            .max_capacity(FOOTER_CACHE_BYTES)
            .weigher(|k: &ParquetMetadataKey, v: &Arc<ParquetMetaData>| {
                u32::try_from(k.1.len() + v.memory_size()).unwrap_or(u32::MAX)
            })
            .build()
    })
}

/// A data file's decoded footer, for the DataFusion reader
/// ([`crate::parquet_read`]).
pub(crate) fn parquet_metadata_get(key: &ParquetMetadataKey) -> Option<Arc<ParquetMetaData>> {
    parquet_metadata().get(key)
}

pub(crate) fn parquet_metadata_put(key: ParquetMetadataKey, metadata: Arc<ParquetMetaData>) {
    parquet_metadata().insert(key, metadata);
}

/// What a storage may read from the disk tier: files under the location
/// its credential covers, on one store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DiskScope {
    covers: String,
    /// The store's identity, not secret: its endpoint and region. Two
    /// stores can hold the same `s3://bucket/path`.
    store: String,
}

/// The disk scope of a storage built from `config`, if it covers a location
/// on an object store.
pub(crate) fn disk_scope(config: &StorageConfig) -> Option<DiskScope> {
    let covers = config.props().get(COVERS_PROP)?;
    if !covers.contains("://") || covers.starts_with("file:") {
        return None;
    }
    let prop = |k: &str| config.props().get(k).map(String::as_str).unwrap_or("");
    Some(DiskScope {
        covers: covers.trim_end_matches('/').to_string(),
        store: format!("{} {}", prop("s3.endpoint"), prop("s3.region")),
    })
}

impl DiskScope {
    /// The disk key of `path`, or `None` when the file is not under what this
    /// scope covers: such a file is never served from or written to disk.
    fn key(&self, path: &str) -> Option<String> {
        let rest = path.strip_prefix(&self.covers)?;
        let plain = rest
            .split('/')
            .skip(1)
            .all(|seg| !seg.is_empty() && seg != "." && seg != "..");
        (crate::storage::under(path, &self.covers) && plain)
            .then(|| format!("{}\n{path}", self.store))
    }
}

type Disk = foyer::HybridCache<String, Bytes>;

/// Opens the disk tier in `dir`, locked while the returned file is open.
async fn open_disk(dir: &std::path::Path) -> Result<(Disk, std::fs::File), String> {
    use foyer::{
        BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCacheBuilder, HybridCachePolicy,
        RecoverMode,
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .map_err(|e| e.to_string())?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("lock"))
        .map_err(|e| e.to_string())?;
    lock.try_lock()
        .map_err(|_| "another process uses the directory".to_string())?;
    let device = FsDeviceBuilder::new(dir.join("blocks"))
        .with_capacity(DISK_CACHE_BYTES)
        .build()
        .map_err(|e| e.to_string())?;
    // Its own runtime: the cache outlives any one caller's runtime.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("lakespace-metadata-disk")
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let disk = HybridCacheBuilder::new()
        .with_name("lakespace-iceberg-metadata-disk")
        // Written to disk when read, so a restart finds it.
        .with_policy(HybridCachePolicy::WriteOnInsertion)
        .memory(8 * 1024 * 1024)
        .with_weighter(|k: &String, v: &Bytes| k.len() + v.len())
        .storage()
        .with_engine_config(BlockEngineConfig::new(device))
        .with_recover_mode(RecoverMode::Quiet)
        .with_spawner(runtime.into())
        .build()
        .await
        .map_err(|e| e.to_string())?;
    Ok((disk, lock))
}

async fn disk() -> Option<&'static Disk> {
    // The lock file stays open, and the directory locked, for the process.
    static DISK: tokio::sync::OnceCell<Option<(Disk, std::fs::File)>> =
        tokio::sync::OnceCell::const_new();
    DISK.get_or_init(|| async {
        let dir = std::env::var_os(DISK_CACHE_DIR_ENV)
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("lakespace-iceberg-metadata"));
        match open_disk(&dir).await {
            Ok(disk) => Some(disk),
            Err(e) => {
                log::warn!(
                    "metadata disk cache in {} is off for this process: {e}",
                    dir.display()
                );
                None
            }
        }
    })
    .await
    .as_ref()
    .map(|(disk, _)| disk)
}

/// A metadata file from the disk tier, if `scope` may read it.
pub(crate) async fn disk_get(scope: &DiskScope, path: &str) -> Option<Bytes> {
    let key = scope.key(path)?;
    let entry = disk().await?.get(&key).await.ok()??;
    Some(entry.value().clone())
}

pub(crate) async fn disk_put(scope: &DiskScope, path: &str, bytes: Bytes) {
    if let Some(key) = scope.key(path)
        && let Some(disk) = disk().await
    {
        disk.insert(key, bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_kept_by_scope_path_and_range() {
        let a = scope(&StorageConfig::new().with_prop("s3.session-token", "a"));
        let b = scope(&StorageConfig::new().with_prop("s3.session-token", "b"));
        assert_ne!(a, b);
        assert_eq!(
            a,
            scope(&StorageConfig::new().with_prop("s3.session-token", "a"))
        );
        let path = "memory://io-cache-test/metadata/00001-a.metadata.json";
        assert!(metadata_get(a, path).is_none());
        metadata_put(a, path, Bytes::from_static(b"{}"));
        assert_eq!(metadata_get(a, path).unwrap(), Bytes::from_static(b"{}"));
        // Another credential never sees it.
        assert!(metadata_get(b, path).is_none());
        let key = (
            a,
            "memory://io-cache-test/data/a.parquet".to_string(),
            10,
            20,
        );
        footer_put(key.clone(), Bytes::from_static(b"PAR1"));
        assert_eq!(footer_get(&key).unwrap(), Bytes::from_static(b"PAR1"));
        assert!(footer_get(&(a, key.1.clone(), 0, 20)).is_none());
        assert!(footer_get(&(b, key.1.clone(), 10, 20)).is_none());
    }

    fn table(location: &str) -> StorageConfig {
        StorageConfig::new()
            .with_prop("s3.endpoint", "http://store:9000")
            .with_prop("s3.session-token", "t")
            .with_prop("s3.region", "us-east-1")
            .with_prop(COVERS_PROP, location)
    }

    #[test]
    fn the_disk_tier_serves_only_files_under_the_credentials_table() {
        // Covering nothing, or a local directory: memory only.
        assert!(disk_scope(&StorageConfig::new().with_prop("s3.session-token", "t")).is_none());
        assert!(disk_scope(&StorageConfig::new().with_prop(COVERS_PROP, "file:///lake")).is_none());
        let orders = disk_scope(&table("s3://lake/wh/sales/orders/")).unwrap();
        let file = "s3://lake/wh/sales/orders/metadata/snap-1.avro";
        assert_eq!(
            orders.key(file).unwrap(),
            format!("http://store:9000 us-east-1\n{file}")
        );
        // Another table, a sibling sharing a name prefix, or a path that
        // climbs out never reaches the disk.
        for other in [
            "s3://lake/wh/sales/customers/metadata/snap-1.avro",
            "s3://lake/wh/sales/orders_old/metadata/snap-1.avro",
            "s3://other/wh/sales/orders/metadata/snap-1.avro",
            "s3://lake/wh/sales/orders/../customers/metadata/snap-1.avro",
            "s3://lake/wh/sales/orders//metadata/snap-1.avro",
        ] {
            assert!(orders.key(other).is_none(), "{other}");
        }
        // The key holds no credential: a refreshed token keeps the entry.
        let refreshed =
            disk_scope(&table("s3://lake/wh/sales/orders").with_prop("s3.session-token", "u"))
                .unwrap();
        assert_eq!(refreshed.key(file), orders.key(file));
        // Another store holding the same bucket name keeps its own entries.
        let other_store = disk_scope(
            &table("s3://lake/wh/sales/orders").with_prop("s3.endpoint", "http://other:9000"),
        )
        .unwrap();
        assert_ne!(other_store.key(file), orders.key(file));
    }

    #[tokio::test]
    async fn disk_entries_survive_a_restart_and_one_process_owns_the_directory() {
        let dir =
            std::env::temp_dir().join(format!("lakespace-disk-cache-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = "http://store:9000\ns3://lake/t/metadata/v1.metadata.json".to_string();
        {
            let (disk, _lock) = open_disk(&dir).await.unwrap();
            // A second opener of a directory in use is refused, never shares it.
            assert!(open_disk(&dir).await.is_err());
            disk.insert(key.clone(), Bytes::from_static(b"v1"));
            disk.close().await.unwrap();
        }
        // After the first one stopped, the next one finds the entry.
        let (disk, _lock) = open_disk(&dir).await.unwrap();
        assert_eq!(
            disk.get(&key).await.unwrap().unwrap().value(),
            &Bytes::from_static(b"v1")
        );
        disk.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

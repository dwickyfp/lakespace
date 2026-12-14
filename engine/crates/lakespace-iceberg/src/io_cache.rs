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
}

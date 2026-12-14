//! Process caches of what an Iceberg scan reads again and again.
//!
//! - **Metadata**: table metadata files (`*.metadata.json`), manifest lists
//!   and manifests, whole. Iceberg never rewrites these files: a path names
//!   one content for good, so an entry is never stale.
//! - **Parquet footers**: the footer probe of each data file (the first
//!   range read of an opened file, its tail).
//!
//! Parquet data pages are never cached here: a data file is read by range,
//! straight from the store. Both caches are in memory and bounded by bytes
//! (least recently and least frequently used entries go first).
//!
//! The caches serve only reads made through a storage profile's `FileIO`,
//! which exists only while its credential is valid for the table, and only
//! after the statement was authorized. A hit skips the store's round trip,
//! not the access decision. Keys are full paths (`s3://bucket/...`), so two
//! lakes never share an entry.

use std::sync::OnceLock;

use bytes::Bytes;
use moka::sync::Cache;

/// Bytes kept of metadata files, manifest lists and manifests.
pub const METADATA_CACHE_BYTES: u64 = 256 * 1024 * 1024;
/// Bytes kept of Parquet footers.
pub const FOOTER_CACHE_BYTES: u64 = 128 * 1024 * 1024;

/// Footer key: the file and the range its probe read.
pub(crate) type FooterKey = (String, u64, u64);

fn weight(key_len: usize, value: &Bytes) -> u32 {
    u32::try_from(key_len + value.len()).unwrap_or(u32::MAX)
}

fn metadata() -> &'static Cache<String, Bytes> {
    static METADATA: OnceLock<Cache<String, Bytes>> = OnceLock::new();
    METADATA.get_or_init(|| {
        Cache::builder()
            .name("lakespace-iceberg-metadata")
            .max_capacity(METADATA_CACHE_BYTES)
            .weigher(|k: &String, v: &Bytes| weight(k.len(), v))
            .build()
    })
}

fn footers() -> &'static Cache<FooterKey, Bytes> {
    static FOOTERS: OnceLock<Cache<FooterKey, Bytes>> = OnceLock::new();
    FOOTERS.get_or_init(|| {
        Cache::builder()
            .name("lakespace-parquet-footers")
            .max_capacity(FOOTER_CACHE_BYTES)
            .weigher(|k: &FooterKey, v: &Bytes| weight(k.0.len(), v))
            .build()
    })
}

/// A cached metadata file, manifest list or manifest.
pub(crate) fn metadata_get(path: &str) -> Option<Bytes> {
    metadata().get(path)
}

pub(crate) fn metadata_put(path: &str, bytes: Bytes) {
    metadata().insert(path.to_string(), bytes);
}

pub(crate) fn footer_get(key: &FooterKey) -> Option<Bytes> {
    footers().get(key)
}

pub(crate) fn footer_put(key: FooterKey, bytes: Bytes) {
    footers().insert(key, bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_kept_by_path_and_range() {
        let path = "memory://io-cache-test/metadata/00001-a.metadata.json";
        assert!(metadata_get(path).is_none());
        metadata_put(path, Bytes::from_static(b"{}"));
        assert_eq!(metadata_get(path).unwrap(), Bytes::from_static(b"{}"));
        let key = ("memory://io-cache-test/data/a.parquet".to_string(), 10, 20);
        footer_put(key.clone(), Bytes::from_static(b"PAR1"));
        assert_eq!(footer_get(&key).unwrap(), Bytes::from_static(b"PAR1"));
        assert!(footer_get(&(key.0.clone(), 0, 20)).is_none());
    }
}

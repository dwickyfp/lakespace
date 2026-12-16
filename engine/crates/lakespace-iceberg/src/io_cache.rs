//! Process caches of what an Iceberg scan reads again and again.
//!
//! - **Metadata**: table metadata files (`*.metadata.json`), manifest lists
//!   and manifests, whole. Iceberg never rewrites these files: a path names
//!   one content for good.
//! - **Parquet footers**: the footer probe of each data file (the first
//!   range read of an opened file, its tail), and for the DataFusion reader
//!   the decoded footer.
//! - **Parquet data blocks**: aligned 1 MiB blocks of data files a scan
//!   planned ([`read_blocks`]), in memory.
//!
//! Metadata also has a **disk tier** (foyer), which survives a restart and
//! a credential refresh. Data blocks have one too, off unless configured
//! ([`configure_data_disk`]): a block the memory tier evicts for room is
//! written there in the background, and a block missing from memory is
//! looked for there before the store. Footers never go to disk. Every disk
//! entry is sealed with AES-256-GCM ([`CACHE_KEY_FILE_ENV`]) before it
//! reaches foyer, its key in the cache as associated data: an entry read
//! back under another key, or altered, fails its check and is a miss.
//! Without a configured key, a random one is made at start and the
//! directory is emptied, so the disk tier lasts only as long as the
//! process.
//!
//! A disk entry and a data block are keyed by the store's endpoint and the
//! file's full path, without the credential, so they need their own
//! authorization. Each storage carries what its credential covers
//! ([`COVERS_PROP`]): for a table's vended credential, the table location the
//! catalog returned for a table the statement was authorized to read; for a
//! profile's own key, the profile's root, which that key reads anyway. Such
//! an entry is served, and written, only for a file under it. A storage that
//! covers nothing (a local directory) uses the memory tiers only.
//!
//! The memory metadata and footer caches serve only reads made through a
//! storage profile's `FileIO`, which exists only while its credential is
//! valid for the table, and only after the statement was authorized. Their
//! keys start with the storage's [`Scope`]: a digest of its configuration and
//! credentials, so a credential vended for one table never reads another
//! table's cached files.
//!
//! Every entry, in every tier, is served for at most the maximum age
//! ([`MAX_AGE_SECS`] by default). Each file the caches hold is listed in an
//! index by path, so [`evict_location`] drops a table's files from every
//! tier at once: DROP TABLE, snapshot expiry and file deletes call it. Disk
//! entries from before a restart join the index when first read; the others
//! go by age.
//!
//! The memory the caches take is reserved from the queries' memory
//! ([`CacheBudget`]): the gateway's `default` pool and a worker's pool are
//! that much smaller.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{Aead, Generate, Key, KeyInit, Nonce, Payload};
use bytes::Bytes;
use datafusion::arrow::array::ArrayRef;
use datafusion::parquet::file::metadata::ParquetMetaData;
use iceberg::io::StorageConfig;
use moka::notification::RemovalCause;
use moka::sync::Cache;

use crate::io_stats::{Counter, add};

/// Bytes kept of metadata files, manifest lists and manifests, at most.
pub const METADATA_CACHE_BYTES: u64 = 256 * 1024 * 1024;
/// Bytes kept of Parquet footer probes, and of decoded footers, at most.
pub const FOOTER_CACHE_BYTES: u64 = 128 * 1024 * 1024;
/// Bytes of Parquet data blocks kept in memory at most, unless configured.
pub const DATA_CACHE_BYTES: u64 = 512 * 1024 * 1024;
/// Bytes of one cached data block: blocks are aligned to the file, so any
/// range maps to whole blocks whichever query asked for it.
pub const DATA_BLOCK_BYTES: u64 = 1024 * 1024;
/// Seconds an entry is served after it was cached, unless configured.
pub const MAX_AGE_SECS: u64 = 24 * 3600;
/// Bytes kept on disk of metadata files, manifest lists and manifests.
pub const DISK_CACHE_BYTES: usize = 1024 * 1024 * 1024;
/// The smallest data block disk tier: foyer writes 16 MiB blocks.
pub const DATA_DISK_MIN_BYTES: u64 = 64 * 1024 * 1024;
/// Memory the data block disk tier takes when it is on: foyer's own memory
/// tier (sealed entries) and the blocks waiting to be written.
pub const DATA_DISK_MEMORY: u64 = 16 * 1024 * 1024;
/// Evicted blocks waiting to be written to disk at most; past it a block is
/// not written (counted), which also bounds the disk's write rate.
const DATA_DISK_QUEUE: usize = 8;
/// The directory of the disk tier; by default `lakespace-iceberg-metadata`
/// in the system's temporary directory. One process uses a directory at a
/// time: a process that finds it in use keeps metadata in memory only.
pub const DISK_CACHE_DIR_ENV: &str = "LAKESPACE_METADATA_CACHE_DIR";
/// A file holding the disk tier's key: 64 hexadecimal digits (32 bytes).
/// With it, the disk tier survives a restart. A file that cannot be read or
/// holds anything else turns the disk tier off.
pub const CACHE_KEY_FILE_ENV: &str = "LAKESPACE_CACHE_KEY_FILE";
/// The storage property naming the location a storage's credential covers:
/// a table's location for a vended credential, the root for a profile's own
/// key. Set by the storage profile, never by a plan.
pub const COVERS_PROP: &str = "lakespace.covers";

// ── sizes ──────────────────────────────────────────────────────────────

/// The memory each cache may take. It is taken from the queries' memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheBudget {
    /// Parquet data blocks, compressed as stored.
    pub data: u64,
    /// Decoded column chunks ([`with_decoded`](Self::with_decoded)).
    pub decoded: u64,
    pub metadata: u64,
    pub footers: u64,
    pub decoded_footers: u64,
    /// The memory of the data block disk tier ([`DATA_DISK_MEMORY`] when it
    /// is on, else 0); its disk is not memory.
    pub data_disk_memory: u64,
}

impl CacheBudget {
    /// The budget for a process whose queries have `query_memory` bytes:
    /// the data cache is `data_cache_bytes` when set, else the smaller of
    /// 512 MiB and a tenth of the memory; each metadata cache the smaller of
    /// its size and an eighth (full sizes from 2 GiB). Together at most
    /// 47.5% of the memory. Without a query memory, the full sizes.
    pub fn for_memory(data_cache_bytes: Option<u64>, query_memory: Option<u64>) -> Self {
        let share = |full: u64, part: u64| query_memory.map_or(full, |m| full.min(m / part));
        CacheBudget {
            data: data_cache_bytes.unwrap_or_else(|| share(DATA_CACHE_BYTES, 10)),
            decoded: 0,
            metadata: share(METADATA_CACHE_BYTES, 8),
            footers: share(FOOTER_CACHE_BYTES, 8),
            decoded_footers: share(FOOTER_CACHE_BYTES, 8),
            data_disk_memory: 0,
        }
    }

    /// Moves `decoded_bytes` of the data cache's memory (default: three
    /// quarters of it) to the decoded column cache; the rest keeps data
    /// blocks. The total does not change. 0 keeps every byte for blocks.
    pub fn with_decoded(mut self, decoded_bytes: Option<u64>) -> Self {
        let decoded = decoded_bytes.unwrap_or(self.data / 4 * 3).min(self.data);
        self.data -= decoded;
        self.decoded = decoded;
        self
    }

    /// The budget with a data block disk tier of `disk_bytes` (0: none).
    pub fn with_data_disk(mut self, disk_bytes: u64) -> Self {
        self.data_disk_memory = if disk_bytes > 0 { DATA_DISK_MEMORY } else { 0 };
        self
    }

    pub fn total(&self) -> u64 {
        self.data
            + self.decoded
            + self.metadata
            + self.footers
            + self.decoded_footers
            + self.data_disk_memory
    }

    /// The queries' memory once the caches are taken out of `query_memory`.
    /// Refused when the caches would take more than half of it.
    pub fn reserve_from(&self, query_memory: u64, what: &str) -> Result<u64, String> {
        let total = self.total();
        if total > query_memory / 2 {
            return Err(format!(
                "the caches ({} MiB, {} MiB of them the data cache) need more than half of \
                 {what} ({} MiB): lower data_cache_bytes or give {what} more memory",
                total >> 20,
                (self.data + self.decoded) >> 20,
                query_memory >> 20
            ));
        }
        Ok(query_memory - total)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Settings {
    budget: CacheBudget,
    max_age: Duration,
}

static SETTINGS: OnceLock<Settings> = OnceLock::new();

fn settings() -> &'static Settings {
    SETTINGS.get_or_init(|| Settings {
        budget: CacheBudget::for_memory(None, None).with_decoded(None),
        max_age: Duration::from_secs(MAX_AGE_SECS),
    })
}

/// Sets the caches' sizes and the age after which no entry is served,
/// before the first scan. Refused once the caches are in use with other
/// settings.
pub fn configure(budget: CacheBudget, max_age_secs: u64) -> Result<(), String> {
    if max_age_secs == 0 {
        return Err("cache_max_age_secs must be at least 1".into());
    }
    let wanted = Settings {
        budget,
        max_age: Duration::from_secs(max_age_secs),
    };
    if *SETTINGS.get_or_init(|| wanted) == wanted {
        Ok(())
    } else {
        Err("the caches are already in use with other settings".into())
    }
}

// ── memory tiers ───────────────────────────────────────────────────────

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

/// Decoded footer key: the scope, the file, and whether the column and
/// offset indexes were loaded with it.
pub(crate) type ParquetMetadataKey = (Scope, String, bool, bool);

/// Data block key: the store and path ([`Covers::key`]), the file's size as
/// its manifest records it, and the block number.
pub(crate) type BlockKey = (Arc<str>, u64, u64);

/// A cached data block and when it was read from the store (seconds): it
/// keeps that time through the disk tier, so its age is bounded from there.
#[derive(Clone, Debug)]
pub(crate) struct Block {
    bytes: Bytes,
    written: u64,
}

fn weight(key_len: usize, value: usize) -> u32 {
    u32::try_from(key_len + value).unwrap_or(u32::MAX)
}

fn metadata() -> &'static Cache<MetadataKey, Bytes> {
    static METADATA: OnceLock<Cache<MetadataKey, Bytes>> = OnceLock::new();
    METADATA.get_or_init(|| {
        Cache::builder()
            .name("lakespace-iceberg-metadata")
            .max_capacity(settings().budget.metadata)
            .time_to_live(settings().max_age)
            .weigher(|k: &MetadataKey, v: &Bytes| weight(k.1.len(), v.len()))
            .build()
    })
}

fn footers() -> &'static Cache<FooterKey, Bytes> {
    static FOOTERS: OnceLock<Cache<FooterKey, Bytes>> = OnceLock::new();
    FOOTERS.get_or_init(|| {
        Cache::builder()
            .name("lakespace-parquet-footers")
            .max_capacity(settings().budget.footers)
            .time_to_live(settings().max_age)
            .weigher(|k: &FooterKey, v: &Bytes| weight(k.1.len(), v.len()))
            .build()
    })
}

fn parquet_metadata() -> &'static Cache<ParquetMetadataKey, Arc<ParquetMetaData>> {
    static DECODED: OnceLock<Cache<ParquetMetadataKey, Arc<ParquetMetaData>>> = OnceLock::new();
    DECODED.get_or_init(|| {
        Cache::builder()
            .name("lakespace-parquet-metadata")
            .max_capacity(settings().budget.decoded_footers)
            .time_to_live(settings().max_age)
            .weigher(|k: &ParquetMetadataKey, v: &Arc<ParquetMetaData>| {
                weight(k.1.len(), v.memory_size())
            })
            .build()
    })
}

fn data() -> Option<&'static Cache<BlockKey, Block>> {
    static DATA: OnceLock<Option<Cache<BlockKey, Block>>> = OnceLock::new();
    DATA.get_or_init(|| {
        let limit = settings().budget.data;
        (limit > 0).then(|| {
            Cache::builder()
                .name("lakespace-parquet-data")
                .max_capacity(limit)
                .time_to_live(settings().max_age)
                .weigher(|k: &BlockKey, v: &Block| weight(k.0.len(), v.bytes.len()))
                // Evicted for room: to the disk tier, when there is one.
                .eviction_listener(|key, block, cause| {
                    if cause == moka::notification::RemovalCause::Size {
                        queue_evicted(&key, block);
                    }
                })
                .build()
        })
    })
    .as_ref()
}

/// A cached metadata file, manifest list or manifest.
pub(crate) fn metadata_get(scope: Scope, path: &str) -> Option<Bytes> {
    metadata().get(&(scope, path.to_string()))
}

pub(crate) fn metadata_put(scope: Scope, path: &str, bytes: Bytes) {
    with_held(path, |held| {
        push_bounded(&mut held.metadata, scope, |s| {
            metadata().invalidate(&(*s, path.to_string()))
        });
        metadata().insert((scope, path.to_string()), bytes);
    });
}

pub(crate) fn footer_get(key: &FooterKey) -> Option<Bytes> {
    footers().get(key)
}

pub(crate) fn footer_put(key: FooterKey, bytes: Bytes) {
    let path = key.1.clone();
    with_held(&path, |held| {
        push_bounded(&mut held.footers, (key.0, key.2, key.3), |(s, a, b)| {
            footers().invalidate(&(*s, path.clone(), *a, *b))
        });
        footers().insert(key, bytes);
    });
}

/// A data file's decoded footer, for the DataFusion reader
/// ([`crate::parquet_read`]).
pub(crate) fn parquet_metadata_get(key: &ParquetMetadataKey) -> Option<Arc<ParquetMetaData>> {
    parquet_metadata().get(key)
}

pub(crate) fn parquet_metadata_put(key: ParquetMetadataKey, metadata: Arc<ParquetMetaData>) {
    let path = key.1.clone();
    with_held(&path, |held| {
        push_bounded(&mut held.decoded, (key.0, key.2, key.3), |(s, a, b)| {
            parquet_metadata().invalidate(&(*s, path.clone(), *a, *b))
        });
        parquet_metadata().insert(key, metadata);
    });
}

// ── the index of what the caches hold, by file ─────────────────────────

/// What the caches hold of one file.
struct Held {
    since: Instant,
    /// The data file's size as its manifest records it; blocks are kept only
    /// at this size.
    size: Option<u64>,
    /// Scans feeding a write that read the file now: while there are any,
    /// its blocks are served but not added.
    writers: u32,
    metadata: Vec<Scope>,
    footers: Vec<(Scope, u64, u64)>,
    decoded: Vec<(Scope, bool, bool)>,
    /// Disk keys and block key prefixes ([`Covers::key`]).
    stores: Vec<Arc<str>>,
}

/// Files the index lists at most. Past it, the oldest go first, with what
/// the caches hold of them.
const INDEX_FILES: usize = 200_000;
/// Credentials, footer ranges or stores listed per file at most.
const PER_FILE: usize = 32;

fn index() -> &'static Mutex<BTreeMap<String, Held>> {
    static INDEX: OnceLock<Mutex<BTreeMap<String, Held>>> = OnceLock::new();
    INDEX.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn push_bounded<T: PartialEq>(list: &mut Vec<T>, item: T, drop: impl Fn(&T)) {
    if list.contains(&item) {
        return;
    }
    if list.len() >= PER_FILE {
        drop(&list.remove(0));
    }
    list.push(item);
}

/// Runs `f` on the index entry of `path`, made if needed, with the index
/// locked: a cache entry is added only inside `f`, so every entry is listed
/// before an eviction can look for it. `None` when the index is full.
fn with_held<R>(path: &str, f: impl FnOnce(&mut Held) -> R) -> Option<R> {
    let mut index = index().lock().unwrap_or_else(PoisonError::into_inner);
    if !index.contains_key(path) && index.len() >= INDEX_FILES {
        prune(&mut index);
    }
    let held = index.entry(path.to_string()).or_insert_with(|| Held {
        since: Instant::now(),
        size: None,
        writers: 0,
        metadata: Vec::new(),
        footers: Vec::new(),
        decoded: Vec::new(),
        stores: Vec::new(),
    });
    Some(f(held))
}

/// Makes room in a full index: files listed longer than the maximum age
/// (their entries have expired), then the oldest tenth.
fn prune(index: &mut BTreeMap<String, Held>) {
    let max_age = settings().max_age;
    let old: Vec<String> = index
        .iter()
        .filter(|(_, h)| h.since.elapsed() > max_age)
        .map(|(p, _)| p.clone())
        .collect();
    for path in old {
        if let Some(held) = index.remove(&path) {
            forget(&path, &held);
        }
    }
    if index.len() >= INDEX_FILES {
        let mut by_age: Vec<(Instant, String)> =
            index.iter().map(|(p, h)| (h.since, p.clone())).collect();
        by_age.sort();
        for (_, path) in by_age.into_iter().take(INDEX_FILES / 10) {
            if let Some(held) = index.remove(&path) {
                forget(&path, &held);
            }
        }
    }
}

/// A decoded column chunk: the block key prefix of its file ([`Covers::key`]),
/// the file's size, the row group and the column's index in the file.
pub(crate) type DecodedKey = (Arc<str>, u64, u32, u32);

fn decoded() -> Option<&'static Cache<DecodedKey, ArrayRef>> {
    static DECODED: OnceLock<Option<Cache<DecodedKey, ArrayRef>>> = OnceLock::new();
    DECODED
        .get_or_init(|| {
            let limit = settings().budget.decoded;
            (limit > 0).then(|| {
                Cache::builder()
                    .name("lakespace-parquet-decoded")
                    .max_capacity(limit)
                    .time_to_live(settings().max_age)
                    .weigher(|k: &DecodedKey, v: &ArrayRef| {
                        weight(k.0.len(), v.get_array_memory_size())
                    })
                    .eviction_listener(|k: Arc<DecodedKey>, v: ArrayRef, cause| {
                        // Entries pushed out for room, or refused room on
                        // insertion; not those invalidated or expired.
                        if cause == RemovalCause::Size {
                            admission()
                                .evicted(u64::from(weight(k.0.len(), v.get_array_memory_size())));
                        }
                    })
                    .support_invalidation_closures()
                    .build()
            })
        })
        .as_ref()
}

/// Whether the decoded column cache is on.
pub fn decoded_cache_on() -> bool {
    decoded().is_some()
}

/// The decoded cache's key prefix and the file's size for `path`, under the
/// same rules as the block cache ([`data_file`]): the cache is on, a scan
/// noted the file with its manifest size, and `covers` allows it.
pub(crate) fn decoded_file(covers: &Covers, path: &str) -> Option<(Arc<str>, u64)> {
    decoded()?;
    let size = {
        let index = index().lock().unwrap_or_else(PoisonError::into_inner);
        index.get(path)?.size?
    };
    Some((Arc::from(covers.key(path)?), size))
}

/// Which row groups the decoded cache takes in.
///
/// A scan whose columns do not fit the cache used to insert every chunk it
/// decoded, evicting chunks the next pass needed: at TPC-H SF5 (384 MiB of
/// decoded cache) Q6 found 44% of its chunks cached, yet every row group
/// still missed one of its columns and was decoded again, and the scan was
/// slower than without the cache. So when the cache thrashes it takes in
/// whole row groups, and only a fraction of them, the same ones on every
/// pass: a row group is admitted when a fixed hash of its file and index
/// falls below the fraction.
///
/// The fraction is reconsidered after every window of demand (bytes of
/// chunks scans asked for, found or not) of a quarter of the cache. It
/// shrinks by a quarter, down to 1/64, when the cache thrashed in the
/// window: under half the demand was found, and over a quarter of the bytes
/// inserted were evicted for room. It grows by a quarter, up to 1, when
/// evictions were under a twentieth of the demand. A working set that fits,
/// or mostly hits, keeps the fraction at 1: every row group is admitted and
/// the cache's own frequency-based eviction decides, as before.
struct Admission {
    /// The admitted fraction, as a share of `u32::MAX`.
    fraction: AtomicU64,
    demand: AtomicU64,
    found: AtomicU64,
    inserted: AtomicU64,
    evicted: AtomicU64,
    /// Demanded bytes after which the fraction is reconsidered.
    window: u64,
}

const ADMIT_ALL: u64 = u32::MAX as u64;
const ADMIT_MIN: u64 = ADMIT_ALL / 64;

/// One window's bytes.
#[derive(Debug, Clone, Copy, Default)]
struct Window {
    demand: u64,
    found: u64,
    inserted: u64,
    evicted: u64,
}

impl Admission {
    fn new(capacity: u64) -> Self {
        Self {
            fraction: AtomicU64::new(ADMIT_ALL),
            demand: AtomicU64::new(0),
            found: AtomicU64::new(0),
            inserted: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
            window: (capacity / 4).max(1),
        }
    }

    fn admits(&self, file: &str, size: u64, row_group: u32) -> bool {
        let fraction = self.fraction.load(Ordering::Relaxed);
        if fraction >= ADMIT_ALL {
            return true;
        }
        let mut h = std::hash::DefaultHasher::new();
        (file, size, row_group).hash(&mut h);
        (h.finish() >> 32) < fraction
    }

    fn evicted(&self, bytes: u64) {
        self.evicted.fetch_add(bytes, Ordering::Relaxed);
    }

    fn inserted(&self, bytes: u64) {
        self.inserted.fetch_add(bytes, Ordering::Relaxed);
    }

    /// A row group's chunks were asked for: `found` bytes of them cached,
    /// `missed` decoded.
    fn demanded(&self, found: u64, missed: u64) {
        self.found.fetch_add(found, Ordering::Relaxed);
        let bytes = found + missed;
        let total = self.demand.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if total < self.window {
            return;
        }
        // One caller per window closes it; the others' bytes count towards
        // the next.
        if self
            .demand
            .compare_exchange(total, 0, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let window = Window {
            demand: total,
            found: self.found.swap(0, Ordering::Relaxed),
            inserted: self.inserted.swap(0, Ordering::Relaxed),
            evicted: self.evicted.swap(0, Ordering::Relaxed),
        };
        let fraction = self.fraction.load(Ordering::Relaxed);
        let next = next_fraction(fraction, window);
        if next != fraction {
            self.fraction.store(next, Ordering::Relaxed);
            add(Counter::DecodedAdmissionChanges, 1);
        }
    }
}

/// The admitted fraction after `window`.
fn next_fraction(fraction: u64, w: Window) -> u64 {
    let thrashed = w.found.saturating_mul(2) < w.demand && w.evicted.saturating_mul(4) > w.inserted;
    if thrashed {
        (fraction / 4 * 3).max(ADMIT_MIN)
    } else if w.evicted.saturating_mul(20) < w.demand {
        (fraction + fraction / 4).min(ADMIT_ALL)
    } else {
        fraction
    }
}

fn admission() -> &'static Admission {
    static ADMISSION: OnceLock<Admission> = OnceLock::new();
    ADMISSION.get_or_init(|| Admission::new(settings().budget.decoded))
}

/// Whether the decoded cache takes in row group `row_group` of the file
/// keyed `file` ([`decoded_file`]); see [`Admission`].
pub(crate) fn decoded_admits(file: &str, size: u64, row_group: u32) -> bool {
    admission().admits(file, size, row_group)
}

/// A scan asked the decoded cache for a row group's chunks: `found` bytes
/// were cached, `missed` bytes were decoded.
pub(crate) fn decoded_demanded(found: u64, missed: u64) {
    if decoded().is_some() {
        admission().demanded(found, missed);
    }
}

pub(crate) fn decoded_get(key: &DecodedKey) -> Option<ArrayRef> {
    decoded()?.get(key)
}

/// Keeps a decoded column chunk of `path`, unless the file's noted size has
/// changed or a scan feeding a write reads it now.
pub(crate) fn decoded_put(path: &str, key: DecodedKey, array: ArrayRef) {
    let Some(cache) = decoded() else {
        return;
    };
    with_held(path, |held| {
        if held.size == Some(key.1) && held.writers == 0 {
            push_bounded(&mut held.stores, key.0.clone(), |k| drop_blocks(k, key.1));
            let bytes = u64::from(weight(key.0.len(), array.get_array_memory_size()));
            cache.insert(key, array);
            admission().inserted(bytes);
        }
    });
}

fn drop_blocks(key: &Arc<str>, size: u64) {
    if let Some(decoded) = decoded() {
        let key = key.clone();
        // Only fails when the cache was built without invalidation closures.
        let _ = decoded.invalidate_entries_if(move |k, _| k.0 == key && k.1 == size);
    }
    let disk = DATA_DISK.get().and_then(Option::as_ref);
    if let Some(data) = data() {
        for n in 0..size.div_ceil(DATA_BLOCK_BYTES) {
            data.invalidate(&(key.clone(), size, n));
            if let Some(tier) = disk {
                tier.cache.remove(&block_disk_key(key, size, n));
            }
        }
    }
}

/// Drops every cache entry of `path` listed in `held`.
fn forget(path: &str, held: &Held) {
    for s in &held.metadata {
        metadata().invalidate(&(*s, path.to_string()));
    }
    for (s, a, b) in &held.footers {
        footers().invalidate(&(*s, path.to_string(), *a, *b));
    }
    for (s, a, b) in &held.decoded {
        parquet_metadata().invalidate(&(*s, path.to_string(), *a, *b));
    }
    for key in &held.stores {
        if let Some(tier) = DISK.get().and_then(Option::as_ref) {
            tier.cache.remove(&key.to_string());
        }
        if let Some(size) = held.size {
            drop_blocks(key, size);
        }
    }
    add(Counter::CacheEvictedFiles, 1);
}

/// Drops every cached entry of a file under `location` (a table's
/// location, or a folder), in every tier. Returns the files dropped.
pub fn evict_location(location: &str) -> usize {
    let prefix = format!("{}/", location.trim_end_matches('/'));
    let mut index = index().lock().unwrap_or_else(PoisonError::into_inner);
    let paths: Vec<String> = index
        .range(prefix.clone()..)
        .take_while(|(p, _)| p.starts_with(&prefix))
        .map(|(p, _)| p.clone())
        .collect();
    for path in &paths {
        if let Some(held) = index.remove(path) {
            forget(path, &held);
        }
    }
    paths.len()
}

/// Drops every cached entry of one file.
pub fn evict_file(path: &str) {
    let mut index = index().lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(held) = index.remove(path) {
        forget(path, &held);
    }
}

// ── what a storage may read from the tiers keyed without credentials ───

/// What a storage may read from the cache tiers keyed without credentials
/// (metadata on disk, data blocks): files under the location its credential
/// covers, on one store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Covers {
    covers: String,
    /// The store's identity, not secret: its endpoint and region. Two
    /// stores can hold the same `s3://bucket/path`.
    store: String,
}

/// What a storage built from `config` covers, if it covers a location on an
/// object store.
pub(crate) fn covers(config: &StorageConfig) -> Option<Covers> {
    let covers = config.props().get(COVERS_PROP)?;
    if !covers.contains("://") || covers.starts_with("file:") {
        return None;
    }
    let prop = |k: &str| config.props().get(k).map(String::as_str).unwrap_or("");
    Some(Covers {
        covers: covers.trim_end_matches('/').to_string(),
        store: format!("{} {}", prop("s3.endpoint"), prop("s3.region")),
    })
}

impl Covers {
    /// The key of `path`, or `None` when the file is not under what this
    /// storage covers: such a file is never served from these tiers.
    pub(crate) fn key(&self, path: &str) -> Option<String> {
        let rest = path.strip_prefix(&self.covers)?;
        let plain = rest
            .split('/')
            .skip(1)
            .all(|seg| !seg.is_empty() && seg != "." && seg != "..");
        (crate::storage::under(path, &self.covers) && plain)
            .then(|| format!("{}\n{path}", self.store))
    }
}

// ── the metadata disk tier, sealed ─────────────────────────────────────

type Disk = foyer::HybridCache<String, Bytes>;

struct DiskTier {
    cache: Disk,
    cipher: Aes256Gcm,
    /// Held open, and the directory locked, for the process.
    _lock: std::fs::File,
}

static DISK: tokio::sync::OnceCell<Option<DiskTier>> = tokio::sync::OnceCell::const_new();

/// The disk key from `CACHE_KEY_FILE_ENV`, or `None` without one.
fn configured_key() -> Result<Option<Key<Aes256Gcm>>, String> {
    let Some(path) = std::env::var_os(CACHE_KEY_FILE_ENV) else {
        return Ok(None);
    };
    let text = std::fs::read_to_string(&path)
        .map_err(|_| format!("{CACHE_KEY_FILE_ENV} cannot be read"))?;
    parse_key(text.trim())
        .map(Some)
        .ok_or_else(|| format!("{CACHE_KEY_FILE_ENV} must hold 64 hexadecimal digits"))
}

fn parse_key(hex: &str) -> Option<Key<Aes256Gcm>> {
    if hex.len() != 64 || !hex.is_ascii() {
        return None;
    }
    let mut key = [0u8; 32];
    for (i, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()?;
    }
    Some(key.into())
}

/// Opens the metadata disk tier in `dir`.
async fn open_disk(dir: &std::path::Path, key: Option<Key<Aes256Gcm>>) -> Result<DiskTier, String> {
    open_tier(
        dir,
        key,
        DISK_CACHE_BYTES,
        "lakespace-iceberg-metadata-disk",
    )
    .await
}

/// Opens a disk tier of `capacity` bytes in `dir`, locked while it is open.
/// With no `key`, a random one, and the directory's earlier entries are
/// removed first. Only sealed entries are ever inserted.
async fn open_tier(
    dir: &std::path::Path,
    key: Option<Key<Aes256Gcm>>,
    capacity: usize,
    name: &'static str,
) -> Result<DiskTier, String> {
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
    let blocks = dir.join("blocks");
    let key = match key {
        Some(key) => key,
        None => {
            // Entries sealed with an earlier process's key are unreadable:
            // start empty rather than keep them on disk.
            let _ = std::fs::remove_dir_all(&blocks);
            let _ = std::fs::remove_file(&blocks);
            Key::<Aes256Gcm>::generate()
        }
    };
    let device = FsDeviceBuilder::new(blocks)
        .with_capacity(capacity)
        .build()
        .map_err(|e| e.to_string())?;
    // Its own runtime: the cache outlives any one caller's runtime.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name(name)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let cache = HybridCacheBuilder::new()
        .with_name(name)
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
    Ok(DiskTier {
        cache,
        cipher: Aes256Gcm::new(&key),
        _lock: lock,
    })
}

async fn disk() -> Option<&'static DiskTier> {
    DISK.get_or_init(|| async {
        let dir = std::env::var_os(DISK_CACHE_DIR_ENV)
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("lakespace-iceberg-metadata"));
        let opened = match configured_key() {
            Ok(key) => open_disk(&dir, key).await,
            Err(e) => Err(e),
        };
        match opened {
            Ok(tier) => Some(tier),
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
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// `bytes`, written at `written` (seconds), sealed under `key` (the cache
/// key, as associated data): nonce, then ciphertext and tag.
fn seal(cipher: &Aes256Gcm, key: &str, written: u64, bytes: &[u8]) -> Option<Bytes> {
    let nonce = Nonce::<Aes256Gcm>::generate();
    let mut plain = Vec::with_capacity(8 + bytes.len());
    plain.extend_from_slice(&written.to_le_bytes());
    plain.extend_from_slice(bytes);
    let sealed = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: &plain,
                aad: key.as_bytes(),
            },
        )
        .ok()?;
    let mut out = Vec::with_capacity(nonce.len() + sealed.len());
    out.extend_from_slice(&nonce);
    out.extend_from_slice(&sealed);
    Some(Bytes::from(out))
}

/// The time written and the bytes of an entry sealed under `key`, or `None`
/// when it fails its check (another key, altered, or truncated).
fn unseal(cipher: &Aes256Gcm, key: &str, sealed: &[u8]) -> Option<(u64, Bytes)> {
    const NONCE: usize = 12;
    if sealed.len() < NONCE {
        return None;
    }
    let nonce = Nonce::<Aes256Gcm>::try_from(&sealed[..NONCE]).ok()?;
    let plain = cipher
        .decrypt(
            &nonce,
            Payload {
                msg: &sealed[NONCE..],
                aad: key.as_bytes(),
            },
        )
        .ok()?;
    let written = u64::from_le_bytes(plain.get(..8)?.try_into().ok()?);
    Some((written, Bytes::copy_from_slice(&plain[8..])))
}

/// What an entry read back from disk is worth.
fn served(cipher: &Aes256Gcm, key: &str, sealed: &[u8], now: u64, max_age: u64) -> Option<Bytes> {
    served_at(cipher, key, sealed, now, max_age).map(|(_, bytes)| bytes)
}

/// The same, with the time the entry was first read from the store.
fn served_at(
    cipher: &Aes256Gcm,
    key: &str,
    sealed: &[u8],
    now: u64,
    max_age: u64,
) -> Option<(u64, Bytes)> {
    let Some((written, bytes)) = unseal(cipher, key, sealed) else {
        add(Counter::CacheIntegrityMisses, 1);
        return None;
    };
    (now.saturating_sub(written) <= max_age).then_some((written, bytes))
}

/// A metadata file from the disk tier, if `scope` may read it.
pub(crate) async fn disk_get(scope: &Covers, path: &str) -> Option<Bytes> {
    let key = scope.key(path)?;
    let tier = disk().await?;
    let entry = tier.cache.get(&key).await.ok()??;
    let max_age = settings().max_age.as_secs();
    match served(&tier.cipher, &key, entry.value(), now_secs(), max_age) {
        Some(bytes) => {
            // Listed again, so an eviction finds it after a restart.
            with_held(path, |held| {
                push_bounded(&mut held.stores, Arc::from(key.as_str()), |_| {})
            });
            Some(bytes)
        }
        None => {
            tier.cache.remove(&key);
            None
        }
    }
}

pub(crate) async fn disk_put(scope: &Covers, path: &str, bytes: Bytes) {
    let Some(key) = scope.key(path) else { return };
    let Some(tier) = disk().await else { return };
    let Some(sealed) = seal(&tier.cipher, &key, now_secs(), &bytes) else {
        return;
    };
    with_held(path, |held| {
        push_bounded(&mut held.stores, Arc::from(key.as_str()), |k| {
            tier.cache.remove(&k.to_string());
        });
        tier.cache.insert(key, sealed);
    });
}

// ── the data block disk tier, sealed ───────────────────────────────────

/// The data block disk tier's size and directory, when it is on.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DataDisk {
    bytes: u64,
    dir: std::path::PathBuf,
}

static DATA_DISK_SETTINGS: OnceLock<Option<DataDisk>> = OnceLock::new();
static DATA_DISK: tokio::sync::OnceCell<Option<DiskTier>> = tokio::sync::OnceCell::const_new();
/// Blocks the memory tier evicted, on their way to the disk tier's writer.
static EVICTED: OnceLock<std::sync::mpsc::SyncSender<(BlockKey, Block)>> = OnceLock::new();

/// Turns the data block disk tier on with `bytes` of disk in `dir` (by
/// default `lakespace-iceberg-data` in the system's temporary directory),
/// before the first scan; 0 leaves it off. Sealed like the metadata tier,
/// with the same key ([`CACHE_KEY_FILE_ENV`]). Refused below
/// [`DATA_DISK_MIN_BYTES`], or once the caches are in use with another
/// setting.
pub fn configure_data_disk(bytes: u64, dir: Option<std::path::PathBuf>) -> Result<(), String> {
    if bytes > 0 && bytes < DATA_DISK_MIN_BYTES {
        return Err(format!(
            "data_disk_cache_bytes must be 0 or at least {} MiB",
            DATA_DISK_MIN_BYTES >> 20
        ));
    }
    let wanted = (bytes > 0).then(|| DataDisk {
        bytes,
        dir: dir.unwrap_or_else(|| std::env::temp_dir().join("lakespace-iceberg-data")),
    });
    if *DATA_DISK_SETTINGS.get_or_init(|| wanted.clone()) == wanted {
        Ok(())
    } else {
        Err("the caches are already in use with another data disk setting".into())
    }
}

/// The data block disk tier, opened on first use when it is on.
async fn data_disk() -> Option<&'static DiskTier> {
    if let Some(opened) = DATA_DISK.get() {
        return opened.as_ref();
    }
    let settings = DATA_DISK_SETTINGS.get_or_init(|| None).clone()?;
    let tier = DATA_DISK
        .get_or_init(|| async {
            let dir = &settings.dir;
            let opened = match configured_key() {
                Ok(key) => {
                    let capacity = usize::try_from(settings.bytes).unwrap_or(usize::MAX);
                    open_tier(dir, key, capacity, "lakespace-parquet-data-disk").await
                }
                Err(e) => Err(e),
            };
            match opened {
                Ok(tier) => Some(tier),
                Err(e) => {
                    log::warn!(
                        "data block disk cache in {} is off for this process: {e}",
                        dir.display()
                    );
                    None
                }
            }
        })
        .await
        .as_ref();
    if let Some(tier) = tier {
        start_disk_writer(tier);
    }
    tier
}

/// Starts, once, the thread that writes evicted blocks to `tier`.
fn start_disk_writer(tier: &'static DiskTier) {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        let (send, receive) = std::sync::mpsc::sync_channel(DATA_DISK_QUEUE);
        let spawned = std::thread::Builder::new()
            .name("lakespace-data-disk-writer".into())
            .spawn(move || {
                while let Ok((key, block)) = receive.recv() {
                    write_evicted(tier, &key, &block);
                }
            });
        if spawned.is_ok() {
            let _ = EVICTED.set(send);
        }
    });
}

/// A block the memory tier evicted for room, to be written to disk if there
/// is a disk tier and room in its queue; otherwise it is not kept.
fn queue_evicted(key: &BlockKey, block: Block) {
    let Some(send) = EVICTED.get() else { return };
    if send.try_send((key.clone(), block)).is_err() {
        add(Counter::DataDiskSkipped, 1);
    }
}

/// The disk tier's key of block `n` of a file of `size` bytes.
fn block_disk_key(key: &Arc<str>, size: u64, n: u64) -> String {
    format!("{key}\n{size}\n{n}")
}

/// The path in a block key prefix (`store\npath`).
fn key_path(key: &str) -> &str {
    key.split_once('\n').map_or(key, |(_, path)| path)
}

/// Writes an evicted block to `tier`, sealed, if the index still lists its
/// file at that size (not dropped since) and the block is not on disk yet
/// (its time read from the store stays the one it was first written with).
fn write_evicted(tier: &DiskTier, key: &BlockKey, block: &Block) {
    let (prefix, size, n) = key;
    let disk_key = block_disk_key(prefix, *size, *n);
    let listed = |held: &Held| held.size == Some(*size) && held.stores.contains(prefix);
    let wanted = {
        let index = index().lock().unwrap_or_else(PoisonError::into_inner);
        index.get(key_path(prefix)).is_some_and(listed)
    };
    if !wanted || tier.cache.contains(&disk_key) {
        return;
    }
    let Some(sealed) = seal(&tier.cipher, &disk_key, block.written, &block.bytes) else {
        return;
    };
    let mut index = index().lock().unwrap_or_else(PoisonError::into_inner);
    if index.get_mut(key_path(prefix)).is_some_and(|h| listed(h)) {
        tier.cache.insert(disk_key, sealed);
        add(Counter::DataDiskWrites, 1);
    }
}

// ── the data block cache ───────────────────────────────────────────────

/// The data cache's budget in use.
pub fn data_cache_bytes() -> u64 {
    settings().budget.data
}

/// Notes the manifest size of a data file a scan is about to read. The
/// block and decoded caches serve only files a scan noted, at that size: a
/// path read again with another size drops what they had of it.
pub fn note_data_file(path: &str, size: u64) {
    if size == 0 || (data().is_none() && decoded().is_none()) {
        return;
    }
    with_held(path, |held| {
        if held.size != Some(size) {
            if let Some(old) = held.size {
                for key in &held.stores {
                    drop_blocks(key, old);
                }
            }
            held.size = Some(size);
        }
    });
}

/// Files a scan feeding a write reads: while it is held, their blocks are
/// served but no block is added.
#[derive(Debug)]
pub struct WriteReads {
    paths: Vec<String>,
}

/// Marks `paths` as read by a scan feeding a write until the result drops.
pub fn reading_for_write<'a>(paths: impl IntoIterator<Item = &'a str>) -> WriteReads {
    let paths: Vec<String> = paths.into_iter().map(str::to_string).collect();
    for path in &paths {
        with_held(path, |held| held.writers += 1);
    }
    WriteReads { paths }
}

impl Drop for WriteReads {
    fn drop(&mut self) {
        let mut index = index().lock().unwrap_or_else(PoisonError::into_inner);
        for path in &self.paths {
            if let Some(held) = index.get_mut(path) {
                held.writers = held.writers.saturating_sub(1);
            }
        }
    }
}

/// The block cache's key prefix and the file's size for `path`, when the
/// cache is on, a scan noted the file, and `covers` allows it.
pub(crate) fn data_file(covers: &Covers, path: &str) -> Option<(Arc<str>, u64)> {
    data()?;
    let size = {
        let index = index().lock().unwrap_or_else(PoisonError::into_inner);
        index.get(path)?.size?
    };
    Some((Arc::from(covers.key(path)?), size))
}

/// What one ranged read took from the block cache.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct BlockRead {
    /// Blocks served from the cache, memory or disk.
    pub hits: u64,
    /// Of those, the ones read from the disk tier.
    pub disk_hits: u64,
    pub misses: u64,
    /// Bytes fetched from the store, whole blocks.
    pub fetched: u64,
}

/// Reads `range` of `path`, a file of `size` bytes, through the block cache:
/// cached blocks come from memory, then from the disk tier (and are kept in
/// memory again), each run of blocks still missing is one `fetch` of whole
/// blocks, which are then kept unless a scan feeding a write reads the file
/// or its noted size changed. `None` when the range is not within the
/// file's recorded size; the caller then reads the store directly.
pub(crate) async fn read_blocks<F, Fut>(
    key: &Arc<str>,
    path: &str,
    size: u64,
    range: std::ops::Range<u64>,
    fetch: F,
) -> Option<iceberg::Result<(Bytes, BlockRead)>>
where
    F: Fn(std::ops::Range<u64>) -> Fut,
    Fut: std::future::Future<Output = iceberg::Result<Bytes>>,
{
    let cache = data()?;
    if range.start >= range.end || range.end > size {
        return None;
    }
    let b = DATA_BLOCK_BYTES;
    let (first, last) = (range.start / b, (range.end - 1) / b);
    let now = now_secs();
    let max_age = settings().max_age.as_secs();
    let fresh =
        |block: Block| (now.saturating_sub(block.written) <= max_age).then_some(block.bytes);
    let mut blocks: Vec<Option<Bytes>> = (first..=last)
        .map(|n| cache.get(&(key.clone(), size, n)).and_then(fresh))
        .collect();
    let mut stats = BlockRead::default();
    // Blocks to keep in memory: read from disk, or fetched from the store.
    let mut fetched: Vec<(u64, Block)> = Vec::new();
    if blocks.iter().any(Option::is_none)
        && let Some(tier) = data_disk().await
    {
        for (i, slot) in blocks.iter_mut().enumerate() {
            if slot.is_some() {
                continue;
            }
            let n = first + i as u64;
            let disk_key = block_disk_key(key, size, n);
            let Ok(Some(entry)) = tier.cache.get(&disk_key).await else {
                continue;
            };
            match served_at(&tier.cipher, &disk_key, entry.value(), now, max_age) {
                Some((written, bytes)) if bytes.len() as u64 == b.min(size - n * b) => {
                    stats.disk_hits += 1;
                    fetched.push((
                        n,
                        Block {
                            bytes: bytes.clone(),
                            written,
                        },
                    ));
                    *slot = Some(bytes);
                }
                _ => tier.cache.remove(&disk_key),
            }
        }
    }
    stats.hits = blocks.iter().filter(|x| x.is_some()).count() as u64;
    let mut i = 0;
    while i < blocks.len() {
        if blocks[i].is_some() {
            i += 1;
            continue;
        }
        let mut j = i;
        while j + 1 < blocks.len() && blocks[j + 1].is_none() {
            j += 1;
        }
        let (from, to) = (
            (first + i as u64) * b,
            ((first + j as u64 + 1) * b).min(size),
        );
        let bytes = match fetch(from..to).await {
            Ok(bytes) => bytes,
            Err(e) => return Some(Err(e)),
        };
        if bytes.len() as u64 != to - from {
            return Some(Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "a data file is shorter than its manifest records",
            )));
        }
        stats.misses += (j - i + 1) as u64;
        stats.fetched += to - from;
        for (k, slot) in blocks[i..=j].iter_mut().enumerate() {
            let start = k as u64 * b;
            let end = (start + b).min(to - from);
            let block = Bytes::copy_from_slice(&bytes[start as usize..end as usize]);
            fetched.push((
                first + i as u64 + k as u64,
                Block {
                    bytes: block.clone(),
                    written: now,
                },
            ));
            *slot = Some(block);
        }
        i = j + 1;
    }
    if !fetched.is_empty() {
        with_held(path, |held| {
            if held.size == Some(size) && held.writers == 0 {
                push_bounded(&mut held.stores, key.clone(), |k| drop_blocks(k, size));
                for (n, block) in fetched {
                    cache.insert((key.clone(), size, n), block);
                }
            }
        });
    }
    let base = first * b;
    let (start, end) = ((range.start - base) as usize, (range.end - base) as usize);
    let out = if blocks.len() == 1 {
        blocks[0].take().unwrap_or_default().slice(start..end)
    } else {
        // Only the asked-for bytes of each block are copied.
        let mut all = Vec::with_capacity(end - start);
        let mut offset = 0;
        for block in blocks.iter().flatten() {
            let (lo, hi) = (start.max(offset), end.min(offset + block.len()));
            if lo < hi {
                all.extend_from_slice(&block[lo - offset..hi - offset]);
            }
            offset += block.len();
        }
        Bytes::from(all)
    };
    Some(Ok((out, stats)))
}

/// Whether the scans of a statement may add data blocks to the cache. The
/// gateway sets it on a session for each statement: `false` for a statement
/// that writes, so a scan feeding CTAS, INSERT, UPDATE, DELETE or MERGE reads
/// through without filling the cache.
#[derive(Debug, Clone, Copy)]
pub struct CacheFill(pub bool);

#[cfg(test)]
mod tests {
    use super::*;

    fn window(demand: u64, found: u64, inserted: u64, evicted: u64) -> Window {
        Window {
            demand,
            found,
            inserted,
            evicted,
        }
    }

    #[test]
    fn the_admitted_fraction_shrinks_only_when_the_cache_thrashes() {
        // Few hits and most insertions evicted: shrink, down to the floor.
        let thrash = window(100, 10, 90, 80);
        assert_eq!(next_fraction(ADMIT_ALL, thrash), ADMIT_ALL / 4 * 3);
        assert_eq!(next_fraction(ADMIT_MIN, thrash), ADMIT_MIN);
        // Evicting while mostly hitting is the cache working: no change.
        assert_eq!(next_fraction(ADMIT_ALL, window(100, 80, 20, 20)), ADMIT_ALL);
        // Missing without evicting (a cold fill): grow.
        assert_eq!(
            next_fraction(ADMIT_ALL / 2, window(100, 0, 100, 0)),
            ADMIT_ALL / 2 * 5 / 4
        );
        // Nothing inserted and nothing evicted (all bypassed): grow too.
        assert_eq!(
            next_fraction(ADMIT_ALL / 2, window(100, 0, 0, 0)),
            ADMIT_ALL / 2 * 5 / 4
        );
        assert_eq!(next_fraction(ADMIT_ALL, window(100, 100, 0, 0)), ADMIT_ALL);
    }

    #[test]
    fn admission_picks_the_same_row_groups_every_time() {
        let a = Admission::new(400);
        assert!((0..100).all(|rg| a.admits("k", 7, rg)));
        // Windows of demand (100 bytes each) that missed and evicted what
        // they inserted shrink the fraction step by step.
        for _ in 0..3 {
            a.inserted(100);
            a.evicted(100);
            a.demanded(0, 100);
        }
        let fraction = a.fraction.load(Ordering::Relaxed);
        assert!(fraction < ADMIT_ALL / 2, "{fraction}");
        let first: Vec<bool> = (0..1000).map(|rg| a.admits("k", 7, rg)).collect();
        let second: Vec<bool> = (0..1000).map(|rg| a.admits("k", 7, rg)).collect();
        assert_eq!(first, second);
        let admitted = first.iter().filter(|x| **x).count();
        assert!((200..=600).contains(&admitted), "{admitted} of 1000");
        // Windows without eviction bring it back to everything.
        for _ in 0..20 {
            a.demanded(100, 0);
        }
        assert_eq!(a.fraction.load(Ordering::Relaxed), ADMIT_ALL);
    }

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
        assert!(covers(&StorageConfig::new().with_prop("s3.session-token", "t")).is_none());
        assert!(covers(&StorageConfig::new().with_prop(COVERS_PROP, "file:///lake")).is_none());
        let orders = covers(&table("s3://lake/wh/sales/orders/")).unwrap();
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
            covers(&table("s3://lake/wh/sales/orders").with_prop("s3.session-token", "u")).unwrap();
        assert_eq!(refreshed.key(file), orders.key(file));
        // Another store holding the same bucket name keeps its own entries.
        let other_store = covers(
            &table("s3://lake/wh/sales/orders").with_prop("s3.endpoint", "http://other:9000"),
        )
        .unwrap();
        assert_ne!(other_store.key(file), orders.key(file));
    }

    #[tokio::test]
    async fn ranges_are_served_from_whole_blocks_and_fetch_only_missing_runs() {
        use std::sync::Mutex;
        let size = 3 * DATA_BLOCK_BYTES + 10;
        let file: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let fetched: Mutex<Vec<std::ops::Range<u64>>> = Mutex::new(Vec::new());
        let fetch = |r: std::ops::Range<u64>| {
            fetched.lock().unwrap().push(r.clone());
            let bytes = Bytes::copy_from_slice(&file[r.start as usize..r.end as usize]);
            async move { Ok(bytes) }
        };
        let path = "s3://lake/t/data/blocks-test.parquet";
        let key: Arc<str> = Arc::from(format!("store\n{path}").as_str());
        note_data_file(path, size);
        let want = |r: std::ops::Range<u64>| &file[r.start as usize..r.end as usize];
        let b = DATA_BLOCK_BYTES;

        // Inside block 1: one whole block fetched.
        let r = b + 5..b + 100;
        let (bytes, st) = read_blocks(&key, path, size, r.clone(), fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[..], want(r));
        assert_eq!(
            st,
            BlockRead {
                disk_hits: 0,
                hits: 0,
                misses: 1,
                fetched: b
            }
        );
        // Across blocks 0..=3: block 1 is kept; 0 and 2..=3 are two runs,
        // the last one cut at the file's end.
        let r = 10..size;
        let (bytes, st) = read_blocks(&key, path, size, r.clone(), fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[..], want(r));
        assert_eq!(
            st,
            BlockRead {
                disk_hits: 0,
                hits: 1,
                misses: 3,
                fetched: 3 * b + 10 - b
            }
        );
        assert_eq!(
            fetched.lock().unwrap()[1..].to_vec(),
            vec![0..b, 2 * b..size]
        );
        // Everything again: no fetch.
        let r = b - 1..2 * b + 1;
        let (bytes, st) = read_blocks(&key, path, size, r.clone(), fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&bytes[..], want(r));
        assert_eq!(
            st,
            BlockRead {
                disk_hits: 0,
                hits: 3,
                misses: 0,
                fetched: 0
            }
        );
        assert_eq!(fetched.lock().unwrap().len(), 3);
        // Past the recorded size, or another size: not served from these blocks.
        assert!(
            read_blocks(&key, path, size, size - 1..size + 1, fetch)
                .await
                .is_none()
        );
        let (_, st) = read_blocks(&key, path, size + 1, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.misses, 1);
        // A store that returns fewer bytes than the manifest says fails the read.
        let short = |_r: std::ops::Range<u64>| async { Ok(Bytes::from_static(b"x")) };
        let other: Arc<str> = Arc::from("store\ns3://lake/t/data/short.parquet");
        assert!(
            read_blocks(&other, "s3://lake/t/data/short.parquet", size, 0..10, short)
                .await
                .unwrap()
                .is_err()
        );
    }

    #[test]
    fn the_data_cache_serves_only_noted_files_its_storage_covers() {
        let covers = covers(&table("s3://lake/wh/sales/orders")).unwrap();
        let file = "s3://lake/wh/sales/orders/data/a.parquet";
        assert!(data_file(&covers, file).is_none(), "not noted by a scan");
        note_data_file(file, 42);
        let (key, size) = data_file(&covers, file).unwrap();
        assert_eq!(
            (&*key, size),
            (
                "http://store:9000 us-east-1\ns3://lake/wh/sales/orders/data/a.parquet",
                42
            )
        );
        let other = "s3://lake/wh/sales/customers/data/a.parquet";
        note_data_file(other, 42);
        assert!(data_file(&covers, other).is_none(), "another table");
    }

    /// The decoded cache keeps a column chunk only for a file a scan noted,
    /// at that size, under what the storage covers, and not while a scan
    /// feeding a write reads it; a new size or an evicted location drops it.
    #[test]
    fn decoded_chunks_follow_the_block_cache_rules() {
        use datafusion::arrow::array::Int64Array;
        let lines = covers(&table("s3://lake/wh/sales/lines")).unwrap();
        let file = "s3://lake/wh/sales/lines/data/a.parquet";
        let chunk: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        assert!(decoded_cache_on(), "on by default");
        assert!(decoded_file(&lines, file).is_none(), "not noted by a scan");
        note_data_file(file, 100);
        let (k, size) = decoded_file(&lines, file).unwrap();
        let key = (k.clone(), size, 0, 2);
        decoded_put(file, key.clone(), chunk.clone());
        decoded().unwrap().run_pending_tasks();
        assert_eq!(decoded_get(&key).unwrap().len(), 3);
        assert!(
            decoded_file(&covers(&table("s3://lake/wh/sales/other")).unwrap(), file).is_none(),
            "another table's credential"
        );

        // A scan feeding a write adds nothing.
        let writing = reading_for_write([file]);
        let other = (k.clone(), size, 1, 2);
        decoded_put(file, other.clone(), chunk.clone());
        assert!(decoded_get(&other).is_none());
        drop(writing);

        // Another size drops what was kept, and a key at the old size is not
        // kept again.
        note_data_file(file, 101);
        decoded().unwrap().run_pending_tasks();
        assert!(decoded_get(&key).is_none());
        decoded_put(file, key.clone(), chunk.clone());
        assert!(decoded_get(&key).is_none());

        // Evicting the table's location drops its chunks.
        let (k, size) = decoded_file(&lines, file).unwrap();
        let key = (k, size, 0, 0);
        decoded_put(file, key.clone(), chunk);
        assert!(decoded_get(&key).is_some());
        evict_location("s3://lake/wh/sales/lines");
        decoded().unwrap().run_pending_tasks();
        assert!(decoded_get(&key).is_none());
        assert!(decoded_file(&lines, file).is_none());
    }

    #[test]
    fn the_decoded_cache_takes_its_share_of_the_data_cache() {
        let b = CacheBudget::for_memory(Some(512 << 20), None);
        let d = b.with_decoded(None);
        assert_eq!((d.data, d.decoded), (128 << 20, 384 << 20));
        assert_eq!(d.total(), b.total());
        let off = b.with_decoded(Some(0));
        assert_eq!((off.data, off.decoded), (512 << 20, 0));
        let all = b.with_decoded(Some(1 << 40));
        assert_eq!((all.data, all.decoded), (0, 512 << 20));
    }

    #[tokio::test]
    async fn a_scan_feeding_a_write_is_served_blocks_but_adds_none() {
        let path = "s3://lake/t/data/written.parquet";
        let key: Arc<str> = Arc::from(format!("store\n{path}").as_str());
        let size = 2 * DATA_BLOCK_BYTES;
        note_data_file(path, size);
        let fetch = |r: std::ops::Range<u64>| async move {
            Ok(Bytes::from(vec![7u8; (r.end - r.start) as usize]))
        };
        {
            let _writing = reading_for_write([path]);
            let (_, st) = read_blocks(&key, path, size, 0..10, fetch)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(st.misses, 1);
            let (_, st) = read_blocks(&key, path, size, 0..10, fetch)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(st.misses, 1, "a write's read adds no block");
        }
        // A query's read fills; a write's read is then served from it.
        let (_, st) = read_blocks(&key, path, size, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.misses, 1);
        let _writing = reading_for_write([path]);
        let (_, st) = read_blocks(&key, path, size, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((st.hits, st.misses), (1, 0));
    }

    #[tokio::test]
    async fn evicting_a_location_drops_its_files_from_every_tier() {
        let a = scope(&StorageConfig::new().with_prop("s3.session-token", "evict"));
        let table = "s3://lake/wh/evict/orders";
        let manifest = format!("{table}/metadata/m1.avro");
        let data_path = format!("{table}/data/a.parquet");
        let sibling = "s3://lake/wh/evict/orders_old/metadata/m1.avro";
        metadata_put(a, &manifest, Bytes::from_static(b"m"));
        metadata_put(a, sibling, Bytes::from_static(b"s"));
        footer_put((a, data_path.clone(), 0, 4), Bytes::from_static(b"PAR1"));
        let key: Arc<str> = Arc::from(format!("store\n{data_path}").as_str());
        note_data_file(&data_path, 10);
        let fetch = |_r: std::ops::Range<u64>| async { Ok(Bytes::from_static(b"0123456789")) };
        let (_, st) = read_blocks(&key, &data_path, 10, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.misses, 1);
        let (_, st) = read_blocks(&key, &data_path, 10, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.hits, 1);

        assert_eq!(evict_location(&format!("{table}/")), 2);
        assert!(metadata_get(a, &manifest).is_none());
        assert!(footer_get(&(a, data_path.clone(), 0, 4)).is_none());
        let (_, st) = read_blocks(&key, &data_path, 10, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((st.hits, st.misses), (0, 1), "its blocks are gone");
        // Not noted any more: nothing is added until a scan notes it again.
        let (_, st) = read_blocks(&key, &data_path, 10, 0..10, fetch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(st.hits, 0);
        // A sibling sharing a name prefix stays.
        assert!(metadata_get(a, sibling).is_some());
        evict_file(sibling);
        assert!(metadata_get(a, sibling).is_none());
    }

    #[test]
    fn a_sealed_entry_opens_only_under_its_own_key_and_age() {
        let cipher = Aes256Gcm::new(&parse_key(&"ab".repeat(32)).unwrap());
        let other = Aes256Gcm::new(&parse_key(&"cd".repeat(32)).unwrap());
        let key = "store\ns3://lake/t/metadata/v1.metadata.json";
        let sealed = seal(&cipher, key, 1_000, b"{\"min\": 42}").unwrap();
        // Not stored in the clear.
        assert!(!sealed.windows(4).any(|w| w == b"\"min"));
        assert_eq!(
            served(&cipher, key, &sealed, 1_000 + 3600, 86_400).unwrap(),
            Bytes::from_static(b"{\"min\": 42}")
        );
        // Too old, under another cache key (moved to another file), under
        // another process's key, altered or cut short: never served.
        assert!(served(&cipher, key, &sealed, 1_000 + 86_401, 86_400).is_none());
        assert!(served(&cipher, "store\ns3://lake/u/m.json", &sealed, 1_000, 86_400).is_none());
        assert!(served(&other, key, &sealed, 1_000, 86_400).is_none());
        let mut altered = sealed.to_vec();
        *altered.last_mut().unwrap() ^= 1;
        assert!(served(&cipher, key, &altered, 1_000, 86_400).is_none());
        assert!(served(&cipher, key, &sealed[..5], 1_000, 86_400).is_none());
        // Two seals of the same bytes differ (a nonce each).
        assert_ne!(sealed, seal(&cipher, key, 1_000, b"{\"min\": 42}").unwrap());
        for bad in ["", "ab", &"zz".repeat(32), &"ab".repeat(33)] {
            assert!(parse_key(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn the_caches_are_taken_from_the_queries_memory() {
        // A small pool: each cache a share of it.
        let small = CacheBudget::for_memory(None, Some(1 << 30));
        assert_eq!(small.data, (1 << 30) / 10);
        assert_eq!(small.metadata, (1 << 30) / 8);
        assert_eq!(small.footers, FOOTER_CACHE_BYTES);
        assert_eq!(
            small.reserve_from(1 << 30, "the default pool").unwrap(),
            (1 << 30) - small.total()
        );
        // From 2 GiB (the built-in default pool), the metadata caches are
        // full size; a large one gets the full data cache too.
        let two = CacheBudget::for_memory(None, Some(2 << 30));
        assert_eq!(
            (two.metadata, two.footers),
            (METADATA_CACHE_BYTES, FOOTER_CACHE_BYTES)
        );
        let large = CacheBudget::for_memory(None, Some(64 << 30));
        assert_eq!(
            (large.data, large.metadata),
            (DATA_CACHE_BYTES, METADATA_CACHE_BYTES)
        );
        // A data block disk tier takes a little memory, not its disk.
        assert_eq!(
            small.with_data_disk(8 << 30).total(),
            small.total() + DATA_DISK_MEMORY
        );
        assert_eq!(small.with_data_disk(0).total(), small.total());
        // A data cache set larger than the pool can hold is refused.
        let err = CacheBudget::for_memory(Some(600 << 20), Some(1 << 30))
            .reserve_from(1 << 30, "the default pool")
            .unwrap_err();
        assert!(err.contains("more than half of the default pool"), "{err}");
        // The defaults never take half.
        for m in [16u64 << 20, 64 << 20, 1 << 30, 3 << 30] {
            let b = CacheBudget::for_memory(None, Some(m));
            assert!(b.reserve_from(m, "the pool").is_ok(), "{m}");
        }
    }

    #[tokio::test]
    async fn disk_entries_survive_a_restart_with_a_key_and_one_process_owns_the_directory() {
        let dir =
            std::env::temp_dir().join(format!("lakespace-disk-cache-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let key = "http://store:9000\ns3://lake/t/metadata/v1.metadata.json".to_string();
        let secret = || parse_key(&"5a".repeat(32));
        {
            let tier = open_disk(&dir, secret()).await.unwrap();
            // A second opener of a directory in use is refused, never shares it.
            assert!(open_disk(&dir, secret()).await.is_err());
            let sealed = seal(&tier.cipher, &key, now_secs(), b"v1").unwrap();
            tier.cache.insert(key.clone(), sealed);
            tier.cache.close().await.unwrap();
        }
        // After the first one stopped, the next one with the key finds it.
        {
            let tier = open_disk(&dir, secret()).await.unwrap();
            let entry = tier.cache.get(&key).await.unwrap().unwrap();
            assert_eq!(
                served(&tier.cipher, &key, entry.value(), now_secs(), 60).unwrap(),
                Bytes::from_static(b"v1")
            );
            tier.cache.close().await.unwrap();
        }
        // Without a key, the directory starts empty.
        let tier = open_disk(&dir, None).await.unwrap();
        assert!(tier.cache.get(&key).await.unwrap().is_none());
        tier.cache.close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_data_disk_tier_too_small_for_foyer_is_refused() {
        let err = configure_data_disk(DATA_DISK_MIN_BYTES - 1, None).unwrap_err();
        assert!(err.contains("at least 64 MiB"), "{err}");
    }

    #[tokio::test]
    async fn evicted_blocks_go_to_disk_sealed_and_come_back_until_their_file_is_dropped() {
        let dir =
            std::env::temp_dir().join(format!("lakespace-data-disk-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let tier = DATA_DISK
            .get_or_init(|| async {
                Some(
                    open_tier(
                        &dir,
                        None,
                        DATA_DISK_MIN_BYTES as usize,
                        "lakespace-data-disk-test",
                    )
                    .await
                    .unwrap(),
                )
            })
            .await
            .as_ref()
            .unwrap();
        start_disk_writer(tier);

        let path = "s3://lake/wh/disk/t/data/a.parquet";
        let key: Arc<str> = Arc::from(format!("store\n{path}").as_str());
        let size = 2 * DATA_BLOCK_BYTES + 5;
        let file: Vec<u8> = b"SECRETROW-"
            .iter()
            .copied()
            .cycle()
            .take(size as usize)
            .collect();
        let fetches = std::sync::atomic::AtomicU64::new(0);
        let fetch = |r: std::ops::Range<u64>| {
            fetches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let bytes = Bytes::copy_from_slice(&file[r.start as usize..r.end as usize]);
            async move { Ok(bytes) }
        };
        let read = |r: std::ops::Range<u64>| read_blocks(&key, path, size, r, fetch);
        let disk_key = block_disk_key(&key, size, 0);
        // Evicts block 0 from memory as the memory tier does for room, and
        // waits for the writer.
        let evict_block_0 = || async {
            let block_key = (key.clone(), size, 0);
            let block = data().unwrap().get(&block_key).unwrap();
            data().unwrap().invalidate(&block_key);
            queue_evicted(&block_key, block);
            for _ in 0..500 {
                if tier.cache.contains(&disk_key) {
                    // Its write lands before any later delete of the key.
                    tier.cache.storage().wait().await;
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("the evicted block was not written to disk");
        };

        // foyer deletes from disk in the background: gone once a read misses.
        async fn gone(tier: &DiskTier, key: &str) -> bool {
            for _ in 0..500 {
                if tier.cache.get(key).await.unwrap().is_none() {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        }

        note_data_file(path, size);
        let (_, st) = read(0..10).await.unwrap().unwrap();
        assert_eq!(
            (
                st.misses,
                fetches.load(std::sync::atomic::Ordering::Relaxed)
            ),
            (1, 1)
        );
        evict_block_0().await;
        // Sealed: the block's bytes are not on disk in the clear.
        let raw = tier.cache.get(&disk_key).await.unwrap().unwrap();
        assert!(!raw.value().windows(10).any(|w| w == b"SECRETROW-"));
        // Read back from disk, then from memory again; the store is not asked.
        let (bytes, st) = read(3..13).await.unwrap().unwrap();
        assert_eq!(&bytes[..], &file[3..13]);
        assert_eq!((st.hits, st.disk_hits, st.misses), (1, 1, 0));
        let (_, st) = read(0..10).await.unwrap().unwrap();
        assert_eq!((st.hits, st.disk_hits), (1, 0));
        assert_eq!(fetches.load(std::sync::atomic::Ordering::Relaxed), 1);

        // An altered entry fails its check: a miss, fetched from the store.
        data().unwrap().invalidate(&(key.clone(), size, 0));
        tier.cache
            .insert(disk_key.clone(), Bytes::from(vec![0u8; 64]));
        tier.cache.storage().wait().await;
        let integrity = crate::io_stats::get(Counter::CacheIntegrityMisses);
        let (bytes, st) = read(0..10).await.unwrap().unwrap();
        assert_eq!((&bytes[..], st.disk_hits, st.misses), (&file[0..10], 0, 1));
        assert!(crate::io_stats::get(Counter::CacheIntegrityMisses) > integrity);
        assert!(gone(tier, &disk_key).await, "the altered entry is removed");

        // Another size for the path drops its blocks from disk too.
        evict_block_0().await;
        note_data_file(path, size + 1);
        assert!(gone(tier, &disk_key).await);
        // So does dropping the file (DROP TABLE, expiry, a file delete).
        note_data_file(path, size);
        read(0..10).await.unwrap().unwrap();
        evict_block_0().await;
        evict_file(path);
        assert!(gone(tier, &disk_key).await);
        // A block of a dropped file that was waiting to be written is not.
        let block = Block {
            bytes: Bytes::from_static(b"late"),
            written: now_secs(),
        };
        write_evicted(tier, &(key.clone(), size, 0), &block);
        assert!(gone(tier, &disk_key).await);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

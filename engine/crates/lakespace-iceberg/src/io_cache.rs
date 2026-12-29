//! Process caches of what an Iceberg scan reads again and again.
//!
//! - **Metadata**: table metadata files (`*.metadata.json`), manifest lists
//!   and manifests, whole. Iceberg never rewrites these files: a path names
//!   one content for good.
//! - **Parquet footers**: the footer probe of each data file (the first
//!   range read of an opened file, its tail), and for the DataFusion reader
//!   the decoded footer.
//! - **Parquet data blocks**: aligned 256 KiB blocks of data files a scan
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
//! tier. Snapshot expiry and deletes can evict individual files. Disk
//! entries from before a restart join the index when first read; the others
//! go by age.
//!
//! The memory the caches take is reserved from the queries' memory
//! ([`CacheBudget`]): the gateway's `default` pool and a worker's pool are
//! that much smaller.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{Aead, Generate, Key, KeyInit, Nonce, Payload};
use bytes::Bytes;
use datafusion::arrow::array::ArrayRef;
use datafusion::parquet::file::metadata::ParquetMetaData;
use iceberg::io::StorageConfig;
use moka::sync::Cache;

use crate::io_stats::{Counter, add};

pub(crate) mod footer_fills;

/// Bytes kept of metadata files, manifest lists and manifests, at most.
pub const METADATA_CACHE_BYTES: u64 = 256 * 1024 * 1024;
/// Bytes kept of Parquet footer probes, and of decoded footers, at most.
pub const FOOTER_CACHE_BYTES: u64 = 128 * 1024 * 1024;
/// Bytes of Parquet data blocks kept in memory at most, unless configured,
/// for queries with up to [`DATA_CACHE_GROWS_FROM`] of memory.
pub const DATA_CACHE_BYTES: u64 = 512 * 1024 * 1024;
/// Query memory beyond which the default data cache grows with the memory:
/// it takes half of what is beyond this. A server-sized gateway then
/// keeps a working set of several GiB in memory, as a database keeps its
/// pages, instead of reading it from the object store on every pass.
pub const DATA_CACHE_GROWS_FROM: u64 = 2 << 30;
/// Bytes of one cached data block: blocks are aligned to the file, so any
/// range maps to whole blocks whichever query asked for it.
pub const DATA_BLOCK_BYTES: u64 = 256 * 1024;
/// Seconds an entry is served after it was cached, unless configured.
pub const MAX_AGE_SECS: u64 = 24 * 3600;
/// Bytes kept on disk of metadata files, manifest lists and manifests.
pub const DISK_CACHE_BYTES: usize = 1024 * 1024 * 1024;
/// The smallest data block disk tier: foyer writes 16 MiB blocks.
pub const DATA_DISK_MIN_BYTES: u64 = 64 * 1024 * 1024;
/// foyer's own memory tier in front of a disk tier: sealed entries.
const DISK_MEMORY_BYTES: usize = 8 * 1024 * 1024;
/// Bytes of evicted blocks waiting to be sealed and written, per flusher of
/// the data block disk tier; past it a block is not written (counted), which
/// also bounds the disk's write rate to what the writers and the disk keep
/// up with.
const DATA_DISK_QUEUE_PER_FLUSHER: u64 = 8 * 1024 * 1024;
/// foyer's write unit on disk (its default block size).
const DISK_BLOCK_BYTES: usize = 16 * 1024 * 1024;

/// Memory a data block disk tier of `disk_bytes` takes (0 when off): foyer's
/// memory tier, its submit queue (one block), and per flusher a write
/// buffer (one block) and the evicted blocks waiting to be sealed. 120 MiB
/// from 4 GiB of disk (four flushers), 72 MiB at 1 GiB.
pub fn data_disk_memory(disk_bytes: u64) -> u64 {
    if disk_bytes == 0 {
        return 0;
    }
    let flushers = Tuning::data(usize::try_from(disk_bytes).unwrap_or(usize::MAX)).flushers as u64;
    let block = DISK_BLOCK_BYTES as u64;
    DISK_MEMORY_BYTES as u64 + block + flushers * (block + DATA_DISK_QUEUE_PER_FLUSHER)
}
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
    /// The memory of the data block disk tier ([`data_disk_memory`] when it
    /// is on, else 0); its disk is not memory.
    pub data_disk_memory: u64,
}

impl CacheBudget {
    /// The budget for a process whose queries have `query_memory` bytes:
    /// the data cache is `data_cache_bytes` when set, else the larger of
    /// (the smaller of 512 MiB and a tenth of the memory) and half of the
    /// memory beyond [`DATA_CACHE_GROWS_FROM`]; each metadata cache the
    /// smaller of its size and an eighth (full sizes from 2 GiB). Together
    /// at most 47.5% of the memory. Without a query memory, the full sizes.
    pub fn for_memory(data_cache_bytes: Option<u64>, query_memory: Option<u64>) -> Self {
        let share = |full: u64, part: u64| query_memory.map_or(full, |m| full.min(m / part));
        let grown = query_memory.map_or(0, |m| m.saturating_sub(DATA_CACHE_GROWS_FROM) / 2);
        CacheBudget {
            data: data_cache_bytes.unwrap_or_else(|| share(DATA_CACHE_BYTES, 10).max(grown)),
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
        self.data_disk_memory = data_disk_memory(disk_bytes);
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
    // Registration that admitted this block to memory. Travels through the
    // eviction queue only, never part of a persistent key or sealed value.
    generation: u64,
    bytes: Bytes,
    written: u64,
}

fn weight(key_len: usize, value: usize) -> u32 {
    u32::try_from(key_len + value).unwrap_or(u32::MAX)
}

static METADATA: OnceLock<Cache<MetadataKey, Bytes>> = OnceLock::new();
static FOOTERS: OnceLock<Cache<FooterKey, Bytes>> = OnceLock::new();
static PARQUET_METADATA: OnceLock<Cache<ParquetMetadataKey, Arc<ParquetMetaData>>> =
    OnceLock::new();
static DATA: OnceLock<Option<Cache<BlockKey, Block>>> = OnceLock::new();
static COLUMNS: OnceLock<Option<Cache<DecodedKey, ArrayRef>>> = OnceLock::new();

/// Moka's approximate entry weights. A scrape must not initialize the
/// caches, select default settings or force maintenance on the query path.
/// These weights exclude buffers retained by consumers after eviction.
pub fn cache_weights() -> [(&'static str, u64); 5] {
    [
        ("metadata", METADATA.get().map_or(0, Cache::weighted_size)),
        ("footers", FOOTERS.get().map_or(0, Cache::weighted_size)),
        (
            "decoded_footers",
            PARQUET_METADATA.get().map_or(0, Cache::weighted_size),
        ),
        (
            "data",
            DATA.get()
                .and_then(Option::as_ref)
                .map_or(0, Cache::weighted_size),
        ),
        (
            "decoded",
            COLUMNS
                .get()
                .and_then(Option::as_ref)
                .map_or(0, Cache::weighted_size),
        ),
    ]
}

fn metadata() -> &'static Cache<MetadataKey, Bytes> {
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
    PARQUET_METADATA.get_or_init(|| {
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

/// Captured before opening a Parquet reader. Generations are unique across
/// paths, even after eviction and re-registration at the same size.
#[derive(Clone, Copy)]
pub(crate) struct FooterAccess {
    scope: Scope,
    generation: Option<u64>,
    writing: bool,
}

impl FooterAccess {
    pub(crate) fn new(scope: Scope, path: &str, size: Option<u64>) -> Self {
        let index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
        let held = index
            .get(path)
            .filter(|h| h.size.is_some_and(|n| size.is_none_or(|s| s == n)));
        Self {
            scope,
            generation: held.map(|h| h.generation),
            // A scan feeding a write can still hit existing data blocks.
            writing: held.is_some_and(|h| h.writers != 0),
        }
    }

    pub(crate) fn scope(self) -> Scope {
        self.scope
    }

    // Never recreate an evicted entry. Check and use the generation under
    // the eviction lock, including on hits. No storage I/O runs here.
    fn registered<T>(&self, path: &str, f: impl FnOnce(&mut Held) -> T) -> Option<T> {
        let generation = self.generation?;
        let mut index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
        let held = index.get_mut(path)?;
        (held.generation == generation).then(|| f(held))
    }

    fn current<T>(&self, scope: Scope, path: &str, f: impl FnOnce(&mut Held) -> T) -> Option<T> {
        if self.scope != scope || self.writing {
            return None;
        }
        self.registered(path, |held| (held.writers == 0).then(|| f(held)))?
    }

    pub(crate) fn footer_get(&self, key: &FooterKey) -> Option<Bytes> {
        self.current(key.0, &key.1, |_| footers().get(key))?
    }

    pub(crate) fn footer_put(&self, key: FooterKey, bytes: Bytes) {
        let path = key.1.clone();
        self.current(key.0, &path, |held| {
            push_bounded(&mut held.footers, (key.0, key.2, key.3), |(s, a, b)| {
                footers().invalidate(&(*s, path.clone(), *a, *b))
            });
            footers().insert(key, bytes);
        });
    }

    pub(crate) fn parquet_metadata_get(
        &self,
        key: &ParquetMetadataKey,
    ) -> Option<Arc<ParquetMetaData>> {
        self.current(key.0, &key.1, |_| parquet_metadata().get(key))?
    }

    // The decoded reader uses default metadata options with both indexes
    // skipped. Make the lookup and claim atomic with generation changes.
    pub(crate) fn default_footer(
        &self,
        key: &ParquetMetadataKey,
        hint: Option<usize>,
    ) -> Option<footer_fills::Turn> {
        self.current(key.0, &key.1, |held| {
            parquet_metadata()
                .get(key)
                .map(footer_fills::Turn::Hit)
                .or_else(|| footer_fills::claim(key.0, held.generation, hint))
        })?
    }

    pub(crate) fn parquet_metadata_put(
        &self,
        key: ParquetMetadataKey,
        metadata: Arc<ParquetMetaData>,
    ) {
        let path = key.1.clone();
        self.current(key.0, &path, |held| {
            push_bounded(&mut held.decoded, (key.0, key.2, key.3), |(s, a, b)| {
                parquet_metadata().invalidate(&(*s, path.clone(), *a, *b))
            });
            parquet_metadata().insert(key, metadata);
        });
    }
}

// ── the index of what the caches hold, by file ─────────────────────────

/// What the caches hold of one file.
struct Held {
    generation: u64,
    since: Instant,
    /// The data file's size as its manifest records it; blocks are kept only
    /// at this size.
    size: Option<u64>,
    /// Scans feeding a write that read the file now: while there are any,
    /// its blocks are served but not added.
    writers: u32,
    /// Shared by overlapping writer guards on this index entry. Unlike
    /// the content generation, it survives manifest size registration.
    writer_registration: Option<Arc<()>>,
    metadata: Vec<Scope>,
    footers: Vec<(Scope, u64, u64)>,
    decoded: Vec<(Scope, bool, bool)>,
    /// Disk keys and block key prefixes ([`Covers::key`]).
    stores: Vec<Arc<str>>,
}

/// Shard by full path so an eviction and a registration of the same
/// file stay serialized, without blocking every unrelated table. Never
/// take more than one shard at a time, even for a location or a write.
const SHARDS: usize = 64;
const INDEX_FILES: usize = 200_000 / SHARDS;
/// Credentials, footer ranges or stores listed per file at most.
const PER_FILE: usize = 32;

type Shard = Mutex<BTreeMap<String, Held>>;

fn shards() -> &'static [Shard; SHARDS] {
    static INDEX: OnceLock<[Shard; SHARDS]> = OnceLock::new();
    INDEX.get_or_init(|| std::array::from_fn(|_| Mutex::new(BTreeMap::new())))
}

fn index(path: &str) -> &'static Shard {
    static HASH: OnceLock<RandomState> = OnceLock::new();
    &shards()[HASH.get_or_init(RandomState::new).hash_one(path) as usize % SHARDS]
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
    let mut index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
    if !index.contains_key(path) && index.len() >= INDEX_FILES {
        prune(&mut index);
    }
    let held = index.entry(path.to_string()).or_insert_with(|| Held {
        generation: 0,
        since: Instant::now(),
        size: None,
        writers: 0,
        writer_registration: None,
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
/// the file's size, the row group, the column index and the file generation.
pub(crate) type DecodedKey = (Arc<str>, u64, u32, u32, u64);

fn decoded() -> Option<&'static Cache<DecodedKey, ArrayRef>> {
    COLUMNS
        .get_or_init(|| {
            let limit = settings().budget.decoded;
            (limit > 0).then(|| {
                Cache::builder()
                    .name("lakespace-parquet-decoded")
                    .max_capacity(limit)
                    // TinyLFU (moka's default), not least recently used: a
                    // statement that reads more chunks than the cache holds
                    // evicts each chunk before its next pass reads it again
                    // under LRU, so its warm passes hit nothing (SSB SF5 with
                    // 512 MiB: 948 misses, 0 hits, slower than no cache).
                    // TinyLFU keeps the chunks read most often instead.
                    .time_to_live(settings().max_age)
                    .weigher(|k: &DecodedKey, v: &ArrayRef| {
                        weight(k.0.len(), v.get_array_memory_size())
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
pub(crate) fn decoded_file(covers: &Covers, path: &str) -> Option<(Arc<str>, u64, u64)> {
    decoded()?;
    let index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
    let held = index.get(path)?;
    Some((Arc::from(covers.key(path)?), held.size?, held.generation))
}

pub(crate) fn decoded_get(key: &DecodedKey) -> Option<ArrayRef> {
    decoded()?.get(key)
}

/// A coordination recheck must not train the admission policy on a second miss.
pub(crate) fn decoded_recheck(key: &DecodedKey) -> Option<ArrayRef> {
    let cache = decoded()?;
    if cache.contains_key(key) {
        cache.get(key)
    } else {
        None
    }
}

/// Keeps a decoded column chunk of `path`, unless the file's noted size has
/// changed or a scan feeding a write reads it now.
pub(crate) fn decoded_put(path: &str, key: DecodedKey, array: ArrayRef) {
    let Some(cache) = decoded() else {
        return;
    };
    with_held(path, |held| {
        if held.size == Some(key.1) && held.generation == key.4 && held.writers == 0 {
            push_bounded(&mut held.stores, key.0.clone(), |k| drop_blocks(k, key.1));
            cache.insert(key, array);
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

fn forget_footers(path: &str, held: &Held) {
    for (s, a, b) in &held.footers {
        footers().invalidate(&(*s, path.to_string(), *a, *b));
    }
    for (s, a, b) in &held.decoded {
        parquet_metadata().invalidate(&(*s, path.to_string(), *a, *b));
    }
}

/// Drops every cache entry of `path` listed in `held`.
fn forget(path: &str, held: &Held) {
    for s in &held.metadata {
        metadata().invalidate(&(*s, path.to_string()));
    }
    forget_footers(path, held);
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

/// Paths registered in this process below a table or folder. The
/// caller must still use the normal generation checks to access data.
pub fn indexed_paths(location: &str) -> Vec<String> {
    let prefix = format!("{}/", location.trim_end_matches('/'));
    let mut paths = Vec::new();
    for shard in shards() {
        let entries = shard.lock().unwrap_or_else(PoisonError::into_inner);
        paths.extend(
            entries
                .range(prefix.clone()..)
                .take_while(|(p, _)| p.starts_with(&prefix))
                .map(|(p, _)| p.clone()),
        );
    }
    paths
}

/// Drop the entries registered under this location, in every tier.
pub fn evict_location(location: &str) -> usize {
    let paths = indexed_paths(location);
    for path in &paths {
        evict_file(path);
    }
    paths.len()
}

/// Drops every cached entry of one file.
pub fn evict_file(path: &str) {
    let mut index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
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
    tuning: Tuning,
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
        Tuning::metadata(),
    )
    .await
}

/// How many writers and buffers foyer gives a disk tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Tuning {
    /// Blocks written at once.
    flushers: usize,
    /// Blocks reclaimed (emptied for reuse) at once.
    reclaimers: usize,
    /// Threads of the tier's own runtime, which runs foyer's disk I/O.
    threads: usize,
}

impl Tuning {
    /// The metadata tier: small entries, written when read, at the rate of
    /// table planning.
    fn metadata() -> Self {
        Tuning {
            flushers: 1,
            reclaimers: 1,
            threads: 2,
        }
    }

    /// The data block tier, which takes every block the memory tier evicts:
    /// up to four flushers and two reclaimers as RisingWave's file cache,
    /// fewer on a small tier, whose few 16 MiB blocks must not all be
    /// buffers (foyer wants many more blocks than flushers and clean
    /// blocks).
    fn data(capacity: usize) -> Self {
        let blocks = capacity / DISK_BLOCK_BYTES;
        Tuning {
            flushers: (blocks / 32).clamp(1, 4),
            reclaimers: (blocks / 64).clamp(1, 2),
            threads: 4,
        }
    }
}

/// Opens a disk tier of `capacity` bytes in `dir`, locked while it is open.
/// With no `key`, a random one, and the directory's earlier entries are
/// removed first. Only sealed entries are ever inserted.
async fn open_tier(
    dir: &std::path::Path,
    key: Option<Key<Aes256Gcm>>,
    capacity: usize,
    name: &'static str,
    tuning: Tuning,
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
        .worker_threads(tuning.threads)
        .thread_name(name)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let cache = HybridCacheBuilder::new()
        .with_name(name)
        // Written to disk when read, so a restart finds it.
        .with_policy(HybridCachePolicy::WriteOnInsertion)
        .memory(DISK_MEMORY_BYTES)
        .with_weighter(|k: &String, v: &Bytes| k.len() + v.len())
        .storage()
        .with_engine_config(
            BlockEngineConfig::new(device)
                .with_block_size(DISK_BLOCK_BYTES)
                .with_flushers(tuning.flushers)
                .with_reclaimers(tuning.reclaimers)
                .with_clean_block_threshold(tuning.reclaimers)
                // 16 MiB of write buffer per flusher, so one buffer holds a
                // whole block; the submit queue in front of them 16 MiB.
                .with_buffer_pool_size(tuning.flushers * DISK_BLOCK_BYTES)
                .with_submit_queue_size_threshold(DISK_BLOCK_BYTES),
        )
        .with_recover_mode(RecoverMode::Quiet)
        .with_spawner(runtime.into())
        .build()
        .await
        .map_err(|e| e.to_string())?;
    Ok(DiskTier {
        cache,
        cipher: Aes256Gcm::new(&key),
        tuning,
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
/// Blocks the memory tier evicted, on their way to the disk tier's writers.
static EVICTED: OnceLock<std::sync::mpsc::Sender<(BlockKey, Block)>> = OnceLock::new();
/// Bytes of the blocks queued for the writers or being written now.
static QUEUED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// The most [`QUEUED`] may reach: [`DATA_DISK_QUEUE_PER_FLUSHER`] per flusher.
static QUEUE_LIMIT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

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
                    open_tier(
                        dir,
                        key,
                        capacity,
                        "lakespace-parquet-data-disk",
                        Tuning::data(capacity),
                    )
                    .await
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

/// Threads that seal evicted blocks and hand them to foyer: half the CPUs,
/// one to four. Sealing (AES-256-GCM) is the CPU part of a disk write; one
/// thread kept up with a few blocks of a scan and skipped the rest.
fn disk_writers() -> usize {
    std::thread::available_parallelism().map_or(1, |n| (n.get() / 2).clamp(1, 4))
}

/// Starts, once, the threads that write evicted blocks to `tier`.
fn start_disk_writer(tier: &'static DiskTier) {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        QUEUE_LIMIT.store(
            tier.tuning.flushers as u64 * DATA_DISK_QUEUE_PER_FLUSHER,
            std::sync::atomic::Ordering::Relaxed,
        );
        let (send, receive) = std::sync::mpsc::channel::<(BlockKey, Block)>();
        let receive = Arc::new(Mutex::new(receive));
        let mut started = 0;
        for n in 0..disk_writers() {
            let receive = receive.clone();
            let spawned = std::thread::Builder::new()
                .name(format!("lakespace-data-disk-writer-{n}"))
                .spawn(move || {
                    loop {
                        let next = receive
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .recv();
                        let Ok((key, block)) = next else { break };
                        write_evicted(tier, &key, &block);
                        QUEUED.fetch_sub(
                            block.bytes.len() as u64,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                    }
                });
            started += usize::from(spawned.is_ok());
        }
        if started > 0 {
            let _ = EVICTED.set(send);
        }
    });
}

/// A block the memory tier evicted for room, to be written to disk if there
/// is a disk tier and room in its queue ([`DATA_DISK_QUEUE_PER_FLUSHER`]);
/// otherwise it is not kept. Runs in moka's eviction, so it only queues.
fn queue_evicted(key: &BlockKey, block: Block) {
    use std::sync::atomic::Ordering::Relaxed;
    let Some(send) = EVICTED.get() else { return };
    let len = block.bytes.len() as u64;
    if QUEUED.fetch_add(len, Relaxed) + len > QUEUE_LIMIT.load(Relaxed) {
        QUEUED.fetch_sub(len, Relaxed);
        add(Counter::DataDiskSkipped, 1);
        return;
    }
    if send.send((key.clone(), block)).is_err() {
        QUEUED.fetch_sub(len, Relaxed);
        add(Counter::DataDiskSkipped, 1);
    }
}

/// The disk tier's key of block `n` of a file of `size` bytes.
fn block_disk_key(key: &Arc<str>, size: u64, n: u64) -> String {
    // Block numbers refer to different offsets after a block size change.
    format!("block-{DATA_BLOCK_BYTES}\n{key}\n{size}\n{n}")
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
    let listed = |held: &Held| {
        held.generation == block.generation
            && held.size == Some(*size)
            && held.writers == 0
            && held.stores.contains(prefix)
    };
    let wanted = {
        let index = index(key_path(prefix))
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        index.get(key_path(prefix)).is_some_and(listed)
    };
    if !wanted || tier.cache.contains(&disk_key) {
        return;
    }
    let Some(sealed) = seal(&tier.cipher, &disk_key, block.written, &block.bytes) else {
        return;
    };
    // Sealing may race eviction. Recheck under the same lock as removal
    // through Foyer's synchronous insert and enqueue, without awaiting I/O.
    let index = index(key_path(prefix))
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if index.get(key_path(prefix)).is_some_and(listed) {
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
/// footer, block and decoded caches serve only files a scan noted, at that size: a
/// path read again with another size drops what they had of it.
pub fn note_data_file(path: &str, size: u64) {
    if size == 0 {
        return;
    }
    with_held(path, |held| {
        if held.size != Some(size) {
            forget_footers(path, held);
            held.footers.clear();
            held.decoded.clear();
            if let Some(old) = held.size {
                for key in &held.stores {
                    drop_blocks(key, old);
                }
            }
            use std::sync::atomic::{AtomicU64, Ordering};
            static NEXT: AtomicU64 = AtomicU64::new(1);
            held.generation = NEXT.fetch_add(1, Ordering::Relaxed);
            held.size = Some(size);
        }
    });
}

/// Files a scan feeding a write reads: while it is held, their blocks are
/// served but no block is added.
#[derive(Debug)]
pub struct WriteReads {
    registrations: Vec<(String, Arc<()>)>,
}

/// Marks `paths` as read by a scan feeding a write until the result drops.
pub fn reading_for_write<'a>(paths: impl IntoIterator<Item = &'a str>) -> WriteReads {
    let mut guard = WriteReads {
        registrations: Vec::new(),
    };
    for path in paths {
        if let Some(registration) = with_held(path, |held| {
            held.writers += 1;
            held.writer_registration
                .get_or_insert_with(|| Arc::new(()))
                .clone()
        }) {
            guard.registrations.push((path.to_owned(), registration));
        }
    }
    guard
}

impl Drop for WriteReads {
    fn drop(&mut self) {
        for (path, registration) in &self.registrations {
            let mut index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
            // Eviction may have replaced this path while the scan was running.
            if let Some(held) = index.get_mut(path)
                && let Some(current) = &held.writer_registration
                && Arc::ptr_eq(current, registration)
            {
                held.writers -= 1;
                if held.writers == 0 {
                    held.writer_registration = None;
                }
            }
        }
    }
}

/// The block cache's key prefix and the file's size for `path`, when the
/// cache is on, a scan noted the file, and `covers` allows it.
pub(crate) fn data_file(covers: &Covers, path: &str) -> Option<(Arc<str>, u64)> {
    data()?;
    let size = {
        let index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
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

const COLD_RUN_BYTES: u64 = 8 * 1024 * 1024;

/// Reads `range` of `path`, a file of `size` bytes, through the block cache:
/// cached blocks come from memory, then from the disk tier (and are kept in
/// memory again), adjacent misses share a fetch of up to 8 MiB of whole
/// blocks, which are then kept unless a scan feeding a write reads the file
/// or its noted size changed. `None` when the range is not within the
/// file's recorded size; the caller then reads the store directly.
pub(crate) async fn read_blocks<F, Fut>(
    access: FooterAccess,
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
    // A stale reader still fetches and validates the same aligned runs, but
    // cannot see the replacement's blocks or publish into its registration.
    let mut blocks = vec![None; (last - first + 1) as usize];
    let registered = access.registered(path, |held| {
        if held.size != Some(size) {
            return false;
        }
        for (n, slot) in (first..=last).zip(&mut blocks) {
            *slot = cache.get(&(key.clone(), size, n)).and_then(fresh);
        }
        true
    }) == Some(true);
    let mut stats = BlockRead::default();
    // Blocks to keep in memory: read from disk, or fetched from the store.
    let mut fetched = Vec::new();
    if registered
        && blocks.iter().any(Option::is_none)
        && let Some(tier) = data_disk().await
    {
        // Every block missing from memory is looked for on disk at once:
        // one by one, a range of 32 blocks waited for 32 disk reads in turn.
        let missing: Vec<(usize, String)> = blocks
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.is_none())
            .map(|(i, _)| (i, block_disk_key(key, size, first + i as u64)))
            .collect();
        let entries =
            futures::future::join_all(missing.iter().map(|(_, k)| tier.cache.get(k))).await;
        // A file dropped while the reads ran is served none of them.
        if access.registered(path, |_| ()).is_some() {
            for ((i, disk_key), entry) in missing.iter().zip(entries) {
                let Ok(Some(entry)) = entry else { continue };
                let n = first + *i as u64;
                match served_at(&tier.cipher, disk_key, entry.value(), now, max_age) {
                    Some((written, bytes)) if bytes.len() as u64 == b.min(size - n * b) => {
                        stats.disk_hits += 1;
                        fetched.push((n, bytes.clone(), written));
                        blocks[*i] = Some(bytes);
                    }
                    _ => tier.cache.remove(disk_key),
                }
            }
        }
    }
    stats.hits = blocks.iter().filter(|x| x.is_some()).count() as u64;
    if stats.hits < blocks.len() as u64 {
        use futures::StreamExt;
        let mut i = 0;
        let mut runs = Vec::new();
        while i < blocks.len() {
            if blocks[i].is_some() {
                i += 1;
                continue;
            }
            let start = i;
            while i < blocks.len()
                && blocks[i].is_none()
                && i - start < (COLD_RUN_BYTES / DATA_BLOCK_BYTES) as usize
            {
                i += 1;
            }
            runs.push((start, i - 1));
        }
        // Prefetch one requested run. Dropping the scan drops both futures.
        let mut reads = futures::stream::iter(runs)
            .map(|(i, j)| {
                let from = (first + i as u64) * b;
                let to = (first + j as u64 + 1).saturating_mul(b).min(size);
                let pending = fetch(from..to);
                async move { (i, j, from, to, pending.await) }
            })
            .buffered(2);
        while let Some((i, j, from, to, result)) = reads.next().await {
            let bytes = match result {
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
                fetched.push((first + i as u64 + k as u64, block.clone(), now));
                *slot = Some(block);
            }
        }
    }
    if registered && !access.writing && !fetched.is_empty() {
        access.registered(path, |held| {
            if held.size == Some(size) && held.writers == 0 {
                push_bounded(&mut held.stores, key.clone(), |k| drop_blocks(k, size));
                for (n, bytes, written) in fetched {
                    let block = Block {
                        generation: held.generation,
                        bytes,
                        written,
                    };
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

// ── refill after a rewrite (RisingWave's cache refill) ────────────────

/// Blocks read from the store in one request when refilling: 64 blocks of
/// 256 KiB, as RisingWave's refill unit (64 consecutive blocks).
pub const REFILL_UNIT_BLOCKS: u64 = 64;

/// Whether the files a rewrite replaced were mostly cached here: at least
/// half of them (RisingWave's refill threshold) have data blocks or decoded
/// chunks in this process's caches. A table nobody reads lately is not
/// refilled.
pub fn replaced_were_cached<'a>(replaced: impl IntoIterator<Item = &'a str>) -> bool {
    let (mut all, mut cached) = (0usize, 0usize);
    for path in replaced {
        let index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
        all += 1;
        if index
            .get(path)
            .is_some_and(|held| held.size.is_some() && !held.stores.is_empty())
        {
            cached += 1;
        }
    }
    all > 0 && cached * 2 >= all
}

/// Puts the blocks of `added`, data files a rewrite just committed (path and
/// size), on the data block disk tier, never in memory, so the first scans
/// after a compaction read them from local disk instead of the store, as
/// RisingWave refills its file cache after compaction. Reads go to the store
/// in [`REFILL_UNIT_BLOCKS`] runs through `io`, which must be the table's
/// storage: its credential's location decides which files may be refilled,
/// as for every disk entry. The files are noted at their size, so DROP
/// TABLE, expiry and file deletes drop the refilled blocks like any other.
/// Nothing happens without a disk tier or a covered location; any read
/// error stops that file's refill and is not an error of the rewrite.
/// Returns the blocks written.
pub async fn refill(io: &iceberg::io::FileIO, added: &[(String, u64)]) -> u64 {
    let Some(tier) = data_disk().await else {
        return 0;
    };
    let Some(covers) = covers(io.config()) else {
        return 0;
    };
    let mut written = 0;
    for (path, size) in added {
        let size = *size;
        let Some(prefix) = covers.key(path) else {
            continue;
        };
        let prefix: Arc<str> = Arc::from(prefix.as_str());
        // Opened before the file is noted, so its reads go to the store and
        // add nothing to the memory tiers.
        let Ok(reader) = async { io.new_input(path)?.reader().await }.await else {
            continue;
        };
        note_data_file(path, size);
        let Some(generation) = with_held(path, |held| {
            push_bounded(&mut held.stores, prefix.clone(), |k| drop_blocks(k, size));
            held.generation
        }) else {
            continue;
        };
        let unit = REFILL_UNIT_BLOCKS * DATA_BLOCK_BYTES;
        let mut from = 0;
        while from < size {
            let to = (from + unit).min(size);
            let bytes = match reader.read(from..to).await {
                Ok(bytes) if bytes.len() as u64 == to - from => bytes,
                _ => break,
            };
            let first = from / DATA_BLOCK_BYTES;
            let key_prefix = prefix.clone();
            let sealed = tokio::task::spawn_blocking(move || {
                let now = now_secs();
                bytes
                    .chunks(DATA_BLOCK_BYTES as usize)
                    .enumerate()
                    .filter_map(|(i, block)| {
                        let key = block_disk_key(&key_prefix, size, first + i as u64);
                        let sealed = seal(&tier.cipher, &key, now, block)?;
                        Some((key, sealed))
                    })
                    .collect::<Vec<_>>()
            })
            .await
            .unwrap_or_default();
            // Inserted under the index lock, as an evicted block is, only
            // while the file is still listed at this size and generation.
            let index = index(path).lock().unwrap_or_else(PoisonError::into_inner);
            let listed = index.get(path.as_str()).is_some_and(|held| {
                held.generation == generation
                    && held.size == Some(size)
                    && held.stores.contains(&prefix)
            });
            if !listed {
                break;
            }
            for (key, sealed) in sealed {
                if !tier.cache.contains(&key) {
                    tier.cache.insert(key, sealed);
                    written += 1;
                }
            }
            drop(index);
            from = to;
        }
    }
    add(Counter::DataDiskRefilled, written);
    written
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

    // Each standalone block read models a newly opened file.
    async fn read_blocks<F, Fut>(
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
        let access = FooterAccess::new(scope(&StorageConfig::new()), path, Some(size));
        super::read_blocks(access, key, path, size, range, fetch).await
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
        note_data_file(&key.1, 20);
        let access = FooterAccess::new(a, &key.1, Some(20));
        access.footer_put(key.clone(), Bytes::from_static(b"PAR1"));
        assert_eq!(
            access.footer_get(&key).unwrap(),
            Bytes::from_static(b"PAR1")
        );
        assert!(access.footer_get(&(a, key.1.clone(), 0, 20)).is_none());
        assert!(access.footer_get(&(b, key.1.clone(), 10, 20)).is_none());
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
    async fn cold_runs_are_bounded_and_prefetched_in_order() {
        let path = "s3://lake/t/data/cold-runs.parquet";
        let key: Arc<str> = Arc::from(format!("store\n{path}"));
        let size = COLD_RUN_BYTES + 17;
        note_data_file(path, size);
        let started = tokio::sync::Notify::new();
        let fetch = |r: std::ops::Range<u64>| {
            let started = &started;
            async move {
                if r.start == 0 {
                    assert_eq!(r.end, COLD_RUN_BYTES);
                    started.notified().await;
                    Ok(Bytes::from(vec![1; COLD_RUN_BYTES as usize]))
                } else {
                    assert_eq!(r, COLD_RUN_BYTES..size);
                    started.notify_one();
                    Ok(Bytes::from_static(&[2; 17]))
                }
            }
        };
        let (bytes, stats) = tokio::time::timeout(
            Duration::from_secs(10),
            read_blocks(&key, path, size, 1..size, fetch),
        )
        .await
        .expect("second requested run did not start")
        .unwrap()
        .unwrap();
        assert_eq!(stats.fetched, size);
        assert_eq!(stats.misses, size.div_ceil(DATA_BLOCK_BYTES));
        assert_eq!(bytes.len() as u64, size - 1);
        assert_eq!(
            &bytes[COLD_RUN_BYTES as usize - 2..],
            &[&[1u8][..], &[2; 17]].concat()
        );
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
        let (k, size, generation) = decoded_file(&lines, file).unwrap();
        let key = (k.clone(), size, 0, 2, generation);
        decoded_put(file, key.clone(), chunk.clone());
        decoded().unwrap().run_pending_tasks();
        assert_eq!(decoded_get(&key).unwrap().len(), 3);
        let (_, bytes) = cache_weights()
            .into_iter()
            .find(|(k, _)| *k == "decoded")
            .unwrap();
        assert!(bytes >= chunk.get_array_memory_size() as u64);
        assert!(
            decoded_file(&covers(&table("s3://lake/wh/sales/other")).unwrap(), file).is_none(),
            "another table's credential"
        );

        // A scan feeding a write adds nothing.
        let writing = reading_for_write([file]);
        let other = (k.clone(), size, 1, 2, generation);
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
        let (k, size, generation) = decoded_file(&lines, file).unwrap();
        let key = (k, size, 0, 0, generation);
        decoded_put(file, key.clone(), chunk.clone());
        assert!(decoded_get(&key).is_some());
        evict_location("s3://lake/wh/sales/lines");
        decoded().unwrap().run_pending_tasks();
        assert!(decoded_get(&key).is_none());
        assert!(decoded_file(&lines, file).is_none());
        note_data_file(file, size);
        decoded_put(file, key.clone(), chunk);
        assert!(
            decoded_get(&key).is_none(),
            "a late fill must not repopulate a re-opened path"
        );
        evict_file(file);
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
    async fn dropping_an_evicted_writer_cannot_release_its_replacement() {
        let path = "memory://writer-life/data.parquet";
        let key: Arc<str> = Arc::from(format!("store\n{path}"));
        let read = || async {
            let (bytes, stats) = read_blocks(&key, path, 4, 0..4, |_| async {
                Ok(Bytes::from_static(b"data"))
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(bytes, Bytes::from_static(b"data"));
            stats.misses
        };
        note_data_file(path, 4);
        let old = reading_for_write([path]);
        evict_file(path);
        note_data_file(path, 4);
        let current = reading_for_write([path]);
        drop(old);
        assert_eq!(read().await, 1);
        assert_eq!(read().await, 1, "the replacement writer is still active");
        drop(current);
        assert_eq!(read().await, 1);
        assert_eq!(read().await, 0);
        evict_file(path);
    }

    #[tokio::test]
    async fn writer_counts_follow_the_registration_across_size_changes() {
        let a = "memory://nested/a.parquet";
        let b = "memory://nested/b.parquet";
        let count = |path: &str| index(path).lock().unwrap()[path].writers;
        let outer = reading_for_write([a, b]);
        note_data_file(a, 4);
        let inner = reading_for_write([a, a]);
        note_data_file(a, 8);
        assert_eq!((count(a), count(b)), (3, 1));
        drop(outer);
        assert_eq!((count(a), count(b)), (2, 0));
        {
            let cancelled = async {
                let _guard = reading_for_write([a]);
                std::future::pending::<()>().await;
            };
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
            assert_eq!(count(a), 3);
        }
        assert_eq!(count(a), 2);
        drop(inner);
        assert_eq!(count(a), 0);
        evict_file(a);
        evict_file(b);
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

    #[test]
    fn unrelated_files_can_register_while_another_shard_is_busy() {
        let a = "memory://shard-test/one/a";
        let b = (0..256)
            .map(|n| format!("memory://shard-test/two/{n}"))
            .find(|p| !std::ptr::eq(index(a), index(p)))
            .unwrap();
        let guard = index(a).lock().unwrap();
        note_data_file(&b, 17);
        drop(guard);
        assert_eq!(indexed_paths("memory://shard-test/two"), vec![b.clone()]);
        evict_file(&b);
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

        let key: Arc<str> = Arc::from(format!("store\n{data_path}").as_str());
        note_data_file(&data_path, 10);
        let access = FooterAccess::new(a, &data_path, Some(10));
        access.footer_put((a, data_path.clone(), 0, 4), Bytes::from_static(b"PAR1"));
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
        assert!(access.footer_get(&(a, data_path.clone(), 0, 4)).is_none());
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
        assert_eq!(two.data, (2 << 30) / 10);
        // Beyond 2 GiB the data cache grows with the memory: half of what
        // is beyond, never less than the full size from 3 GiB.
        let three = CacheBudget::for_memory(None, Some(3 << 30));
        assert_eq!(three.data, DATA_CACHE_BYTES);
        let large = CacheBudget::for_memory(None, Some(64 << 30));
        assert_eq!(
            (large.data, large.metadata),
            (31 << 30, METADATA_CACHE_BYTES)
        );
        // A data block disk tier takes a little memory, not its disk.
        assert_eq!(
            small.with_data_disk(8 << 30).total(),
            small.total() + data_disk_memory(8 << 30)
        );
        assert_eq!(small.with_data_disk(0).total(), small.total());
        // A data cache set larger than the pool can hold is refused.
        let err = CacheBudget::for_memory(Some(600 << 20), Some(1 << 30))
            .reserve_from(1 << 30, "the default pool")
            .unwrap_err();
        assert!(err.contains("more than half of the default pool"), "{err}");
        // The defaults never take half.
        for m in [
            16u64 << 20,
            64 << 20,
            1 << 30,
            3 << 30,
            8 << 30,
            64 << 30,
            1 << 40,
        ] {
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
    fn the_data_disk_tier_gets_more_writers_as_it_grows_within_its_memory() {
        let small = Tuning::data(DATA_DISK_MIN_BYTES as usize);
        assert_eq!((small.flushers, small.reclaimers), (1, 1));
        let large = Tuning::data(16 << 30);
        assert_eq!((large.flushers, large.reclaimers), (4, 2));
        assert_eq!(Tuning::data(1 << 40).flushers, 4);
        // foyer's memory, the queue, the write buffers and the submit queue
        // are what the budget reserves, growing with the flushers.
        let mib = 1024 * 1024;
        assert_eq!(data_disk_memory(0), 0);
        assert_eq!(data_disk_memory(16 << 30), 120 * mib);
        assert_eq!(data_disk_memory(1 << 30), 72 * mib);
        assert_eq!(data_disk_memory(DATA_DISK_MIN_BYTES), 48 * mib);
        assert!((1..=4).contains(&disk_writers()));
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
                        Tuning::data(DATA_DISK_MIN_BYTES as usize),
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
        assert_ne!(disk_key, format!("{key}\n{size}\n0"));
        assert!(disk_key.starts_with(&format!("block-{DATA_BLOCK_BYTES}\n")));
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

        // A range of several blocks, all evicted: every one comes from disk,
        // looked for together, and the store is not asked.
        let (_, st) = read(0..size).await.unwrap().unwrap();
        assert_eq!((st.hits, st.misses), (1, 2));
        for n in 0..3 {
            let block_key = (key.clone(), size, n);
            let block = data().unwrap().get(&block_key).unwrap();
            data().unwrap().invalidate(&block_key);
            queue_evicted(&block_key, block);
        }
        for n in 0..3 {
            let k = block_disk_key(&key, size, n);
            for _ in 0..500 {
                if tier.cache.contains(&k) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(tier.cache.contains(&k), "block {n} was not written to disk");
        }
        tier.cache.storage().wait().await;
        let before = fetches.load(std::sync::atomic::Ordering::Relaxed);
        let (bytes, st) = read(1..size).await.unwrap().unwrap();
        assert_eq!(&bytes[..], &file[1..]);
        assert_eq!((st.hits, st.disk_hits, st.misses), (3, 3, 0));
        assert_eq!(fetches.load(std::sync::atomic::Ordering::Relaxed), before);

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
        let block = data().unwrap().get(&(key.clone(), size, 0)).unwrap();
        evict_block_0().await;
        evict_file(path);
        assert!(gone(tier, &disk_key).await);
        // A block of a dropped file that was waiting to be written is not.
        write_evicted(tier, &(key.clone(), size, 0), &block);
        assert!(gone(tier, &disk_key).await);
        check_delayed_eviction(tier).await;
        check_refill(tier).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn check_refill(tier: &DiskTier) {
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
        let io = FileIOBuilder::new(Arc::new(MemoryStorageFactory))
            .with_prop(COVERS_PROP, "memory://warehouse/refill")
            .build();
        // A file of more than one refill unit, not a whole number of blocks.
        let path = "memory://warehouse/refill/data/new.parquet";
        let size = (REFILL_UNIT_BLOCKS + 6) * DATA_BLOCK_BYTES + 5;
        let file: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        io.new_output(path)
            .unwrap()
            .write(Bytes::from(file.clone()))
            .await
            .unwrap();

        // Refilled only when at least half of the replaced files are cached.
        let hot = "memory://warehouse/refill/data/old-hot.parquet";
        let cold = "memory://warehouse/refill/data/old-cold.parquet";
        let other = "memory://warehouse/refill/data/old-other.parquet";
        let key: Arc<str> = Arc::from(format!("store\n{hot}").as_str());
        note_data_file(hot, 4);
        read_blocks(&key, hot, 4, 0..4, |_| async {
            Ok(Bytes::from_static(b"abcd"))
        })
        .await
        .unwrap()
        .unwrap();
        note_data_file(cold, 4);
        assert!(replaced_were_cached([hot]));
        assert!(replaced_were_cached([hot, cold]));
        assert!(!replaced_were_cached([hot, cold, other]));
        assert!(!replaced_were_cached(std::iter::empty::<&str>()));

        // Every block goes to disk sealed, none to memory.
        let refilled = crate::io_stats::get(Counter::DataDiskRefilled);
        let blocks = size.div_ceil(DATA_BLOCK_BYTES);
        assert_eq!(refill(&io, &[(path.to_string(), size)]).await, blocks);
        assert_eq!(
            crate::io_stats::get(Counter::DataDiskRefilled) - refilled,
            blocks
        );
        tier.cache.storage().wait().await;
        let prefix: Arc<str> = Arc::from(covers(io.config()).unwrap().key(path).unwrap());
        for n in 0..blocks {
            assert!(data().unwrap().get(&(prefix.clone(), size, n)).is_none());
            assert!(tier.cache.contains(&block_disk_key(&prefix, size, n)));
        }
        let raw = tier
            .cache
            .get(&block_disk_key(&prefix, size, 1))
            .await
            .unwrap()
            .unwrap();
        assert!(
            !raw.value()
                .windows(64)
                .any(|w| w == &file[DATA_BLOCK_BYTES as usize..][..64])
        );
        // A scan reads them from disk, the store is not asked.
        let fetched = std::sync::atomic::AtomicU64::new(0);
        let (bytes, st) = read_blocks(&prefix, path, size, 3..size, |_| {
            fetched.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async { Ok(Bytes::new()) }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&bytes[..], &file[3..]);
        assert_eq!((st.disk_hits, st.misses), (blocks, 0));
        assert_eq!(fetched.load(std::sync::atomic::Ordering::Relaxed), 0);
        // Refilling again writes nothing new; dropping the file drops them.
        assert_eq!(refill(&io, &[(path.to_string(), size)]).await, 0);
        evict_file(path);
        tier.cache.storage().wait().await;
        for n in [0, blocks - 1] {
            assert!(
                tier.cache
                    .get(&block_disk_key(&prefix, size, n))
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        // A storage that covers nothing refills nothing.
        let uncovered = FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build();
        assert_eq!(refill(&uncovered, &[(path.to_string(), size)]).await, 0);
    }

    async fn check_delayed_eviction(tier: &DiskTier) {
        // Reproduce a size eviction waiting in the writer queue while the
        // path is dropped and re-registered with a different file.
        let path = "s3://lake/wh/disk/t/data/replaced.parquet";
        let prefix: Arc<str> = Arc::from(format!("store\n{path}"));
        let id = (prefix.clone(), 4, 0);
        let disk_key = block_disk_key(&prefix, 4, 0);
        let fetch = |value: u8| {
            read_blocks(&prefix, path, 4, 0..4, move |_| async move {
                Ok(Bytes::from(vec![value; 4]))
            })
        };
        let cache = data().unwrap();
        note_data_file(path, 4);
        fetch(1).await.unwrap().unwrap();
        let queued = cache.get(&id).unwrap();
        evict_file(path);
        note_data_file(path, 4);
        fetch(2).await.unwrap().unwrap();
        let current = cache.get(&id).unwrap();
        cache.invalidate(&id);
        write_evicted(tier, &id, &queued);
        assert!(!tier.cache.contains(&disk_key));
        let writer = reading_for_write([path]);
        write_evicted(tier, &id, &current);
        assert!(!tier.cache.contains(&disk_key));
        drop(writer);
        write_evicted(tier, &id, &current);
        let (bytes, stats) = fetch(3).await.unwrap().unwrap();
        assert_eq!(stats.disk_hits, 1);
        assert_eq!(&bytes[..], &[2; 4]);
        // Remove immediately, before awaiting the storage flusher.
        evict_file(path);
        tier.cache.storage().wait().await;
        assert!(tier.cache.get(&disk_key).await.unwrap().is_none());
    }
}

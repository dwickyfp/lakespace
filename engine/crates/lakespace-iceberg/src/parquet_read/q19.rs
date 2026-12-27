//! Direct provider mechanism gate. No timing, Flight SQL or HTTP request claims.
//! Range counters are requests before/after merging, bytes before/after,
//! dictionary overlap bytes, and calls without known dictionary intervals.
//! FileIO counters count successful reads, including the initial footer probe.
use super::*;
use std::sync::Mutex;

#[derive(Debug)]
pub(super) struct Probe {
    gap: u64,
    counts: Mutex<[u64; 7]>,
    dictionaries: Mutex<std::collections::HashMap<String, Vec<Range<u64>>>>,
}
impl Probe {
    // Parquet may use a different reader instance for data and metadata.
    // Store only dictionary intervals for the two immutable files in this arm.
    pub(super) fn note(&self, path: &str, md: &ParquetMetaData) {
        let pages = md
            .row_groups()
            .iter()
            .flat_map(|g| g.columns())
            .filter_map(|c| {
                c.dictionary_page_offset()
                    .map(|d| d as u64..c.data_page_offset() as u64)
            })
            .collect();
        let mut files = self.dictionaries.lock().unwrap();
        files.insert(path.to_owned(), pages);
        assert!(files.len() <= 2);
    }
    pub(super) fn merge(
        &self,
        ranges: &[Range<u64>],
        path: &str,
        block_split: bool,
        size: u64,
    ) -> Vec<Range<u64>> {
        let merged = if block_split {
            block_gap::plan(ranges, size)
        } else if self.gap == COALESCE_BYTES {
            merge(ranges)
        } else {
            merge_with_gap(ranges, self.gap)
        };
        let mut c = self.counts.lock().unwrap();
        // Same-call counterfactual. A change in upstream page selection
        // alone cannot satisfy the mechanism assertion.
        c[6] += u64::from(merge_with_gap(ranges, SMALL).len() > merge(ranges).len());
        c[0] += ranges.len() as u64;
        c[1] += merged.len() as u64;
        c[2] += ranges.iter().map(|r| r.end - r.start).sum::<u64>();
        c[3] += merged.iter().map(|r| r.end - r.start).sum::<u64>();
        if let Some(pages) = self.dictionaries.lock().unwrap().get(path) {
            for d in pages {
                for r in ranges {
                    c[4] += d.end.min(r.end).saturating_sub(d.start.max(r.start));
                }
            }
        } else {
            c[5] += 1;
        }
        merged
    }
}

use crate::{
    BindOptions, LakeSpaceIcebergTableProvider as Provider, StorageProfile, StorageProfiles,
    catalog,
};
use datafusion::arrow::array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use iceberg::{
    Catalog,
    spec::{NestedField, PrimitiveType as P, Schema as IceSchema, Type},
};
use lakespace_testkit::{
    catalog_stack::{CatalogStack, PLANNER, WRITER},
    write_support::vended_fixture,
};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SMALL: u64 = 64 * 1024;
const N: usize = 128 * 1024; // One full writer row group.
const QUERIES: [&str; 3] = [
"SELECT count(*),sum(price * (CAST(1 AS DECIMAL(3,2)) - discount)) FROM lineitem l JOIN part p ON l.k=p.k
WHERE mode IN ('AIR','AIR REG') AND instruction='DELIVER IN PERSON' AND (
(brand='Brand#12' AND container IN ('SM CASE','SM BOX','SM PACK','SM PKG') AND qty BETWEEN 1 AND 11 AND sz BETWEEN 1 AND 5)
OR (brand='Brand#23' AND container IN ('MED BAG','MED BOX','MED PKG','MED PACK') AND qty BETWEEN 10 AND 20 AND sz BETWEEN 1 AND 10)
OR (brand='Brand#34' AND container IN ('LG CASE','LG BOX','LG PACK','LG PKG') AND qty BETWEEN 20 AND 30 AND sz BETWEEN 1 AND 15))",
"SELECT count(*),sum(price * (CAST(1 AS DECIMAL(3,2)) - discount)) FROM lineitem",
"SELECT count(*),sum(price * discount) FROM lineitem WHERE shipdate>=DATE '1994-01-01' AND shipdate<DATE '1995-01-01' AND discount BETWEEN CAST(0.05 AS DECIMAL(3,2)) AND CAST(0.07 AS DECIMAL(3,2)) AND qty<24"
];
type Answer = (i64, i128);
type Fixture = (IceSchema, RecordBatch);

fn batch(cols: Vec<(&str, P, ArrayRef)>) -> Fixture {
    let schema = IceSchema::builder()
        .with_fields(cols.iter().enumerate().map(|(i, (name, t, _))| {
            NestedField::optional(i as i32 + 1, *name, Type::Primitive(t.clone())).into()
        }))
        .build()
        .unwrap();
    let arrow = iceberg::arrow::schema_to_arrow_schema(&schema).unwrap();
    let data = RecordBatch::try_new(
        Arc::new(arrow),
        cols.into_iter().map(|(_, _, a)| a).collect(),
    )
    .unwrap();
    (schema, data)
}

fn fixtures() -> (Fixture, Fixture, Fixture, [Answer; 3]) {
    let part = batch(vec![
        ("k", P::Int, Arc::new(Int32Array::from(vec![1, 2, 3, 4]))),
        (
            "brand",
            P::String,
            Arc::new(StringArray::from(vec![
                "Brand#12", "Brand#23", "Brand#34", "Brand#12",
            ])),
        ),
        (
            "container",
            P::String,
            Arc::new(StringArray::from(vec![
                "SM BOX", "MED BAG", "LG PACK", "LG PACK",
            ])),
        ),
        ("sz", P::Int, Arc::new(Int32Array::from(vec![5, 10, 15, 5]))),
    ]);
    let mut seed = 0x79ab_16df_922d_1783u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut expected = [(0i64, 0i128); 3];
    let mut rows = Vec::with_capacity(N);
    for i in 0..N {
        let key = (i % 43 != 0).then(|| (next() % 4 + 1) as i32);
        let qty = (next() % 33) as i32;
        let price = (next() % 900000 + 1) as i128;
        let discount = (next() % 11) as i128;
        let tax = next() as i32;
        let day = 8500 + (next() % 1000) as i32;
        let mode = (i % 59 != 0).then(|| ["AIR", "AIR REG", "SHIP", "MAIL"][(next() % 4) as usize]);
        let deliver = next().is_multiple_of(3);
        let row = (key, qty, price, discount, tax, day, mode, deliver);
        if i % 101 == 1 {
            rows.push(rows[i - 1])
        } else {
            rows.push(row)
        }
        let (k, q, p, d, _, day, m, ok) = rows[i];
        let joint = match k {
            Some(1) => (1..=11).contains(&q),
            Some(2) => (10..=20).contains(&q),
            Some(3) => (20..=30).contains(&q),
            _ => false,
        };
        for (j, keep) in [
            joint && ok && matches!(m, Some("AIR" | "AIR REG")),
            true,
            (8766..9131).contains(&day) && (5..=7).contains(&d) && q < 24,
        ]
        .into_iter()
        .enumerate()
        {
            if keep {
                expected[j].0 += 1;
                expected[j].1 = expected[j]
                    .1
                    .checked_add(p * if j == 2 { d } else { 100 - d })
                    .unwrap();
            }
        }
    }
    let decimal = P::Decimal {
        precision: 12,
        scale: 2,
    };
    let array = |values: Vec<i128>| {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(12, 2)
                .unwrap(),
        )
    };
    // Keep an unprojected high-entropy column between the price and shipping columns.
    let source = batch(vec![
        (
            "k",
            P::Int,
            Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.0))),
        ),
        (
            "suppkey",
            P::Int,
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|r| r.4.rem_euclid(50000) + 1),
            )),
        ),
        (
            "linenumber",
            P::Int,
            Arc::new(Int32Array::from_iter_values(
                rows.iter().map(|r| r.4.rem_euclid(7) + 1),
            )),
        ),
        (
            "qty",
            P::Int,
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
        ),
        (
            "price",
            decimal.clone(),
            array(rows.iter().map(|r| r.2).collect()),
        ),
        (
            "discount",
            decimal,
            array(rows.iter().map(|r| r.3).collect()),
        ),
        (
            "tax_basis",
            P::Int,
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.4))),
        ),
        (
            "shipdate",
            P::Date,
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|r| r.5))),
        ),
        (
            "instruction",
            P::String,
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| {
                if r.7 {
                    "DELIVER IN PERSON"
                } else {
                    "COLLECT COD"
                }
            }))),
        ),
        (
            "mode",
            P::String,
            Arc::new(StringArray::from_iter(rows.iter().map(|r| r.6))),
        ),
    ]);
    let mut order: Vec<_> = (0..N as u32).collect();
    order.sort_by_key(|&i| {
        let r = rows[i as usize];
        (r.6, r.7)
    });
    let mut inverse = vec![0u32; N];
    for (i, &x) in order.iter().enumerate() {
        inverse[x as usize] = i as u32;
    }
    let take = |b: &RecordBatch, ids| {
        datafusion::arrow::compute::take_record_batch(
            b,
            &datafusion::arrow::array::UInt32Array::from(ids),
        )
        .unwrap()
    };
    let grouped = take(&source.1, order);
    assert_eq!(take(&grouped, inverse), source.1);
    let sorted = (source.0.clone(), grouped);
    (part, source, sorted, expected)
}

async fn check(ctx: &SessionContext, query: usize, expected: Answer) {
    let batches = ctx
        .sql(QUERIES[query])
        .await
        .unwrap_or_else(|_| panic!("SQL plan"))
        .collect()
        .await
        .unwrap_or_else(|_| panic!("scan"));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let b = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    let n = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let revenue = b
        .column(1)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert!(n.is_valid(0) && revenue.is_valid(0));
    assert_eq!(revenue.scale(), 4);
    assert_eq!((n.value(0), revenue.value(0)), expected);
}

#[tokio::test]
async fn joint_key_oracle_and_gap_edges() {
    for gap in [SMALL, COALESCE_BYTES] {
        let r = [gap + 11..gap + 14, 0..11, 0..11];
        assert_eq!(merge_with_gap(&r, gap), vec![0..gap + 14]);
        assert_eq!(merge_with_gap(&r, gap - 1), vec![0..11, gap + 11..gap + 14]);
    }
    let (part, source, _, answers) = fixtures();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_batch("part", part.1).unwrap();
    ctx.register_batch("lineitem", source.1).unwrap();
    for (i, a) in answers.into_iter().enumerate() {
        assert!(a.0 > 0);
        check(&ctx, i, a).await;
    }
}

fn config(stack: &CatalogStack, role: &str) -> catalog::RestCatalogConfig {
    // Testkit links the non-test build of this crate.
    let c = stack.catalog_config(role);
    catalog::RestCatalogConfig {
        uri: c.uri,
        warehouse: c.warehouse,
        credential: c.credential,
        scope: c.scope,
    }
}

fn counters() -> [u64; 5] {
    [
        Counter::ParquetReads,
        Counter::ParquetBytes,
        Counter::FooterReads,
        Counter::FooterBytes,
        Counter::PlainRanges,
    ]
    .map(crate::io_stats::get)
}

async fn factorial() {
    use crate::io_cache::{self, CacheBudget};
    // The decoded probe configures only exact child processes. Never replace settings here.
    let mut budget = CacheBudget::for_memory(Some(0), None);
    budget.footers = 0;
    budget.decoded_footers = 0;
    io_cache::configure(budget, 600).unwrap();
    assert_eq!(io_cache::data_cache_bytes(), 0);
    assert!(!io_cache::decoded_cache_on());
    let stack = CatalogStack::load();
    let planner = config(&stack, PLANNER);
    let cat = catalog::connect(&planner)
        .await
        .unwrap_or_else(|_| panic!("planner"));
    let writer = catalog::connect(&config(&stack, WRITER))
        .await
        .unwrap_or_else(|_| panic!("writer"));
    let profile = StorageProfile::vended(stack.lake_root(), planner)
        .with_private_prop("s3.region", "us-east-1")
        .with_private_prop("s3.path-style-access", "true");
    let profiles = Arc::new(StorageProfiles::new().with_profile("lake", profile));
    let (part, source, sorted, answers) = fixtures();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut ids = vec![];
    let mut providers = vec![];
    for (i, (schema, data)) in [part, source, sorted].into_iter().enumerate() {
        let (id, snapshot) =
            vended_fixture(&stack, &format!("q19_{nonce}_{i}"), schema.clone(), data).await;
        let t = cat
            .load_table(&id)
            .await
            .unwrap_or_else(|_| panic!("planner table"));
        assert_eq!(
            t.metadata().current_schema().as_struct(),
            schema.as_struct()
        );
        let p = Provider::bind_from_catalog(
            cat.as_ref(),
            &profiles,
            "lake",
            &id.to_string(),
            &BindOptions {
                snapshot_id: Some(snapshot),
                target_partitions: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|_| panic!("bind"));
        assert_eq!(p.binding().snapshot_id, snapshot);
        assert_eq!(p.binding().table_uuid, t.metadata().uuid().to_string());
        providers.push(Arc::new(p));
        ids.push(id);
    }
    let mut topology = [[([0; 7], [0; 5]); 2]; 2];
    for (layout, b) in [(0, 0), (1, 1), (1, 0), (0, 1)] {
        let probe = Arc::new(Probe {
            gap: [COALESCE_BYTES, SMALL][b],
            counts: Mutex::default(),
            dictionaries: Mutex::default(),
        });
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_extension(profiles.clone())
                .with_extension(probe.clone()),
        );
        ctx.register_table("part", providers[0].clone()).unwrap();
        ctx.register_table("lineitem", providers[1 + layout].clone())
            .unwrap();
        for (j, a) in answers.into_iter().enumerate() {
            *probe.counts.lock().unwrap() = [0; 7];
            let before = counters();
            check(&ctx, j, a).await;
            let mut io = counters();
            for (n, base) in io.iter_mut().zip(before) {
                *n -= base;
            }
            let c = *probe.counts.lock().unwrap();
            assert!(
                io[4] >= if j == 0 { 2 } else { 1 } && io[0] >= c[1] && io[1] >= c[3] && c[0] > 0
            );
            if j == 0 {
                topology[layout][b] = (c, io);
            }
            eprintln!(
                "layout={layout} small={b} query={j} requested_merged_counts_bytes_dictionary_unknown_split_calls={c:?} fileio_calls_bytes_footer_calls_bytes_direct_ranges={io:?}"
            );
        }
    }
    for (id, p) in ids.iter().zip(&providers) {
        let table = cat
            .load_table(id)
            .await
            .unwrap_or_else(|_| panic!("recheck"));
        assert_eq!(
            table.metadata().current_snapshot_id(),
            Some(p.binding().snapshot_id)
        );
        assert_eq!(table.metadata().uuid().to_string(), p.binding().table_uuid);
        writer
            .drop_table(id)
            .await
            .unwrap_or_else(|_| panic!("cleanup"));
    }
    // An unchanged layout is a valid negative control. Require a real
    // Q19 split on at least one layout, not just the Q6 control.
    let mut separated = false;
    for [(wide, a), (narrow, b)] in topology {
        for i in [0, 2, 4, 5, 6] {
            assert_eq!(wide[i], narrow[i]);
        }
        assert_eq!(wide[5], 0);
        if wide[6] > 0 {
            assert!(narrow[1] > wide[1] && narrow[3] < wide[3]);
            assert!(b[0] > a[0] && b[1] < a[1]);
            separated = true;
        } else {
            assert_eq!(wide, narrow);
        }
    }
    assert!(separated, "no Q19 gap separation");
}

#[tokio::test]
#[ignore = "requires engine/catalog-stack"]
async fn q19_rustfs_factorial() {
    tokio::time::timeout(Duration::from_secs(90), factorial())
        .await
        .expect("fixture timeout");
}

#[tokio::test]
async fn dropping_a_split_fetch_drops_every_outstanding_read() {
    use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
    use std::sync::atomic::Ordering::Relaxed;
    struct Pending(Arc<AtomicU64>);
    struct Active(Arc<AtomicU64>);
    impl Drop for Active {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Relaxed);
        }
    }
    #[async_trait::async_trait]
    impl FileRead for Pending {
        async fn read(&self, _: Range<u64>) -> iceberg::Result<Bytes> {
            self.0.fetch_add(1, Relaxed);
            let _active = Active(self.0.clone());
            std::future::pending().await
        }
    }
    let mut reader = FileIoReader::new(
        PartitionIo {
            io: FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build(),
            bytes: Arc::default(),
        },
        "memory://fixture/cancel.parquet".into(),
        2_000_000,
        None,
    );
    let active = Arc::new(AtomicU64::default());
    reader.read = Some(Box::new(Pending(active.clone())));
    reader.probe = Some(Arc::new(Probe {
        gap: SMALL,
        counts: Mutex::default(),
        dictionaries: Mutex::default(),
    }));
    let ranges = (0..10).map(|i| i * 100_000..i * 100_000 + 1).collect();
    let mut read = reader.get_byte_ranges(ranges);
    assert!(futures::poll!(&mut read).is_pending());
    assert_eq!(active.load(Relaxed), FETCH_CONCURRENCY as u64);
    drop(read);
    assert_eq!(active.load(Relaxed), 0);

    // Inject an admitted cold plan into the same cancellation path.
    reader.block_split = true;
    let mut read = reader.get_byte_ranges(vec![800_000..800_004, 1..5, 6..8, 800_005..800_008]);
    assert!(futures::poll!(&mut read).is_pending());
    assert_eq!(active.load(Relaxed), 2);
    drop(read);
    assert_eq!(active.load(Relaxed), 0);
}

mod block_gap;
mod decoded_gap;

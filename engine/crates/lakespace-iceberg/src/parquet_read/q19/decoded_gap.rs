//! Exact subprocesses keep the ignored stock test's OnceLock and counters untouched.
//! Only aggregate measurements leave an arm. No paths, payloads or credentials.
use super::*;
use crate::io_cache::{self, CacheBudget};
use iceberg::TableIdent;
use serde::{Deserialize, Serialize};

const CHILD: &str = "LAKESPACE_TEST_Q19_DECODED_CHILD";
const MARK: &str = "decoded_gap_result=";
const LABEL: [&str; 5] = ["q19", "price_full", "q6", "q19_wide", "static_air"];
const ORDER: [[usize; 4]; 4] = [[0, 2, 3, 1], [2, 0, 3, 1], [3, 0, 2, 1], [1, 4, 0, 2]];

#[derive(Serialize, Deserialize)]
struct Pin {
    id: TableIdent,
    snapshot: i64,
    uuid: String,
}

#[derive(Serialize, Deserialize, Debug)]
struct Sample {
    requested: u64,
    merged: u64,
    requested_bytes: u64,
    merged_bytes: u64,
    split_batches: u64,
    file_reads: u64,
    file_bytes: u64,
    footer_reads: u64,
    footer_bytes: u64,
    footer_hits: u64,
    decoded_hits: u64,
    decoded_misses: u64,
    rows_decoded: u64,
    static_pruned: u64,
    partial_groups: u64,
    block_hits: u64,
    block_misses: u64,
}

fn probe(gap: u64) -> Arc<Probe> {
    Arc::new(Probe {
        gap,
        counts: Mutex::default(),
        dictionaries: Mutex::default(),
    })
}

fn air_count(rows: &RecordBatch) -> i64 {
    rows.column_by_name("mode")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .filter(|m| *m == Some("AIR"))
        .count() as i64
}

async fn query(ctx: &SessionContext, index: usize, answers: &[Answer; 3], air: i64) {
    if index < 3 {
        return check(ctx, index, answers[index]).await;
    }
    // All four extra columns are non-null in the generated rows but nullable
    // in the table. The wide query must actually fetch all four chunks.
    let sql = if index == 3 {
        QUERIES[0].replacen(
            " FROM lineitem",
            ",count(suppkey),count(linenumber),count(tax_basis),count(shipdate) FROM lineitem",
            1,
        )
    } else {
        "SELECT count(*) FROM lineitem WHERE mode='AIR'".into()
    };
    let batches = ctx
        .sql(&sql)
        .await
        .expect("plan")
        .collect()
        .await
        .unwrap_or_else(|_| panic!("provider scan"));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let b = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    let count = |i| {
        let a = b.column(i).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(a.is_valid(0));
        a.value(0)
    };
    if index == 3 {
        assert_eq!(b.num_columns(), 6);
        for i in [0, 2, 3, 4, 5] {
            assert_eq!(count(i), answers[0].0);
        }
        let revenue = b
            .column(1)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert!(revenue.is_valid(0));
        assert_eq!((revenue.scale(), revenue.value(0)), (4, answers[0].1));
    } else {
        assert_eq!(count(0), air);
    }
}

fn totals() -> [u64; 12] {
    use Counter::*;
    [
        ParquetReads,
        ParquetBytes,
        FooterReads,
        FooterBytes,
        FooterCacheHits,
        DecodedCacheHits,
        DecodedCacheMisses,
        RowsDecoded,
        StaticRowsPruned,
        DecodedPartialGroups,
        DataCacheHits,
        DataCacheMisses,
    ]
    .map(crate::io_stats::get)
}

fn sample(p: &Probe, before: [u64; 12]) -> Sample {
    let mut delta = totals();
    for (n, old) in delta.iter_mut().zip(before) {
        *n = n.checked_sub(old).unwrap();
    }
    let [
        file_reads,
        file_bytes,
        footer_reads,
        footer_bytes,
        footer_hits,
        decoded_hits,
        decoded_misses,
        rows_decoded,
        static_pruned,
        partial_groups,
        block_hits,
        block_misses,
    ] = delta;
    let [
        requested,
        merged,
        requested_bytes,
        merged_bytes,
        _,
        _,
        split_batches,
    ] = *p.counts.lock().unwrap();
    assert!(p.dictionaries.lock().unwrap().is_empty());
    // With the block tier disabled each counted success is one completed
    // inner FileRead. Merged requests alone would not establish that.
    assert_eq!((block_hits, block_misses), (0, 0));
    assert_eq!(file_reads, merged + footer_reads);
    assert_eq!(file_bytes, merged_bytes + footer_bytes);
    assert_eq!(requested, decoded_misses);
    assert_eq!(rows_decoded == 0, decoded_misses == 0);
    assert!(decoded_hits + decoded_misses > 0);
    Sample {
        requested,
        merged,
        requested_bytes,
        merged_bytes,
        split_batches,
        file_reads,
        file_bytes,
        footer_reads,
        footer_bytes,
        footer_hits,
        decoded_hits,
        decoded_misses,
        rows_decoded,
        static_pruned,
        partial_groups,
        block_hits,
        block_misses,
    }
}

async fn arm(pins: &[Pin], gap: u64, order: usize) -> Vec<Sample> {
    assert!([COALESCE_BYTES, SMALL].contains(&gap));
    let budget = CacheBudget::for_memory(Some(64 << 20), None).with_decoded(Some(64 << 20));
    io_cache::configure(budget, 600).unwrap();
    assert!(io_cache::decoded_cache_on());
    assert_eq!(io_cache::data_cache_bytes(), 0);
    let stack = CatalogStack::load();
    let planner = config(&stack, PLANNER);
    let cat = catalog::connect(&planner)
        .await
        .unwrap_or_else(|_| panic!("planner"));
    let profile = StorageProfile::vended(stack.lake_root(), planner)
        .with_private_prop("s3.region", "us-east-1")
        .with_private_prop("s3.path-style-access", "true");
    let profiles = Arc::new(StorageProfiles::new().with_profile("lake", profile));
    let p = probe(gap);
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(1)
            .with_extension(profiles.clone())
            .with_extension(Arc::new(DecodedProbe(p.clone()))),
    );
    let (part, source, _, answers) = fixtures();
    let air = air_count(&source.1);
    assert!(air > 0 && air < N as i64);
    assert_eq!(pins.len(), 2);
    for (pin, (name, schema)) in pins.iter().zip([("part", part.0), ("lineitem", source.0)]) {
        let table = cat
            .load_table(&pin.id)
            .await
            .unwrap_or_else(|_| panic!("planner table"));
        assert_eq!(table.metadata().current_snapshot_id(), Some(pin.snapshot));
        assert_eq!(table.metadata().uuid().to_string(), pin.uuid);
        assert_eq!(
            table.metadata().current_schema().as_struct(),
            schema.as_struct()
        );
        let provider = Provider::bind_from_catalog(
            cat.as_ref(),
            &profiles,
            "lake",
            &pin.id.to_string(),
            &BindOptions {
                snapshot_id: Some(pin.snapshot),
                target_partitions: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_or_else(|_| panic!("pinned bind"));
        assert_eq!(provider.binding().snapshot_id, pin.snapshot);
        assert_eq!(provider.binding().table_uuid, pin.uuid);
        ctx.register_table(name, Arc::new(provider)).unwrap();
    }
    let mut result = Vec::new();
    for index in ORDER[order] {
        for repeat in [false, true] {
            *p.counts.lock().unwrap() = [0; 7];
            let before = totals();
            query(&ctx, index, &answers, air).await;
            let s = sample(&p, before);
            if result.is_empty() {
                assert_eq!(s.decoded_hits, 0);
                assert!(s.footer_reads > 0 && s.decoded_misses > 0);
            }
            if repeat {
                assert_eq!((s.file_reads, s.file_bytes, s.decoded_misses), (0, 0, 0));
                assert!(s.footer_hits > 0 && s.decoded_hits > 0);
            }
            if index == 4 {
                assert_eq!(s.static_pruned, N as u64 - air as u64);
            }
            result.push(s);
        }
    }
    result
}

fn child_args() -> [String; 5] {
    let module = module_path!().split_once("::").unwrap().1;
    [
        "--ignored".into(),
        "--exact".into(),
        format!("{module}::decoded_gap_rustfs"),
        "--nocapture".into(),
        "--test-threads=1".into(),
    ]
}

fn child(marker: &str) -> Vec<Sample> {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args(child_args())
        .env(CHILD, marker)
        .output()
        .expect("run exact decoded test");
    // Never forward arbitrary catalog/child output. A zero-test exit cannot pass.
    assert!(out.status.success(), "decoded child failed");
    let stdout = std::str::from_utf8(&out.stdout).expect("child encoding");
    let mut reports = stdout.lines().filter_map(|l| l.strip_prefix(MARK));
    let report = serde_json::from_str(reports.next().expect("missing child evidence")).unwrap();
    assert!(reports.next().is_none());
    report
}

fn compare(samples: &[Sample]) {
    assert_eq!(samples.len(), ORDER.len() * 16);
    for (order, pair) in samples.chunks_exact(16).enumerate() {
        let (stock, small) = pair.split_at(8);
        for (i, (a, b)) in stock.iter().zip(small).enumerate() {
            let q = ORDER[order][i / 2];
            assert_eq!(
                (a.requested, a.requested_bytes, a.split_batches),
                (b.requested, b.requested_bytes, b.split_batches)
            );
            assert_eq!(
                (a.footer_reads, a.footer_bytes, a.footer_hits),
                (b.footer_reads, b.footer_bytes, b.footer_hits)
            );
            assert_eq!(
                (
                    a.decoded_hits,
                    a.decoded_misses,
                    a.rows_decoded,
                    a.partial_groups
                ),
                (
                    b.decoded_hits,
                    b.decoded_misses,
                    b.rows_decoded,
                    b.partial_groups
                )
            );
            if i == 0 {
                match q {
                    // The Q19 projection skips suppkey/linenumber and tax_basis/shipdate.
                    // Q6 skips tax_basis. Both gaps must affect real fetches.
                    0 | 2 => {
                        assert_eq!(a.decoded_misses, if q == 0 { 10 } else { 4 });
                        assert!(a.split_batches > 0);
                    }
                    3 => assert_eq!((a.decoded_misses, a.split_batches), (14, 0)),
                    1 => assert_eq!((a.decoded_misses, a.split_batches), (2, 0)),
                    _ => unreachable!(),
                }
            }
            if i == 2 && order < 2 {
                assert!(a.partial_groups > 0 && a.decoded_hits > 0 && a.decoded_misses > 0);
            }
            if a.split_batches > 0 {
                assert!(b.merged > a.merged && b.merged_bytes < a.merged_bytes);
                assert!(b.file_reads > a.file_reads && b.file_bytes < a.file_bytes);
            } else {
                assert_eq!((a.file_reads, a.file_bytes), (b.file_reads, b.file_bytes));
            }
        }
    }
}

async fn driver() -> Vec<Sample> {
    let stack = CatalogStack::load();
    let writer = catalog::connect(&config(&stack, WRITER))
        .await
        .unwrap_or_else(|_| panic!("fixture writer"));
    let (part, source, _, _) = fixtures();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let mut pins = Vec::new();
    for (i, (schema, data)) in [part, source].into_iter().enumerate() {
        let (id, snapshot) =
            vended_fixture(&stack, &format!("decoded_{nonce}_{i}"), schema, data).await;
        let table = writer
            .load_table(&id)
            .await
            .unwrap_or_else(|_| panic!("pin"));
        let uuid = table.metadata().uuid().to_string();
        pins.push(Pin { id, snapshot, uuid });
    }
    let matrix = std::panic::catch_unwind(|| {
        let mut rows = Vec::new();
        for order in 0..ORDER.len() {
            for gap in [COALESCE_BYTES, SMALL] {
                let marker = serde_json::to_string(&(&pins, gap, order)).unwrap();
                let trial = child(&marker);
                assert_eq!(trial.len(), 8);
                rows.extend(trial);
            }
        }
        rows
    });
    for pin in pins {
        let table = writer
            .load_table(&pin.id)
            .await
            .unwrap_or_else(|_| panic!("recheck"));
        assert_eq!(table.metadata().uuid().to_string(), pin.uuid);
        assert_eq!(table.metadata().current_snapshot_id(), Some(pin.snapshot));
        writer
            .drop_table(&pin.id)
            .await
            .unwrap_or_else(|_| panic!("cleanup"));
    }
    matrix.expect("decoded matrix")
}

#[tokio::test]
#[ignore = "requires engine/catalog-stack, isolated decoded provider reads"]
async fn decoded_gap_rustfs() {
    let Ok(marker) = std::env::var(CHILD) else {
        // Also isolate the controller's catalog access from q19_rustfs_factorial.
        let samples = child("driver");
        compare(&samples);
        // Successful ignored tests run with libtest capture enabled in CI.
        use std::io::Write;
        let mut evidence = std::io::stderr().lock();
        for (i, s) in samples.iter().enumerate() {
            let order = i / 16;
            let gap = [COALESCE_BYTES, SMALL][i / 8 % 2];
            let query = LABEL[ORDER[order][i / 2 % 4]];
            writeln!(
                evidence,
                "decoded_gap order={order} gap={gap} query={query} repeat={} {}",
                i % 2,
                serde_json::to_string(s).unwrap()
            )
            .unwrap();
        }
        return;
    };
    let args: Vec<_> = std::env::args().skip(1).collect();
    assert_eq!(args, child_args());
    let rows = if marker == "driver" {
        driver().await
    } else {
        let (pins, gap, order): (Vec<Pin>, u64, usize) = serde_json::from_str(&marker).unwrap();
        tokio::time::timeout(Duration::from_secs(90), arm(&pins, gap, order))
            .await
            .expect("arm timeout")
    };
    println!("\n{MARK}{}", serde_json::to_string(&rows).unwrap());
}

#[tokio::test]
async fn decoded_gap_preserves_slices_and_errors() {
    use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
    struct Synthetic(u8);
    #[async_trait::async_trait]
    impl FileRead for Synthetic {
        async fn read(&self, mut range: Range<u64>) -> iceberg::Result<Bytes> {
            match self.0 {
                1 => range.end -= 1,
                2 => {
                    return Err(iceberg::Error::new(
                        iceberg::ErrorKind::Unexpected,
                        "injected",
                    ));
                }
                _ => {}
            }
            Ok(range.map(|i| (i % 251) as u8).collect())
        }
    }
    for gap in [SMALL, COALESCE_BYTES] {
        let p = probe(gap);
        let mut r = FileIoReader::new(
            PartitionIo {
                io: FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build(),
                bytes: Arc::default(),
            },
            "memory://fixture/sparse.parquet".into(),
            200_000,
            None,
        )
        .for_decoded_test(Some(&DecodedProbe(p.clone())));
        let ranges = vec![100_000..100_004, 1..5, 2..4, 1..5];
        r.read = Some(Box::new(Synthetic(0)));
        let got = r.get_byte_ranges(ranges.clone()).await.unwrap();
        for (bytes, range) in got.iter().zip(&ranges) {
            assert!(
                bytes
                    .iter()
                    .copied()
                    .eq(range.clone().map(|i| (i % 251) as u8))
            );
        }
        assert_eq!(got.len(), ranges.len());
        assert_eq!(
            p.counts.lock().unwrap()[1],
            if gap == SMALL { 2 } else { 1 }
        );
        r.read = Some(Box::new(Synthetic(1)));
        assert!(matches!(
            r.get_byte_ranges(ranges.clone()).await,
            Err(ParquetError::EOF(_))
        ));
        r.read = Some(Box::new(Synthetic(2)));
        assert!(matches!(
            r.get_byte_ranges(ranges).await,
            Err(ParquetError::External(_))
        ));
    }
}

#[tokio::test]
async fn extra_projections_match_seed_oracle() {
    let (part, source, _, answers) = fixtures();
    let air = air_count(&source.1);
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    ctx.register_batch("part", part.1).unwrap();
    ctx.register_batch("lineitem", source.1).unwrap();
    for index in [3, 4] {
        query(&ctx, index, &answers, air).await;
    }
}

mod reader;

use super::*;
use iceberg::{Catalog, NamespaceIdent};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;
use std::io::Write as _;

async fn fetch(c: &mut FlightSqlServiceClient<Channel>, sql: &str) -> RecordBatch {
    let info = c.execute(sql.into(), None).await.unwrap();
    assert_eq!(info.endpoint.len(), 1);
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches: Vec<RecordBatch> = c.do_get(ticket).await.unwrap().try_collect().await.unwrap();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

#[derive(Default)]
struct Layout {
    codecs: std::collections::BTreeSet<String>,
    groups: Vec<i64>,
    geometry: Vec<Vec<i64>>,
    physical_schema: Option<Schema>,
    pages: usize,
    outside_1994: usize,
    excluded_rows: usize,
    inversions: usize,
}

// Reopen the committed snapshot with scoped storage credentials. Never infer layout
// from a table property or treat candidate pages as measured reader skips.
async fn inspect(catalog: &impl Catalog, name: &str, expected: usize, arm: &str) -> Layout {
    use arrow::array::{Array, Date32Array};
    use datafusion::parquet::arrow::arrow_reader::{
        ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
    };
    use datafusion::parquet::file::metadata::PageIndexPolicy;
    use datafusion::parquet::file::page_index::column_index::ColumnIndexMetaData;

    let table = catalog.load_table(&ident(name)).await.unwrap();
    let mut tasks = table
        .scan()
        .select_all()
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap();
    let mut layout = Layout::default();
    let mut paths = std::collections::HashSet::new();
    let mut total = 0;
    let mut file_bytes = 0u64;
    while let Some(task) = tasks.try_next().await.unwrap() {
        assert!(task.deletes().is_empty());
        assert!(paths.insert(task.data_file_path().to_owned()));
        assert!(paths.len() <= 32 && task.file_size_in_bytes() <= 64 << 20);
        let input = table.file_io().new_input(task.data_file_path()).unwrap();
        let bytes = input.read().await.unwrap();
        assert_eq!(bytes.len() as u64, task.file_size_in_bytes());
        file_bytes += task.file_size_in_bytes();
        let options = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options).unwrap();
        let physical = Schema::new(builder.schema().fields().clone());
        if let Some(previous) = &layout.physical_schema {
            assert_eq!(previous, &physical);
        }
        layout.physical_schema = Some(physical);
        let col = builder.schema().index_of("l_shipdate").unwrap();
        let meta = builder.metadata();
        layout
            .geometry
            .push(meta.row_groups().iter().map(|g| g.num_rows()).collect());
        let mut bounds = Vec::new();
        for (i, group) in meta.row_groups().iter().enumerate() {
            layout.groups.push(group.num_rows());
            for (j, chunk) in group.columns().iter().enumerate() {
                layout
                    .codecs
                    .insert(format!("{j}:{:?}", chunk.compression()));
            }
            let pages = meta.page_index_for_row_group(i);
            let locations = pages.page_locations(col).unwrap();
            let ColumnIndexMetaData::INT32(stats) = pages.column_index(col).unwrap() else {
                panic!("shipdate must be physical INT32")
            };
            use datafusion::parquet::file::statistics::Statistics;
            let Statistics::Int32(rg) = group.column(col).statistics().unwrap() else {
                panic!("expected INT32 row-group statistics")
            };
            assert_eq!(stats.min_values().iter().min(), rg.min_opt());
            assert_eq!(stats.max_values().iter().max(), rg.max_opt());
            assert_eq!(locations[0].first_row_index, 0);
            for (j, page) in locations.iter().enumerate() {
                let end = locations
                    .get(j + 1)
                    .map_or(group.num_rows(), |p| p.first_row_index);
                let len = usize::try_from(end - page.first_row_index).unwrap();
                let lo = *stats.min_value(j).unwrap();
                let hi = *stats.max_value(j).unwrap();
                assert!(len > 0 && lo <= hi);
                bounds.push((len, lo, hi));
                layout.pages += 1;
                // Days since 1970-01-01 at 1994-01-01 and 1995-01-01.
                if hi < 8766 || lo >= 9131 {
                    layout.outside_1994 += 1;
                    layout.excluded_rows += len;
                }
            }
        }
        let mut dates = Vec::new();
        for batch in builder.build().unwrap() {
            let batch = batch.unwrap();
            let date = batch
                .column(col)
                .as_any()
                .downcast_ref::<Date32Array>()
                .unwrap();
            assert_eq!(date.null_count(), 0);
            assert!(total + dates.len() + date.len() <= expected);
            dates.extend_from_slice(date.values());
        }
        layout.inversions += dates.windows(2).filter(|w| w[0] > w[1]).count();
        total += dates.len();
        let mut rest = dates.as_slice();
        for (len, lo, hi) in bounds {
            let (page, tail) = rest.split_at(len);
            assert_eq!(page.iter().min(), Some(&lo));
            assert_eq!(page.iter().max(), Some(&hi));
            rest = tail;
        }
        assert!(rest.is_empty());
    }
    assert_eq!(total, expected);
    writeln!(std::io::stderr().lock(), "date_layout {}", json!({
        "arm": arm, "rows": total, "files": paths.len(), "file_bytes": file_bytes,
        "file_group_rows": layout.geometry, "groups": layout.groups.len(), "shipdate_pages": layout.pages,
        "pages_outside_1994": layout.outside_1994, "eligible_excluded_rows": layout.excluded_rows,
        "inversions": layout.inversions, "codecs": layout.codecs,
    })).unwrap();
    layout
}

fn ident(name: &str) -> iceberg::TableIdent {
    iceberg::TableIdent::new(
        NamespaceIdent::new(WRITE_NS.into()),
        name.rsplit('.').next().unwrap().into(),
    )
}

// Every expanded id occurs once. Check every other column against its seed row,
// independent of file, batch, and SQL result order.
async fn verify(
    c: &mut FlightSqlServiceClient<Channel>,
    table: &str,
    seed: &RecordBatch,
    n: usize,
) {
    use arrow::array::{Array, Int64Array, UInt32Array};

    let info = c
        .execute(format!("SELECT * FROM {table}"), None)
        .await
        .unwrap();
    let mut seen = vec![false; n];
    for endpoint in info.endpoint {
        let mut stream = c.do_get(endpoint.ticket.unwrap()).await.unwrap();
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert_eq!(batch.schema(), seed.schema());
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.null_count(), 0);
            let indices = UInt32Array::from_iter_values(ids.values().iter().map(|&id| {
                let id = usize::try_from(id).unwrap();
                assert!(!std::mem::replace(&mut seen[id], true));
                (id % seed.num_rows()) as u32
            }));
            for j in 1..batch.num_columns() {
                let expected =
                    arrow::compute::take(seed.column(j).as_ref(), &indices, None).unwrap();
                assert_eq!(batch.column(j).as_ref(), expected.as_ref());
            }
        }
    }
    assert!(seen.into_iter().all(|v| v));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs engine/catalog-stack"]
async fn date_layout_authenticated_ab() {
    let factor = match std::env::var("LAKESPACE_DATE_LAYOUT_LARGE") {
        Err(std::env::VarError::NotPresent) => 1,
        Ok(v) if v == "1" => 256,
        _ => panic!("set LAKESPACE_DATE_LAYOUT_LARGE=1 or leave it unset"),
    };
    run_layout(factor, None).await;
    if let Some(input) = std::env::var_os("LAKESPACE_DATE_LAYOUT_SF5") {
        run_layout(256, Some(Path::new(&input))).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs engine/catalog-stack"]
async fn date_layout_authenticated_large_262144() {
    run_layout(256, None).await;
}

async fn run_layout(factor: usize, input: Option<&Path>) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let stack = CatalogStack::load();
    let read = stack.catalog_config(PLANNER);
    let write = stack.catalog_config(WRITER);
    let catalog = catalog::connect(&write).await.unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !catalog.namespace_exists(&ns).await.unwrap() {
        catalog
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    let suffix = uuid::Uuid::now_v7().simple();
    let db = format!("layout_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let small = format!("{schema}.small_{suffix}");
    let src = format!("{schema}.src_{suffix}");
    let base = format!("{schema}.base_{suffix}");
    let sorted = format!("{schema}.sorted_{suffix}");
    let dir = dir();
    let mut settings = json!({
        "listen":"127.0.0.1:0",
        "metrics_listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("tx_{suffix}"),"heartbeat_secs":1},
        "pools":[{"name":"default","max_concurrent":2,"queue_len":0,"memory_bytes":268435456,"statement_timeout_ms":60000}],
        "databases":[{"name":db,"iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,"scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},"ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "users":[{"name":"alice","salt":"0a0b","password_sha256":password_hash("0a0b","pw"),"default_role":"builder","roles":["builder"]}],
        "roles":[{"name":"builder","grants":[{"table":small},{"table":src},{"table":base},{"table":sorted}],
            "privileges":[{"privilege":"create","on":schema},{"privilege":"ownership","on":small},{"privilege":"ownership","on":src},
                          {"privilege":"ownership","on":base},{"privilege":"ownership","on":sorted}]}]
    });
    let sample = input.map(|p| {
        let file = dir.join("sample.parquet");
        let sample = reader::load(p, &file);
        settings["tables"] = json!([{"name":"tpch_src.tpch.lineitem","parquet":file}]);
        settings["roles"][0]["grants"]
            .as_array_mut()
            .unwrap()
            .push(json!({"table":"tpch_src.tpch.lineitem"}));
        sample
    });
    let path = dir.join("gateway.json");
    std::fs::write(&path, settings.to_string()).unwrap();
    let (gateway, address, startup) = start_lines(&path);
    let metrics = startup
        .iter()
        .find_map(|line| line.strip_prefix("lakespace-gateway metrics on http://"))
        .and_then(|address| address.strip_suffix("/metrics"))
        .unwrap();
    // This process has a single client. Take deltas around each fully drained
    // query, separate from the eligible pages found by reopening the files.
    let counters = [
        "row_groups_planned",
        "row_groups_pruned",
        "pages_pruned",
        "page_rows_pruned",
        "filter_rows_pruned",
        "rows_decoded",
        "parquet_bytes",
    ];
    let scan = || {
        let (_, body) = http_get(metrics, "/metrics");
        counters.map(|kind| {
            let key = format!("lakespace_gateway_scan_io_total{{kind=\"{kind}\"}} ");
            body.lines()
                .find_map(|line| line.strip_prefix(&key))
                .unwrap()
                .parse::<u64>()
                .unwrap()
        })
    };
    let mut writer = super::transactions::client(&address).await;
    writer.handshake("alice", "pw").await.unwrap();
    let mut created = Vec::new();
    let result = AssertUnwindSafe(async {
        let columns = "id BIGINT, l_shipdate DATE, l_commitdate DATE, l_receiptdate DATE,
            l_shipmode VARCHAR, l_shipinstruct VARCHAR, l_extendedprice DECIMAL(15,2),
            l_discount DECIMAL(15,2), l_quantity DECIMAL(15,2)";
        for t in [&small, &src, &base, &sorted] {
            query(&mut writer, &format!("CREATE TABLE {t} ({columns})"))
                .await
                .unwrap();
            created.push(t);
        }
        query(
            &mut writer,
            &format!("ALTER TABLE {sorted} CLUSTER BY (l_shipdate)"),
        )
        .await
        .unwrap();

        let (seed, n) = if let Some(sample) = &sample {
            // Sort both inputs with the same writer. The baseline key restores
            // file order, independent of partition scheduling on the source.
            query(&mut writer, &format!("ALTER TABLE {base} CLUSTER BY (id)"))
                .await
                .unwrap();
            let load = format!("INSERT INTO {src} SELECT * FROM tpch_src.tpch.lineitem");
            query(&mut writer, &load).await.unwrap();
            let seed = fetch(&mut writer, &format!("SELECT * FROM {src} ORDER BY id")).await;
            assert_eq!(seed.num_rows(), sample.rows.num_rows());
            assert_eq!(seed.num_columns(), sample.rows.num_columns());
            for (actual, expected) in seed.columns().iter().zip(sample.rows.columns()) {
                if expected.data_type() != &DataType::Utf8 {
                    assert_eq!(actual.data_type(), expected.data_type());
                }
                let actual = arrow::compute::cast(actual, expected.data_type()).unwrap();
                assert!(actual.as_ref() == expected.as_ref(), "Flight input differed from the pinned sample");
            }
            (seed, sample.rows.num_rows())
        } else {
            // Spread dates across both year boundaries with repeated keys and overlapping predicates.
            let date = |n: usize| {
                let (year, month, day) = match n {
                    0..=49 => (1994, 1, n),
                    50..=59 => (1995, 1, n - 50),
                    _ => (1995, 4, n - 60),
                };
                chrono::NaiveDate::from_ymd_opt(year, month, 1).unwrap() + chrono::Days::new(day as u64)
            };
            for start in (0..1024usize).step_by(128) {
                let values = (start..start + 128)
                    .map(|i| {
                        let s = i * 37 % 101;
                        let mode = ["MAIL", "SHIP", "AIR", "AIR REG", "TRUCK", "FOB", "RAIL"][i % 7];
                        let instruction = if i % 4 == 0 {
                            "DELIVER IN PERSON"
                        } else {
                            "NONE"
                        };
                        format!(
                            "({i}, DATE '{}', DATE '{}', DATE '{}', '{mode}', '{instruction}', {}.{:02}, 0.{:02}, {})",
                            date(s),
                            date(s + 1 + i % 5),
                            date(s + 3 + i % 7),
                            100 + i / 100,
                            i % 100,
                            i % 11,
                            1 + i % 50
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                query(&mut writer, &format!("INSERT INTO {small} VALUES {values}"))
                    .await
                    .unwrap();
            }
            let seed = fetch(&mut writer, &format!("SELECT * FROM {small} ORDER BY id")).await;
            assert_eq!(seed.num_rows(), 1024);
            let expanded = format!(
                "INSERT INTO {src} SELECT a.id + b.id * 1024, a.l_shipdate, a.l_commitdate,
                 a.l_receiptdate, a.l_shipmode, a.l_shipinstruct, a.l_extendedprice,
                 a.l_discount, a.l_quantity FROM {small} a CROSS JOIN
                 (SELECT id FROM {small} WHERE id < {factor}) b"
            );
            query(&mut writer, &expanded).await.unwrap();
            (seed, 1024 * factor)
        };
        verify(&mut writer, &src, &seed, n).await;
        let source = ident(&src);
        let pin = || async {
            let t = catalog.load_table(&source).await.unwrap();
            (t.metadata().uuid(), t.metadata().current_snapshot_id().unwrap())
        };
        let frozen = pin().await;
        for t in [&base, &sorted] {
            assert_eq!(pin().await, frozen);
            query(&mut writer, &format!("INSERT INTO {t} SELECT * FROM {src}"))
                .await
                .unwrap();
            assert_eq!(pin().await, frozen);
            verify(&mut writer, t, &seed, n).await;
        }
        let reader = catalog::connect_vending(&read).await.unwrap();
        let before = inspect(reader.as_ref(), &base, n, "base").await;
        let after = inspect(reader.as_ref(), &sorted, n, "sorted").await;
        assert_eq!(before.codecs, after.codecs);
        if sample.is_some() {
            assert_eq!(before.geometry, vec![vec![131072, n as i64 - 131072]]);
            assert_eq!(before.geometry, after.geometry);
            assert_eq!(before.physical_schema,after.physical_schema);
        }
        assert_eq!(after.inversions, 0);
        if factor > 1 {
            assert!(before.inversions > 0);
            assert!(before.groups.len() >= 2 && after.groups.len() >= 2);
            assert!(before.pages > before.groups.len() && after.pages > after.groups.len());
            assert!(after.excluded_rows > before.excluded_rows);
        }

        // Integer-cents oracle. Q12, Q3 and Q19 cover LINEITEM only.
        let count = DataType::Int64;
        let checks = [
            (
                "q6",
                "sum(l_extendedprice * l_discount)",
                "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
                 AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24",
                DataType::Decimal128(38, 4),
                if factor == 1 { "408.2593" } else { "104514.3808" },
            ),
            (
                "q12",
                "count(*)",
                "l_shipmode IN ('MAIL','SHIP') AND l_commitdate < l_receiptdate
                 AND l_shipdate < l_commitdate AND l_receiptdate >= DATE '1994-01-01'
                 AND l_receiptdate < DATE '1995-01-01'",
                count.clone(),
                if factor == 1 { "68" } else { "17408" },
            ),
            (
                "q3",
                "count(*)",
                "l_shipdate > DATE '1995-03-15'",
                count.clone(),
                if factor == 1 { "415" } else { "106240" },
            ),
            (
                "q19",
                "count(*)",
                "l_shipmode IN ('AIR','AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON'
                 AND l_quantity BETWEEN 1 AND 30",
                count,
                if factor == 1 { "44" } else { "11264" },
            ),
            (
                "full",
                "sum(l_extendedprice)",
                "TRUE",
                DataType::Decimal128(25, 2),
                if factor == 1 { "107637.76" } else { "27555266.56" },
            ),
        ];
        for (i, (label, expr, filter, ty, expected)) in checks.into_iter().enumerate() {
            for (layout, t) in [("base", &base), ("sorted", &sorted)] {
                let sql = format!("SELECT {expr} AS result_value FROM {t} WHERE {filter}");
                if let Some(sample) = &sample {
                    let current = catalog.load_table(&ident(t)).await.unwrap();
                    let snapshot = (
                        current.metadata().uuid(),
                        current.metadata().current_snapshot_id().unwrap(),
                    );
                    reader::Trial {
                        label, arm: layout, table: t, sql: &sql,
                        expected: &sample.expected[i], ty: &ty, n,
                    }.measure(&settings, &dir).await;
                    let end = catalog.load_table(&ident(t)).await.unwrap();
                    assert_eq!(snapshot, (
                        end.metadata().uuid(),
                        end.metadata().current_snapshot_id().unwrap(),
                    ));
                    assert_eq!(pin().await, frozen);
                    continue;
                }
                let start = scan();
                let result = fetch(&mut writer, &sql).await;
                let end = scan();
                assert_eq!(result.num_columns(), 1);
                assert_eq!(result.column(0).data_type(), &ty);
                assert_eq!(rows(&[result]), vec![expected], "{label}");
                let delta: serde_json::Value = counters.iter().enumerate()
                    .map(|(i, key)| (key.to_string(), json!(end[i].checked_sub(start[i]).unwrap())))
                    .collect();
                writeln!(std::io::stderr().lock(), "date_layout {}", json!({
                    "rows": n, "query": label, "arm": layout, "typed_oracle": true,
                    "result": expected, "gateway_scan_delta": delta,
                })).unwrap();
            }
        }
    })
    .catch_unwind()
    .await;
    drop(writer);
    let mut cleanup = super::transactions::client(&address).await;
    cleanup.handshake("alice", "pw").await.unwrap();
    let mut failed = 0;
    for t in created.into_iter().rev() {
        failed += usize::from(
            query(&mut cleanup, &format!("DROP TABLE {t}"))
                .await
                .is_err(),
        );
    }
    drop(gateway);
    std::fs::remove_dir_all(dir).unwrap();
    if let Err(error) = result {
        std::panic::resume_unwind(error);
    }
    assert_eq!(failed, 0);
}

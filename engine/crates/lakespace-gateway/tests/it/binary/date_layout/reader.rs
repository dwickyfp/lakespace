//! Opt-in diagnostic. The input must be a pinned, disjoint LINEITEM sample
//! in source order. Do not include or fetch private rows in the repository.
use super::*;
use arrow::array::{Array, ArrayRef, Date32Array, Decimal128Array, Int64Array};
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::collections::{BTreeMap, HashSet};

pub(super) struct Sample {
    pub(super) rows: RecordBatch,
    pub(super) expected: [String; 5],
}

fn array<T: 'static>(a: &ArrayRef) -> &T {
    a.as_any().downcast_ref::<T>().unwrap()
}

pub(super) fn load(path: &Path, output: &Path) -> Sample {
    let hash = std::env::var("LAKESPACE_DATE_LAYOUT_SHA256").expect("pin the input SHA-256");
    assert!(path.is_file() && path.metadata().unwrap().len() <= 64 << 20);
    let bytes = std::fs::read(path).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&bytes)), hash);
    let builder =
        ParquetRecordBatchReaderBuilder::try_new(prost::bytes::Bytes::from(bytes)).unwrap();
    let n = usize::try_from(builder.metadata().file_metadata().num_rows()).unwrap();
    assert!((131_073..=262_144).contains(&n));
    let names = [
        "l_shipdate",
        "l_commitdate",
        "l_receiptdate",
        "l_shipmode",
        "l_shipinstruct",
        "l_extendedprice",
        "l_discount",
        "l_quantity",
        "l_orderkey",
        "l_linenumber",
    ];
    let indices = names.map(|name| builder.schema().index_of(name).unwrap());
    let mask = datafusion::parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), indices);
    let batches = builder
        .with_projection(mask)
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let input = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(input.num_rows(), n);
    let mut fields = vec![Field::new("id", DataType::Int64, true)];
    let mut columns = vec![Arc::new(Int64Array::from_iter_values(0..n as i64)) as ArrayRef];
    for name in names {
        let a = input.column_by_name(name).unwrap();
        assert_eq!(a.null_count(), 0);
        let to = match name {
            "l_shipdate" | "l_commitdate" | "l_receiptdate" => {
                assert_eq!(a.data_type(), &DataType::Date32);
                DataType::Date32
            }
            "l_shipmode" | "l_shipinstruct" => {
                assert!(matches!(
                    a.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ));
                DataType::Utf8
            }
            "l_orderkey" | "l_linenumber" => {
                assert!(matches!(a.data_type(), DataType::Int32 | DataType::Int64));
                DataType::Int64
            }
            _ => {
                assert!(matches!(a.data_type(), DataType::Decimal128(1..=15, 2)));
                DataType::Decimal128(15, 2)
            }
        };
        let values = arrow::compute::cast(a, &to).unwrap();
        assert_eq!(values.null_count(), 0);
        fields.push(Field::new(name, to, true));
        columns.push(values);
    }
    let order = array::<Int64Array>(&columns[9]);
    let line = array::<Int64Array>(&columns[10]);
    let mut keys = HashSet::with_capacity(n);
    for i in 0..n {
        assert!(
            keys.insert((order.value(i), line.value(i))),
            "duplicate LINEITEM key"
        );
    }
    // The dense id preserves source order and permits a full multiset comparison.
    fields.truncate(9);
    columns.truncate(9);
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let mut w =
        ArrowWriter::try_new(std::fs::File::create(output).unwrap(), rows.schema(), None).unwrap();
    w.write(&rows).unwrap();
    w.close().unwrap();
    let date = |j, i| array::<Date32Array>(rows.column(j)).value(i);
    let number = |j, i| array::<Decimal128Array>(rows.column(j)).value(i);
    let mode = array::<StringArray>(rows.column(4));
    let instruction = array::<StringArray>(rows.column(5));
    let (mut q6, mut q12, mut q3, mut q19, mut full) = (0i128, 0, 0, 0, 0i128);
    for i in 0..n {
        let (ship, commit, receipt) = (date(1, i), date(2, i), date(3, i));
        let (price, discount, qty) = (number(6, i), number(7, i), number(8, i));
        assert!(price > 0 && (0..=10).contains(&discount) && (100..=5000).contains(&qty));
        if (8766..9131).contains(&ship) && (5..=7).contains(&discount) && qty < 2400 {
            q6 += price * discount;
        }
        if matches!(mode.value(i), "MAIL" | "SHIP")
            && ship < commit
            && commit < receipt
            && (8766..9131).contains(&receipt)
        {
            q12 += 1;
        }
        if ship > 9204 {
            q3 += 1;
        }
        if matches!(mode.value(i), "AIR" | "AIR REG")
            && instruction.value(i) == "DELIVER IN PERSON"
            && (100..=3000).contains(&qty)
        {
            q19 += 1;
        }
        full += price;
    }
    assert!(q6 > 0 && q12 > 0 && q3 > 0 && q19 > 0);
    let expected = [
        format!("{}.{:04}", q6 / 10000, q6 % 10000),
        q12.to_string(),
        q3.to_string(),
        q19.to_string(),
        format!("{}.{:02}", full / 100, full % 100),
    ];
    eprintln!("date_layout_sample sha256={hash} unique_keys={n}");
    Sample { rows, expected }
}

type Counters = BTreeMap<&'static str, u64>;

fn counters(address: &str) -> Counters {
    let (status, body) = http_get(address, "/metrics");
    assert_eq!(status, "HTTP/1.1 200 OK");
    let value = |key: &str| {
        let mut matches = body.lines().filter_map(|l| l.strip_prefix(key));
        let n = matches
            .next()
            .unwrap_or_else(|| panic!("missing {key}"))
            .parse::<u64>()
            .unwrap();
        assert!(matches.next().is_none(), "duplicate {key}");
        n
    };
    let mut values = Counters::new();
    for (kind, _) in lakespace_iceberg::io_stats::snapshot() {
        values.insert(
            kind,
            value(&format!(
                "lakespace_gateway_scan_io_total{{kind=\"{kind}\"}} "
            )),
        );
    }
    values.insert(
        "result_hits",
        value("lakespace_gateway_result_cache_hits_total "),
    );
    values.insert(
        "result_disabled",
        value("lakespace_gateway_result_cache_lookups_total{reason=\"disabled\"} "),
    );
    values
}

pub(super) struct Trial<'a> {
    pub(super) label: &'a str,
    pub(super) arm: &'a str,
    pub(super) table: &'a str,
    pub(super) sql: &'a str,
    pub(super) expected: &'a str,
    pub(super) ty: &'a DataType,
    pub(super) n: usize,
}

impl Trial<'_> {
    pub(super) async fn measure(&self, settings: &serde_json::Value, dir: &Path) {
        // Use the same vended planner and pool, with no writer or source-table grants.
        let mut config = settings.clone();
        config["tables"] = json!([]);
        config["roles"][0]["grants"] = json!([{"table":self.table}]);
        config["roles"][0]["privileges"] = json!([]);
        let path = dir.join("reader.json");
        // Each query/arm gets a fresh process. A warm run is its immediate
        // repeat, with no verification scans or unrelated SQL in between.
        for profile in ["default", "decoded_only", "page_index"] {
            config["coordinator"]["name"] =
                json!(format!("reader_{}", uuid::Uuid::now_v7().simple()));
            if profile == "decoded_only" {
                // Same decoded budget as the 256 MiB pool. With no block cache,
                // each parquet_reads increment is one successful FileRead call.
                let decoded = (268_435_456_u64 / 10 / 4) * 3;
                config["data_cache_bytes"] = json!(decoded);
                config["decoded_cache_bytes"] = json!(decoded);
            } else if profile == "page_index" {
                config["data_cache_bytes"] = json!(0);
                config["decoded_cache_bytes"] = json!(0);
            }
            std::fs::write(&path, config.to_string()).unwrap();
            let (_gateway, address, startup) = start_lines(&path);
            let metrics = startup
                .iter()
                .find_map(|l| l.strip_prefix("lakespace-gateway metrics on http://"))
                .and_then(|s| s.strip_suffix("/metrics"))
                .unwrap();
            let mut client = super::super::transactions::client(&address).await;
            client.handshake("alice", "pw").await.unwrap();
            query(&mut client, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
                .await
                .unwrap();
            for phase in ["cold", "warm"] {
                let start = counters(metrics);
                if phase == "cold" {
                    assert_eq!(start["parquet_reads"], 0);
                    assert_eq!(start["plain_ranges"], 0);
                }
                let result = fetch(&mut client, self.sql).await;
                let mut d = counters(metrics);
                for (key, value) in &mut d {
                    *value = value.checked_sub(start[key]).unwrap();
                }
                assert_eq!(result.num_columns(), 1);
                assert_eq!(result.column(0).data_type(), self.ty);
                assert_eq!(rows(&[result]), vec![self.expected]);
                assert_eq!(d["result_hits"], 0);
                assert_eq!(d["result_disabled"], 1);
                assert!(d["plain_ranges"] > 0 && d["rows_out"] > 0);
                assert_eq!(d["data_disk_cache_hits"], 0);
                assert_eq!(d["parquet_reads"] == 0, d["parquet_bytes"] == 0);
                if phase == "cold" {
                    assert!(d["parquet_bytes"] > d["footer_bytes"] && d["rows_decoded"] > 0);
                }
                if profile == "page_index" {
                    assert_eq!(d["decoded_cache_hits"] + d["decoded_cache_misses"], 0);
                } else {
                    assert!(d["decoded_cache_hits"] + d["decoded_cache_misses"] > 0);
                    assert_eq!(d["rows_decoded"] == 0, d["decoded_cache_misses"] == 0);
                    assert_eq!(d["pages_pruned"] + d["page_rows_pruned"], 0);
                }
                if profile != "default" {
                    assert_eq!(d["data_cache_hits"] + d["data_cache_misses"], 0);
                }
                if d["parquet_bytes"] == 0 {
                    assert!(d["decoded_cache_hits"] + d["data_cache_hits"] > 0);
                }
                // One block-cache request may fetch several disjoint runs.
                // Never label those logical reads as provider calls or HTTP GETs.
                let calls = if d["data_cache_misses"] == 0 {
                    Some(d["parquet_reads"])
                } else {
                    None
                };
                writeln!(std::io::stderr().lock(),"date_layout_reader {}",json!({
                    "rows":self.n,"query":self.label,"arm":self.arm,"profile":profile,"phase":phase,
                    "typed_oracle":true,"result":self.expected,"gateway_scan_delta":d,
                    "parquet_provider_calls":calls,"parquet_provider_bytes":d["parquet_bytes"],
                    "page_index_reader":profile=="page_index"
                })).unwrap();
            }
        }
    }
}

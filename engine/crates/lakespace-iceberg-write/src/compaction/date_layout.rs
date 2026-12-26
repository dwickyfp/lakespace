//! Exercise the single-key BINPACK ordering and the actual staged writer.
//! This is one synthetic group. Neither arm commits or declares a sort order.
use super::{CompactionOptions, SortKey, cluster_ids, sorted};
use crate::{
    clustering, files,
    intent::{IntentStore, TxnState},
    rest::{CommitOutcome, CommitPort},
    txn::{Coordinator, parse_ident},
};
use datafusion::{
    arrow::{
        array::{
            Array, Date32Array, Decimal128Array, Int32Array, RecordBatch, StringArray, UInt32Array,
        },
        compute::{concat_batches, take_record_batch},
    },
    common::tree_node::{TreeNode, TreeNodeRecursion},
    prelude::{ParquetReadOptions, SessionContext},
};
use iceberg::{
    TableIdent, TableRequirement, TableUpdate,
    io::FileIO,
    spec::{
        FormatVersion, NestedField, PartitionSpec, PrimitiveType as P, Schema, SortOrder,
        TableMetadataBuilder, Type,
    },
    table::Table,
};
use lakespace_iceberg::{StorageProfile, StorageProfiles};
use parquet::{
    arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::{metadata::PageIndexPolicy, page_index::column_index::ColumnIndexMetaData},
};
use std::{collections::HashMap, fs::File, path::Path, sync::Arc};

struct Local(Table);
#[async_trait::async_trait]
impl CommitPort for Local {
    async fn load(&self, id: &TableIdent, _: &FileIO) -> iceberg::Result<Table> {
        assert_eq!(id, self.0.identifier());
        Ok(self.0.clone())
    }
    async fn commit(
        &self,
        _: &TableIdent,
        _: Vec<TableRequirement>,
        _: Vec<TableUpdate>,
    ) -> iceberg::Result<CommitOutcome> {
        panic!("layout test cannot commit")
    }
}

const N: usize = 128 * 1024 + 8192;
// Q12, Q6, Q3 and Q19 static scan controls, without their joins or aggregates.
const FILTERS: [&str; 4] = [
    "mode IN ('MAIL','SHIP') AND l_shipdate < cdate AND cdate < receipt AND receipt >= DATE '1994-01-01' AND receipt < DATE '1995-01-01'",
    "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND discount BETWEEN 0.05 AND 0.07 AND qty < 24",
    "l_shipdate > DATE '1995-03-15'",
    "mode IN ('AIR','AIR REG') AND instruction='DELIVER IN PERSON' AND qty BETWEEN 1 AND 30",
];

fn fixture() -> (Schema, RecordBatch, [Vec<i32>; 4]) {
    let decimal = P::Decimal {
        precision: 12,
        scale: 2,
    };
    let schema = Schema::builder()
        .with_fields(
            [
                ("rid", P::Int),
                ("l_shipdate", P::Date),
                ("cdate", P::Date),
                ("receipt", P::Date),
                ("discount", decimal.clone()),
                ("price", decimal),
                ("qty", P::Int),
                ("mode", P::String),
                ("instruction", P::String),
            ]
            .into_iter()
            .enumerate()
            .map(|(i, (name, t))| {
                NestedField::optional(i as i32 + 1, name, Type::Primitive(t)).into()
            }),
        )
        .build()
        .unwrap();
    let mut expected: [Vec<i32>; 4] = Default::default();
    let mut seed = 0x3ba6_0d22_9c71_a102u64;
    let mut rows = Vec::with_capacity(N);
    for i in 0..N as i32 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let day = match i {
            0 => 8765,
            1 => 8766,
            2 => 9130,
            3 => 9131,
            4 => 9204,
            _ => 8000 + (seed % 2400) as i32,
        };
        let l_shipdate = (i % 97 != 96).then_some(day);
        let commit = day + ((seed >> 12) % 7) as i32;
        let receipt = day + ((seed >> 20) % 12) as i32;
        let discount = ((seed >> 28) % 13) as i128 - 1;
        let price = match i {
            0 => -999_999_999_999,
            1 => 999_999_999_999,
            _ => i128::from(i) - 70000,
        };
        let qty = ((seed >> 36) % 48) as i32;
        let mode = ((seed >> 44) % 8) as i32;
        rows.push((l_shipdate, commit, receipt, discount, price, qty, mode));
        for (j, keep) in [
            mode <= 1
                && l_shipdate.is_some_and(|s| s < commit)
                && commit < receipt
                && (8766..9131).contains(&receipt),
            l_shipdate.is_some_and(|s| (8766..9131).contains(&s))
                && (5..=7).contains(&discount)
                && qty < 24,
            l_shipdate.is_some_and(|s| s > 9204),
            (2..=3).contains(&mode) && i % 3 == 0 && (1..=30).contains(&qty),
        ]
        .into_iter()
        .enumerate()
        {
            if keep {
                expected[j].push(i);
            }
        }
    }
    let decimal = |v: Vec<i128>| {
        Arc::new(
            Decimal128Array::from(v)
                .with_precision_and_scale(12, 2)
                .unwrap(),
        )
    };
    let batch = RecordBatch::try_new(
        files::arrow_schema(&schema).unwrap(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..N as i32)),
            Arc::new(Date32Array::from_iter(rows.iter().map(|r| r.0))),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Date32Array::from_iter_values(rows.iter().map(|r| r.2))),
            decimal(rows.iter().map(|r| r.3).collect()),
            decimal(rows.iter().map(|r| r.4).collect()),
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.5))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| {
                [
                    "MAIL", "SHIP", "AIR", "AIR REG", "FOB", "RAIL", "TRUCK", "OTHER",
                ][r.6 as usize]
            }))),
            Arc::new(StringArray::from_iter_values((0..N).map(|i| {
                if i % 3 == 0 {
                    "DELIVER IN PERSON"
                } else {
                    "COLLECT COD"
                }
            }))),
        ],
    )
    .unwrap();
    (schema, batch, expected)
}

async fn inspect(path: &Path, source: &RecordBatch, clustered: bool, expected: &[Vec<i32>; 4]) {
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
        File::open(path).unwrap(),
        ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
    )
    .unwrap();
    let md = builder.metadata().clone();
    let schema = builder.schema().clone();
    for (i, f) in schema.fields().iter().enumerate() {
        assert_eq!(f.metadata()["PARQUET:field_id"], (i + 1).to_string());
        assert_eq!(f.name(), source.schema().field(i).name());
    }
    let batches = builder
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let all = concat_batches(&schema, &batches).unwrap();
    let days = all
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(all.num_rows(), N);
    assert!(days.null_count() > 0);
    assert_eq!(days.iter().is_sorted(), clustered);
    // Equal dates need no tie order. Compare all typed columns by unique input id.
    let ids = all.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
    let mut inverse = vec![0u32; N];
    for (pos, id) in ids.iter().enumerate() {
        inverse[id.unwrap() as usize] = pos as u32;
    }
    let restored = take_record_batch(&all, &UInt32Array::from(inverse)).unwrap();
    assert_eq!(restored.columns(), source.columns());
    assert_eq!(md.num_row_groups(), 2);
    let mut base = 0;
    let mut pages = Vec::new();
    let mut dictionaries = 0;
    for (g, rg) in md.row_groups().iter().enumerate() {
        let index = md.page_index_for_row_group(g);
        for (i, col) in rg.columns().iter().enumerate() {
            assert!(matches!(col.compression(), Compression::ZSTD(_)));
            dictionaries += usize::from(col.dictionary_page_offset().is_some());
            let loc = index.offset_index(i).unwrap().page_locations();
            assert!(!loc.is_empty());
            assert_eq!(loc[0].first_row_index, 0);
            assert_eq!(index.column_index(i).unwrap().num_pages(), loc.len() as u64);
        }
        let ColumnIndexMetaData::INT32(idx) = index.column_index(1).unwrap() else {
            panic!("date index")
        };
        let loc = index.offset_index(1).unwrap().page_locations();
        for (j, page) in loc.iter().enumerate() {
            let lo = page.first_row_index as usize;
            let hi = loc
                .get(j + 1)
                .map_or(rg.num_rows(), |next| next.first_row_index) as usize;
            assert!(hi > lo && hi <= rg.num_rows() as usize);
            let dates = days.slice(base + lo, hi - lo);
            assert_eq!(idx.min_value(j).copied(), dates.iter().flatten().min());
            assert_eq!(idx.max_value(j).copied(), dates.iter().flatten().max());
            assert_eq!(idx.null_count(j), Some(dates.null_count() as i64));
            pages.push(hi - lo);
        }
        base += rg.num_rows() as usize;
    }
    assert_eq!(base, N);
    eprintln!(
        "clustered={clustered} bytes={} date_page_rows={pages:?} dictionary_chunks={dictionaries}",
        path.metadata().unwrap().len()
    );
    let ctx = SessionContext::new();
    ctx.register_parquet(
        "items",
        path.to_str().unwrap(),
        ParquetReadOptions::default(),
    )
    .await
    .unwrap();
    for ((sql, want), q) in FILTERS.iter().zip(expected).zip([12, 6, 3, 19]) {
        let mut got = vec![];
        let plan = ctx
            .sql(&format!("SELECT rid FROM items WHERE {sql}"))
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        for b in datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx())
            .await
            .unwrap()
        {
            got.extend(
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .iter()
                    .map(Option::unwrap),
            );
        }
        let mut pruned_rows = 0;
        plan.apply(|p| {
            if p.is::<datafusion::datasource::source::DataSourceExec>() {
                let m = lakespace_iceberg::parquet_read::Pruned::of(p.as_ref());
                pruned_rows += m.page_rows;
                eprintln!(
                    "q={q} hits={} groups_pruned={} pages_pruned={} page_rows_pruned={}",
                    got.len(),
                    m.row_groups,
                    m.pages,
                    m.page_rows
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        if clustered && matches!(q, 12 | 6) {
            assert!(pruned_rows > 0, "no page-index pruning for Q{q}");
        }
        got.sort_unstable();
        assert!(!want.is_empty());
        assert_eq!(&got, want);
    }
}

#[tokio::test]
async fn single_date_key_preserves_rows_and_page_bounds() {
    let dir = tempfile::tempdir().unwrap();
    let profile = StorageProfile::local_fs(dir.path());
    let (schema, source, expected) = fixture();
    for clustered in [false, true] {
        let mut props = HashMap::from([
            ("write.parquet.compression-codec".into(), "zstd".into()),
            ("write.target-file-size-bytes".into(), "16777216".into()),
        ]);
        if clustered {
            props.insert(
                clustering::CLUSTER_PROPERTY.into(),
                clustering::property(&[2]),
            );
        }
        let name = "ns.items";
        let metadata = TableMetadataBuilder::new(
            schema.clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            format!("{}/items", profile.root_uri()),
            FormatVersion::V2,
            props,
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let table = Table::builder()
            .identifier(parse_ident(name).unwrap())
            .metadata(metadata)
            .file_io(profile.file_io().unwrap())
            .runtime(iceberg::Runtime::try_current().unwrap())
            .build()
            .unwrap();
        let c = Coordinator {
            port: Arc::new(Local(table)),
            store: IntentStore::open(dir.path().join("intents")).unwrap(),
            profiles: StorageProfiles::new().with_profile("local", profile.clone()),
            profile: "local".into(),
        };
        let mut txn = c.begin(name, "append").await.unwrap();
        assert_eq!(txn.base.metadata().default_sort_order_id(), 0);
        assert_eq!(
            files::WriteOptions::from_table(txn.base.metadata())
                .unwrap()
                .target_file_size,
            16 * 1024 * 1024
        );
        let keys = cluster_ids(&txn.base, &CompactionOptions::default());
        let rows = if clustered {
            assert_eq!(keys, [2]);
            let fields = clustering::keys(txn.base.metadata());
            assert_eq!(fields, [(2, "l_shipdate".to_owned())]);
            sorted(
                &txn,
                false,
                vec![source.clone()],
                &[SortKey::asc(&fields[0].1)],
            )
            .unwrap()
        } else {
            assert!(keys.is_empty());
            source.clone()
        };
        let files = c
            .write_local(&txn, "layout", false, vec![rows])
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let file = &files[0].file;
        assert_eq!(file.record_count(), N as u64);
        assert_eq!(file.sort_order_id().unwrap_or_default(), 0);
        let path = Path::new(file.file_path().strip_prefix("file:").unwrap());
        assert_eq!(path.metadata().unwrap().len(), file.file_size_in_bytes());
        inspect(path, &source, clustered, &expected).await;
        c.abort(&mut txn, "discard layout fixture").await.unwrap();
        assert_eq!(txn.intent.state, TxnState::Aborted);
        assert!(!path.exists());
    }
}

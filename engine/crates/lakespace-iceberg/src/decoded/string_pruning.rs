//! String bounds require both stable field identity and trustworthy ordering.
use super::*;
use datafusion::arrow::array::StringArray;
use datafusion::logical_expr::Operator;
use datafusion::parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{ColumnOrder, SortOrder},
    data_type::ByteArray,
    file::{
        metadata::{FileMetaData, ParquetMetaData},
        properties::WriterProperties,
        statistics::Statistics,
    },
};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, lit};
use iceberg::{
    io::{FileIOBuilder, MemoryStorageFactory},
    spec::{NestedField, PrimitiveType, Schema, Type},
};

fn schema(key: &str) -> Schema {
    Schema::builder()
        .with_fields([Arc::new(NestedField::optional(
            37,
            key,
            Type::Primitive(PrimitiveType::String),
        ))])
        .build()
        .unwrap()
}

fn fixture() -> (RecordBatch, bytes::Bytes) {
    let arrow = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema("mode")).unwrap());
    let b = RecordBatch::try_new(
        arrow,
        vec![Arc::new(StringArray::from(vec![
            Some("東京"),
            None,
            Some("船"),
        ]))],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), b.schema(), None).unwrap();
    writer.write(&b).unwrap();
    (b, writer.into_inner().unwrap().into())
}

fn equals(value: &'static str) -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(
        Arc::new(Column::new("mode", 0)),
        Operator::Eq,
        lit(value),
    ))
}

fn remaining(arrow: &SchemaRef, md: &ParquetMetaData, value: &'static str) -> usize {
    let p = PruningPredicateBuilder::new()
        .with_file_schema(arrow.clone())
        .try_build(equals(value))
        .unwrap();
    let mut f = RowGroupAccessPlanFilter::new(ParquetAccessPlan::new_all(md.num_row_groups()));
    f.prune_by_statistics_with_metadata(
        arrow,
        md,
        &p,
        &ParquetFileMetrics::new(0, "file", &ExecutionPlanMetricsSet::new()),
    );
    f.remaining_row_group_count()
}

#[test]
fn string_order_and_field_identity() {
    let (b, data) = fixture();
    let original = schema("mode");
    let arrow = b.schema();
    let reader = ParquetRecordBatchReaderBuilder::try_new(data).unwrap();
    let meta = reader.metadata();
    let file = meta.file_metadata();
    let desc = file.schema_descr();
    assert!(same_string_key(&arrow, desc));
    let renamed = schema("new_name");
    assert!(!crate::parquet_read::eligible(
        [&original, &renamed],
        &renamed,
        &[37],
        false,
        false
    ));
    let renamed = iceberg::arrow::schema_to_arrow_schema(&renamed)
        .unwrap()
        .project(&[0])
        .unwrap();
    assert!(!same_string_key(&Arc::new(renamed), desc));
    for (ty, id) in [
        (DataType::Binary, "37"),
        (DataType::Float64, "37"),
        (DataType::Utf8, "99"),
    ] {
        let field = datafusion::arrow::datatypes::Field::new("mode", ty, true).with_metadata([(
            datafusion::parquet::arrow::PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]);
        let keys = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![field]));
        assert!(!same_string_key(&keys, desc));
    }

    let remaining = |md: &ParquetMetaData| remaining(&arrow, md, "AIR");
    assert_eq!(remaining(meta), 0);
    for order in [
        None,
        Some(ColumnOrder::UNDEFINED),
        Some(ColumnOrder::UNKNOWN),
        Some(ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED)),
    ] {
        let f = FileMetaData::new(
            file.version(),
            file.num_rows(),
            None,
            None,
            file.schema_descr_ptr(),
            order.map(|o| vec![o]),
        );
        assert_eq!(
            remaining(&ParquetMetaData::new(f, meta.row_groups().to_vec())),
            1
        );
    }
    let mut groups = meta.row_groups().to_vec();
    let legacy = Statistics::byte_array(
        Some(ByteArray::from("東京")),
        Some(ByteArray::from("船")),
        None,
        Some(1),
        true,
    );
    groups[0].columns_mut()[0] = groups[0]
        .column(0)
        .clone()
        .into_builder()
        .set_statistics(legacy)
        .build()
        .unwrap();
    assert_eq!(remaining(&ParquetMetaData::new(file.clone(), groups)), 1);
}

#[test]
fn truncated_multibyte_bounds_retain_matching_rows() {
    let (b, _) = fixture();
    let props = WriterProperties::builder()
        .set_statistics_truncate_length(Some(3))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), b.schema(), Some(props)).unwrap();
    writer.write(&b).unwrap();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(writer.into_inner().unwrap()))
            .unwrap();
    let meta = reader.metadata();
    let stats = meta.row_group(0).column(0).statistics().unwrap();
    assert!(!stats.min_is_exact());
    assert_eq!(remaining(&b.schema(), meta, "東京"), 1);
    assert_eq!(remaining(&b.schema(), meta, "船"), 1);
}

#[tokio::test]
async fn only_static_string_bounds_skip_before_decoding() {
    let (batch, data) = fixture();
    let arrow = batch.schema();
    let size = data.len() as u64;
    let path = "memory://footer-test/data/static.parquet";
    let io = FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build();
    io.new_output(path).unwrap().write(data).await.unwrap();
    let range = Range {
        path: path.into(),
        size,
        start: 0,
        length: size,
    };
    let expr = equals("AIR");
    // Disable early row filtering. Only row-group pruning can skip the batch.
    let trial = Arc::new(FilterTrial::default());
    trial.seen.store(TRIAL_ROWS, Ordering::Relaxed);
    let mut shared = Shared {
        file_io: PartitionIo {
            io,
            bytes: Arc::default(),
            vended: None,
            by_name: None,
        },
        by_id: None,
        table_schema: arrow.clone(),
        output: arrow.clone(),
        pruning: Some(
            PruningPredicateBuilder::new()
                .with_file_schema(arrow.clone())
                .try_build(expr.clone())
                .unwrap(),
        ),
        dynamic: vec![],
        dynamic_rows: None,
        static_rows: Some(RowFilter::new(expr.clone(), &arrow, trial, FilterKind::Static).unwrap()),
        batch_size: 8192,
        footer_hint: 65536,
    };
    assert!(range_batches(&shared, &range).await.unwrap().is_empty());
    shared.static_rows = None;
    assert_eq!(range_batches(&shared, &range).await.unwrap().len(), 1);
    shared.pruning = None;
    shared.dynamic.push(expr);
    let mut pieces = range_batches(&shared, &range).await.unwrap();
    assert_eq!(pieces.pop().unwrap().widen(&arrow).unwrap(), batch);
}

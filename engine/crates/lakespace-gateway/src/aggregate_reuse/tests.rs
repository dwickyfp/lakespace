use super::*;
use arrow::array::{Decimal128Array, Int64Array, RecordBatch};
use arrow::compute::concat_batches;
use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTableConfig, ListingTableUrl};
use datafusion::datasource::{MemTable, TableProvider, provider_as_source};
use datafusion::functions_aggregate::expr_fn::{sum, sum_distinct};
use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};
use datafusion::optimizer::OptimizerContext;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakespace_iceberg::descriptor::TableBinding;
use object_store::{ObjectStoreExt, memory::InMemory, path::Path};

fn fixture_rule() -> AggregateReuse {
    AggregateReuse {
        immutable_parquet: true,
    }
}

const URL: &str = "memory://examples/input/";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Decimal128(15, 2), true),
    ]))
}

fn listing() -> Result<Arc<dyn TableProvider>> {
    let options =
        ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension(".parquet");
    let cfg = ListingTableConfig::new(ListingTableUrl::parse(URL)?)
        .with_listing_options(options)
        .with_schema(schema());
    Ok(Arc::new(ListingTable::try_new(cfg)?))
}

fn dimension(name: &str, keys: Vec<Option<i64>>) -> Result<LogicalPlanBuilder> {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(keys))])?;
    let table = MemTable::try_new(schema, vec![vec![batch]])?;
    LogicalPlanBuilder::scan(name, provider_as_source(Arc::new(table)), None)
}

#[derive(Clone, Copy)]
enum Case {
    Eligible,
    Filtered,
    Limited,
    Distinct,
    Outer,
}

// The optimizer runs after decorrelation and projection pushdown. Keep
// these names unrelated to benchmark SQL and build that shape directly.
fn query(
    left: Arc<dyn TableProvider>,
    right: Arc<dyn TableProvider>,
    case: Case,
) -> Result<LogicalPlan> {
    let groups = LogicalPlanBuilder::scan("inputs", provider_as_source(left), None)?
        .aggregate([col("inputs.k")], [sum(col("inputs.v"))])?
        .build()?;
    let value = Expr::Column(groups.schema().columns()[1].clone());
    let selected = LogicalPlanBuilder::from(groups)
        .filter(value.gt(lit(ScalarValue::Decimal128(Some(30_000), 25, 2))))?
        .project([col("inputs.k")])?
        .alias("selected")?
        .build()?;
    let mut picked = dimension("d", vec![Some(1), Some(1), Some(2), Some(3), Some(4), None])?
        .join(
            selected,
            JoinType::LeftSemi,
            (vec!["d.k"], vec!["selected.k"]),
            None,
        )?;
    if matches!(case, Case::Limited) {
        picked = picked.limit(0, Some(1))?;
    }
    let filters = if matches!(case, Case::Filtered) {
        vec![col("inputs.v").is_not_null()]
    } else {
        vec![]
    };
    let facts = LogicalPlan::TableScan(
        datafusion::logical_expr::TableScanBuilder::new("inputs", provider_as_source(right))
            .with_filters(filters)
            .build()?,
    );
    let agg = if matches!(case, Case::Distinct) {
        sum_distinct(col("inputs.v"))
    } else {
        sum(col("inputs.v"))
    };
    let kind = if matches!(case, Case::Outer) {
        JoinType::Left
    } else {
        JoinType::Inner
    };
    dimension(
        "extra",
        vec![Some(1), Some(1), Some(2), Some(3), Some(4), None],
    )?
    .join(
        picked.build()?,
        JoinType::Inner,
        (vec!["extra.k"], vec!["d.k"]),
        None,
    )?
    .project([col("extra.k"), col("d.k")])?
    .join(facts, kind, (vec!["d.k"], vec!["inputs.k"]), None)?
    .project([col("extra.k"), col("d.k"), col("inputs.v")])?
    .aggregate([col("extra.k"), col("d.k")], [agg])?
    .build()
}

#[test]
fn distinct_providers_filters_and_barriers_do_not_share() -> Result<()> {
    let f = listing()?;
    for case in [Case::Filtered, Case::Limited, Case::Distinct, Case::Outer] {
        let plan = query(f.clone(), f.clone(), case)?;
        assert!(
            !fixture_rule()
                .rewrite(plan, &OptimizerContext::new())?
                .transformed
        );
    }
    let separate = query(f, listing()?, Case::Eligible)?;
    assert!(
        !fixture_rule()
            .rewrite(separate, &OptimizerContext::new())?
            .transformed
    );
    Ok(())
}

#[test]
fn snapshot_file_subset_and_catalog_identity_must_match() -> Result<()> {
    let binding = TableBinding {
        table_ident: "example.items".into(),
        metadata_location: "memory://examples/v1.json".into(),
        table_uuid: "table-id".into(),
        snapshot_id: 11,
        data_snapshot_id: 10,
        ..Default::default()
    };
    let provider = |b: TableBinding, id: &str| -> Arc<dyn TableProvider> {
        Arc::new(
            LakeSpaceIcebergTableProvider::from_binding(b, schema())
                .with_catalog_object_id(id.into()),
        )
    };
    let cases = [
        (binding.clone(), "A", true),
        (binding.clone(), "B", false),
        (
            TableBinding {
                snapshot_id: 12,
                ..binding.clone()
            },
            "A",
            false,
        ),
        (
            TableBinding {
                data_files: vec!["one.parquet".into()],
                ..binding.clone()
            },
            "A",
            false,
        ),
    ];
    for (other, id, same) in cases {
        let q = query(
            provider(binding.clone(), "A"),
            provider(other, id),
            Case::Eligible,
        )?;
        assert_eq!(
            fixture_rule()
                .rewrite(q, &OptimizerContext::new())?
                .transformed,
            same
        );
    }
    Ok(())
}

#[tokio::test]
async fn merges_across_files_preserving_duplicates_nulls_and_decimal_schema() -> Result<()> {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    let store = Arc::new(InMemory::new());
    ctx.register_object_store(ListingTableUrl::parse(URL)?.as_ref(), store.clone());
    // Neither half of key 1 qualifies alone. Key 2 qualifies in the first
    // file but falls below the boundary after merging. Also cover equality,
    // an all-NULL group, a NULL key and a key absent from the dimension.
    for (name, keys, values) in [
        (
            "a",
            vec![Some(1), Some(2), Some(3), Some(4), None],
            vec![Some(15_000), Some(32_000), Some(30_000), None, Some(90_000)],
        ),
        (
            "b",
            vec![Some(1), Some(1), Some(2), Some(5)],
            vec![Some(15_100), None, Some(-3_000), Some(99_999)],
        ),
    ] {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(Decimal128Array::from(values).with_precision_and_scale(15, 2)?),
            ],
        )?;
        let mut writer = ArrowWriter::try_new(Vec::new(), schema(), None)?;
        writer.write(&batch)?;
        let path = Path::from(format!("input/{name}.parquet"));
        store.put(&path, writer.into_inner()?.into()).await.unwrap();
    }

    let facts = listing()?;
    let original = query(facts.clone(), facts, Case::Eligible)?;
    assert!(
        !AggregateReuse {
            immutable_parquet: false
        }
        .rewrite(original.clone(), &OptimizerContext::new())?
        .transformed
    );
    let optimized = fixture_rule().rewrite(original.clone(), &OptimizerContext::new())?;
    assert!(optimized.transformed);
    assert_eq!(
        optimized
            .data
            .display_indent()
            .to_string()
            .matches("TableScan: inputs")
            .count(),
        1
    );
    let expected_schema = original.schema().as_arrow();
    assert_eq!(optimized.data.schema().as_arrow(), expected_schema);
    assert_eq!(
        expected_schema.field(2).data_type(),
        &DataType::Decimal128(25, 2)
    );
    assert!(expected_schema.field(2).is_nullable());
    let expected = RecordBatch::try_new(
        Arc::new(expected_schema.clone()),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Decimal128Array::from(vec![120_400]).with_precision_and_scale(25, 2)?),
        ],
    )?;
    for plan in [original, optimized.data] {
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        for batch in &batches {
            assert_eq!(batch.schema(), expected.schema());
        }
        assert_eq!(concat_batches(&expected.schema(), &batches)?, expected);
    }
    Ok(())
}

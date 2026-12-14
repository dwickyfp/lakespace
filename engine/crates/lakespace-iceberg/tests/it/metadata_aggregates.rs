//! COUNT, MIN and MAX answered from manifest metadata equal a real scan.
//!
//! A scan of every row of files without deletes reports exact statistics,
//! and DataFusion then answers `COUNT(*)`, `COUNT(col)`, `MIN` and `MAX`
//! from them without reading data. Oracle: the unfiltered scan of the same
//! snapshot (proven identical to Iceberg Java by G2-lite) loaded into a
//! `MemTable`. Every case must return the oracle's row; a snapshot with
//! delete files, a filter, a limit, an expression or a string or float
//! column must be scanned, and a plain integer aggregate of a snapshot
//! without deletes must not be.

use std::sync::Arc;

use datafusion::datasource::{MemTable, TableProvider};
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakespace_iceberg::{BindOptions, LakeSpaceIcebergTableProvider, ReadSchema};
use lakespace_testkit::canonical;
use lakespace_testkit::cluster::{self, WAREHOUSE_PROFILE};
use lakespace_testkit::fixtures::Manifest;

/// Per table: aggregates of integer, date, timestamp and decimal columns
/// only, which a snapshot without deletes answers from metadata.
const EXACT: &[(&str, &str)] = &[
    (
        "ice001_large",
        "COUNT(*), COUNT(qty), MIN(id), MAX(id), MIN(event_date), MAX(ts), \
         MIN(amount), MAX(amount)",
    ),
    (
        "ice002_v2_compat",
        "COUNT(*), COUNT(payload), MIN(id), MAX(id), MIN(part), MAX(part)",
    ),
    (
        "ice003_dv",
        "COUNT(*), COUNT(payload), MIN(id), MAX(id), MIN(part), MAX(part)",
    ),
    (
        "ice004_eqdel",
        "COUNT(*), COUNT(k), MIN(id), MAX(v), MIN(p)",
    ),
    (
        "ice005_evolve",
        "COUNT(*), COUNT(score), MIN(score), MAX(score), MIN(id), MAX(id)",
    ),
    ("ice006_v3_types", "COUNT(*), MIN(id), MAX(id)"),
];

/// Every snapshot again under the table's current schema: columns added
/// later (ICE-006's `label` with a default value) read from files that
/// predate them.
const CURRENT: &[(&str, &str)] = &[
    (
        "ice005_evolve",
        "COUNT(*), COUNT(level), MIN(level), MAX(level), COUNT(tier), MAX(id)",
    ),
    (
        "ice006_v3_types",
        "COUNT(*), COUNT(label), MIN(id), MAX(id)",
    ),
];

/// Per table: statements that must always scan.
const SCANNED: &[(&str, &str)] = &[
    ("ice001_large", "SELECT MIN(region), MAX(price) FROM t"),
    (
        "ice001_large",
        "SELECT COUNT(*), MAX(id) FROM t WHERE qty > 500",
    ),
    (
        "ice001_large",
        "SELECT COUNT(*) FROM (SELECT id FROM t LIMIT 7)",
    ),
    ("ice001_large", "SELECT MAX(id + 0) FROM t"),
    ("ice002_v2_compat", "SELECT MIN(payload) FROM t"),
    ("ice006_v3_types", "SELECT MAX(ts_ns) FROM t"),
];

#[derive(Debug, serde::Serialize)]
struct Outcome {
    table: &'static str,
    label: String,
    delete_refs: usize,
    sql: String,
    matches_scan: bool,
    from_metadata: bool,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn metadata_answers_equal_a_scan() {
    let m = Manifest::load();
    let dir = cluster::evidence_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let evidence = dir.join("metadata-aggregates.evidence.jsonl");
    let _ = std::fs::remove_file(&evidence);
    let ctx = SessionContext::new_with_config(cluster::executor_config(
        SessionConfig::new().with_extension(Arc::new(cluster::profiles(&m.warehouse(), "x"))),
        "local",
        &evidence,
    ));
    let profiles = cluster::profiles(&m.warehouse(), "x");

    let mut outcomes = Vec::new();
    let passes = EXACT
        .iter()
        .map(|&(t, c)| (t, c, ReadSchema::OfSnapshot))
        .chain(CURRENT.iter().map(|&(t, c)| (t, c, ReadSchema::Current)));
    for (table, columns, schema) in passes {
        let t = m.table(table);
        for s in &t.snapshots {
            let label = match schema {
                ReadSchema::OfSnapshot => s.label.clone(),
                ReadSchema::Current => format!("{} (current schema)", s.label),
            };
            let provider = Arc::new(
                LakeSpaceIcebergTableProvider::bind(
                    &profiles,
                    WAREHOUSE_PROFILE,
                    &format!("lakespace.{table}"),
                    &t.metadata_location,
                    &BindOptions {
                        snapshot_id: Some(s.snapshot_id),
                        schema,
                        row_lineage: false,
                        ..BindOptions::default()
                    },
                )
                .await
                .unwrap(),
            );
            let _ = ctx.deregister_table("t");
            ctx.register_table("t", provider.clone()).unwrap();
            let full = ctx
                .sql("SELECT * FROM t")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            if schema == ReadSchema::OfSnapshot {
                assert_eq!(
                    canonical::rows(&full),
                    m.expected_rows(s),
                    "{table}/{label}"
                );
            }
            let oracle = SessionContext::new();
            let mem = MemTable::try_new(provider.schema(), vec![full]).unwrap();
            oracle.register_table("t", Arc::new(mem)).unwrap();

            let mut statements = vec![format!("SELECT {columns} FROM t")];
            statements.extend(
                SCANNED
                    .iter()
                    .filter(|(n, _)| *n == table && schema == ReadSchema::OfSnapshot)
                    .map(|(_, sql)| sql.to_string()),
            );
            for (i, sql) in statements.into_iter().enumerate() {
                let frame = ctx.sql(&sql).await.unwrap();
                let plan = frame.clone().create_physical_plan().await.unwrap();
                let from_metadata = !displayable(plan.as_ref())
                    .indent(false)
                    .to_string()
                    .contains("LakeSpaceDistributedIcebergScanExec");
                let got = canonical::rows(&frame.collect().await.unwrap());
                let expected =
                    canonical::rows(&oracle.sql(&sql).await.unwrap().collect().await.unwrap());
                let outcome = Outcome {
                    table,
                    label: label.clone(),
                    delete_refs: s.delete_refs,
                    sql: sql.clone(),
                    matches_scan: got == expected,
                    from_metadata,
                };
                println!("{}", serde_json::to_string(&outcome).unwrap());
                assert_eq!(got, expected, "{table}/{label}: {sql}");
                if i > 0 || s.delete_refs > 0 {
                    assert!(!from_metadata, "{table}/{label}: {sql} must scan");
                }
                outcomes.push(outcome);
            }
        }
    }

    // Integer aggregates of each first snapshot (no delete files) came from
    // metadata; ICE-005's later snapshots have files that predate columns.
    for (table, label) in [
        ("ice001_large", "appended"),
        ("ice002_v2_compat", "s1_appended"),
        ("ice003_dv", "s1_appended"),
        ("ice004_eqdel", "s1_appended"),
        ("ice005_evolve", "s1_spec0"),
        ("ice006_v3_types", "s1_appended"),
    ] {
        let o = outcomes
            .iter()
            .find(|o| o.table == table && o.label == label)
            .unwrap();
        assert!(o.from_metadata, "{table}/{label}: {} was scanned", o.sql);
    }
    let report = serde_json::json!({ "gate": "metadata_aggregates", "cases": outcomes });
    std::fs::write(
        dir.join("metadata_aggregates.json"),
        m.redact(&serde_json::to_string_pretty(&report).unwrap()),
    )
    .unwrap();
}

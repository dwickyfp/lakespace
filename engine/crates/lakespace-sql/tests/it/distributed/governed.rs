//! Analytical reads under the same policies locally and on two executors.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::common::TableReference;
use datafusion::logical_expr::{col, lit, when};
use datafusion::prelude::ParquetReadOptions;
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::policy::{PolicyProvider, TablePolicy};
use lakespace_sql::{ErrorCode, LakeSpaceError};

use super::{data_dir, outcome, rows, sessions, with_runtime};

#[derive(Debug)]
struct SalesPolicy;

impl PolicyProvider for SalesPolicy {
    fn table_policy(
        &self,
        table: &TableReference,
        role: &str,
    ) -> lakespace_sql::error::Result<TablePolicy> {
        let amount = match (table.table(), role) {
            ("sales", "auditor") => return Ok(TablePolicy::default()),
            ("sales", "analyst") => 7_i64,
            ("rebates", "analyst") => 9_i64,
            _ => {
                return Err(LakeSpaceError::new(
                    ErrorCode::PermissionDenied,
                    "read denied",
                ));
            }
        };
        let doc = when(col("id").eq(lit(6)), lit("[]"))
            .when(col("id").eq(lit(7)), lit("[null]"))
            .otherwise(lit("[8,9]"))
            .unwrap();
        Ok(TablePolicy {
            row_filter: Some(col("id").lt_eq(lit(10))),
            column_masks: vec![("amount".into(), lit(amount)), ("doc".into(), doc)],
            bound: vec![],
        })
    }

    fn may_activate(&self, user: &str, role: &str) -> lakespace_sql::error::Result<bool> {
        Ok(user == "alice" && matches!(role, "analyst" | "auditor"))
    }

    fn revision(&self) -> lakespace_sql::error::Result<String> {
        Ok("sales-v1".into())
    }
}

async fn governed_sessions(data: &Path) -> (LakeSpaceSession, LakeSpaceSession) {
    let (mut local, mut distributed) = sessions(data).await;
    for s in [&mut local, &mut distributed] {
        for table in ["rebates", "restricted_sales"] {
            s.context()
                .register_parquet(table, data.to_str().unwrap(), ParquetReadOptions::default())
                .await
                .unwrap();
        }
        s.set_policy_provider(Arc::new(SalesPolicy));
    }
    (local, distributed)
}

async fn expect_rows(s: &mut LakeSpaceSession, sql: &str, expected: &[&str]) {
    let mut actual = outcome(s, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    actual.sort();
    assert_eq!(actual, expected, "{sql}");
}

#[test]
fn qualify_star_and_try_cast_follow_role_on_executors() {
    with_runtime(|| async {
        let data = data_dir();
        let (mut local, mut distributed) = governed_sessions(&data).await;
        for s in [&mut local, &mut distributed] {
            let top = "select id, amount, count(*) over () from sales \
                       qualify row_number() over (order by amount desc nulls last, id) = 1";
            let by_region = "select region, id, row_number() over \
                             (partition by region order by amount desc nulls last, id) as rn \
                             from sales qualify rn = 1";
            // Masked amounts tie. The unmasked winner is outside the analyst's filter.
            expect_rows(s, top, &["1|7|10"]).await;
            expect_rows(s, by_region, &["east|3|1", "north|2|1", "west|1|1"]).await;
            s.execute("use role auditor").await.unwrap();
            expect_rows(s, top, &["12|120|12"]).await;
            expect_rows(s, by_region, &["east|12|1", "north|11|1", "west|10|1"]).await;
            s.execute("use role analyst").await.unwrap();
            expect_rows(s, top, &["1|7|10"]).await;
            expect_rows(
                s,
                "select * exclude (region, doc) replace (amount + 1 as amount) \
                 from sales where id in (4, 5, 11)",
                &["4|8", "5|8"],
            )
            .await;
            expect_rows(
                s,
                "select try_cast('17' as int), try_cast(region as int), \
                 try_cast(70000 as smallint) from sales where id in (4, 11)",
                &["17|NULL|NULL"],
            )
            .await;
            assert_eq!(
                outcome(s, "select try_cast(region as int) from restricted_sales").await,
                Err(ErrorCode::PermissionDenied)
            );
        }
        std::fs::remove_dir_all(data).unwrap();
    });
}

#[test]
fn union_all_by_name_governs_both_branches_on_executors() {
    with_runtime(|| async {
        let data = data_dir();
        let (mut local, mut distributed) = governed_sessions(&data).await;
        for s in [&mut local, &mut distributed] {
            let union = |right: &str| {
                format!(
                    "select id, amount as qty from sales where id in (4, 12) \
                 union all by name select amount as qty, id as tax from {right} where id in (3, 11)"
                )
            };
            let batches = s.execute(&union("rebates")).await.unwrap();
            let schema = batches[0].schema();
            let fields: Vec<_> = schema
                .fields()
                .iter()
                .map(|f| (f.name().as_str(), f.data_type()))
                .collect();
            assert_eq!(
                fields,
                [
                    ("id", &DataType::Int32),
                    ("qty", &DataType::Int64),
                    ("tax", &DataType::Int32)
                ]
            );
            let mut actual = rows(&batches);
            actual.sort();
            assert_eq!(actual, ["4|7|NULL", "NULL|9|3"]);
            assert_eq!(
                outcome(s, &union("restricted_sales")).await,
                Err(ErrorCode::PermissionDenied)
            );
        }
        std::fs::remove_dir_all(data).unwrap();
    });
}

// Every file contributes parents. SEQ can vary with task scheduling, so compare
// the parent-to-SEQ mapping within each statement and the other columns exactly.
async fn expect_expansion(s: &mut LakeSpaceSession, sql: &str, expected: &[String]) {
    let mut parents = HashMap::new();
    let mut actual = Vec::new();
    for row in outcome(s, sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
    {
        let (values, seq) = row.rsplit_once('|').unwrap();
        let id = values.split_once('|').unwrap().0.parse::<i32>().unwrap();
        let seq = seq.parse::<i64>().unwrap();
        assert_eq!(*parents.entry(id).or_insert(seq), seq, "{sql}, parent {id}");
        actual.push(values.to_owned());
    }
    let unique: HashSet<_> = parents.values().collect();
    assert_eq!(unique.len(), parents.len(), "{sql}: {parents:?}");
    actual.sort();
    assert_eq!(actual, expected, "{sql}");
}

#[test]
fn flatten_and_split_seq_is_unique_across_tasks() {
    with_runtime(|| async {
        let data = data_dir();
        let (mut local, mut distributed) = governed_sessions(&data).await;
        let mut flattened = Vec::new();
        let mut split = Vec::new();
        for id in 1..=10 {
            match id {
                6 => flattened.push("6|NULL|NULL|[]".to_owned()),
                7 => flattened.push("7|0|null|[null]".to_owned()),
                _ => {
                    flattened.push(format!("{id}|0|8|[8,9]"));
                    flattened.push(format!("{id}|1|9|[8,9]"));
                }
            }
            split.push(format!("{id}|1|{id}"));
            split.push(format!("{id}|2|x"));
        }
        flattened.sort();
        split.sort();
        for s in [&mut local, &mut distributed] {
            let call = "flatten(input => parse_json(s.doc), outer => true)";
            for source in [format!("lateral {call}"), format!("table({call})")] {
                let sql = format!(
                    "select s.id, f.index, to_json(f.value), to_json(f.this), f.seq \
                     from sales s, {source} f"
                );
                expect_expansion(s, &sql, &flattened).await;
            }
            for function in ["split_to_table", "strtok_split_to_table"] {
                let sql = format!(
                    "select s.id, f.index, f.value, f.seq from sales s, \
                     lateral {function}(s.id::varchar || '.x', '.') f"
                );
                expect_expansion(s, &sql, &split).await;
            }
        }
        std::fs::remove_dir_all(data).unwrap();
    });
}

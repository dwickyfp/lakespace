//! `DIFF (a, b) KEY (...)` (NSQL-QRY-020): the rows that differ between
//! two inputs, through the session as users run it.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::prelude::{col, lit};
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::policy::{PolicyProvider, TablePolicy};
use lakespace_sql::plan::travel::{TimeTravel, TravelPoint};
use lakespace_sql::{ErrorCode, LakeSpaceError};

/// `(id, name, price)` rows.
fn items(rows: &[(i32, Option<&str>, Option<i32>)]) -> Arc<MemTable> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("price", DataType::Int32, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(
            rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.1).collect::<Vec<_>>(),
        )),
        Arc::new(Int32Array::from(
            rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap())
}

/// `(id, name)` rows: the table before a column was added.
fn narrow(rows: &[(i32, &str)]) -> Arc<MemTable> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(
            rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.1).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap())
}

fn old() -> Arc<MemTable> {
    items(&[
        (1, Some("apple"), Some(10)),
        (2, Some("pear"), Some(20)),
        (3, Some("plum"), None),
        (4, Some("fig"), Some(40)),
    ])
}

fn new() -> Arc<MemTable> {
    items(&[
        (1, Some("apple"), Some(10)),
        (2, Some("pear"), Some(25)),
        (3, Some("plum"), None),
        (5, Some("kiwi"), Some(50)),
    ])
}

/// Snapshot 1 of `items` is [`old`]; the current table is [`new`].
#[derive(Debug)]
struct History;

#[async_trait]
impl TimeTravel for History {
    async fn at(
        &self,
        _t: &TableReference,
        _current: Arc<dyn TableProvider>,
        point: TravelPoint,
        before: bool,
    ) -> lakespace_sql::error::Result<Arc<dyn TableProvider>> {
        match (point, before) {
            (TravelPoint::Snapshot(1), false) => Ok(old()),
            _ => Err(LakeSpaceError::new(
                ErrorCode::SnapshotExpired,
                "the point is not retained",
            )),
        }
    }
}

/// `admin` reads everything; `analyst` reads the rows with id <> 2 of
/// `items`; `reader` reads nothing.
#[derive(Debug)]
struct Grants;

impl PolicyProvider for Grants {
    fn table_policy(
        &self,
        t: &TableReference,
        role: &str,
    ) -> lakespace_sql::error::Result<TablePolicy> {
        match (role, t.table()) {
            ("admin", _) => Ok(TablePolicy::default()),
            ("analyst", "items") => Ok(TablePolicy {
                row_filter: Some(col("id").not_eq(lit(2))),
                column_masks: vec![],
                bound: vec![],
            }),
            ("analyst", _) => Ok(TablePolicy::default()),
            _ => Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                format!("role {role} cannot read table {t}"),
            )),
        }
    }

    fn may_activate(&self, _: &str, _: &str) -> lakespace_sql::error::Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> lakespace_sql::error::Result<String> {
        Ok("r".into())
    }
}

fn run(role: &str, sql: &str) -> Result<Vec<String>, LakeSpaceError> {
    let (role, sql) = (role.to_owned(), sql.to_owned());
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
            s.context().register_table("old_items", old()).unwrap();
            s.context().register_table("items", new()).unwrap();
            s.context()
                .register_table("narrow_items", narrow(&[(1, "apple"), (2, "pear")]))
                .unwrap();
            s.set_policy_provider(Arc::new(Grants));
            s.set_user("alice");
            s.set_role(role);
            s.set_time_travel(Arc::new(History));
            let batches = rt.block_on(s.execute(&sql))?;
            let mut out = vec![];
            for b in &batches {
                for r in 0..b.num_rows() {
                    out.push(
                        (0..b.num_columns())
                            .map(|c| {
                                arrow::util::display::ArrayFormatter::try_new(
                                    b.column(c).as_ref(),
                                    &Default::default(),
                                )
                                .unwrap()
                                .value(r)
                                .to_string()
                            })
                            .collect::<Vec<_>>()
                            .join("|"),
                    );
                }
            }
            Ok(out)
        })
        .unwrap()
        .join()
        .unwrap()
}

fn rows(role: &str, sql: &str) -> Vec<String> {
    run(role, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn code(role: &str, sql: &str) -> ErrorCode {
    run(role, sql).unwrap_err().code
}

#[test]
fn diff_reports_inserted_deleted_and_updated_rows() {
    assert_eq!(
        rows(
            "admin",
            "SELECT * FROM DIFF(old_items, items) KEY (id) ORDER BY id"
        ),
        [
            "UPDATE|2|pear|25|[price]",
            "DELETE|4|fig|40|",
            "INSERT|5|kiwi|50|",
        ]
    );
}

#[test]
fn diff_output_columns_filter_and_alias() {
    assert_eq!(
        rows(
            "admin",
            "SELECT d.diff$action, d.id FROM DIFF(old_items, items) KEY (id) AS d \
             WHERE d.diff$action <> 'UPDATE' ORDER BY d.id"
        ),
        ["DELETE|4", "INSERT|5"]
    );
    assert_eq!(
        rows(
            "admin",
            "SELECT diff$action, COUNT(*) FROM DIFF(old_items, items) KEY (id) \
             GROUP BY diff$action ORDER BY diff$action"
        ),
        ["DELETE|1", "INSERT|1", "UPDATE|1"]
    );
}

#[test]
fn identical_inputs_have_no_diff() {
    assert!(rows("admin", "SELECT * FROM DIFF(items, items) KEY (id)").is_empty());
}

#[test]
fn nulls_compare_equal_and_a_null_change_is_a_change() {
    // plum's price is NULL on both sides: not a change. A NULL name is.
    assert_eq!(
        rows(
            "admin",
            "SELECT diff$action, id, diff$changed FROM DIFF( \
               (SELECT id, name, price FROM items), \
               (SELECT id, CASE WHEN id = 3 THEN NULL ELSE name END AS name, price FROM items) \
             ) KEY (id)"
        ),
        ["UPDATE|3|[name]"]
    );
}

#[test]
fn diff_reads_a_table_at_a_point_in_its_history() {
    assert_eq!(
        rows(
            "admin",
            "SELECT diff$action, id FROM DIFF(items AT (SNAPSHOT => 1), items) KEY (id) ORDER BY id"
        ),
        ["UPDATE|2", "DELETE|4", "INSERT|5"]
    );
}

#[test]
fn each_input_is_read_under_the_roles_policy() {
    // analyst cannot see id 2 in items, so pear reads as deleted.
    assert_eq!(
        rows(
            "analyst",
            "SELECT diff$action, id FROM DIFF(old_items, items) KEY (id) ORDER BY id"
        ),
        ["DELETE|2", "DELETE|4", "INSERT|5"]
    );
    assert_eq!(
        code("reader", "SELECT * FROM DIFF(old_items, items) KEY (id)"),
        ErrorCode::PermissionDenied
    );
}

#[test]
fn a_column_only_one_input_has_is_null_on_the_other() {
    assert_eq!(
        rows(
            "admin",
            "SELECT * FROM DIFF(narrow_items, items) KEY (id) ORDER BY id"
        ),
        [
            "UPDATE|1|apple|10|[price]",
            "UPDATE|2|pear|25|[price]",
            "INSERT|3|plum||",
            "INSERT|5|kiwi|50|",
        ]
    );
}

#[test]
fn diff_inside_a_cte_and_a_join() {
    assert_eq!(
        rows(
            "admin",
            "WITH d AS (SELECT * FROM DIFF(old_items, items) KEY (id)) \
             SELECT d.id, i.name FROM d JOIN items i ON i.id = d.id ORDER BY d.id"
        ),
        ["2|pear", "5|kiwi"]
    );
}

#[test]
fn diff_errors() {
    assert_eq!(
        code("admin", "SELECT * FROM DIFF(old_items, items) KEY (nope)"),
        ErrorCode::ColumnNotFound
    );
    assert_eq!(
        code("admin", "SELECT * FROM DIFF(old_items, items)"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        code(
            "admin",
            "SELECT * FROM DIFF(old_items, items, items) KEY (id)"
        ),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        code("admin", "SELECT * FROM DIFF(old_items, items) KEY ('id')"),
        ErrorCode::SyntaxError
    );
    // A hand-written input alias is never planned as a cross join.
    assert_eq!(
        code(
            "admin",
            "SELECT * FROM (SELECT 'id' FROM old_items AS \"lakespace$diff$from\", \
             items AS \"lakespace$diff$to\")"
        ),
        ErrorCode::FeatureUnsupported
    );
    assert_eq!(
        code(
            "admin",
            "SELECT * FROM DIFF(old_items, (SELECT id, id AS id FROM items)) KEY (id)"
        ),
        ErrorCode::AmbiguousName
    );
}

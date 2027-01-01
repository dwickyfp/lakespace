//! Planner conformance: LakeSpace queries run through DataFusion with the LakeSpace
//! planner hooks and return the expected rows (ADR-002 §6.3).

use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::datasource::MemTable;
use lakespace_sql::ErrorCode;
use lakespace_sql::plan::LakeSpaceSession;

/// A session with `emp(dept, name, salary)`, `n(x)`, `sales(emp, quarter,
/// amount)` and `wide(id, a, b, c)` in `lakespace.public`.
fn session() -> LakeSpaceSession {
    let s = LakeSpaceSession::new();
    let emp = Arc::new(Schema::new(vec![
        Field::new("dept", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("salary", DataType::Int32, true),
    ]));
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["eng", "eng", "ops", "ops", "ops"])),
        Arc::new(StringArray::from(vec!["ana", "bo", "cy", "di", "ed"])),
        Arc::new(Int32Array::from(vec![300, 200, 100, 250, 150])),
    ];
    register(&s, "emp", emp, cols);
    let n = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)]));
    register(
        &s,
        "n",
        n,
        vec![Arc::new(Int32Array::from(vec![Some(2), None, Some(1)]))],
    );
    let sales = Arc::new(Schema::new(vec![
        Field::new("emp", DataType::Utf8, true),
        Field::new("quarter", DataType::Utf8, true),
        Field::new("amount", DataType::Int32, true),
    ]));
    register(
        &s,
        "sales",
        sales,
        vec![
            Arc::new(StringArray::from(vec!["a", "a", "a", "b", "b", "c"])),
            Arc::new(StringArray::from(vec![
                Some("Q1"),
                Some("Q1"),
                Some("Q2"),
                Some("Q1"),
                Some("Q3"),
                None,
            ])),
            Arc::new(Int32Array::from(vec![10, 5, 7, 3, 4, 6])),
        ],
    );
    let wide = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int64, true),
    ]));
    register(
        &s,
        "wide",
        wide,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![Some(10), None])),
            Arc::new(Int32Array::from(vec![None, None])),
            Arc::new(Int64Array::from(vec![Some(30), Some(5)])),
        ],
    );
    s
}

fn register(s: &LakeSpaceSession, name: &str, schema: Arc<Schema>, cols: Vec<ArrayRef>) {
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    let table = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
    s.context().register_table(name, Arc::new(table)).unwrap();
}

/// Runs a query to completion. Unoptimized DataFusion builds need more stack
/// than a test thread has, so the query runs on its own thread.
fn execute(sql: &str) -> lakespace_sql::error::Result<Vec<RecordBatch>> {
    let sql = sql.to_owned();
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            rt.block_on(session().collect(&sql))
        })
        .unwrap()
        .join()
        .unwrap()
}

/// Column names and rows, each row as `a|b|c` with `NULL` for SQL NULL.
fn run(sql: &str) -> (Vec<String>, Vec<String>) {
    let batches = execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let names = batches
        .first()
        .map(|b| {
            b.schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect()
        })
        .unwrap_or_default();
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for b in &batches {
        let fmts: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for r in 0..b.num_rows() {
            rows.push(
                fmts.iter()
                    .map(|f| f.value(r).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    (names, rows)
}

/// The result column types.
fn types(sql: &str) -> Vec<DataType> {
    let batches = execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect()
}

fn rows(sql: &str) -> Vec<String> {
    run(sql).1
}

fn sorted(sql: &str) -> Vec<String> {
    let mut r = rows(sql);
    r.sort();
    r
}

fn fails(sql: &str) -> ErrorCode {
    match execute(sql) {
        Ok(_) => panic!("{sql} succeeded"),
        Err(e) => e.code,
    }
}

/// NSQL-QRY-001: `QUALIFY` on `ROW_NUMBER()` keeps one row per partition.
#[test]
fn nsql_qry_001_qualify_keeps_one_row_per_partition() {
    assert_eq!(
        rows(
            "select dept, name from emp \
             qualify row_number() over (partition by dept order by salary desc) = 1 \
             order by dept"
        ),
        ["eng|ana", "ops|di"]
    );
    // QUALIFY may reference a select alias.
    assert_eq!(
        rows(
            "select name, rank() over (order by salary) as r from emp \
             qualify r <= 2 order by r"
        ),
        ["cy|1", "ed|2"]
    );
}

#[test]
fn window_and_qualify_can_follow_the_select_list() {
    assert_eq!(
        rows("select row_number() over w window w as (order by 1) qualify row_number() over w = 1"),
        ["1"]
    );
    assert_eq!(rows("select 42 qualify row_number() over () = 1"), ["42"]);
    assert_eq!(
        rows(r#"select "window"."qualify" from (select 7 "qualify") "window""#),
        ["7"]
    );
}

/// NSQL-QRY-002: `GROUP BY ALL` groups by every non-aggregate select item.
#[test]
fn nsql_qry_002_group_by_all() {
    assert_eq!(
        sorted("select dept, count(*) as n, sum(salary) as total from emp group by all"),
        ["eng|2|500", "ops|3|500"]
    );
    assert_eq!(
        sorted(
            "select upper(dept) as d, salary > 150 as high, count(*) as n \
             from emp group by all"
        ),
        ["ENG|true|2", "OPS|false|2", "OPS|true|1"]
    );
}

/// NSQL-QRY-003: `* EXCLUDE`, `* REPLACE`, `* RENAME` and `* ILIKE` produce
/// the expected columns in order.
#[test]
fn nsql_qry_003_star_modifiers() {
    let q = |sql: &str| run(&format!("{sql} from emp e where name = 'ana'"));
    assert_eq!(
        q("select * exclude (salary)"),
        (vec!["dept".into(), "name".into()], vec!["eng|ana".into()])
    );
    assert_eq!(
        q("select * replace (salary * 2 as salary)"),
        (
            vec!["dept".into(), "name".into(), "salary".into()],
            vec!["eng|ana|600".into()]
        )
    );
    assert_eq!(
        q("select * rename (salary as pay, dept as team)"),
        (
            vec!["team".into(), "name".into(), "pay".into()],
            vec!["eng|ana|300".into()]
        )
    );
    assert_eq!(
        q("select * ilike '%A%'"),
        (vec!["name".into(), "salary".into()], vec!["ana|300".into()])
    );
    assert_eq!(
        q("select * ilike 's%' replace (salary + 1 as salary) rename (salary as pay)"),
        (vec!["pay".into()], vec!["301".into()])
    );
    assert_eq!(
        q("select e.* exclude (dept) rename (name as who), 1 as one"),
        (
            vec!["who".into(), "salary".into(), "one".into()],
            vec!["ana|300|1".into()]
        )
    );
    // Nested: the expansion sees the columns the inner query produces.
    assert_eq!(
        run("with w as (select * rename (name as who) from emp) \
             select * ilike 'w%' from w where who = 'bo'"),
        (vec!["who".into()], vec!["bo".into()])
    );
    assert_eq!(
        run(
            r#"with Orders as (select 1 as a), "Orders" as (select 2 as b)
               select * ilike '%' from orders cross join "Orders""#
        ),
        (vec!["a".into(), "b".into()], vec!["1|2".into()])
    );
    assert_eq!(
        fails("select * rename (nope as x) from emp"),
        ErrorCode::ColumnNotFound
    );
}

/// NSQL-QRY-005: `UNION BY NAME` aligns by name and fills missing columns with
/// NULL.
#[test]
fn nsql_qry_005_union_by_name() {
    let (names, mut r) = run("select 1 as a, 2 as b union all by name select 3 as b, 4 as c");
    r.sort();
    assert_eq!(names, ["a", "b", "c"]);
    assert_eq!(r, ["1|2|NULL", "NULL|3|4"]);
    assert_eq!(
        sorted("select 1 as a, 2 as b union by name select 2 as b, 1 as a"),
        ["1|2"]
    );
}

/// NSQL-QRY-006: `ROLLUP`, `CUBE` and `GROUPING SETS` match the expanded
/// `UNION ALL` result.
#[test]
fn nsql_qry_006_grouping_sets_match_union_all() {
    let by = |keys: &str| {
        format!("select dept, salary > 150 as high, count(*) as n from emp group by {keys}")
    };
    let union = |parts: &[&str]| {
        parts
            .iter()
            .map(|p| format!("select {p}, count(*) as n from emp group by all"))
            .collect::<Vec<_>>()
            .join(" union all ")
    };
    let all = "dept, salary > 150 as high";
    let dept = "dept, cast(null as boolean) as high";
    let high = "cast(null as varchar) as dept, salary > 150 as high";
    let none = "cast(null as varchar) as dept, cast(null as boolean) as high";
    assert_eq!(
        sorted(&by("rollup (dept, salary > 150)")),
        sorted(&union(&[all, dept, none]))
    );
    assert_eq!(
        sorted(&by("cube (dept, salary > 150)")),
        sorted(&union(&[all, dept, high, none]))
    );
    assert_eq!(
        sorted(&by("grouping sets ((dept), (salary > 150))")),
        sorted(&union(&[dept, high]))
    );
}

/// NSQL-QRY-008: the default null order is `ASC NULLS LAST` and
/// `DESC NULLS FIRST`.
#[test]
fn nsql_qry_008_default_null_order() {
    assert_eq!(rows("select x from n order by x"), ["1", "2", "NULL"]);
    assert_eq!(rows("select x from n order by x desc"), ["NULL", "2", "1"]);
    assert_eq!(
        rows("select x from n order by x asc nulls first"),
        ["NULL", "1", "2"]
    );
}

/// NSQL-EXPR-001: `::` binds tighter than unary minus and binary operators.
#[test]
fn nsql_expr_001_cast_binds_tightest() {
    // Negating or multiplying the string first would fail.
    assert_eq!(
        rows("select -'5'::int as a, 2 * '3'::int as b, '1'::int + '2'::int * 2 as c"),
        ["-5|6|5"]
    );
    assert_eq!(rows("select 7 - 2::bigint * 3"), ["1"]);
}

const DOC: &str = r#"{"customer": {"address": [{"city": "Oslo"}, {"city": "Bergen"}], "first name": "Ada", "amount": 12.5, "none": null}, "Customer": "upper"}"#;

fn variant(select: &str) -> Vec<String> {
    rows(&format!(
        "with t as (select parse_json('{}') as v) select {select} from t",
        DOC.replace('\'', "''")
    ))
}

/// NSQL-EXPR-005: variant colon, dot, bracket and quoted-key paths return the
/// same values.
#[test]
fn nsql_expr_005_variant_path_forms_agree() {
    let forms = [
        "v:customer.address[1].city",
        "v['customer']['address'][1]['city']",
        "v:\"customer\".\"address\"[1].\"city\"",
        "v:customer['address'][1].city",
    ];
    for f in forms {
        assert_eq!(variant(&format!("({f})::varchar")), ["Bergen"], "{f}");
    }
    assert_eq!(variant("(v:customer.\"first name\")::varchar"), ["Ada"]);
    assert_eq!(variant("(v:customer.amount)::decimal(18,2)"), ["12.50"]);
    // A path result is a VARIANT until cast.
    assert_eq!(
        variant("(v:customer.address[0])['city']::varchar"),
        ["Oslo"]
    );
}

/// A variant column as an Iceberg table reads it: binary `metadata` and
/// `value`, not the string views `PARSE_JSON` returns.
#[test]
fn paths_read_a_variant_stored_in_binaries() {
    let json: ArrayRef = Arc::new(StringArray::from(vec![
        r#"{"a":[1,true,null],"b":{"c":"x"}}"#,
    ]));
    let v: ArrayRef = Arc::new(
        parquet_variant_compute::json_to_variant(&json)
            .unwrap()
            .into_inner(),
    );
    let storage = DataType::Struct(
        vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
        ]
        .into(),
    );
    let v = arrow::compute::cast(&v, &storage).unwrap();
    let field = Field::new("v", storage, true).with_metadata(std::collections::HashMap::from([(
        "ARROW:extension:name".to_string(),
        "arrow.parquet.variant".to_string(),
    )]));
    let sql = "select cast(v:a[0] as int), cast(v:b.c as varchar), to_json(v) from docs";
    let out = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let s = session();
            register(&s, "docs", Arc::new(Schema::new(vec![field])), vec![v]);
            rt.block_on(s.collect(sql))
        })
        .unwrap()
        .join()
        .unwrap();
    let batches = out.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let options = FormatOptions::default().with_null("NULL");
    let row: Vec<String> = batches[0]
        .columns()
        .iter()
        .map(|c| {
            ArrayFormatter::try_new(c.as_ref(), &options)
                .unwrap()
                .value(0)
                .to_string()
        })
        .collect();
    assert_eq!(row, ["1", "x", r#"{"a":[1,true,null],"b":{"c":"x"}}"#]);
}

/// NSQL-EXPR-006: a missing path is SQL NULL; JSON null is a variant null;
/// `IS_VARIANT_NULL` separates them.
#[test]
fn nsql_expr_006_missing_path_and_variant_null() {
    assert_eq!(
        variant(
            "v:customer.missing is null, v:customer.none is null, \
             is_variant_null(v:customer.none), is_variant_null(v:customer.missing), \
             v:customer.address[9] is null"
        ),
        ["true|false|true|NULL|true"]
    );
}

/// NSQL-EXPR-007: path keys are case-sensitive.
#[test]
fn nsql_expr_007_path_keys_are_case_sensitive() {
    assert_eq!(
        variant("(v:Customer)::varchar, v:CUSTOMER is null, v:customer:City is null"),
        ["upper|true|true"]
    );
}

#[test]
fn casts_from_variant_fail_or_return_null() {
    assert_eq!(
        variant("try_cast(v:customer.\"first name\" as int)"),
        ["NULL"]
    );
    assert_eq!(
        fails(&format!(
            "with t as (select parse_json('{}') as v) select (v:customer.\"first name\")::int from t",
            DOC.replace('\'', "''")
        )),
        ErrorCode::InvalidCast
    );
}

#[test]
fn engine_errors_map_to_the_catalog() {
    assert_eq!(fails("select nope from emp"), ErrorCode::ColumnNotFound);
    assert_eq!(fails("select 1 from nope"), ErrorCode::ObjectNotFound);
    assert_eq!(fails("select cast('x' as int)"), ErrorCode::InvalidCast);
    assert_eq!(
        fails("create table t (a int)"),
        ErrorCode::FeatureUnsupported
    );
    // Internal functions are not callable from SQL.
    assert_eq!(
        fails("select lakespace$variant_get(parse_json('{}'), 'a')"),
        ErrorCode::SyntaxError
    );
}

#[test]
fn lakespace_types_plan_to_their_arrow_types() {
    let batches = execute(
        "select 1::smallint as a, '2026-11-30 10:00:00'::timestamp as b, \
         '2026-11-30 10:00:00'::timestamptz(9) as c, 1.5::decimal(10,2) as d, \
         'x'::varchar as e, cast(null as array(bigint)) as f",
    )
    .unwrap();
    let schema = batches[0].schema();
    let types: Vec<String> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(types[0], "Int16");
    assert_eq!(types[1], "Timestamp(µs)");
    assert_eq!(types[2], "Timestamp(ns, \"UTC\")");
    assert_eq!(types[3], "Decimal128(10, 2)");
    assert_eq!(types[4], "Utf8View");
    assert!(types[5].starts_with("List(Int64"), "{}", types[5]);
}

/// The full error for a failing query.
fn error(sql: &str) -> lakespace_sql::LakeSpaceError {
    match execute(sql) {
        Ok(_) => panic!("{sql} succeeded"),
        Err(e) => e,
    }
}

/// NSQL-EXPR-004: `'1' + 1` is `LAKESPACE_TYPE_MISMATCH`; strings never convert
/// implicitly to numbers, dates or timestamps.
#[test]
fn nsql_expr_004_no_implicit_string_conversion() {
    for sql in [
        "select '1' + 1",
        "select 1 = '1'",
        "select salary from emp where salary > '100'",
        "select date '2026-11-30' = '2026-11-30'",
        "select 2 between '1' and 3",
    ] {
        let e = error(sql);
        assert_eq!(e.code, ErrorCode::TypeMismatch, "{sql}");
        assert!(e.hint.is_some(), "{sql}");
    }
    // Explicit casts and typed literals are the fix.
    assert_eq!(
        rows("select '1'::int + 1 as a, date '2026-11-30' = '2026-11-30'::date as b"),
        ["2|true"]
    );
}

/// NSQL-EXPR-009: integer division returns DECIMAL; division by zero is
/// `LAKESPACE_DIVISION_BY_ZERO`.
#[test]
fn nsql_expr_009_integer_division_is_decimal() {
    let batches = execute("select 7 / 2 as q, 1::smallint / 3::int as r").unwrap();
    let schema = batches[0].schema();
    for f in schema.fields() {
        assert!(
            matches!(f.data_type(), DataType::Decimal128(..)),
            "{}: {}",
            f.name(),
            f.data_type()
        );
    }
    let r = rows("select 7 / 2, -7 / 2, salary / 1000 from emp where name = 'ana'");
    assert_eq!(r.len(), 1);
    let parts: Vec<f64> = r[0].split('|').map(|v| v.parse().unwrap()).collect();
    assert_eq!(parts[..2], [3.5, -3.5]);
    assert!((parts[2] - 0.3).abs() < 1e-9);
    for sql in [
        "select 1 / 0",
        "select salary / (salary - salary) from emp",
        "select 1.5 / 0",
    ] {
        assert_eq!(fails(sql), ErrorCode::DivisionByZero, "{sql}");
    }
}

/// NSQL-EXPR-010: `IS [NOT] DISTINCT FROM` and `EQUAL_NULL` agree on NULL
/// inputs.
#[test]
fn nsql_expr_010_distinct_from_and_equal_null_agree() {
    let pairs = [
        ("1", "1"),
        ("1", "2"),
        ("1", "null"),
        ("null", "1"),
        ("null", "null"),
    ];
    for (a, b) in pairs {
        let sql = format!(
            "select {a}::int is not distinct from {b}::int as x, \
             equal_null({a}::int, {b}::int) as y, {a}::int is distinct from {b}::int as z"
        );
        let r = rows(&sql);
        let v: Vec<&str> = r[0].split('|').collect();
        assert_eq!(v[0], v[1], "{sql}");
        assert_ne!(v[0], v[2], "{sql}");
        assert_ne!(v[0], "NULL", "{sql}");
    }
    assert_eq!(rows("select equal_null(null::int, null::int)"), ["true"]);
}

/// NSQL-TYPE-002: `INT`, `BIGINT` and `SMALLINT` overflow is
/// `LAKESPACE_NUMERIC_OUT_OF_RANGE` and never wraps.
#[test]
fn nsql_type_002_integer_overflow_fails() {
    for sql in [
        "select 2147483647::int + 1::int",
        "select 9223372036854775807::bigint + 1::bigint",
        "select (-9223372036854775807)::bigint - 2::bigint",
        "select 32767::smallint + 1::smallint",
        "select 200::smallint * 200::smallint",
        "select salary * 10000000 * 10000000 * 1000 from emp",
        "select 3000000000::bigint::int",
        "select -x from (values ((-9223372036854775807)::bigint - 1::bigint)) as v(x)",
        "select abs(x) from (values ((-2147483647)::int - 1::int)) as v(x)",
    ] {
        assert_eq!(fails(sql), ErrorCode::NumericOutOfRange, "{sql}");
    }
    assert_eq!(
        rows("select 2147483646::int + 1::int as a, 32766::smallint + 1::smallint as b"),
        ["2147483647|32767"]
    );
    // SUM over an integer widens to DECIMAL(38,0) instead of wrapping.
    let sum = "select sum(x) as s from (values (9223372036854775807::bigint), (1::bigint)) as v(x)";
    assert_eq!(rows(sum), ["9223372036854775808"]);
    assert_eq!(
        execute(sum).unwrap()[0].schema().field(0).data_type(),
        &DataType::Decimal128(38, 0)
    );
}

/// NSQL-TYPE-005: decimal rounding is half away from zero at the target
/// scale.
#[test]
fn nsql_type_005_decimal_rounds_half_away_from_zero() {
    assert_eq!(
        rows(
            "select 1.005::decimal(10,2), -1.005::decimal(10,2), 1.004::decimal(10,2), \
             2.5::decimal(10,0), -2.5::decimal(10,0), 0.125::decimal(10,2)"
        ),
        ["1.01|-1.01|1.00|3|-3|0.13"]
    );
    // A numeric literal with a decimal point is exact.
    assert_eq!(rows("select 0.1 + 0.2 = 0.3"), ["true"]);
}

/// NSQL-FN-004: `GREATEST` and `LEAST` return NULL when any argument is NULL.
#[test]
fn nsql_fn_004_greatest_least_null() {
    assert_eq!(
        rows(
            "select greatest(1, 3, 2), least(1, 3, 2), greatest(1, null, 2), \
             least(null::int, 1)"
        ),
        ["3|1|NULL|NULL"]
    );
    assert_eq!(
        rows("select greatest(x, 1) from n order by x"),
        ["1", "2", "NULL"]
    );
}

/// NSQL-QRY-014: `IGNORE NULLS` on `LAG`, `LEAD`, `FIRST_VALUE` and
/// `LAST_VALUE`.
#[test]
fn nsql_qry_014_ignore_nulls() {
    let sql = "with t as (select * from (values (1, 10), (2, null), (3, 30), (4, null)) as v(k, x)) \
               select k, \
               lag(x) ignore nulls over (order by k), \
               lead(x) ignore nulls over (order by k), \
               first_value(x) ignore nulls over (order by k desc rows between unbounded preceding and unbounded following), \
               last_value(x) ignore nulls over (order by k rows between unbounded preceding and unbounded following) \
               from t order by k";
    assert_eq!(
        rows(sql),
        [
            "1|NULL|30|30|30",
            "2|10|30|30|30",
            "3|10|NULL|30|30",
            "4|30|NULL|30|30"
        ]
    );
    // Without IGNORE NULLS the nulls are returned.
    assert_eq!(
        rows(
            "with t as (select * from (values (1, 10), (2, null), (3, 30)) as v(k, x)) \
             select lag(x) over (order by k) from t order by k"
        ),
        ["NULL", "10", "NULL"]
    );
}

/// NSQL-ERR-003: a misspelled column gets a `did you mean` hint.
#[test]
fn nsql_err_003_did_you_mean() {
    let e = error("select salry from emp");
    assert_eq!(e.code, ErrorCode::ColumnNotFound);
    assert_eq!(e.hint.as_deref(), Some("did you mean salary?"));
    assert_eq!(
        error("select naem from emp").hint.as_deref(),
        Some("did you mean name?")
    );
    assert_eq!(error("select zzzz from emp").hint, None);
}

/// Canonical functions DataFusion implements under another name run under
/// the LakeSpace name.
#[test]
fn renamed_canonical_functions() {
    assert_eq!(
        rows(
            "select sign(-3) as s, array_size(array_construct(1, 2, 3)) as n, \
             array_contains(array_construct(1, 2), 2) as c, split('a,b', ',') as p, \
             date_from_parts(2024, 2, 29) as d"
        ),
        ["-1|3|true|[a, b]|2024-02-29"]
    );
    assert_eq!(
        types("select sign(-3) as s, sign(2.5) as d"),
        [DataType::Int32, DataType::Int32]
    );
}

/// Canonical functions with another shape are lowered to what they mean.
#[test]
fn lowered_canonical_functions() {
    assert_eq!(
        rows(
            "select iff(1 < 2, 'yes', 'no') as i, equal_null(null, null) as e, mod(7, 3) as m, \
             date_trunc(month, date '2024-03-15') as t, date_part(year, date '2024-03-15') as y"
        ),
        ["yes|true|1|2024-03-01T00:00:00|2024"]
    );
    assert_eq!(
        sorted(
            "select dept, count_if(salary > 150) as c, min_by(name, salary) as lo, \
             max_by(name, salary) as hi, listagg(name, ',') within group (order by name) as l \
             from emp group by dept"
        ),
        ["eng|2|bo|ana|ana,bo", "ops|1|cy|di|cy,di,ed"]
    );
    assert_eq!(
        rows("select get_path(parse_json('{\"a\": {\"b\": [7, 8]}}'), 'a.b[1]')::int as g"),
        ["8"]
    );
}

/// The vector functions compare two numeric arrays of one length, as AI
/// Search ranks its projection on the gateway, and `REGEXP_LIKE` with the
/// `i` flag matches whole words in any case, as its lexical search does.
#[test]
fn vector_functions_and_word_match() {
    let a = "cast(array_construct(1.0, 0.0) as array(double))";
    let b = "cast(array_construct(0.0, 1.0) as array(double))";
    let o = "cast(array_construct(0.0, 0.0) as array(double))";
    let p = "cast(array_construct(3.0, 4.0) as array(double))";
    let sql = format!(
        "select vector_cosine_similarity({a}, {a}) as same, \
         vector_cosine_similarity({a}, {b}) as square, vector_l2_distance({o}, {p}) as l2"
    );
    assert_eq!(rows(&sql), ["1.0|0.0|5.0"]);
    assert_eq!(types(&sql), vec![DataType::Float64; 3]);
    assert_eq!(
        rows(
            "select regexp_like('Quarterly Revenue', '\\b(revenue|cost)\\b', 'i') as hit, \
             regexp_like('Revenues', '\\b(revenue)\\b', 'i') as part"
        ),
        ["true|false"]
    );
}

/// `AVG` over an integer is an exact `DECIMAL`, and `GROUPING` marks the
/// rolled-up rows.
#[test]
fn integer_average_and_grouping() {
    assert_eq!(rows("select avg(salary) as a from emp"), ["200.0000"]);
    assert_eq!(
        types("select avg(salary) as a from emp"),
        [DataType::Decimal128(38, 4)]
    );
    assert_eq!(
        sorted("select dept, grouping(dept) as g, count(*) as c from emp group by rollup (dept)"),
        ["NULL|1|5", "eng|0|2", "ops|0|3"]
    );
}

/// A name outside the registry is `LAKESPACE_OBJECT_NOT_FOUND` with a hint.
#[test]
fn unknown_functions() {
    let e = error("select uper(name) from emp");
    assert_eq!(e.code, ErrorCode::ObjectNotFound);
    assert_eq!(e.hint.as_deref(), Some("did you mean upper?"));
    assert_eq!(
        fails("select frobnicate(name) from emp"),
        ErrorCode::ObjectNotFound
    );
}

/// Variant functions: `TRY_PARSE_JSON`, `TO_JSON`, `VARIANT_TYPE`,
/// `IS_ARRAY` and `IS_OBJECT`.
#[test]
fn variant_functions() {
    assert_eq!(
        rows(
            "select to_json(try_parse_json(j)) as v, variant_type(try_parse_json(j)) as t, \
             is_array(try_parse_json(j)) as a, is_object(try_parse_json(j)) as o \
             from (values ('{\"k\": [1, 2]}'), ('[1]'), ('null'), ('3.5'), ('{bad')) as s(j)"
        ),
        [
            "{\"k\":[1,2]}|OBJECT|false|true",
            "[1]|ARRAY|true|false",
            "null|NULL|false|false",
            "3.5|DOUBLE|false|false",
            "NULL|NULL|NULL|NULL",
        ]
    );
    assert_eq!(fails("select parse_json('{bad')"), ErrorCode::InvalidCast);
    assert_eq!(fails("select to_json('x')"), ErrorCode::TypeMismatch);
    assert_eq!(fails("select is_array(1)"), ErrorCode::TypeMismatch);
    assert_eq!(
        fails("select ucase(name) from emp"),
        ErrorCode::SynonymNotAllowed
    );
}

/// Context functions and `UUID_RANDOM`.
#[test]
fn context_and_generation_functions() {
    assert_eq!(
        rows("select current_database() as d, current_schema() as s"),
        ["lakespace|public"]
    );
    assert_eq!(fails("select current_user()"), ErrorCode::PermissionDenied);
    assert_eq!(
        rows("select count(distinct uuid_random()) as n from emp"),
        ["5"]
    );
    assert_eq!(
        types("select uuid_random() as u"),
        [DataType::FixedSizeBinary(16)]
    );
}

/// `CURRENT_USER()` returns the signed-in user.
#[test]
fn current_user_is_the_signed_in_user() {
    let rows = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            let mut s = LakeSpaceSession::new();
            s.set_user("alice");
            let rt = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            rt.block_on(s.collect("select current_user() as u"))
                .unwrap()
        })
        .unwrap()
        .join()
        .unwrap();
    let col = rows[0].column(0);
    assert_eq!(
        col.as_any().downcast_ref::<StringArray>().unwrap().value(0),
        "alice"
    );
}

/// `DATE_ADD` is calendar arithmetic that clamps to the end of the month;
/// a sub-day unit on a `DATE` gives a `TIMESTAMP`.
#[test]
fn date_add() {
    assert_eq!(
        rows(
            "select date_add(month, 1, date '2024-01-31') as m, \
             date_add(year, -1, date '2024-02-29') as y, \
             date_add(day, 7, timestamp '2024-12-28 10:00:00') as d, \
             date_add(hour, 3, date '2024-01-01') as h"
        ),
        ["2024-02-29|2023-02-28|2025-01-04T10:00:00|2024-01-01T03:00:00"]
    );
    assert_eq!(
        types(
            "select date_add(hour, 3, date '2024-01-01') as h, date_add(day, 1, date '2024-01-01') as d"
        ),
        [
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Date32
        ]
    );
    assert_eq!(
        rows("select date_add(day, null, date '2024-01-01') as n"),
        ["NULL"]
    );
    assert_eq!(
        fails("select date_add('day', 1, date '2024-01-01')"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        fails("select date_add(day, 1, 'x')"),
        ErrorCode::TypeMismatch
    );
}

/// `DATE_DIFF` counts unit boundaries crossed.
#[test]
fn date_diff() {
    assert_eq!(
        rows(
            "select date_diff(year, date '2024-12-31', date '2025-01-01') as y, \
             date_diff(month, timestamp '2024-01-31 23:00:00', date '2024-03-01') as m, \
             date_diff(day, date '2024-03-01', date '2024-02-28') as d, \
             date_diff(hour, timestamp '2024-01-01 10:59:00', timestamp '2024-01-01 11:00:00') as h"
        ),
        ["1|2|-2|1"]
    );
    assert_eq!(
        types("select date_diff(day, date '2024-01-01', date '2024-01-02') as d"),
        [DataType::Int64]
    );
}

/// `LAST_DAY`, `TIMESTAMP_FROM_PARTS` and `CONVERT_TIMEZONE`.
#[test]
fn last_day_parts_and_time_zones() {
    assert_eq!(
        rows(
            "select last_day(date '2024-02-10') as m, last_day(date '2024-02-10', quarter) as q, \
             last_day(timestamp '2024-02-10 08:00:00', week) as w"
        ),
        ["2024-02-29|2024-03-31|2024-02-11"]
    );
    assert_eq!(
        fails("select last_day(date '2024-02-10', hour)"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        rows("select timestamp_from_parts(2024, 2, 29, 13, 5, 9, 123456789) as t"),
        ["2024-02-29T13:05:09.123456"]
    );
    assert_eq!(
        fails("select timestamp_from_parts(2023, 2, 29, 0, 0, 0)"),
        ErrorCode::InvalidCast
    );
    assert_eq!(
        rows(
            "select convert_timezone('America/New_York', timestamptz '2024-07-01 12:00:00+00:00') as s, \
             convert_timezone('America/New_York', timestamp '2024-01-01 12:00:00') as w"
        ),
        ["2024-07-01T08:00:00|2024-01-01T07:00:00"]
    );
    assert_eq!(
        fails("select convert_timezone('Mars/Base', timestamp '2024-01-01 00:00:00')"),
        ErrorCode::InvalidCast
    );
}

/// `TO_DATE`, `TO_TIMESTAMP`, `TO_TIMESTAMPTZ` and their `TRY_` forms.
#[test]
fn text_to_dates_and_timestamps() {
    assert_eq!(
        rows(
            "select to_date('2024-03-05') as a, to_date('05/03/2024', '%d/%m/%Y') as b, \
             to_timestamp('2024-03-05 10:11:12') as c, \
             to_timestamp('05.03.2024 10:11', '%d.%m.%Y %H:%M') as d, \
             to_timestamptz('2024-03-05 10:00:00 +0200', '%Y-%m-%d %H:%M:%S %z') as e"
        ),
        ["2024-03-05|2024-03-05|2024-03-05T10:11:12|2024-03-05T10:11:00|2024-03-05T08:00:00Z"]
    );
    assert_eq!(
        rows(
            "select try_to_date('nope') as a, try_to_date('31/02/2024', '%d/%m/%Y') as b, \
             try_to_timestamp('2024-03-05', '%Y-%m-%d') as c"
        ),
        ["NULL|NULL|2024-03-05T00:00:00"]
    );
    let e = error("select to_date('31/02/2024', '%d/%m/%Y')");
    assert_eq!(e.code, ErrorCode::InvalidCast);
    assert!(!e.message.contains("31/02"), "{}", e.message);
    assert_eq!(fails("select to_date('nope')"), ErrorCode::InvalidCast);
}

/// `OBJECT_CONSTRUCT`, `OBJECT_KEYS`, `OBJECT_INSERT` and `OBJECT_DELETE`.
#[test]
fn object_functions() {
    assert_eq!(
        rows(
            "select to_json(object_construct('n', name, 's', salary, 'gone', null, \
             'j', parse_json('null'))) as o from emp where name = 'ana'"
        ),
        ["{\"j\":null,\"n\":\"ana\",\"s\":300}"]
    );
    assert_eq!(
        rows(
            "select object_keys(parse_json('{\"b\": 1, \"a\": {\"c\": 2}}')) as k, \
             object_keys(parse_json('[1]')) as n"
        ),
        ["[a, b]|NULL"]
    );
    assert_eq!(
        rows(
            "select to_json(object_insert(parse_json('{\"a\": 1}'), 'b', 2)) as i, \
             to_json(object_insert(parse_json('{\"a\": 1}'), 'a', 'x', true)) as u, \
             to_json(object_delete(parse_json('{\"a\": 1, \"b\": {\"c\": 2}, \"d\": 3}'), 'a', 'd')) as d"
        ),
        ["{\"a\":1,\"b\":2}|{\"a\":\"x\"}|{\"b\":{\"c\":2}}"]
    );
    assert_eq!(
        fails("select object_construct('a', 1, 'a', 2)"),
        ErrorCode::ConstraintViolation
    );
    let e = error("select object_insert(parse_json('{\"a\": 1}'), 'a', 2)");
    assert_eq!(e.code, ErrorCode::ConstraintViolation);
    assert!(e.hint.is_some());
    assert_eq!(
        fails("select object_delete(parse_json('[1]'), 'a')"),
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        fails("select object_construct(1, 2)"),
        ErrorCode::TypeMismatch
    );
}

/// Ranger mask semantics: `MASK_SHAPE`, `MASK_HASH` and `MASK_YEAR`.
#[test]
fn mask_functions() {
    assert_eq!(
        rows(
            "select mask_shape('Ab-9 é') as s, mask_shape(null) as n, \
             mask_hash('abc') as h, mask_year(date '2024-07-19') as y, \
             mask_year(timestamp '2024-07-19 10:00:00') as t"
        ),
        [
            "Xx-0 é|NULL|ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\
             |2024-01-01|2024-01-01T00:00:00"
        ]
    );
    // MASK_SHAPE keeps its argument's type, as StarRocks' Ranger MASK casts
    // back: a number masks to zero; text the type cannot read is NULL.
    assert_eq!(
        rows(
            "select mask_shape(80) as i, mask_shape(-5) as n, \
             mask_shape(cast(150.25 as decimal(10,2))) as d, \
             mask_shape(date '1990-05-17') as t, mask_shape(true) as b"
        ),
        ["0|0|0.00|NULL|NULL"]
    );
    assert_eq!(fails("select mask_year('2024')"), ErrorCode::TypeMismatch);
}

/// The masks keep the column's type, as the pinned StarRocks service
/// definition's transforms do: `MASK` casts its text back to `{type}`, and
/// `MASK_DATE_SHOW_YEAR` is `date_trunc('year', {col})`, a date for a date.
/// The D1.7 equivalence check compares which mask applies; these are its
/// output semantics.
#[test]
fn masks_keep_the_column_type() {
    let sql = |arguments: &str| {
        types(&format!(
            "select {}",
            arguments
                .split(';')
                .enumerate()
                .map(|(i, a)| format!("{a} as c{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        ))
    };
    assert_eq!(
        sql(
            "mask_shape(cast(80 as int)); mask_shape(cast(80 as bigint)); \
             mask_shape(cast(1.5 as decimal(10,2))); mask_shape(date '1990-05-17'); \
             mask_shape('Ab')"
        ),
        sql(
            "cast(80 as int); cast(80 as bigint); cast(1.5 as decimal(10,2)); \
             date '1990-05-17'; 'Ab'"
        )
    );
    assert_eq!(
        sql("mask_year(date '2024-07-19'); mask_year(timestamp '2024-07-19 10:00:00')"),
        sql("date '2024-07-19'; timestamp '2024-07-19 10:00:00'")
    );
}

/// `PERCENTILE_DISC` returns an actual value of the group: the first whose
/// cumulative share reaches the fraction. NULLs are ignored.
#[test]
fn percentile_disc() {
    assert_eq!(
        sorted(
            "select dept, percentile_disc(0.5) within group (order by salary) as m, \
             percentile_disc(0) within group (order by salary) as lo, \
             percentile_disc(1) within group (order by salary desc) as d \
             from emp group by dept"
        ),
        ["eng|200|200|200", "ops|150|100|100"]
    );
    assert_eq!(
        rows("select percentile_disc(0.5) within group (order by x) as m from n"),
        ["1"]
    );
    assert_eq!(
        rows("select percentile_disc(0.5) within group (order by x) as m from n where x > 10"),
        ["NULL"]
    );
    assert_eq!(
        fails("select percentile_disc(1.5) within group (order by salary) from emp"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        fails("select percentile_disc(0.5) from emp"),
        ErrorCode::SyntaxError
    );
}

/// `OBJECT_AGG` builds one object per group from its non-NULL pairs.
#[test]
fn object_agg() {
    assert_eq!(
        sorted("select dept, to_json(object_agg(name, salary)) as o from emp group by dept"),
        [
            "eng|{\"ana\":300,\"bo\":200}",
            "ops|{\"cy\":100,\"di\":250,\"ed\":150}"
        ]
    );
    assert_eq!(
        rows(
            "select to_json(object_agg(k, parse_json(v))) as o \
             from (values ('a', '[1]'), ('b', null), (null, '2')) as t(k, v)"
        ),
        ["{\"a\":[1]}"]
    );
    assert_eq!(
        fails("select object_agg(dept, salary) from emp"),
        ErrorCode::ConstraintViolation
    );
}

/// NSQL-LEX-007: non-reserved keywords work as column names in a query.
#[test]
fn nsql_lex_007_non_reserved_keywords_as_names() {
    assert_eq!(
        rows(
            "select stream, task, snapshot as stage from \
             (values (1, 2, 3)) as t(stream, task, snapshot) where stream = 1"
        ),
        ["1|2|3"]
    );
    assert_eq!(run("select 1 as policy, 2 as stage").0, ["policy", "stage"]);
}

/// NSQL-LEX-004: two quoted names equal after NFC normalization are the
/// same name, so they are duplicates where a name must be unique.
#[test]
fn nsql_lex_004_nfc_duplicate_names() {
    // "é" precomposed (U+00E9) and as e + combining acute (U+0065 U+0301).
    let (composed, decomposed) = ("\u{e9}", "e\u{301}");
    assert_ne!(composed, decomposed);
    assert_eq!(
        fails(&format!(
            "select 1 as \"{composed}\", 2 as \"{decomposed}\""
        )),
        ErrorCode::AmbiguousName
    );
    assert_eq!(
        fails(&format!(
            "select 1 from (values (1)) as \"{composed}\"(a), (values (2)) as \"{decomposed}\"(a)"
        )),
        ErrorCode::AmbiguousName
    );
    // Either spelling refers to the same column, which is named in NFC.
    let (names, values) = run(&format!(
        "select \"{decomposed}\" from (select 1 as \"{composed}\") as t"
    ));
    assert_eq!(names, [composed]);
    assert_eq!(values, ["1"]);
    // String literals are values, not names, and keep their code points.
    assert_eq!(rows(&format!("select length('{decomposed}')::int")), ["2"]);
}

/// Rows of `(id, v)` with `v` a VARIANT: an array, an empty array, an
/// object, a scalar and NULL.
const DOCS: &str = "(select 1 as id, parse_json('[10, 20]') as v \
     union all select 2, parse_json('[]') \
     union all select 3, parse_json('{\"b\": 2, \"a\": {\"c\": [1, {\"d\": 3}]}}') \
     union all select 4, parse_json('7') \
     union all select 5, parse_json(null)) as t";

/// NSQL-QRY-010: `LATERAL FLATTEN` over arrays, objects, nested paths and
/// `OUTER => TRUE`.
#[test]
fn nsql_qry_010_lateral_flatten() {
    let cols = "t.id, f.key, f.path, f.index, to_json(f.value), to_json(f.this)";
    // Arrays give one row per element with its index; objects one per key,
    // in key order. A scalar and NULL have no elements.
    assert_eq!(
        sorted(&format!(
            "select {cols} from {DOCS}, lateral flatten(input => t.v) f"
        )),
        [
            "1|NULL|[0]|0|10|[10,20]",
            "1|NULL|[1]|1|20|[10,20]",
            r#"3|a|a|NULL|{"c":[1,{"d":3}]}|{"a":{"c":[1,{"d":3}]},"b":2}"#,
            r#"3|b|b|NULL|2|{"a":{"c":[1,{"d":3}]},"b":2}"#,
        ]
    );
    // A nested path flattens the value there; paths start from it.
    assert_eq!(
        sorted(&format!(
            "select t.id, f.path, to_json(f.value) from {DOCS}, \
             lateral flatten(input => t.v, path => 'a.c') f"
        )),
        ["3|a.c[0]|1", r#"3|a.c[1]|{"d":3}"#]
    );
    // OUTER => TRUE keeps every input row: one row of NULLs where there is
    // nothing to expand, with `this` the value that was not expandable.
    assert_eq!(
        sorted(&format!(
            "select t.id, f.key, f.path, f.index, to_json(f.value), to_json(f.this) \
             from {DOCS}, lateral flatten(input => t.v, outer => true) f where t.id <> 1 and t.id <> 3"
        )),
        [
            "2|NULL|NULL|NULL|NULL|[]",
            "4|NULL|NULL|NULL|NULL|7",
            "5|NULL|NULL|NULL|NULL|NULL"
        ]
    );
    // RECURSIVE expands every level; MODE limits which containers expand.
    assert_eq!(
        sorted(&format!(
            "select f.path from {DOCS}, lateral flatten(input => t.v, recursive => true) f \
             where t.id = 3"
        )),
        ["a", "a.c", "a.c[0]", "a.c[1]", "a.c[1].d", "b"]
    );
    assert_eq!(
        sorted(&format!(
            "select f.path from {DOCS}, \
             lateral flatten(input => t.v, recursive => true, mode => object) f where t.id = 3"
        )),
        ["a", "a.c", "b"]
    );
    assert!(
        rows(&format!(
            "select f.path from {DOCS}, lateral flatten(input => t.v, mode => array) f where t.id = 3"
        ))
        .is_empty()
    );
    // `value` is a VARIANT: paths and casts work on it.
    assert_eq!(
        rows(&format!(
            "select f.value:c[1]:d::int from {DOCS}, lateral flatten(input => t.v) f \
             where f.key = 'a'"
        )),
        ["3"]
    );
    // `seq` tells the input rows apart; unqualified output names resolve.
    assert_eq!(
        rows(&format!(
            "select count(distinct seq)::int, count(*)::int from {DOCS}, \
             lateral flatten(input => t.v) where id in (1, 3)"
        )),
        ["2|4"]
    );
    // An ARRAY flattens like a variant array; flattens chain left to right.
    assert_eq!(
        sorted(
            "select a.index, b.index, to_json(b.value) from \
             table(flatten(input => array_construct(array_construct(1, 2), array_construct(3)))) a, \
             lateral flatten(input => a.value) b"
        ),
        ["0|0|1", "0|1|2", "1|0|3"]
    );
    // Errors.
    assert_eq!(
        fails("select flatten(input => parse_json('[1]'))"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        fails(&format!("select 1 from {DOCS}, flatten(input => t.v) f")),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        fails(&format!(
            "select 1 from {DOCS}, lateral flatten(input => t.id) f"
        )),
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        fails(&format!(
            "select 1 from {DOCS}, lateral flatten(input => t.v, path => 'a..b') f"
        )),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        fails(&format!(
            "select 1 from {DOCS}, lateral flatten(input => t.v, colour => true) f"
        )),
        ErrorCode::SyntaxError
    );
}

#[test]
fn flatten_seq_is_shared_by_siblings_and_unique_per_parent() {
    assert_eq!(
        rows(&format!(
            "select count(distinct f.seq), count(f.seq), count(*) from {DOCS}, \
             lateral flatten(input => t.v, recursive => true, outer => true) f"
        )),
        ["5|11|11"]
    );
    // Each second-level input is a separate parent even when the values match.
    assert_eq!(
        rows(
            "select count(distinct a.seq), count(distinct b.seq), count(*) from \
             table(flatten(input => parse_json('[[1,2],[1,2]]'))) a, \
             lateral flatten(input => a.value) b"
        ),
        ["1|2|4"]
    );
    for function in ["split_to_table", "strtok_split_to_table"] {
        let sql = format!(
            r#"select t."lakespace$seq", t."lakespace$rows", s.seq, s.index
               from (select 9 as "lakespace$seq", 8 as "lakespace$rows", dept from emp) t,
               lateral {function}(t.dept || ',end', ',') s"#
        );
        let batches = execute(&sql).unwrap();
        let schema = batches[0].schema();
        assert_eq!(schema.fields().len(), 4);
        assert_eq!(schema.field(2).data_type(), &DataType::Int64);
        assert!(schema.field(2).is_nullable());
        assert_eq!(
            rows(&format!(
                r#"select min("lakespace$seq"), min("lakespace$rows"), count(distinct seq),
                   count(seq), min(index), max(index) from ({sql}) x"#
            )),
            ["9|8|5|10|1|2"]
        );
    }
}

/// NSQL-QRY-011: `TABLE(FLATTEN(...))` returns the same rows as the lateral
/// form, and over a constant needs no other relation.
#[test]
fn nsql_qry_011_table_flatten() {
    let cols = "t.id, f.seq is not null, f.key, f.path, f.index, to_json(f.value), to_json(f.this)";
    for args in [
        "input => t.v",
        "input => t.v, outer => true",
        "input => t.v, recursive => true",
    ] {
        assert_eq!(
            sorted(&format!(
                "select {cols} from {DOCS}, table(flatten({args})) f"
            )),
            sorted(&format!(
                "select {cols} from {DOCS}, lateral flatten({args}) f"
            )),
            "{args}"
        );
    }
    assert_eq!(
        run(
            "select index, to_json(value) from table(flatten(input => parse_json('[\"x\", \"y\"]')))"
        ),
        (
            vec!["index".to_owned(), "to_json(flatten.value)".to_owned()],
            vec![r#"0|"x""#.to_owned(), r#"1|"y""#.to_owned()]
        )
    );
}

/// NSQL-FN-007: a call that matches a signature only through a cast from one
/// type family to another is rejected, not resolved by a hidden cast.
#[test]
fn nsql_fn_007_no_overload_by_hidden_cast() {
    for sql in [
        "select round('1.5')",
        "select abs('3')",
        "select upper(salary) from emp",
        "select lpad(salary, 5, '0') from emp",
        "select sum(name) from emp",
        "select ln('2')",
    ] {
        assert_eq!(fails(sql), ErrorCode::TypeMismatch, "{sql}");
    }
    // Widening inside a family stays implicit, and an explicit cast picks
    // the overload.
    assert_eq!(
        rows(
            "select round(salary)::int, round(1.25::double, 1)::varchar, upper(name) \
              from emp where name = 'ana'"
        ),
        ["300|1.3|ANA"]
    );
    assert_eq!(rows("select round('1.5'::decimal(2,1))::varchar"), ["2"]);
    assert_eq!(rows("select greatest(1, 2.5)::varchar"), ["2.5"]);
}

/// NSQL-FN-001: every canonical function of ADR-002 §4 resolves in a
/// session: a call may fail on its arguments, never on its name.
#[test]
fn nsql_fn_001_every_canonical_function_resolves() {
    use lakespace_sql::functions::{FUNCTIONS, Kind};
    let unresolved_name = |e: &lakespace_sql::error::LakeSpaceError| {
        e.code == ErrorCode::ObjectNotFound
            || e.message.contains("does not exist")
            || e.message.contains("not available")
    };
    // The check catches a name that does not resolve.
    assert!(unresolved_name(
        &execute("select frobnicate()").unwrap_err()
    ));
    let mut unresolved = Vec::new();
    for f in FUNCTIONS {
        let name = f.name.to_lowercase();
        let sql = match f.kind {
            Kind::Scalar => format!("select {name}()"),
            Kind::Aggregate => format!("select {name}() from emp"),
            Kind::Window => format!("select {name}() over (order by salary) from emp"),
            // FLATTEN is planned in FROM (NSQL-QRY-010).
            Kind::Table => continue,
        };
        if let Err(e) = execute(&sql)
            && unresolved_name(&e)
        {
            unresolved.push(format!("{name}: {}", e.message));
        }
    }
    assert!(unresolved.is_empty(), "{unresolved:#?}");
}

/// NSQL-EXPR-002: for every castable pair, a value that does not convert is
/// `NULL` under `TRY_CAST` and fails under `CAST`; a value that converts is
/// the same under both.
#[test]
fn nsql_expr_002_try_cast_matrix() {
    let failing = [
        ("'x'", "SMALLINT"),
        ("'x'", "INT"),
        ("'x'", "BIGINT"),
        ("'x'", "DECIMAL(10,2)"),
        ("'x'", "REAL"),
        ("'x'", "DOUBLE"),
        ("'x'", "BOOLEAN"),
        ("'x'", "DATE"),
        ("'x'", "TIME"),
        ("'x'", "TIMESTAMP"),
        ("'x'", "TIMESTAMPTZ"),
        ("'x'", "UUID"),
        ("'2024-02-30'", "DATE"),
        ("'99999999999'", "INT"),
        ("99999999999", "INT"),
        ("70000", "SMALLINT"),
        ("123.456", "DECIMAL(4,2)"),
        ("1e30", "BIGINT"),
        ("parse_json('\"x\"')", "INT"),
        ("parse_json('[1]')", "DATE"),
    ];
    for (value, to) in failing {
        assert_eq!(
            rows(&format!("select try_cast({value} as {to}) as v")),
            ["NULL"],
            "try_cast({value} as {to})"
        );
        let code = fails(&format!("select cast({value} as {to}) as v"));
        assert!(
            matches!(code, ErrorCode::InvalidCast | ErrorCode::NumericOutOfRange),
            "cast({value} as {to}): {code:?}"
        );
    }
    let converting = [
        ("'12'", "INT", "12"),
        ("'1.25'", "DECIMAL(10,2)", "1.25"),
        ("'true'", "BOOLEAN", "true"),
        ("'2024-02-29'", "DATE", "2024-02-29"),
        ("'10:11:12'", "TIME", "10:11:12"),
        ("'2024-02-29 10:11:12'", "TIMESTAMP", "2024-02-29T10:11:12"),
        ("12", "VARCHAR", "12"),
        ("parse_json('7')", "INT", "7"),
        (
            "cast('{A1A2A3A4-B1B2-C1C2-D1D2-D3D4D5D6D7D8}' as UUID)",
            "VARCHAR",
            "a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8",
        ),
    ];
    for (value, to, want) in converting {
        for f in ["cast", "try_cast"] {
            assert_eq!(
                rows(&format!("select {f}({value} as {to}) as v")),
                [want],
                "{f}({value} as {to})"
            );
        }
    }
}

/// NSQL-QRY-012: `SAMPLE (n ROWS)` returns `n` rows (all, when there are
/// fewer); with `SEED` the sample repeats on the same data.
#[test]
fn nsql_qry_012_sample() {
    for (n, want) in [(0, "0"), (3, "3"), (5, "5"), (10, "5")] {
        assert_eq!(
            rows(&format!("select count(*) as c from emp sample ({n} rows)")),
            [want],
            "{n} rows"
        );
    }
    assert_eq!(
        rows("select count(*) as c from emp sample (100 percent)"),
        ["5"]
    );
    assert_eq!(
        rows("select count(*) as c from emp sample (0 percent)"),
        ["0"]
    );
    let seeded = |seed: i64| {
        sorted(&format!(
            "select e.name from emp sample (2 rows) seed ({seed}) as e"
        ))
    };
    for seed in [1, 7, 42] {
        let first = seeded(seed);
        assert_eq!(first.len(), 2);
        assert_eq!(seeded(seed), first, "seed {seed}");
    }
    let distinct: std::collections::BTreeSet<_> = (0..20).map(seeded).collect();
    assert!(distinct.len() > 1, "every seed chose the same rows");
    let percent = |seed: i64| {
        sorted(&format!(
            "select name from emp sample (50 percent) seed ({seed})"
        ))
    };
    assert_eq!(percent(3), percent(3));
    // The sample applies to its own table only.
    assert_eq!(
        rows(
            "select count(*) as c from emp sample (1 rows) seed (5) \
             join emp as all_emp on emp.dept = all_emp.dept"
        )
        .len(),
        1
    );
}

/// NSQL-QRY-017: `PIVOT` with a value list, `ANY [ORDER BY]` and a
/// subquery; `UNPIVOT [INCLUDE NULLS]`. Expected results are computed by
/// hand from `sales` and `wide`.
#[test]
fn nsql_qry_017_pivot_and_unpivot() {
    // A value list: the other columns group, a value without an alias is
    // named by its SQL text, NULL where no row matches.
    let (names, r) = run(
        "select * from sales pivot (sum(amount) for quarter in ('Q1', 'Q2' as second)) \
         order by emp",
    );
    assert_eq!(names, ["emp", "'Q1'", "second"]);
    assert_eq!(r, ["a|15|7", "b|3|NULL", "c|NULL|NULL"]);
    // ANY: every non-NULL value, ascending.
    let (names, r) =
        run("select * from sales pivot (sum(amount) for quarter in (any)) order by emp");
    assert_eq!(names, ["emp", "'Q1'", "'Q2'", "'Q3'"]);
    assert_eq!(r, ["a|15|7|NULL", "b|3|NULL|4", "c|NULL|NULL|NULL"]);
    let (names, _) =
        run("select * from sales pivot (sum(amount) for quarter in (any order by quarter desc))");
    assert_eq!(names, ["emp", "'Q3'", "'Q2'", "'Q1'"]);
    // A subquery, in its own order, without NULLs or duplicates.
    let (names, r) = run("select * from sales pivot (sum(amount) for quarter in \
         (select quarter from sales where amount > 4 order by quarter desc)) order by emp");
    assert_eq!(names, ["emp", "'Q2'", "'Q1'"]);
    assert_eq!(r, ["a|7|15", "b|NULL|3", "c|NULL|NULL"]);
    // COUNT(*), a table alias with column names, and a CTE read by ANY.
    let (names, r) = run("with s as (select emp, quarter from sales) \
         select p.who, q1, q2 from s pivot (count(*) for quarter in ('Q1', 'Q2')) \
         as p (who, q1, q2) order by p.who");
    assert_eq!(names, ["who", "q1", "q2"]);
    assert_eq!(r, ["a|2|1", "b|1|0", "c|0|0"]);
    assert_eq!(
        rows(
            "with s as (select quarter, amount from sales) \
             select * from s pivot (max(amount) for quarter in (any))"
        ),
        ["10|7|4"]
    );
    // Numeric values name their columns by their text.
    let (names, r) = run(
        "select * from (select emp, amount, case when quarter = 'Q1' then 1 else 2 end as qn \
         from sales) pivot (max(amount) for qn in (1, 2)) order by emp",
    );
    assert_eq!(names, ["emp", "1", "2"]);
    assert_eq!(r, ["a|10|7", "b|3|4", "c|NULL|6"]);

    // UNPIVOT drops NULL values unless INCLUDE NULLS; the values take one
    // common type; names are the column names or their aliases.
    let (names, r) = run("select * from wide unpivot (val for col in (a, b, c)) order by id, col");
    assert_eq!(names, ["id", "col", "val"]);
    assert_eq!(r, ["1|a|10", "1|c|30", "2|c|5"]);
    assert_eq!(
        types("select * from wide unpivot (val for col in (a, b, c))"),
        [DataType::Int32, DataType::Utf8, DataType::Int64]
    );
    assert_eq!(
        rows(
            "select * from wide unpivot include nulls (val for col in (a as first, b, c)) \
             order by id, col"
        ),
        [
            "1|b|NULL",
            "1|c|30",
            "1|first|10",
            "2|b|NULL",
            "2|c|5",
            "2|first|NULL"
        ]
    );
    // One into the other: unpivot, then pivot back.
    assert_eq!(
        rows(
            "select * from wide unpivot (val for col in (a, b, c)) \
             pivot (sum(val) for col in ('a', 'c')) order by id"
        ),
        ["1|10|30", "2|NULL|5"]
    );

    // Errors: an unknown column, and two output columns with one name.
    assert_eq!(
        fails("select * from wide unpivot (val for col in (a, nope))"),
        ErrorCode::ColumnNotFound
    );
    assert_eq!(
        fails("select * from sales pivot (sum(amount) for nope in ('Q1'))"),
        ErrorCode::ColumnNotFound
    );
    assert_eq!(
        fails("select * from sales pivot (sum(amount) for quarter in ('Q1' as emp))"),
        ErrorCode::AmbiguousName
    );
    assert_eq!(
        fails("select * from wide unpivot (id for col in (a, b))"),
        ErrorCode::AmbiguousName
    );
}

/// NSQL-EXPR-011: equal VARIANT values compare, group, deduplicate and
/// join as equal whatever their encoding (key order, a dictionary taken
/// from a larger value, `1` against `1.0` or a 64-bit `1`); a variant
/// compared with a value of another type is read as that type; `ORDER BY`
/// sorts by kind, then numbers by value; `<` between two variants is
/// refused.
#[test]
fn variant_values_compare_group_and_sort_by_value() {
    for sql in [
        "select object_construct('a', 1, 'b', 2) = parse_json('{\"b\": 2, \"a\": 1.0}')",
        "select parse_json('{\"a\": {\"b\": 1}, \"z\": 0}'):a = parse_json('{\"b\": 1}')",
        "select parse_json('1') is not distinct from parse_json('1.00')",
        "select parse_json('{\"n\": \"x\"}'):n = 'x'",
        "select 3 = parse_json('{\"q\": 3}'):q",
        "select parse_json('{\"q\": 2.5}'):q > 2",
        "select parse_json('{\"q\": 2.5}'):q < 2.75",
        "select parse_json('{\"q\": 12345678901234}'):q = 12345678901234",
        "select parse_json('3') in (1, 2, 3)",
        "select object_construct('k', 1) in (parse_json('{\"k\": 1}'))",
    ] {
        assert_eq!(rows(sql), ["true"], "{sql}");
    }
    assert_eq!(
        rows("select parse_json('{\"a\": 1}') <> parse_json('{\"a\": 2}')"),
        ["true"]
    );
    assert_eq!(
        rows(
            "select to_json(v), count(*) from (values (parse_json('{\"a\":1,\"b\":2}')), \
             (object_construct('b', 2, 'a', 1)), (parse_json('[1]'))) s(v) group by v order by 2"
        ),
        ["[1]|1", "{\"a\":1,\"b\":2}|2"]
    );
    assert_eq!(
        rows(
            "select count(distinct v) from (values (parse_json('1')), (parse_json('1.0')), \
             (parse_json('2'))) s(v)"
        ),
        ["2"]
    );
    assert_eq!(
        rows(
            "select count(*) from (select distinct v from (values (parse_json('{\"k\":1}')), \
             (object_construct('k', 1))) s(v))"
        ),
        ["1"]
    );
    assert_eq!(
        rows(
            "select to_json(a.v) from (select parse_json('{\"k\": 1}') v) a \
             join (select object_construct('k', 1) v) b on a.v = b.v"
        ),
        ["{\"k\":1}"]
    );
    assert_eq!(
        rows(
            "select to_json(v) from (values (parse_json('10')), (parse_json('\"b\"')), \
             (parse_json('2')), (parse_json('null')), (parse_json('{\"a\":1}')), \
             (parse_json('[1]')), (parse_json('true')), (parse_json('2.5')), \
             (parse_json('\"a\"'))) s(v) order by v"
        ),
        [
            "true",
            "2",
            "2.5",
            "10",
            "\"a\"",
            "\"b\"",
            "[1]",
            "{\"a\":1}",
            "null"
        ]
    );
    assert_eq!(
        fails("select parse_json('1') < parse_json('2')"),
        ErrorCode::TypeMismatch
    );
    // A variant that is not the other side's type fails as CAST does.
    assert_eq!(
        fails("select parse_json('{\"n\": \"x\"}'):n = 1"),
        ErrorCode::InvalidCast
    );
}

/// NSQL-EXPR-012: `IS_<TYPE>(VARIANT)` tells the kind of a value; SQL
/// `NULL` gives `NULL`. `PARSE_JSON` reads a number with a fraction or an
/// exponent as a `DOUBLE`.
#[test]
fn variant_kind_predicates() {
    assert_eq!(
        rows(
            "select j, is_boolean(v), is_integer(v), is_decimal(v), is_double(v), \
             is_varchar(v), is_date(v), is_binary(v) \
             from (select j, try_parse_json(j) v from (values ('true'), ('7'), ('7.0'), \
             ('7.5'), ('1e3'), ('\"t\"'), ('[1]'), ('{bad')) as s(j)) order by j"
        ),
        [
            "\"t\"|false|false|false|false|true|false|false",
            "1e3|false|false|false|true|false|false|false",
            "7|false|true|true|true|false|false|false",
            "7.0|false|false|false|true|false|false|false",
            "7.5|false|false|false|true|false|false|false",
            "[1]|false|false|false|false|false|false|false",
            "true|true|false|false|false|false|false|false",
            "{bad|NULL|NULL|NULL|NULL|NULL|NULL|NULL",
        ]
    );
    assert_eq!(
        rows(
            "select is_date(cast(date '2026-01-02' as variant)), \
             is_timestamp_ntz(cast(timestamp '2026-01-02 03:04:05' as variant)), \
             is_time(cast(date '2026-01-02' as variant))"
        ),
        ["true|true|false"]
    );
    assert_eq!(fails("select is_integer(1)"), ErrorCode::TypeMismatch);
    // Snowflake's spellings read as the canonical predicates.
    assert_eq!(
        rows(
            "select is_real(parse_json('1.5')), is_char(parse_json('\"a\"')), \
             is_null_value(parse_json('null')), typeof(parse_json('1'))"
        ),
        rows(
            "select is_double(parse_json('1.5')), is_varchar(parse_json('\"a\"')), \
             is_variant_null(parse_json('null')), variant_type(parse_json('1'))"
        )
    );
}

/// NSQL-FN-008 (semantics): Snowflake spellings (ADR-002 §4) keep
/// Snowflake's arguments and NULL rules.
#[test]
fn snowflake_spellings_have_snowflake_semantics() {
    assert_eq!(
        rows(
            "select zeroifnull(null::int), nullifzero(0) is null, nvl2(null, 'a', 'b'), \
             nvl2(1, 'a', 'b'), nvl(null, 3), ifnull(4, 5)"
        ),
        ["0|true|b|a|3|4"]
    );
    // DECODE matches NULL to NULL; without a default an unmatched value is NULL.
    assert_eq!(
        rows(
            "select decode(null::int, 1, 'one', null, 'none', 'other'), \
             decode(2, 1, 'one', 2, 'two'), decode(3, 1, 'one'), decode(3, 1, 'one', 'x')"
        ),
        ["none|two|NULL|x"]
    );
    assert_eq!(
        rows(
            "select div0(4, 0), div0(4, 2), div0(4, null::int) is null, \
             div0null(4, null::int), div0null(4, 0)"
        ),
        // The quotient is LakeSpace's decimal division, as in Snowflake.
        ["0.0000|2.0000|true|0.0000|0.0000"]
    );
    assert_eq!(
        rows(
            "select charindex('an', 'banana'), charindex('an', 'banana', 3), \
             charindex('x', 'banana'), charindex('an', 'banana', 6)"
        ),
        ["2|4|0|0"]
    );
    assert_eq!(
        rows("select concat_ws('-', 'a', 'b', 1), concat_ws('-', 'a', null) is null"),
        ["a-b-1|true"]
    );
    assert_eq!(
        rows(
            "select add_months(date '2024-02-29', 1), add_months(date '2024-01-31', 1), \
             add_months(date '2024-01-15', -2), add_months(timestamp '2024-04-30 10:00:00', 1)"
        ),
        ["2024-03-31|2024-02-29|2023-11-15|2024-05-31T10:00:00"]
    );
    assert_eq!(
        rows(
            "select months_between(date '2019-03-01', date '2019-02-15')::varchar, \
             months_between(date '2019-02-28', date '2019-01-31')::varchar, \
             months_between(timestamp '2019-03-15 23:00:00', date '2019-02-15')::varchar"
        ),
        ["0.548387|1.0|1.0"]
    );
    assert_eq!(
        rows(
            "select to_number('12.7')::varchar, to_decimal('12.345', 10, 2)::varchar, \
             try_to_number('x') is null, to_numeric(3.5, 5, 1)::varchar"
        ),
        ["13|12.35|true|3.5"]
    );
    assert_eq!(fails("select to_number('x')"), ErrorCode::InvalidCast);
    assert_eq!(
        fails("select to_number('1,000', '9,999')"),
        ErrorCode::FeatureUnsupported
    );
    assert_eq!(
        rows(
            "select to_json(object_construct_keep_null('a', 1, 'b', null)), \
             to_json(object_construct('a', 1, 'b', null))"
        ),
        ["{\"a\":1,\"b\":null}|{\"a\":1}"]
    );
    assert_eq!(
        rows(
            "select 'abc' regexp 'b', 'abc' rlike 'x', 'abc' not regexp 'x', \
             year(date '2024-03-05'), extract(month from date '2024-03-05'), \
             dateadd(day, 1, date '2024-03-05'), datediff(day, date '2024-03-05', date '2024-03-08'), \
             len('abc'), substr('abcdef', 2, 3), pow(2, 3)::int, truncate(2.7)::int"
        ),
        ["true|false|true|2024|3|2024-03-06|3|3|bcd|8|2"]
    );
}

/// Snowflake date and time functions (batch 1 of the Snowflake function
/// backlog), with Snowflake's numbering and names.
#[test]
fn snowflake_date_parts_and_times() {
    // 2024-12-29 is a Sunday; 2024-12-30 a Monday in ISO week 1 of 2025.
    assert_eq!(
        rows(
            "select date_part(dayofweek, date '2024-12-29') a, \
             date_part(dayofweekiso, date '2024-12-29') b, \
             date_part(dayofyear, date '2024-12-29') c, \
             date_part(weekiso, date '2024-12-30') d, \
             date_part(yearofweekiso, date '2024-12-30') e, \
             date_part(yearofweek, date '2024-12-30') f"
        ),
        ["0|7|364|1|2025|2025"]
    );
    assert_eq!(
        rows(
            "select dayofweek(date '2024-12-29') a, dayofweekiso(date '2024-12-29') b, \
             dayofyear(date '2024-12-29') c, weekiso(date '2024-12-30') d, \
             yearofweekiso(date '2024-12-30') e, extract(dayofweek from date '2024-12-30') f"
        ),
        ["0|7|364|1|2025|1"]
    );
    assert_eq!(
        rows(
            "select date_part(epoch_second, timestamp '1970-01-02 00:00:01') a, \
             date_part(epoch_millisecond, timestamp '1970-01-01 00:00:01.5') b, \
             date_part(epoch_microsecond, date '1970-01-02') c, \
             date_part(epoch_nanosecond, timestamp '1970-01-01 00:00:00.000001') d, \
             date_part(epoch_second, timestamp '1969-12-31 23:59:59.5') e"
        ),
        ["86401|1500|86400000000|1000|-1"]
    );
    assert_eq!(
        rows(
            "select monthname(date '2024-03-05') a, dayname(date '2024-03-05') b, \
             monthname(timestamp '2024-12-01 10:00:00') c"
        ),
        ["Mar|Tue|Dec"]
    );
    assert_eq!(
        rows(
            "select next_day(date '2024-12-30', 'mo') a, next_day(date '2024-12-30', 'Tuesday') b, \
             previous_day(date '2024-12-30', 'su') c, previous_day(timestamp '2024-12-30 10:00:00', 'MO') d"
        ),
        ["2025-01-06|2024-12-31|2024-12-29|2024-12-23"]
    );
    assert_eq!(
        fails("select next_day(date '2024-12-30', 'x')"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        rows(
            "select time_from_parts(23, 59, 59, 999999999) a, time_from_parts(0, 100, 0) b, \
             to_time('13:30:05') c, to_time('1:30 PM', '%I:%M %p') d, \
             try_to_time('x') is null e, time('08:15:00') f, \
             to_time(timestamp '2024-01-01 07:45:00') g"
        ),
        ["23:59:59.999999|01:40:00|13:30:05|13:30:00|true|08:15:00|07:45:00"]
    );
    assert_eq!(
        fails("select time_from_parts(24, 0, 0)"),
        ErrorCode::InvalidCast
    );
    assert_eq!(fails("select to_time('x')"), ErrorCode::InvalidCast);
    assert_eq!(
        rows(
            "select current_time = current_time a, localtime is not null b, current_time() is not null c"
        ),
        ["true|true|true"]
    );
    // The units belong to DATE_PART only.
    assert_eq!(
        fails("select date_trunc(dayofweek, date '2024-12-29')"),
        ErrorCode::SyntaxError
    );
    // TIME stays a type where one is written.
    assert_eq!(
        rows("select cast('10:00:00' as time) a, '11:00:00'::time b"),
        ["10:00:00|11:00:00"]
    );
}

/// Snowflake string, binary and regular-expression functions (batch 2 of
/// the Snowflake function backlog). Expected values are the examples of
/// Snowflake's own function reference (December 2026).
#[test]
fn snowflake_string_functions() {
    assert_eq!(
        rows(
            "select ascii('!') a, ascii('bcd') b, ascii('') c, ascii(null) is null d, \
             unicode('❄') e, unicode('') f, chr(8364) g, char(83) h, length(chr(0)) i"
        ),
        ["33|98|0|true|10052|0|€|S|1"]
    );
    assert_eq!(fails("select chr(-1)"), ErrorCode::InvalidProperty);
    assert_eq!(
        fails("select chr(999999999999)"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        rows(
            "select bit_length('abc') a, bit_length('Δ') b, octet_length('abc') c, \
             octet_length('Β') d, octet_length(hex_decode_binary('A1B2')) e, \
             bit_length(hex_decode_binary('A1B2')) f, '[' || space(3) || ']' g, \
             rtrimmed_length(' ABCD ') h"
        ),
        ["24|16|3|2|2|16|[   ]|5"]
    );
    assert_eq!(
        rows("select translate('peña', 'ñ', 'n') a, translate('❄a❄bX❄dYZ❄', 'XYZ❄', 'cef') b"),
        ["pena|abcdef"]
    );
    assert_eq!(
        fails("select translate('abc', 'a', 'xy')"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        rows(
            "select insert('abc', 1, 2, 'Z') a, insert('abcdef', 3, 2, 'zzz') b, \
             insert('abc', 2, 1, '') c, insert('abc', 4, 0, 'Z') d, \
             insert(null, 1, 2, 'Z') is null e, insert('abc', null, 2, 'Z') is null f, \
             insert('abc', 1, null, 'Z') is null g, insert('abc', 1, 2, null) is null h"
        ),
        ["Zc|abzzzef|ac|abcZ|true|true|true|true"]
    );
    assert_eq!(
        rows(
            "select base64_encode('Snowflake') a, base64_decode_string('U25vd2ZsYWtl') b, \
             base64_encode('HELLO') c, base64_decode_string(base64_encode('HELLO')) d, \
             base64_encode(hex_decode_binary('48454C50')) e, \
             hex_encode(base64_decode_binary('SEVMUA==')) f, \
             try_base64_decode_string('127') is null g, \
             try_base64_decode_binary(base64_encode('HELP')) = hex_decode_binary('48454C50') h"
        ),
        ["U25vd2ZsYWtl|Snowflake|SEVMTE8=|HELLO|SEVMUA==|48454C50|true|true"]
    );
    assert_eq!(
        rows(
            "select base64_encode('Snowflake ❄❄❄ Snowman ☃☃☃', 32, '$') = \
             'U25vd2ZsYWtlIOKdhOKdhOKdhCBTbm93' || chr(10) || 'bWFuIOKYg$KYg$KYgw==' a, \
             base64_decode_string(base64_encode('Snowflake ❄❄❄ Snowman ☃☃☃', 32, '$'), '$') b"
        ),
        ["true|Snowflake ❄❄❄ Snowman ☃☃☃"]
    );
    assert_eq!(
        fails("select base64_decode_string('127')"),
        ErrorCode::InvalidCast
    );
    assert_eq!(
        rows(
            "select hex_encode('Snowflake') a, hex_encode('Snowflake', 0) b, \
             hex_decode_string('536E6F77666C616B65') c, hex_decode_string('536e6f77666c616b65') d, \
             try_hex_decode_string('127') is null e, try_hex_decode_string(hex_encode('AaBb')) f, \
             hex_encode(hex_decode_binary(hex_encode('ABab'))) g"
        ),
        ["536E6F77666C616B65|536e6f77666c616b65|Snowflake|Snowflake|true|AaBb|41426162"]
    );
    assert_eq!(
        fails("select hex_encode('a', 2)"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        fails("select hex_decode_string('127')"),
        ErrorCode::InvalidCast
    );
    assert_eq!(
        rows(
            "select md5_number_lower64('Snowflake') a, md5_number_upper64('Snowflake') b, \
             md5('Snowflake') c"
        ),
        ["9203306159527282910|17145559544104499780|edf1439075a83a447fb8b630ddc9c8de"]
    );
    assert_eq!(
        rows(
            "select editdistance('Gute nacht', 'Ich weis nicht') a, \
             editdistance('Ich weiß nicht', 'Ich weiss nicht') b, \
             editdistance('Snowflake', 'Oracle') c, editdistance('Snowflake', 'Oracle', 3) d, \
             editdistance('Snowflake', 'Oracle', -1) e, editdistance('święta', 'swieta') f, \
             editdistance('', '') g, editdistance('a', null) is null h, \
             editdistance('future', 'past', 2) < 2 i"
        ),
        ["8|2|7|3|0|2|0|true|false"]
    );
    assert_eq!(
        rows(
            "select soundex('Marks') a, soundex('Marx') b, soundex('I love rock and roll music.') c, \
             soundex('Pfister') d, soundex_p123('Pfister') e, soundex('LLoyd') f, \
             soundex_p123('Lloyd') g, soundex('Marsha') = soundex('Marcia') h"
        ),
        ["M620|M620|I416|P236|P123|L300|L430|true"]
    );
    assert_eq!(
        rows(
            "select strtok_to_array('a.b.c', '.') a, strtok_to_array('user@snowflake.com', '.@') b, \
             strtok_to_array('a  b') c, array_size(strtok_to_array('', ' ')) d, \
             strtok_to_array(null) is null e"
        ),
        ["[a, b, c]|[user, snowflake, com]|[a, b]|0|true"]
    );
    let s = "'nevermore1, nevermore2, nevermore3.'";
    assert_eq!(
        rows(&format!(
            "select regexp_instr({s}, 'nevermore[0-9]') a, regexp_instr({s}, 'nevermore[0-9]', 5) b, \
             regexp_instr({s}, 'nevermore[0-9]', 1, 3) c, regexp_instr({s}, 'nevermore[0-9]', 1, 3, 1) d, \
             regexp_instr({s}, 'nevermore', 1, 4) e"
        )),
        ["1|13|25|35|0"]
    );
    let t = "'It was the best of times, it was the worst of times.'";
    let w = "'the[^[:word:]]+([[:word:]]+)'";
    assert_eq!(
        rows(&format!(
            "select regexp_instr({t}, {w}) a, regexp_instr({t}, {w}, 1, 2) b, \
             regexp_instr({t}, {w}, 1, 2, 0, 'e') c, regexp_instr({t}, {w}, 1, 2, 0, '', 1) d, \
             regexp_instr({t}, {w}, 1, 1, 0, 'e') e, \
             regexp_instr({t}, '[[:alpha:]]{{2,}}st', 15, 1) f"
        )),
        ["8|34|38|38|12|38"]
    );
    assert_eq!(
        rows(
            "select regexp_instr('PACK MY BOX WITH FIVE DOZEN LIQUOR JUGS', \
             '[^[:space:]]*o[^[:space:]]*', 3, 3, 1, 'i') a, \
             regexp_instr('How are you doing today?', '[[:word:]]*o[[:word:]]*', 3, 3, 1) b"
        ),
        ["35|24"]
    );
    let a = "'a1_a2a3_a4A5a6'";
    assert_eq!(
        rows(&format!(
            "select regexp_substr_all({a}, 'a[[:digit:]]') a, \
             regexp_substr_all({a}, 'a[[:digit:]]', 2) b, \
             regexp_substr_all({a}, 'a[[:digit:]]', 1, 3) c, \
             regexp_substr_all({a}, 'a[[:digit:]]', 1, 1, 'i') d, \
             regexp_substr_all({a}, '(a)([[:digit:]])', 1, 1, 'ie') e, \
             array_size(regexp_substr_all({a}, 'b')) f, \
             regexp_substr_all({a}, '(a)', 1, 1, 'e', 2) is null g"
        )),
        [
            "[a1, a2, a3, a4, a6]|[a2, a3, a4, a6]|[a3, a4, a6]|[a1, a2, a3, a4, A5, a6]\
             |[a, a, a, a, A, a]|0|true"
        ]
    );
    let m = "'A MAN A PLAN A CANAL'";
    let g = "'A[^[:word:]]+([[:word:]])([[:word:]])([[:word:]])'";
    assert_eq!(
        rows(&format!(
            "select regexp_substr_all({m}, 'A[^[:word:]]+([[:word:]]+)', 1, 2, 'e', 1) a, \
             regexp_substr_all({m}, {g}, 1, 1, 'e', 2) b, regexp_instr({m}, {g}, 1, 1, 0, 'e', 3) c"
        )),
        ["[PLAN, CANAL]|[A, L, A]|5"]
    );
    assert_eq!(
        fails("select regexp_instr('a', 'a', 0)"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        fails("select regexp_substr_all('a', 'a', 1, 1, 'x')"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        rows(
            "select to_json(parse_url('http://USER:PASS@EXAMPLE.INT:4345/HELLO.PHP?USER=1')) a, \
             parse_url('https://www.snowflake.com/'):host::varchar b, \
             to_json(parse_url('example.int/hello.php?user=12#nofragment', 1)) c, \
             parse_url(null) is null d"
        ),
        [
            "{\"fragment\":null,\"host\":\"USER:PASS@EXAMPLE.INT\",\"parameters\":{\"USER\":\"1\"},\
             \"path\":\"HELLO.PHP\",\"port\":\"4345\",\"query\":\"USER=1\",\"scheme\":\"http\"}\
             |www.snowflake.com|{\"error\":\"scheme not specified\"}|true"
        ]
    );
    assert_eq!(
        fails("select parse_url('example.int/hello.php')"),
        ErrorCode::InvalidCast
    );
}

/// Snowflake's conversion functions (batch 3 of the Snowflake function
/// backlog), with the examples of Snowflake's function reference.
#[test]
fn snowflake_conversion_functions() {
    // TO_BOOLEAN and TRY_TO_BOOLEAN: Snowflake's words in any case, and any
    // number but 0.
    assert_eq!(
        rows(
            "select to_boolean('yes') a, to_boolean('no') b, to_boolean(1) c, to_boolean(0) d, \
             to_boolean(cast(null as varchar)) is null e, to_boolean('T') f, to_boolean('Off') g, \
             to_boolean(-2.5) h, to_boolean(0.00) i, to_boolean(true) j"
        ),
        ["true|false|true|false|true|true|false|true|false|true"]
    );
    assert_eq!(
        rows(
            "select try_to_boolean('True') t, try_to_boolean('False') f, \
             try_to_boolean('Not valid') is null n"
        ),
        ["true|false|true"]
    );
    assert_eq!(
        rows(
            "select to_boolean(parse_json('true')) a, to_boolean(parse_json('0')) b, \
             to_boolean(parse_json('\"on\"')) c, to_boolean(parse_json('null')) is null d"
        ),
        ["true|false|true|true"]
    );
    assert_eq!(fails("select to_boolean('maybe')"), ErrorCode::InvalidCast);
    assert_eq!(
        fails("select to_boolean(cast('NaN' as double))"),
        ErrorCode::InvalidCast
    );
    assert_eq!(fails("select try_to_boolean(1)"), ErrorCode::TypeMismatch);
    assert_eq!(
        fails("select to_boolean(date '2026-01-01')"),
        ErrorCode::TypeMismatch
    );

    // TO_DOUBLE and TRY_TO_DOUBLE.
    assert_eq!(
        rows(
            "select to_double(cast(1.1 as decimal(7, 2))) a, to_double('2.2') b, \
             to_double(parse_json('3.14')) c, try_to_double('3.1415926') d, \
             try_to_double('Invalid') is null e, to_double('1e3') f, \
             to_double('-inf') < 0 g, to_double(cast(null as varchar)) is null h"
        ),
        ["1.1|2.2|3.14|3.1415926|true|1000.0|true|true"]
    );
    assert_eq!(fails("select to_double('abc')"), ErrorCode::InvalidCast);
    assert_eq!(
        fails("select to_double('1.5', '9.9')"),
        ErrorCode::FeatureUnsupported
    );

    // TO_UUID and TRY_TO_UUID: lower case, hyphenated.
    assert_eq!(
        rows(
            "select cast(to_uuid('C73D9175-0A1D-48C6-8D30-DF165461328B') as varchar) a, \
             try_to_uuid('not a uuid') is null b"
        ),
        ["c73d9175-0a1d-48c6-8d30-df165461328b|true"]
    );
    assert_eq!(
        fails("select to_uuid('not a uuid')"),
        ErrorCode::InvalidCast
    );

    // TO_BINARY and TRY_TO_BINARY: HEX by default, BASE64 or UTF-8.
    assert_eq!(
        rows(
            "select hex_decode_string(hex_encode(to_binary(hex_encode('SNOW'), 'HEX'))) a, \
             hex_encode(to_binary('SNOW', 'utf-8')) b, hex_encode(to_binary('534E4F57')) c, \
             hex_encode(to_binary('U05PVw==', 'base64')) d, \
             try_to_binary('zz') is null e, try_to_binary('3031', 'nope') is null f, \
             hex_encode(try_to_binary('412042', 'HEX')) g"
        ),
        ["SNOW|534E4F57|534E4F57|534E4F57|true|true|412042"]
    );
    assert_eq!(fails("select to_binary('zz')"), ErrorCode::InvalidCast);
    assert_eq!(
        fails("select to_binary('00', 'octal')"),
        ErrorCode::SyntaxError
    );

    // TO_ARRAY: an array as it is, any other value as one element.
    assert_eq!(
        rows(
            "select to_array(1) a, array_concat(to_array(1), to_array(3)) b, \
             to_array('snowman,snowball,snowcone') c, to_array(strtok_to_array('a,b', ',')) d, \
             to_array(cast(null as int)) is null e, array_size(to_array('x')) f"
        ),
        ["[1]|[1, 3]|[snowman,snowball,snowcone]|[a, b]|true|1"]
    );
    assert_eq!(
        rows(
            "select to_json(to_array(parse_json('[1, 2]'))) a, \
             to_json(to_array(parse_json('{\"k\": 1}'))) b, \
             to_array(parse_json('null')) is null c, variant_type(to_array(parse_json('7'))) d"
        ),
        ["[1,2]|[{\"k\":1}]|true|ARRAY"]
    );

    // TO_OBJECT: a variant holding an object.
    assert_eq!(
        rows(
            "select to_json(to_object(parse_json('{\"a\":1}'))) a, \
             to_object(parse_json('null')) is null b"
        ),
        ["{\"a\":1}|true"]
    );
    assert_eq!(
        fails("select to_object(parse_json('[1]'))"),
        ErrorCode::InvalidCast
    );
    assert_eq!(fails("select to_object('x')"), ErrorCode::TypeMismatch);

    // TO_VARIANT: a cast to VARIANT.
    assert_eq!(
        rows(
            "select to_json(to_variant('Skiing is fun!')) a, to_json(to_variant(3.14)) b, \
             to_json(to_variant(strtok_to_array('San Mateo,Seattle,Berlin', ','))) c, \
             variant_type(to_variant(1)) d"
        ),
        ["\"Skiing is fun!\"|3.14|[\"San Mateo\",\"Seattle\",\"Berlin\"]|BIGINT"]
    );
}

/// Snowflake's numeric, bitwise, conditional and data generation functions
/// (batch 4 of the Snowflake function backlog), with the examples of
/// Snowflake's function reference.
#[test]
fn snowflake_numeric_functions() {
    // Boolean logic on numbers: rounded, three-valued.
    assert_eq!(
        rows(
            "select booland(1, -2) a, booland(0, 0) b, booland(0, null) c, \
             booland(null, 3) is null d, booland(null, null) is null e, booland(2, 0.3) f, \
             booland(-0.4, 5) g"
        ),
        ["true|false|false|true|true|false|false"]
    );
    assert_eq!(
        rows(
            "select boolnot(0) a, boolnot(10) b, boolnot(null) is null c, boolnot(0.3) d, \
             boolnot(-0.4) e, boolnot(ceil(0.3)) f"
        ),
        ["true|false|true|true|true|false"]
    );
    assert_eq!(
        rows(
            "select boolor(1, 2) a, boolor(0, 2) b, boolor(3, null) c, boolor(0, 0) d, \
             boolor(null, 0) is null e, boolor(null, null) is null f, boolor(0.4, 0.3) g, \
             boolor(-0.4, null) is null h"
        ),
        ["true|true|true|false|true|true|false|true"]
    );
    assert_eq!(
        rows(
            "select boolxor(2, 0) a, boolxor(1, -1) b, boolxor(0, 0) c, \
             boolxor(null, 3) is null d, boolxor(2, 0.3) e, boolxor(0, 0.3) f, \
             boolxor(floor(-0.4), 5) g"
        ),
        ["true|false|false|true|true|false|false"]
    );

    // GREATEST_IGNORE_NULLS and LEAST_IGNORE_NULLS skip NULLs.
    assert_eq!(
        rows(
            "select greatest_ignore_nulls(1, 2, 3, 4.25) a, \
             greatest_ignore_nulls(2, 4, -1, cast(null as double)) b, \
             least_ignore_nulls(3, 6, cast(null as int), -2.75) c, \
             least_ignore_nulls(cast(null as int), cast(null as int)) is null d, \
             greatest(1, cast(null as int)) is null e"
        ),
        ["4.25|4.0|-2.75|true|true"]
    );

    // REGR_VALX and REGR_VALY.
    assert_eq!(
        rows(
            "select regr_valx(null, 10) is null a, regr_valx(1, null) is null b, \
             regr_valx(1, 10) c, regr_valy(null, 10) is null d, regr_valy(1, null) is null e, \
             regr_valy(1, 10) f"
        ),
        ["true|true|10.0|true|true|1.0"]
    );

    // Math.
    assert_eq!(
        rows(
            "select factorial(0) a, factorial(1) b, factorial(5) c, factorial(10) d, \
             factorial(33) e, round(cot(pi() / 3), 10) f, round(square(3.15), 4) g, \
             square(-2) h, round(cbrt(2), 8) i, round(cbrt(-10), 8) j, \
             round(atan2(5, 5), 10) k, round(degrees(pi() / 3), 6) l, \
             round(radians(180), 9) m, round(acos(0.5), 6) n, round(sinh(1), 6) o"
        ),
        [
            "1|1|120|3628800|8683317618811886495518194401280000000|0.5773502692|9.9225|4.0|\
             1.25992105|-2.15443469|0.7853981634|60.0|3.141592654|1.047198|1.175201"
        ]
    );
    assert_eq!(fails("select factorial(34)"), ErrorCode::InvalidProperty);
    assert_eq!(fails("select factorial(2.5)"), ErrorCode::TypeMismatch);
    assert_eq!(
        rows(
            "select width_bucket(290000.00, 200000, 600000, 4) a, \
             width_bucket(320000.00, 200000, 600000, 4) b, \
             width_bucket(399999.99, 200000, 600000, 4) c, \
             width_bucket(400000.00, 200000, 600000, 4) d, \
             width_bucket(470000.00, 200000, 600000, 4) e, \
             width_bucket(510000.00, 200000, 600000, 4) f, \
             width_bucket(100, 200000, 600000, 4) g, width_bucket(600000, 200000, 600000, 4) h, \
             width_bucket(9, 10, 0, 5) i, width_bucket(null, 0, 1, 2) is null j"
        ),
        ["1|2|2|3|3|4|0|5|1|true"]
    );
    assert_eq!(
        fails("select width_bucket(1, 0, 10, 0)"),
        ErrorCode::InvalidProperty
    );

    // Bitwise, on integers.
    assert_eq!(
        sorted(
            "select bit1 || '|' || bit2 || '|' || bitand(bit1, bit2) || '|' || \
             bitor(bit1, bit2) || '|' || bitxor(bit1, bit2) || '|' || bitnot(bit1) || '|' || \
             bitnot(bit2) || '|' || bitshiftleft(bit1, 1) || '|' || bitshiftright(bit2, 1) \
             from (values (1, 1), (2, 4), (4, 2), (16, 24), (0, 65504)) as b(bit1, bit2)"
        ),
        [
            "0|65504|0|65504|65504|-1|-65505|0|32752",
            "16|24|16|24|8|-17|-25|32|12",
            "1|1|1|1|0|-2|-2|2|0",
            "2|4|0|6|6|-3|-5|4|2",
            "4|2|0|6|6|-5|-3|8|1",
        ]
    );
    assert_eq!(
        rows(
            "select getbit(11, 100) a, getbit(11, 3) b, getbit(11, 2) c, getbit(11, 1) d, \
             getbit(11, 0) e, getbit(-1, 127) f, bitand(null, 1) is null g, \
             bitshiftright(-8, 1) h, bitshiftleft(1, 64) i"
        ),
        ["0|1|0|1|1|1|true|-4|0"]
    );
    assert_eq!(fails("select getbit(1, 128)"), ErrorCode::InvalidProperty);
    assert_eq!(
        fails("select bitshiftleft(1, -1)"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        fails("select bitand(hex_decode_binary('10'), hex_decode_binary('01'))"),
        ErrorCode::FeatureUnsupported
    );
    assert_eq!(
        fails("select bitand(1, 2, 'LEFT')"),
        ErrorCode::FeatureUnsupported
    );

    // Generators: a constant gen gives one value on every row, RANDOM() not.
    let same = |sql: &str| {
        let r = sorted(sql);
        assert_eq!(r.len(), 5, "{sql}");
        r.iter().all(|v| v == &r[0])
    };
    let five = "from (values (1), (2), (3), (4), (5)) as t(i)";
    assert!(same(&format!("select uniform(1, 10, 1234) {five}")));
    assert!(same(&format!("select normal(0, 1, 1234) {five}")));
    assert!(same(&format!("select zipf(1, 10, 1234) {five}")));
    assert!(same(&format!("select randstr(5, 1234) {five}")));
    assert!(!same(&format!("select uniform(1, 10, i) {five}")));
    assert_eq!(
        rows(&format!(
            "select min(u) >= 1 and max(u) <= 10 and count(distinct u) > 1 a, \
             min(f) >= 0 and max(f) <= 1 b, min(z) >= 1 and max(z) <= 10 c, \
             min(length(s)) = 5 and max(length(s)) = 5 d, bool_and(regexp_like(s, '[0-9a-zA-Z]{{5}}')) e \
             from (select uniform(1, 10, random()) u, uniform(0::double, 1::double, random()) f, \
             zipf(1, 10, random()) z, randstr(5, random()) s {five})"
        )),
        ["true|true|true|true|true"]
    );
    assert_eq!(
        rows("select uniform(null, 10, 1) is null a, randstr(0, 1) = '' b"),
        ["true|true"]
    );
    assert_eq!(fails("select zipf(1, 0, 1)"), ErrorCode::InvalidProperty);
    assert_eq!(fails("select randstr(-1, 1)"), ErrorCode::InvalidProperty);
}

/// Snowflake's aggregate and window functions (batch 5 of the Snowflake
/// function backlog), with the examples of Snowflake's function reference.
#[test]
fn snowflake_aggregate_and_window_functions() {
    let aggr = "with aggr(k, v, v2) as (values (1, cast(10 as decimal(10, 2)), \
                cast(null as decimal(10, 2))), (2, 10, 11), (2, 20, 22), (2, 25, null), \
                (2, 30, 35))";
    assert_eq!(
        sorted(&format!(
            "{aggr} select k, round(corr(v, v2), 10), regr_count(v, v2), \
             round(regr_r2(v, v2), 10), round(covar_samp(v, v2), 6) from aggr group by k"
        )),
        ["1|NULL|0|NULL|NULL", "2|0.9988445981|3|0.9976905312|120.0"]
    );
    // KURTOSIS and SKEW with Snowflake's formulas.
    assert_eq!(
        rows(
            "with aggr(k, v, v2) as (values (1, 10.0, cast(null as double)), (2, 10, 12), \
             (2, 20, 22), (2, 25, null), (2, 30, 35)) \
             select round(kurtosis(k), 9), round(kurtosis(v), 9), kurtosis(v2) from aggr"
        ),
        ["5.0|-2.32421875|NULL"]
    );
    assert_eq!(
        rows(
            "with aggr(k, v, v2) as (values (1, 10.0, cast(null as double)), (2, 10, null), \
             (2, 20, 22), (2, 25, null), (2, 30, 35)) \
             select round(skew(k), 6), round(skew(v), 7), skew(v2) from aggr"
        ),
        ["-2.236068|0.0524078|NULL"]
    );
    // MODE: the most frequent value, the smallest of tied values; a window
    // over a partition.
    let modes = "with aggr(k, v) as (values (1, 10), (1, 10), (1, 10), (1, 10), (1, 20), \
                 (1, 21), (2, 20), (2, 20), (2, 25), (2, 30), (3, cast(null as int)))";
    assert_eq!(
        sorted(&format!("{modes} select k, mode(v) from aggr group by k")),
        ["1|10", "2|20", "3|NULL"]
    );
    assert_eq!(
        sorted(&format!(
            "{modes} select distinct k, mode(v) over (partition by k) from aggr"
        )),
        ["1|10", "2|20", "3|NULL"]
    );
    assert_eq!(
        rows("select mode(x) from (values (2), (1), (2), (1)) as t(x)"),
        ["1"]
    );
    // BITAND_AGG and friends, rounding numbers.
    let bits = "with b(k, d, s2) as (values (15, cast(1.1 as decimal(10, 5)), 'one'), \
                (26, 2.9, 'two'), (12, 7.1, 'two'), (14, null, 'null'), (8, null, 'null'), \
                (null, 9.1, 'nine'))";
    assert_eq!(
        rows(&format!(
            "{bits} select bitand_agg(k), bitand_agg(d), bitor_agg(k), bitxor_agg(k) from b"
        )),
        ["8|1|31|31"]
    );
    assert_eq!(
        sorted(&format!(
            "{bits} select s2, bitand_agg(k), bitand_agg(d) from b group by s2"
        )),
        ["nine|NULL|9", "null|8|NULL", "one|15|1", "two|8|3"]
    );
    // BOOLXOR_AGG: exactly one true value.
    let booleans = "with t(id, c1, c2, c3, c4) as (values (1, true, true, true, false), \
                    (2, true, false, false, false), (3, true, true, false, false), \
                    (4, true, false, false, false))";
    assert_eq!(
        rows(&format!(
            "{booleans} select boolxor_agg(c1), boolxor_agg(c2), boolxor_agg(c3), \
             boolxor_agg(c4) from t"
        )),
        ["false|false|true|false"]
    );
    assert_eq!(
        rows("select boolxor_agg(x) is null from (values (cast(null as int))) as t(x)"),
        ["true"]
    );
    // GROUPING_ID: the first argument is the most significant bit.
    assert_eq!(
        sorted(
            "with aggr2(col_x, col_y, col_z) as (values (1, 2, 1), (1, 2, 3), (2, 1, 10), \
             (2, 2, 11), (2, 2, 3)) select col_x, col_y, sum(col_z), grouping_id(col_x), \
             grouping_id(col_y), grouping_id(col_x, col_y) from aggr2 \
             group by grouping sets ((col_x), (col_y), ())"
        ),
        [
            "1|NULL|4|0|1|1",
            "2|NULL|24|0|1|1",
            "NULL|1|10|1|0|2",
            "NULL|2|18|1|0|2",
            "NULL|NULL|28|1|1|3",
        ]
    );
    // APPROX_TOP_K, ARRAY_UNIQUE_AGG and ARRAY_UNION_AGG.
    assert_eq!(
        rows(
            "select to_json(approx_top_k(x)), to_json(approx_top_k(x, 2)), \
             to_json(approx_top_k(x, 3, 5)) \
             from (values (1), (1), (1), (2), (2), (3), (cast(null as int))) as t(x)"
        ),
        ["[[1,3]]|[[1,3],[2,2]]|[[1,3],[2,2],[3,1]]"]
    );
    assert_eq!(
        rows(
            "select array_unique_agg(x), array_size(array_unique_agg(y)) \
             from (values (3, cast(null as int)), (1, null), (3, null)) as t(x, y)"
        ),
        ["[1, 3]|0"]
    );
    assert_eq!(
        rows(
            "select array_union_agg(a) from (values (strtok_to_array('1,1,2', ',')), \
             (strtok_to_array('1,2,3', ',')), (cast(null as array(varchar)))) as t(a)"
        ),
        ["[1, 1, 2, 3]"]
    );
    // CONDITIONAL_CHANGE_EVENT and CONDITIONAL_TRUE_EVENT.
    let provinces = "with t(province, o_col) as (values ('Alberta', 0), ('Alberta', 0), \
                     ('Alberta', 13), ('Alberta', 13), ('Alberta', 14), ('Alberta', 15), \
                     ('Alberta', null), ('Manitoba', 30))";
    assert_eq!(
        rows(&format!(
            "{provinces} select province, o_col, \
             conditional_change_event(o_col) over (partition by province order by o_col), \
             conditional_change_event(o_col < 15) over (partition by province order by o_col), \
             conditional_true_event(o_col) over (partition by province order by o_col), \
             conditional_true_event(o_col > 20) over (partition by province order by o_col) \
             from t order by province, o_col nulls last"
        )),
        [
            "Alberta|0|0|0|0|0",
            "Alberta|0|0|0|0|0",
            "Alberta|13|1|0|1|0",
            "Alberta|13|1|0|2|0",
            "Alberta|14|2|0|3|0",
            "Alberta|15|3|1|4|0",
            "Alberta|NULL|3|1|4|0",
            "Manitoba|30|0|0|1|1",
        ]
    );
    let voltage = "with v(ts, voltage) as (values (1, 120.0), (2, 120), (3, 0), (4, 0), \
                   (5, 0), (6, 0), (7, 120))";
    assert_eq!(
        rows(&format!(
            "{voltage} select conditional_change_event(voltage = 0) over (order by ts) \
             from v order by ts"
        )),
        ["0", "0", "1", "1", "1", "1", "2"]
    );
    // INTERPOLATE_FFILL, _BFILL and _LINEAR.
    let temps = "with t(city, observed, temperature) as (values \
                 ('Big Bear', 945, cast(null as int)), ('Big Bear', 949, 48), \
                 ('Big Bear', 950, null), ('Big Bear', 955, 49), ('Big Bear', 1000, null), \
                 ('Big Bear', 1005, null), ('Big Bear', 1010, 51), ('Big Bear', 1015, null), \
                 ('Big Bear', 1018, 54), ('Tahoe', 950, 44), ('Tahoe', 955, 46), \
                 ('Tahoe', 1000, null), ('Tahoe', 1005, null), ('Tahoe', 1010, 52), \
                 ('Tahoe', 1015, 54))";
    assert_eq!(
        rows(&format!(
            "{temps} select city, observed, temperature, \
             interpolate_bfill(temperature) over (partition by city order by observed), \
             interpolate_ffill(temperature) over (partition by city order by observed) \
             from t order by city, observed"
        )),
        [
            "Big Bear|945|NULL|48|NULL",
            "Big Bear|949|48|48|48",
            "Big Bear|950|NULL|49|48",
            "Big Bear|955|49|49|49",
            "Big Bear|1000|NULL|51|49",
            "Big Bear|1005|NULL|51|49",
            "Big Bear|1010|51|51|51",
            "Big Bear|1015|NULL|54|51",
            "Big Bear|1018|54|54|54",
            "Tahoe|950|44|44|44",
            "Tahoe|955|46|46|46",
            "Tahoe|1000|NULL|52|46",
            "Tahoe|1005|NULL|52|46",
            "Tahoe|1010|52|52|52",
            "Tahoe|1015|54|54|54",
        ]
    );
    assert_eq!(
        rows(
            "select interpolate_linear(y) over (order by x) from (values (1, 10.0), \
             (2, null), (4, 40), (5, null), (0, null)) as t(x, y) order by x"
        ),
        ["NULL", "10.0", "20.0", "40.0", "NULL"]
    );
    assert_eq!(
        rows(
            "select interpolate_linear(y) over (order by d) from (values \
             (date '2026-01-01', 0.0), (date '2026-01-02', null), (date '2026-01-05', 8)) \
             as t(d, y) order by d"
        ),
        ["0.0", "2.0", "8.0"]
    );
    assert_eq!(
        fails(
            "select interpolate_ffill(x) over (order by x rows between 1 preceding and current row) from (values (1)) as t(x)"
        ),
        ErrorCode::FeatureUnsupported
    );
    assert_eq!(
        fails("select interpolate_ffill(x) from (values (1)) as t(x)"),
        ErrorCode::SyntaxError
    );
    // RATIO_TO_REPORT: NULL for a NULL value or a zero sum.
    let profit = "with s(store_id, province, profit) as (values \
                  (1, 'Ontario', cast(300 as decimal(11, 2))), (2, 'Saskatchewan', 250), \
                  (3, 'Ontario', 450), (4, 'Ontario', null))";
    assert_eq!(
        rows(&format!(
            "{profit} select store_id, round(100 * ratio_to_report(profit) over (), 2), \
             round(100 * ratio_to_report(profit) over (partition by province order by store_id), 2) \
             from s order by store_id"
        )),
        [
            "1|30.00|40.00",
            "2|25.00|100.00",
            "3|45.00|60.00",
            "4|NULL|NULL"
        ]
    );
    assert_eq!(
        rows("select ratio_to_report(x) over () is null from (values (0)) as t(x)"),
        ["true"]
    );
}

/// Snowflake's semi-structured, array and vector functions (batch 6 of the
/// Snowflake function backlog), with the examples of Snowflake's function
/// reference on typed arrays.
#[test]
fn snowflake_array_and_semistructured_functions() {
    let arr = |sql: &str| rows(&format!("select {sql}"));
    assert_eq!(
        arr("array_compact(array_construct(10, null, 30)), \
             array_construct_compact(null, 3, 4, null, 5), array_size(array_construct_compact())"),
        ["[10, 30]|[3, 4, 5]|0"]
    );
    // Multiset EXCEPT and INTERSECTION, NULL-safe.
    assert_eq!(
        arr(
            "array_except(array_construct('A', 'B'), array_construct('B', 'C')), array_except(array_construct('A', 'B', 'B', 'B', 'C'), array_construct('B')), \
             array_except(array_construct('A', 'B'), array_construct('A', 'B')), array_except(array_construct('A', null, null), array_construct('B', null)), \
             array_except(array_construct('A', null, null), array_construct(null, 'B', null)), \
             array_except(array_construct('A', 'B'), cast(null as array(varchar))) is null"
        ),
        ["[A]|[A, B, B, C]|[]|[A, NULL]|[A]|true"]
    );
    assert_eq!(
        arr(
            "array_intersection(array_construct('A', 'B'), array_construct('B', 'C')), \
             array_intersection(array_construct('A', 'B', 'B', 'B', 'C'), array_construct('B', 'B')), \
             array_intersection(array_construct(1, 2), array_construct(3, 4)), array_intersection(array_construct(1, 2, 3, 4), array_construct(3, 4, 5)), \
             array_intersection(array_construct(null, 102, null), array_construct(null, null, 103))"
        ),
        ["[B]|[B, B]|[]|[3, 4]|[NULL, NULL]"]
    );
    assert_eq!(
        arr(
            "arrays_overlap(array_construct('hello', 'aloha'), array_construct('hello', 'hi', 'hey')), \
             arrays_overlap(array_construct('hello', 'aloha'), array_construct('hola', 'bonjour', 'ciao')), \
             arrays_overlap(array_construct(1, 2, null), array_construct(3, null, 5))"
        ),
        ["true|false|true"]
    );
    assert_eq!(
        arr(
            "array_flatten(array_construct(array_construct(1, 2, 3), array_construct(4), array_construct(5, 6))), \
             array_flatten(array_construct(array_construct(array_construct(1, 2), array_construct(3)), array_construct(array_construct(4), array_construct(5)))), \
             array_flatten(array_construct(array_construct(1, 2, 3), null, array_construct(5, 6))) is null, \
             array_flatten(array_construct(array_construct(1, 2, 3), array_construct(null), array_construct(5, 6)))"
        ),
        ["[1, 2, 3, 4, 5, 6]|[[1, 2], [3], [4], [5]]|true|[1, 2, 3, NULL, 5, 6]"]
    );
    assert_eq!(
        fails("select array_flatten(array_construct(1, 2))"),
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        arr(
            "array_generate_range(2, 5), array_generate_range(5, 25, 10), \
             array_generate_range(-5, -25, -10), array_generate_range(0, -16, -5), \
             array_generate_range(2, 2, 4), array_generate_range(8, 2, 2), \
             array_generate_range(2, 8, -2), array_generate_range(1, null) is null"
        ),
        ["[2, 3, 4]|[5, 15]|[-5, -15]|[0, -5, -10, -15]|[]|[]|[]|true"]
    );
    assert_eq!(
        fails("select array_generate_range(1, 5, 0)"),
        ErrorCode::InvalidProperty
    );
    // Positions are 0-based; a negative one counts from the end.
    assert_eq!(
        arr(
            "array_insert(array_construct('0', '1', '2', '3'), 2, 'hello'), \
             array_insert(array_construct('0', '1', '2', '3'), 5, 'hello'), \
             array_insert(array_construct('0', '1', '2', '3'), -1, 'hello'), \
             array_prepend(array_construct(0, 1, 2, 3), 9)"
        ),
        ["[0, 1, hello, 2, 3]|[0, 1, 2, 3, NULL, hello]|[0, 1, 2, hello, 3]|[9, 0, 1, 2, 3]"]
    );
    assert_eq!(
        arr(
            "array_position('hello', array_construct('hello', 'hi')), array_position('hi', array_construct('hello', 'hi')), \
             array_position('hello', array_construct('hola', 'bonjour')), \
             array_position(cast(null as varchar), array_construct('a', null))"
        ),
        ["0|1|NULL|1"]
    );
    assert_eq!(
        arr(
            "array_remove(array_construct(1, 5, 5.00, 5, null), 5), array_remove(array_construct(5, 5), 5), \
             array_remove(array_construct('a', 'b', 'a', 'c', 'd', 'a'), 'a'), \
             array_remove(array_construct(1, 2), cast(null as int)) is null"
        ),
        ["[1.00, NULL]|[]|[b, c, d]|true"]
    );
    assert_eq!(
        arr(
            "array_remove_at(array_construct(2, 5, 7), 0), array_remove_at(array_construct(2, 5, 7), -1), \
             array_remove_at(array_construct(2, 5, 7), 10)"
        ),
        ["[5, 7]|[2, 5]|[2, 5, 7]"]
    );
    assert_eq!(
        arr(
            "array_repeat(42, 3), array_repeat('hello', 2), array_repeat(array_construct(1, 2), 2), \
             array_repeat('x', 0), array_repeat('hi', null) is null, array_reverse(array_construct(1, 2, 3, 4))"
        ),
        ["[42, 42, 42]|[hello, hello]|[[1, 2], [1, 2]]|[]|true|[4, 3, 2, 1]"]
    );
    assert_eq!(
        arr(
            "to_json(array_max(array_construct(20, 0, null, 10, null))), to_json(array_min(array_construct(20, 0, null, 10, null))), \
             array_max(cast(array_construct() as array(int))) is null, array_max(cast(array_construct(null, null) as array(int))) is null"
        ),
        ["20|0|true|true"]
    );
    // ARRAY_MAX and ARRAY_MIN return VARIANTs; a VARIANT holding an array is
    // read as an array of VARIANTs, and an array result is a VARIANT.
    assert_eq!(
        arr("is_integer(array_max(array_construct(1, 2))), \
             to_json(array_max(parse_json('[1, 2.5, \"a\", null, 2]'))), \
             to_json(array_min(parse_json('[3, 2.5, true, null]'))), \
             to_json(array_compact(parse_json('[1, null, 3]'))), \
             array_position(1, parse_json('[2.0, 1.0]')), \
             array_position(1, array_construct(2, 1)), \
             to_json(array_except(parse_json('[1, 2, 2, \"x\"]'), array_construct(2))), \
             to_json(array_intersection(parse_json('[{\"a\":1,\"b\":2}]'), parse_json('[{\"b\":2,\"a\":1}]'))), \
             arrays_overlap(parse_json('[1, 2]'), parse_json('[2.0]')), \
             to_json(array_flatten(parse_json('[[1], [2, [3]]]'))), \
             to_json(array_prepend(parse_json('[2]'), 1)), \
             to_json(array_insert(parse_json('[1, 3]'), 1, 'two')), \
             to_json(array_remove_at(parse_json('[1, 2, 3]'), -1)), \
             to_json(array_reverse(parse_json('[1, 2]'))), \
             to_json(array_remove(parse_json('[1, 2, 1]'), 1)), \
             to_json(arrays_to_object(parse_json('[\"k\", \"v\"]'), parse_json('[1, 2]'))), \
             to_json(arrays_zip(parse_json('[1, 2]'), array_construct('a'))), \
             array_compact(parse_json('null')) is null"),
        [
            r#"true|"a"|true|[1,3]|1|1|[1,2,"x"]|[{"a":1,"b":2}]|true|[1,2,[3]]|[1,2]|[1,"two",3]|[1,2]|[2,1]|[2]|{"k":1,"v":2}|[{"$1":1,"$2":"a"},{"$1":2,"$2":null}]|true"#
        ]
    );
    assert_eq!(
        fails("select array_compact(parse_json('{\"a\": 1}'))"),
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        fails("select vector_normalize(parse_json('[1, 2]'))"),
        ErrorCode::TypeMismatch
    );
    // ARRAYS_ZIP and ARRAYS_TO_OBJECT return VARIANTs.
    assert_eq!(
        arr("to_json(arrays_zip(array_construct(1, 2, 3))), \
             to_json(arrays_zip(array_construct(1, 2, 3), array_construct('one'), array_construct('I', 'II'))), \
             arrays_zip(array_construct(1, 2, 3), cast(null as array(int))) is null, \
             to_json(arrays_zip(cast(array_construct() as array(int)), cast(array_construct() as array(int)))), \
             to_json(arrays_zip(array_construct(1, null, 3), array_construct(null, 20, null)))"),
        [
            r#"[{"$1":1},{"$1":2},{"$1":3}]|[{"$1":1,"$2":"one","$3":"I"},{"$1":2,"$2":null,"$3":"II"},{"$1":3,"$2":null,"$3":null}]|true|[{}]|[{"$1":1,"$2":null},{"$1":null,"$2":20},{"$1":3,"$2":null}]"#
        ]
    );
    assert_eq!(
        arr(
            "to_json(arrays_to_object(array_construct('key1', 'key2', 'key3'), array_construct(1, 2, 3))), \
             to_json(arrays_to_object(array_construct('key1', null, 'key3'), array_construct(1, 2, 3))), \
             to_json(arrays_to_object(array_construct('key1', 'key2', 'key3'), array_construct(1, null, 3)))"
        ),
        [r#"{"key1":1,"key2":2,"key3":3}|{"key1":1,"key3":3}|{"key1":1,"key2":null,"key3":3}"#]
    );
    assert_eq!(
        fails("select arrays_to_object(array_construct('a', 'b'), array_construct(1))"),
        ErrorCode::InvalidProperty
    );
    // Vectors: the documented inner products and L1 distances.
    let vectors = "with v(a, b) as (values (cast(array_construct(1.1, 2.2, 3) as array(double)), \
                   cast(array_construct(1, 1, 1) as array(double))), (cast(array_construct(1, 2.2, 3) as array(double)), \
                   cast(array_construct(4, 6, 8) as array(double))))";
    assert_eq!(
        rows(&format!(
            "{vectors} select round(vector_inner_product(a, b), 6), \
             round(vector_l1_distance(a, b), 6) from v order by 1"
        )),
        ["6.3|3.3", "41.2|11.8"]
    );
    assert_eq!(
        arr(
            "vector_normalize(array_construct(1, 2, 3))[1], vector_truncate(array_construct(1, 2, 3), 2)"
        ),
        ["0.2672612419124244|[1, 2]"]
    );
    assert_eq!(
        fails("select vector_l1_distance(array_construct(1, 2), array_construct(1, 2, 3))"),
        ErrorCode::InvalidProperty
    );
    // The element-wise aggregates.
    assert_eq!(
        sorted(
            "with s(store_id, sales) as (values (1, cast(array_construct(12.5, 8.00, 4.25) as array(double))), \
             (1, cast(array_construct(10.00, 6.50, 5.75) as array(double))), (2, cast(array_construct(7, 3, 2) as array(double))), \
             (2, null)) select store_id, array_sum(sales) from s group by store_id"
        ),
        ["1|[22.5, 14.5, 10.0]", "2|[7.0, 3.0, 2.0]"]
    );
    assert_eq!(
        rows(
            "select array_sum(a) from (values (cast(array_construct(12.5, null, 4.25) as array(double))), \
             (cast(array_construct(10.00, 6.50, null) as array(double)))) as t(a)"
        ),
        ["[22.5, 6.5, 4.25]"]
    );
    assert_eq!(
        fails(
            "select array_sum(a) from (values (cast(array_construct(1, 2) as array(double))), \
             (cast(array_construct(1, 2, 3) as array(double)))) as t(a)"
        ),
        ErrorCode::InvalidProperty
    );
    let embeddings = "with d(category, e) as (values ('A', cast(array_construct(1.5, 8.0, 3.2) as array(double))), \
                      ('A', cast(array_construct(4.1, 2.5, 6.7) as array(double))), \
                      ('B', cast(array_construct(2, 1, 4) as array(double))), ('B', cast(array_construct(3, 2, 1) as array(double))))";
    assert_eq!(
        sorted(&format!(
            "{embeddings} select category, vector_min(e), vector_max(e), vector_sum(e), \
             vector_avg(e) from d group by category"
        )),
        [
            "A|[1.5, 2.5, 3.2]|[4.1, 8.0, 6.7]|[5.6, 10.5, 9.9]|[2.8, 5.25, 4.95]",
            "B|[2.0, 1.0, 1.0]|[3.0, 2.0, 4.0]|[5.0, 3.0, 5.0]|[2.5, 1.5, 2.5]"
        ]
    );
    assert_eq!(
        rows(
            "select vector_avg(e) from (values (array_construct(1, 3)), (array_construct(2, 4))) as t(e)"
        ),
        ["[1.5, 3.5]"]
    );
    // AS_<type>: the value when the variant holds that type, else NULL.
    assert_eq!(
        arr("as_integer(to_variant(15)), as_integer(to_variant('15')), \
             as_varchar(to_variant('My VARCHAR value')), as_char(to_variant(1)), \
             as_decimal(to_variant(cast(2.34 as decimal(6, 3))), 6, 3), \
             as_number(to_variant(cast(2.34 as decimal(6, 3)))), \
             as_double(to_variant(cast(1.23 as double))), as_real(to_variant(1)), \
             as_date(to_variant(to_date('2024-10-10'))), \
             as_date(to_variant(to_timestamp('2024-10-10 12:34:56'))), \
             as_boolean(parse_json('true')), to_json(as_array(parse_json('[1, 2]'))), \
             as_array(parse_json('{}')), to_json(as_object(parse_json('{\"a\": 1}')))"),
        [
            r#"15|NULL|My VARCHAR value|NULL|2.340|2|1.23|NULL|2024-10-10|NULL|true|[1,2]|NULL|{"a":1}"#
        ]
    );
    assert_eq!(
        fails("select as_decimal(to_variant(123.45), 3, 2)"),
        ErrorCode::NumericOutOfRange
    );
    assert_eq!(
        arr(
            "as_timestamp_ntz(to_variant(to_timestamp('2024-10-10 12:34:56'))), \
             as_timestamp_tz(to_variant(to_timestamp('2024-10-10 12:34:56')))"
        ),
        ["2024-10-10T12:34:56|NULL"]
    );
    // CHECK_JSON, GET_IGNORE_CASE, OBJECT_PICK and STRIP_NULL_VALUE.
    assert_eq!(
        arr("check_json('{\"ValidKey1\": \"ValidValue1\"}'), \
             check_json('{\"Malformed -- Missing value\": }'), \
             check_json(cast(null as varchar)), check_json(to_variant('[1')) is not null, \
             check_json(to_variant('{\"Malformed -- Missing value\": }')) as v"),
        ["NULL|misplaced }, pos 32|NULL|true|misplaced }, pos 32"]
    );
    assert_eq!(
        arr(
            "to_json(get_ignore_case(parse_json('{\"aa\":1, \"aA\":2, \"Aa\":3, \"AA\":4}'), 'aA')), \
             to_json(get_ignore_case(parse_json('{\"aa\":1, \"aA\":2, \"Aa\":3}'), 'AA')), \
             get_ignore_case(parse_json('{\"aa\":1}'), 'b') is null, \
             get_ignore_case(parse_json('[1]'), 'a') is null"
        ),
        ["2|3|true|true"]
    );
    assert_eq!(
        fails("select get_ignore_case(parse_json('{}'), '')"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        arr(
            "to_json(object_pick(object_construct('a', 1, 'b', 2, 'c', 3), 'a', 'b')), \
             to_json(object_pick(object_construct('a', 1, 'b', 2, 'c', 3), array_construct('a', 'b', 'z')))"
        ),
        [r#"{"a":1,"b":2}|{"a":1,"b":2}"#]
    );
    assert_eq!(
        rows(
            "select strip_null_value(src:c) is null, to_json(strip_null_value(src:c)) from \
             (values (parse_json('{\"a\":\"1\",\"b\":\"2\",\"c\":null}')), \
             (parse_json('{\"a\":\"1\",\"b\":\"2\",\"c\":\"3\"}'))) as t(src) order by 1"
        ),
        ["false|\"3\"", "true|NULL"]
    );
    // SPLIT as Snowflake's: an empty string is one empty part.
    assert_eq!(
        arr(
            "array_size(split('', ',')), split('a,,b', ','), split('a,b', cast(null as varchar)) is null, \
             split(cast(null as varchar), ',') is null"
        ),
        ["1|[a, , b]|true|true"]
    );
    // SPLIT_TO_TABLE and STRTOK_SPLIT_TO_TABLE: INDEX counts from 1.
    let split = "with splittable(v) as (values ('a.b.c'), ('d'), (''))";
    assert_eq!(
        rows(&format!(
            "{split} select splittable.v, s.index, s.value from splittable, \
             lateral split_to_table(splittable.v, '.') s order by splittable.v desc, s.index"
        )),
        ["d|1|d", "a.b.c|1|a", "a.b.c|2|b", "a.b.c|3|c", "|1|"]
    );
    assert_eq!(
        rows("select value from table(split_to_table('a.b', '.')) order by index"),
        ["a", "b"]
    );
    let strtok = "with t(v) as (values ('a b'), ('cde'), ('f|g'), (''))";
    assert_eq!(
        rows(&format!(
            "{strtok} select t.v, s.index, s.value from t, lateral strtok_split_to_table(t.v) s \
             order by t.v, s.index"
        )),
        ["a b|1|a", "a b|2|b", "cde|1|cde", "f|g|1|f|g"]
    );
    assert_eq!(
        rows(&format!(
            "{strtok} select s.value from t, lateral strtok_split_to_table(t.v, ' |') s \
             order by t.v, s.index"
        )),
        ["a", "b", "cde", "f", "g"]
    );
    // The SQL guide's example.
    assert_eq!(
        arr("array_position('b', array_construct('a', 'b', 'c')), \
             array_except(array_construct(1, 2, 2, 3), array_construct(2)), \
             array_generate_range(0, 10, 3), as_integer(parse_json('{\"qty\": 4}'):qty)"),
        ["1|[1, 2, 3]|[0, 3, 6, 9]|4"]
    );
    assert_eq!(
        rows(
            "select index, value from table(split_to_table('north,south,east', ',')) order by index"
        ),
        ["1|north", "2|south", "3|east"]
    );
    assert_eq!(
        fails("select * from table(split_to_table(input => 'a'))"),
        ErrorCode::SyntaxError
    );
}

/// Every session plans with the early dimension join and the semi-join
/// build orientation; neither is a per-pool option.
#[test]
fn every_session_has_the_join_reordering_rules() {
    let s = LakeSpaceSession::new();
    let state = s.context().state();
    let logical: Vec<_> = state.optimizers().iter().map(|r| r.name()).collect();
    assert_eq!(logical.last(), Some(&"lakespace_early_dimension"));
    let physical: Vec<_> = state
        .physical_optimizers()
        .iter()
        .map(|r| r.name())
        .collect();
    let at = |name: &str| physical.iter().position(|n| *n == name).unwrap();
    assert_eq!(at("lakespace_semi_build"), at("join_selection") + 1);
    assert!(at("lakespace_semi_build") < at("EnsureRequirements"));
}

//! `VECTOR` values and the vector distance functions (NSQL-TYPE-015),
//! through the session.

use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::{ErrorCode, LakeSpaceError};

fn run(sql: &str) -> Result<Vec<String>, LakeSpaceError> {
    let sql = sql.to_owned();
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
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

fn rows(sql: &str) -> Vec<String> {
    run(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn code(sql: &str) -> ErrorCode {
    run(sql).unwrap_err().code
}

#[test]
fn nsql_type_015_casts_check_the_length_and_the_elements() {
    assert_eq!(
        rows("SELECT CAST(ARRAY_CONSTRUCT(1, 2.5, 3) AS VECTOR(FLOAT, 3))"),
        ["[1.0, 2.5, 3.0]"]
    );
    assert_eq!(
        rows("SELECT '[1, 2]'::VECTOR(INT, 2), TRY_CAST('[1, 2]' AS VECTOR(INT, 3)) IS NULL"),
        ["[1, 2]|true"]
    );
    assert_eq!(
        rows("SELECT CAST(NULL AS VECTOR(FLOAT, 2)) IS NULL"),
        ["true"]
    );
    for bad in [
        "SELECT CAST(ARRAY_CONSTRUCT(1, 2) AS VECTOR(FLOAT, 3))",
        "SELECT CAST(ARRAY_CONSTRUCT(1, NULL) AS VECTOR(FLOAT, 2))",
        "SELECT CAST(ARRAY_CONSTRUCT(1.5, 2) AS VECTOR(INT, 2))",
        "SELECT CAST('not json' AS VECTOR(FLOAT, 2))",
    ] {
        assert_eq!(code(bad), ErrorCode::InvalidCast, "{bad}");
    }
    assert_eq!(
        rows("SELECT TRY_CAST(ARRAY_CONSTRUCT(1.5, 2) AS VECTOR(INT, 2)) IS NULL"),
        ["true"]
    );
    assert_eq!(
        code("SELECT CAST(1 AS VECTOR(FLOAT, 2))"),
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        code("SELECT CAST(ARRAY_CONSTRUCT(1) AS VECTOR(TEXT, 1))"),
        ErrorCode::SyntaxError
    );
    assert_eq!(
        code("SELECT CAST(ARRAY_CONSTRUCT(1) AS VECTOR(FLOAT, 0))"),
        ErrorCode::TypeMismatch
    );
}

#[test]
fn nsql_type_015_distances_on_vectors_and_arrays() {
    let a = "'[1, 0]'::VECTOR(FLOAT, 2)";
    let b = "'[0, 1]'::VECTOR(FLOAT, 2)";
    assert_eq!(
        rows(&format!(
            "SELECT VECTOR_COSINE_SIMILARITY({a}, {a}), VECTOR_COSINE_SIMILARITY({a}, {b}), \
             VECTOR_L2_DISTANCE('[0, 0]'::VECTOR(FLOAT, 2), '[3, 4]'::VECTOR(FLOAT, 2)), \
             VECTOR_INNER_PRODUCT('[1, 2, 3]'::VECTOR(INT, 3), ARRAY_CONSTRUCT(4, 5, 6)), \
             VECTOR_L1_DISTANCE(ARRAY_CONSTRUCT(1.5, 2), '[0, 0]'::VECTOR(FLOAT, 2))"
        )),
        ["1.0|0.0|5.0|32.0|3.5"]
    );
    // A zero vector has no direction; a NULL element gives NULL.
    assert_eq!(
        rows(
            "SELECT VECTOR_COSINE_SIMILARITY(ARRAY_CONSTRUCT(0, 0), ARRAY_CONSTRUCT(1, 1)) IS NULL, \
             VECTOR_L2_DISTANCE(ARRAY_CONSTRUCT(1, NULL), ARRAY_CONSTRUCT(1, 1)) IS NULL, \
             VECTOR_L2_DISTANCE(NULL, ARRAY_CONSTRUCT(1, 1)) IS NULL"
        ),
        ["true|true|true"]
    );
    // Sums that overflow a DOUBLE are scaled, not lost.
    assert_eq!(
        rows(
            "SELECT ROUND(VECTOR_COSINE_SIMILARITY(ARRAY_CONSTRUCT(h, h), ARRAY_CONSTRUCT(h, h)), 12), \
             VECTOR_L2_DISTANCE(ARRAY_CONSTRUCT(0 * h, 0 * h), ARRAY_CONSTRUCT(3 * h, 4 * h)) \
             FROM (SELECT CAST('1e300' AS DOUBLE) AS h)"
        ),
        ["1.0|5e300"]
    );
    assert_eq!(
        code("SELECT VECTOR_L2_DISTANCE(ARRAY_CONSTRUCT(1, 2), ARRAY_CONSTRUCT(1, 2, 3))"),
        ErrorCode::InvalidProperty
    );
    assert_eq!(
        code("SELECT VECTOR_COSINE_SIMILARITY(ARRAY_CONSTRUCT('a'), ARRAY_CONSTRUCT('b'))"),
        ErrorCode::TypeMismatch
    );
}

/// A nearest-neighbour search is a top-k over the similarity, with the query
/// vector a constant read once per batch.
#[test]
fn nsql_type_015_top_k_by_similarity() {
    let docs = "WITH docs(id, e) AS (VALUES \
                (1, '[1, 0, 0]'::VECTOR(FLOAT, 3)), (2, '[0.9, 0.1, 0]'::VECTOR(FLOAT, 3)), \
                (3, '[0, 1, 0]'::VECTOR(FLOAT, 3)), (4, '[0, 0, 1]'::VECTOR(FLOAT, 3)))";
    assert_eq!(
        rows(&format!(
            "{docs} SELECT id FROM docs \
             ORDER BY VECTOR_COSINE_SIMILARITY(e, '[1, 0.05, 0]'::VECTOR(FLOAT, 3)) DESC LIMIT 2"
        )),
        ["1", "2"]
    );
    assert_eq!(
        rows(&format!(
            "{docs} SELECT id, ROUND(VECTOR_L2_DISTANCE(e, '[0, 0, 1]'::VECTOR(FLOAT, 3)), 4) AS d \
             FROM docs ORDER BY d LIMIT 1"
        )),
        ["4|0.0"]
    );
}

#[test]
fn nsql_type_015_column_types_keep_their_canonical_text() {
    use lakespace_sql::parser::LakeSpaceParser;
    let canonical = |sql: &str| LakeSpaceParser::new().parse_one(sql).map(|s| s.to_sql());
    assert_eq!(
        canonical("create table t (e vector(float, 768), c vector(int, 3))").unwrap(),
        "CREATE TABLE t (e VECTOR(FLOAT, 768), c VECTOR(INT, 3))"
    );
    for bad in [
        "create table t (e vector(text, 3))",
        "create table t (e vector(float))",
    ] {
        assert_eq!(
            canonical(bad).unwrap_err().code,
            ErrorCode::SyntaxError,
            "{bad}"
        );
    }
    assert_eq!(
        canonical("create table t (e vector(float, 5000))")
            .unwrap_err()
            .code,
        ErrorCode::TypeMismatch
    );
}

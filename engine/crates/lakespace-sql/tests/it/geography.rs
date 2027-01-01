//! `GEOGRAPHY` values and functions (NSQL-FN-009), through the session.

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
fn nsql_fn_009_constructors_and_text_forms() {
    assert_eq!(
        rows("SELECT ST_ASWKT(ST_MAKEPOINT(106.8456, -6.2088))"),
        ["POINT(106.8456 -6.2088)"]
    );
    assert_eq!(
        rows("SELECT ST_ASWKT(TO_GEOGRAPHY('{\"type\":\"Point\",\"coordinates\":[1,2]}'))"),
        ["POINT(1 2)"]
    );
    assert_eq!(
        rows("SELECT ST_ASGEOJSON(CAST('LINESTRING(0 0, 1 1)' AS GEOGRAPHY))"),
        [r#"{"type":"LineString","coordinates":[[0.0,0.0],[1.0,1.0]]}"#]
    );
    // WKB round trip and the accessors.
    assert_eq!(
        rows(
            "SELECT ST_X(g), ST_Y(g), ST_NPOINTS(g), ST_DIMENSION(g) \
             FROM (SELECT TO_GEOGRAPHY(ST_ASWKB(TO_GEOGRAPHY('POINT(3 4)'))) AS g)"
        ),
        ["3.0|4.0|1|0"]
    );
    assert_eq!(
        rows("SELECT ST_ASWKT(ST_CENTROID(TO_GEOGRAPHY('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))')))"),
        ["POINT(1 1)"]
    );
    assert_eq!(
        rows("SELECT ST_ASWKT(ST_ENVELOPE(TO_GEOGRAPHY('LINESTRING(0 0, 2 1)')))"),
        ["POLYGON((2 0,2 1,0 1,0 0,2 0))"]
    );
    // NULL in, NULL out; TRY_ forms give NULL for bad text.
    assert_eq!(
        rows(
            "SELECT ST_ASWKT(TO_GEOGRAPHY(NULL)) IS NULL AS a, TRY_TO_GEOGRAPHY('nope') IS NULL AS b, \
              TRY_CAST('nope' AS GEOGRAPHY) IS NULL AS c"
        ),
        ["true|true|true"]
    );
}

#[test]
fn measures_are_metres_on_the_ellipsoid() {
    // Jakarta to Bandung is about 116 km in a straight line.
    let d = rows(
        "SELECT ROUND(ST_DISTANCE(ST_MAKEPOINT(106.8456, -6.2088), \
         ST_MAKEPOINT(107.6191, -6.9175)) / 1000)",
    );
    assert_eq!(d, ["116.0"]);
    assert_eq!(
        rows(
            "SELECT ST_DWITHIN(ST_MAKEPOINT(0, 0), ST_MAKEPOINT(0, 1), 120000), \
             ST_DWITHIN(ST_MAKEPOINT(0, 0), ST_MAKEPOINT(0, 1), 100000)"
        ),
        ["true|false"]
    );
    assert_eq!(
        rows(
            "SELECT ROUND(ST_LENGTH(TO_GEOGRAPHY('LINESTRING(0 0, 1 0)'))), \
             ROUND(ST_AREA(TO_GEOGRAPHY('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')) / 1e6), \
             ST_AREA(TO_GEOGRAPHY('POINT(0 0)'))"
        ),
        ["111319.0|12309.0|0.0"]
    );
}

#[test]
fn predicates() {
    let square = "TO_GEOGRAPHY('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))')";
    assert_eq!(
        rows(&format!(
            "SELECT ST_CONTAINS({square}, ST_MAKEPOINT(1, 1)), \
             ST_WITHIN(ST_MAKEPOINT(1, 1), {square}), \
             ST_INTERSECTS({square}, TO_GEOGRAPHY('LINESTRING(1 1, 5 5)')), \
             ST_DISJOINT({square}, ST_MAKEPOINT(5, 5)), \
             ST_CONTAINS({square}, ST_MAKEPOINT(5, 5))"
        )),
        ["true|true|true|true|false"]
    );
}

#[test]
fn bad_values_are_refused() {
    assert_eq!(
        code("SELECT TO_GEOGRAPHY('not a shape')"),
        ErrorCode::InvalidCast
    );
    assert_eq!(
        code("SELECT CAST('nope' AS GEOGRAPHY)"),
        ErrorCode::InvalidCast
    );
    assert_eq!(
        code("SELECT ST_MAKEPOINT(200, 0)"),
        ErrorCode::NumericOutOfRange
    );
    assert_eq!(
        code("SELECT TO_GEOGRAPHY(TO_BINARY('00', 'HEX'))"),
        ErrorCode::InvalidCast
    );
    assert_eq!(
        code("SELECT ST_X(TO_GEOGRAPHY('LINESTRING(0 0, 1 1)'))"),
        ErrorCode::TypeMismatch
    );
    assert_eq!(
        code("SELECT ST_DISTANCE(ST_MAKEPOINT(0, 0))"),
        ErrorCode::SyntaxError
    );
    // GEOMETRY stays reserved.
    assert_eq!(
        code("SELECT CAST(NULL AS GEOMETRY)"),
        ErrorCode::FeatureUnsupported
    );
}

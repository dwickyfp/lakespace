//! Stream pipeline statements (grammar/pipelines.md §7): the frontend half.
//! The gateway's catalog-stack test runs pipelines over real change-tracked
//! tables.

use lakespace_sql::ErrorCode;
use lakespace_sql::LakeSpaceParser;
use lakespace_sql::ast::{AlterAction, CreateBody, ObjectKind, PropertyValue, Statement};
use lakespace_sql::plan::dynamic::{DEFAULT_COMPACT_EVERY, PipelineOptions};

fn one(sql: &str) -> Statement {
    LakeSpaceParser::new()
        .parse_one(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .statement
}

#[test]
fn create_takes_into_key_and_pipeline_properties() {
    let sql = "CREATE STREAM PIPELINE IF NOT EXISTS INTO lake.s.city_revenue \
        PARTITION BY (city) PRIMARY KEY (city) SCHEMA_EVOLUTION = ON AUTO_COMPACT = OFF \
        COMPACT_EVERY = 8 REFRESH_MODE = INCREMENTAL CHECK_INTERVAL = 5 SECONDS \
        AS SELECT city, SUM(amount) AS revenue FROM orders GROUP BY city";
    let Statement::Create(c) = one(sql) else {
        panic!("not a CREATE")
    };
    assert!(c.if_not_exists);
    assert_eq!(c.name.to_string(), "lake.s.city_revenue");
    let CreateBody::StreamPipeline(p) = &c.body else {
        panic!("not a stream pipeline")
    };
    assert_eq!(p.primary_key.len(), 1);
    assert_eq!(p.partition_by.len(), 1);
    let keys: Vec<&str> = p.properties.iter().map(|p| p.key.as_str()).collect();
    assert_eq!(
        keys,
        [
            "SCHEMA_EVOLUTION",
            "AUTO_COMPACT",
            "COMPACT_EVERY",
            "REFRESH_MODE",
            "CHECK_INTERVAL"
        ]
    );
    // The canonical text names the target after INTO and parses again.
    let text = c.to_string();
    assert!(text.starts_with("CREATE STREAM PIPELINE IF NOT EXISTS INTO lake.s.city_revenue"));
    assert!(matches!(one(&text), Statement::Create(_)));
    let mut options = PipelineOptions {
        schema_evolution: false,
        auto_compact: true,
        compact_every: DEFAULT_COMPACT_EVERY,
        check_interval: 1,
        primary_key: vec![],
    };
    let rest = options.apply(&p.properties).unwrap();
    assert!(options.schema_evolution);
    assert!(!options.auto_compact);
    assert_eq!(options.compact_every, 8);
    assert_eq!(options.check_interval, 5);
    assert_eq!(rest.len(), 1, "REFRESH_MODE is the dynamic table's");
}

#[test]
fn into_is_optional_and_stream_still_parses() {
    let Statement::Create(c) = one("CREATE STREAM PIPELINE totals AS SELECT 1 AS x FROM t") else {
        panic!("not a CREATE")
    };
    assert_eq!(c.kind(), ObjectKind::StreamPipeline);
    let Statement::Create(c) = one("CREATE STREAM s ON TABLE t") else {
        panic!("not a CREATE")
    };
    assert_eq!(c.kind(), ObjectKind::Stream);
}

#[test]
fn bad_values_and_clauses_are_refused() {
    for (sql, code) in [
        (
            "CREATE STREAM PIPELINE INTO p SCHEMA_EVOLUTION = MAYBE AS SELECT 1 AS x FROM t",
            ErrorCode::InvalidProperty,
        ),
        (
            "CREATE STREAM PIPELINE INTO p TARGET_LAG = 1 HOUR AS SELECT 1 AS x FROM t",
            ErrorCode::InvalidProperty,
        ),
        (
            "CREATE STREAM PIPELINE INTO p CLUSTER BY (x) AS SELECT 1 AS x FROM t",
            ErrorCode::FeatureUnsupported,
        ),
    ] {
        let e = LakeSpaceParser::new().parse_one(sql).unwrap_err();
        assert_eq!(e.code, code, "{sql}: {e}");
    }
}

#[test]
fn alter_drop_show_and_describe_name_the_pipeline() {
    match one("ALTER STREAM PIPELINE p SET SCHEMA_EVOLUTION = ON CHECK_INTERVAL = 1 MINUTE") {
        Statement::Alter(a) => {
            assert_eq!(a.kind, ObjectKind::StreamPipeline);
            let AlterAction::Set(props) = &a.action else {
                panic!("not SET")
            };
            assert!(matches!(props[0].value, PropertyValue::Name(_)));
        }
        other => panic!("{other:?}"),
    }
    for (sql, action) in [
        ("ALTER STREAM PIPELINE p SUSPEND", "Suspend"),
        ("ALTER STREAM PIPELINE p RESUME", "Resume"),
        ("ALTER STREAM PIPELINE p REFRESH", "Refresh"),
    ] {
        let Statement::Alter(a) = one(sql) else {
            panic!("{sql}")
        };
        assert!(format!("{:?}", a.action).starts_with(action), "{sql}");
    }
    assert!(matches!(
        one("DROP STREAM PIPELINE IF EXISTS p"),
        Statement::Drop(d) if d.kind == ObjectKind::StreamPipeline && d.if_exists
    ));
    assert!(matches!(
        one("SHOW STREAM PIPELINES LIKE 'c%' IN SCHEMA lake.s"),
        Statement::Show(s) if s.kind == ["STREAM", "PIPELINES"]
    ));
    assert!(matches!(one("SHOW STREAMS"), Statement::Show(s) if s.kind == ["STREAMS"]));
    assert!(matches!(
        one("DESCRIBE STREAM PIPELINE p"),
        Statement::Describe(_)
    ));
}

#[test]
fn set_refuses_properties_fixed_at_creation() {
    let Statement::Alter(a) = one("ALTER STREAM PIPELINE p SET COMPACT_EVERY = 0") else {
        panic!("not ALTER")
    };
    let AlterAction::Set(props) = &a.action else {
        panic!("not SET")
    };
    let mut options = PipelineOptions {
        schema_evolution: false,
        auto_compact: true,
        compact_every: DEFAULT_COMPACT_EVERY,
        check_interval: 1,
        primary_key: vec![],
    };
    assert_eq!(
        options.apply(props).unwrap_err().code,
        ErrorCode::InvalidProperty
    );
}

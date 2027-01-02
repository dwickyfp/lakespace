//! The canonical function registry (ADR-002 §4).
//!
//! One canonical name per function, plus Snowflake-compatible spellings
//! (ADR-002 §4 rule 1). A spelling with the same arguments is renamed to its
//! canonical function before parsing ([`SPELLINGS`], [`DATE_PART_SPELLINGS`]);
//! one with other arguments or NULL rules is a function of its own, lowered
//! by the planner. A spelling of another dialect is rejected and maps to the
//! canonical call for its hint ([`SYNONYMS`]). Signatures, result types and overload resolution belong to the
//! planner and are added with the DataFusion hooks; this registry owns names,
//! kinds, volatility and the policy allowlist.

/// How a function is evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Scalar,
    Aggregate,
    Window,
    /// Used in `FROM` (`FLATTEN`).
    Table,
}

/// Whether repeated calls with the same arguments return the same value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Volatility {
    Immutable,
    /// One value per statement (`CURRENT_TIMESTAMP`, context functions).
    Stable,
    Volatile,
}

/// A canonical function.
#[derive(Debug, Clone, Copy)]
pub struct Function {
    /// `UPPER_SNAKE` name.
    pub name: &'static str,
    pub kind: Kind,
    pub volatility: Volatility,
    /// Allowed in a policy branch (§4 rule 6: deterministic, reads only its
    /// arguments).
    pub policy: bool,
    /// The first argument is a date unit keyword (§4 rule 3).
    pub unit_first: bool,
}

const fn f(
    name: &'static str,
    kind: Kind,
    volatility: Volatility,
    policy: bool,
    unit_first: bool,
) -> Function {
    Function {
        name,
        kind,
        volatility,
        policy,
        unit_first,
    }
}

const fn scalar(name: &'static str) -> Function {
    f(name, Kind::Scalar, Volatility::Immutable, true, false)
}

const fn unit(name: &'static str) -> Function {
    f(name, Kind::Scalar, Volatility::Immutable, true, true)
}

const fn agg(name: &'static str) -> Function {
    f(name, Kind::Aggregate, Volatility::Immutable, false, false)
}

const fn window(name: &'static str) -> Function {
    f(name, Kind::Window, Volatility::Immutable, false, false)
}

const fn stable(name: &'static str) -> Function {
    f(name, Kind::Scalar, Volatility::Stable, false, false)
}

const fn volatile(name: &'static str) -> Function {
    f(name, Kind::Scalar, Volatility::Volatile, false, false)
}

/// The v1 canonical list. Expression forms (`CASE`, `CAST`, `TRY_CAST`,
/// `POSITION`, `SUBSTRING`, `TRIM`, `CEIL`, `FLOOR`) are parsed as expressions
/// and checked by the validator, but are listed here too so the list matches
/// the ADR.
pub const FUNCTIONS: &[Function] = &[
    // Conditional
    scalar("COALESCE"),
    scalar("IFF"),
    scalar("NULLIF"),
    scalar("GREATEST"),
    scalar("LEAST"),
    scalar("EQUAL_NULL"),
    // String
    scalar("LENGTH"),
    scalar("UPPER"),
    scalar("LOWER"),
    scalar("INITCAP"),
    scalar("SUBSTRING"),
    scalar("CONCAT"),
    scalar("TRIM"),
    scalar("LTRIM"),
    scalar("RTRIM"),
    scalar("POSITION"),
    scalar("REPLACE"),
    scalar("REVERSE"),
    scalar("REPEAT"),
    scalar("LPAD"),
    scalar("RPAD"),
    scalar("LEFT"),
    scalar("RIGHT"),
    scalar("SPLIT"),
    scalar("SPLIT_PART"),
    scalar("STARTS_WITH"),
    scalar("ENDS_WITH"),
    scalar("CONTAINS"),
    scalar("REGEXP_LIKE"),
    scalar("REGEXP_REPLACE"),
    scalar("REGEXP_SUBSTR"),
    scalar("REGEXP_COUNT"),
    // Snowflake string, binary and regular-expression functions (batch 2).
    scalar("ASCII"),
    scalar("UNICODE"),
    scalar("CHR"),
    scalar("BIT_LENGTH"),
    scalar("OCTET_LENGTH"),
    scalar("SPACE"),
    scalar("TRANSLATE"),
    scalar("RTRIMMED_LENGTH"),
    scalar("INSERT"),
    scalar("BASE64_ENCODE"),
    scalar("BASE64_DECODE_STRING"),
    scalar("BASE64_DECODE_BINARY"),
    scalar("TRY_BASE64_DECODE_STRING"),
    scalar("TRY_BASE64_DECODE_BINARY"),
    scalar("HEX_ENCODE"),
    scalar("HEX_DECODE_STRING"),
    scalar("HEX_DECODE_BINARY"),
    scalar("TRY_HEX_DECODE_STRING"),
    scalar("TRY_HEX_DECODE_BINARY"),
    scalar("MD5_NUMBER_LOWER64"),
    scalar("MD5_NUMBER_UPPER64"),
    scalar("EDITDISTANCE"),
    scalar("SOUNDEX"),
    scalar("SOUNDEX_P123"),
    scalar("PARSE_URL"),
    scalar("STRTOK_TO_ARRAY"),
    scalar("REGEXP_INSTR"),
    scalar("REGEXP_SUBSTR_ALL"),
    scalar("TO_ARRAY"),
    scalar("TO_BINARY"),
    scalar("TRY_TO_BINARY"),
    scalar("TO_BOOLEAN"),
    scalar("TRY_TO_BOOLEAN"),
    scalar("TO_DOUBLE"),
    scalar("TRY_TO_DOUBLE"),
    scalar("TO_OBJECT"),
    scalar("TO_UUID"),
    scalar("TRY_TO_UUID"),
    scalar("TO_VARIANT"),
    scalar("ACOS"),
    scalar("ACOSH"),
    scalar("ASIN"),
    scalar("ASINH"),
    scalar("ATAN"),
    scalar("ATAN2"),
    scalar("ATANH"),
    scalar("CBRT"),
    scalar("COS"),
    scalar("COSH"),
    scalar("COT"),
    scalar("DEGREES"),
    scalar("PI"),
    scalar("RADIANS"),
    scalar("SIN"),
    scalar("SINH"),
    scalar("TAN"),
    scalar("TANH"),
    scalar("GREATEST_IGNORE_NULLS"),
    scalar("LEAST_IGNORE_NULLS"),
    scalar("FACTORIAL"),
    scalar("WIDTH_BUCKET"),
    scalar("BITAND"),
    scalar("BITOR"),
    scalar("BITXOR"),
    scalar("BITNOT"),
    scalar("BITSHIFTLEFT"),
    scalar("BITSHIFTRIGHT"),
    scalar("GETBIT"),
    scalar("UNIFORM"),
    scalar("NORMAL"),
    scalar("ZIPF"),
    scalar("RANDSTR"),
    scalar("BOOLAND"),
    scalar("BOOLOR"),
    scalar("BOOLXOR"),
    scalar("BOOLNOT"),
    scalar("REGR_VALX"),
    scalar("REGR_VALY"),
    scalar("SQUARE"),
    // Numeric
    scalar("ABS"),
    scalar("SIGN"),
    scalar("ROUND"),
    scalar("TRUNC"),
    scalar("CEIL"),
    scalar("FLOOR"),
    scalar("MOD"),
    scalar("POWER"),
    scalar("SQRT"),
    scalar("EXP"),
    scalar("LN"),
    scalar("LOG"),
    volatile("RANDOM"),
    // Date and time
    stable("CURRENT_DATE"),
    stable("CURRENT_TIMESTAMP"),
    stable("CURRENT_TIME"),
    unit("DATE_TRUNC"),
    unit("DATE_ADD"),
    unit("DATE_DIFF"),
    unit("DATE_PART"),
    scalar("LAST_DAY"),
    scalar("DATE_FROM_PARTS"),
    scalar("TIMESTAMP_FROM_PARTS"),
    scalar("CONVERT_TIMEZONE"),
    // Conversion
    scalar("CAST"),
    scalar("TRY_CAST"),
    scalar("TO_VARCHAR"),
    scalar("TO_DATE"),
    scalar("TO_TIMESTAMP"),
    scalar("TO_TIME"),
    scalar("TRY_TO_TIME"),
    scalar("TIME_FROM_PARTS"),
    scalar("MONTHNAME"),
    scalar("DAYNAME"),
    scalar("NEXT_DAY"),
    scalar("PREVIOUS_DAY"),
    scalar("TO_TIMESTAMPTZ"),
    scalar("TRY_TO_DATE"),
    scalar("TRY_TO_TIMESTAMP"),
    scalar("TRY_TO_TIMESTAMPTZ"),
    // Variant and nested
    scalar("PARSE_JSON"),
    scalar("TRY_PARSE_JSON"),
    scalar("TO_JSON"),
    scalar("GET_PATH"),
    scalar("OBJECT_CONSTRUCT"),
    scalar("OBJECT_KEYS"),
    scalar("OBJECT_INSERT"),
    scalar("OBJECT_DELETE"),
    scalar("STRUCT_CONSTRUCT"),
    scalar("ARRAY_CONSTRUCT"),
    scalar("ARRAY_SIZE"),
    scalar("ARRAY_CONTAINS"),
    scalar("ARRAY_APPEND"),
    scalar("ARRAY_CONCAT"),
    scalar("ARRAY_SLICE"),
    scalar("ARRAY_DISTINCT"),
    scalar("ARRAY_SORT"),
    scalar("ARRAY_TO_STRING"),
    // Vector distance over numeric arrays of one length (AI Search)
    scalar("VECTOR_COSINE_SIMILARITY"),
    scalar("VECTOR_L2_DISTANCE"),
    scalar("VARIANT_TYPE"),
    scalar("IS_ARRAY"),
    scalar("IS_OBJECT"),
    scalar("IS_VARIANT_NULL"),
    scalar("IS_BOOLEAN"),
    scalar("IS_INTEGER"),
    scalar("IS_DECIMAL"),
    scalar("IS_DOUBLE"),
    scalar("IS_VARCHAR"),
    scalar("IS_DATE"),
    scalar("IS_TIME"),
    scalar("IS_TIMESTAMP_NTZ"),
    scalar("IS_TIMESTAMP_TZ"),
    scalar("IS_BINARY"),
    scalar("ARRAY_COMPACT"),
    scalar("ARRAY_CONSTRUCT_COMPACT"),
    scalar("ARRAY_EXCEPT"),
    scalar("ARRAY_INTERSECTION"),
    scalar("ARRAYS_OVERLAP"),
    scalar("ARRAY_FLATTEN"),
    scalar("ARRAY_GENERATE_RANGE"),
    scalar("ARRAY_INSERT"),
    scalar("ARRAY_MAX"),
    scalar("ARRAY_MIN"),
    scalar("ARRAY_POSITION"),
    scalar("ARRAY_PREPEND"),
    scalar("ARRAY_REMOVE"),
    scalar("ARRAY_REMOVE_AT"),
    scalar("ARRAY_REPEAT"),
    scalar("ARRAY_REVERSE"),
    scalar("ARRAYS_ZIP"),
    scalar("ARRAYS_TO_OBJECT"),
    scalar("VECTOR_INNER_PRODUCT"),
    scalar("VECTOR_L1_DISTANCE"),
    scalar("VECTOR_NORMALIZE"),
    scalar("VECTOR_TRUNCATE"),
    // GEOGRAPHY (grammar/functions.md, geography)
    scalar("TO_GEOGRAPHY"),
    scalar("TRY_TO_GEOGRAPHY"),
    scalar("ST_MAKEPOINT"),
    scalar("ST_ASWKT"),
    scalar("ST_ASWKB"),
    scalar("ST_ASGEOJSON"),
    scalar("ST_X"),
    scalar("ST_Y"),
    scalar("ST_NPOINTS"),
    scalar("ST_DIMENSION"),
    scalar("ST_DISTANCE"),
    scalar("ST_DWITHIN"),
    scalar("ST_AREA"),
    scalar("ST_LENGTH"),
    scalar("ST_PERIMETER"),
    scalar("ST_INTERSECTS"),
    scalar("ST_CONTAINS"),
    scalar("ST_WITHIN"),
    scalar("ST_DISJOINT"),
    scalar("ST_CENTROID"),
    scalar("ST_ENVELOPE"),
    scalar("AS_ARRAY"),
    scalar("AS_OBJECT"),
    scalar("AS_BINARY"),
    scalar("AS_BOOLEAN"),
    scalar("AS_VARCHAR"),
    scalar("AS_DATE"),
    scalar("AS_DECIMAL"),
    scalar("AS_DOUBLE"),
    scalar("AS_INTEGER"),
    scalar("AS_TIME"),
    scalar("AS_TIMESTAMP_NTZ"),
    scalar("AS_TIMESTAMP_TZ"),
    scalar("CHECK_JSON"),
    scalar("GET_IGNORE_CASE"),
    scalar("OBJECT_PICK"),
    scalar("STRIP_NULL_VALUE"),
    f("FLATTEN", Kind::Table, Volatility::Immutable, false, false),
    f(
        "SPLIT_TO_TABLE",
        Kind::Table,
        Volatility::Immutable,
        false,
        false,
    ),
    f(
        "STRTOK_SPLIT_TO_TABLE",
        Kind::Table,
        Volatility::Immutable,
        false,
        false,
    ),
    // Aggregate
    agg("COUNT"),
    agg("SUM"),
    agg("AVG"),
    agg("MIN"),
    agg("MAX"),
    agg("COUNT_IF"),
    agg("ARRAY_AGG"),
    agg("OBJECT_AGG"),
    agg("LISTAGG"),
    agg("STDDEV_SAMP"),
    agg("STDDEV_POP"),
    agg("VAR_SAMP"),
    agg("VAR_POP"),
    agg("MEDIAN"),
    agg("PERCENTILE_CONT"),
    agg("PERCENTILE_DISC"),
    agg("APPROX_COUNT_DISTINCT"),
    agg("APPROX_PERCENTILE"),
    agg("ANY_VALUE"),
    agg("BOOL_AND"),
    agg("BOOL_OR"),
    agg("MIN_BY"),
    agg("MAX_BY"),
    agg("GROUPING"),
    agg("CORR"),
    agg("COVAR_POP"),
    agg("COVAR_SAMP"),
    agg("REGR_AVGX"),
    agg("REGR_AVGY"),
    agg("REGR_COUNT"),
    agg("REGR_INTERCEPT"),
    agg("REGR_R2"),
    agg("REGR_SLOPE"),
    agg("REGR_SXX"),
    agg("REGR_SXY"),
    agg("REGR_SYY"),
    agg("BITAND_AGG"),
    agg("BITOR_AGG"),
    agg("BITXOR_AGG"),
    agg("BOOLXOR_AGG"),
    agg("MODE"),
    agg("SKEW"),
    agg("KURTOSIS"),
    agg("APPROX_TOP_K"),
    agg("ARRAY_UNIQUE_AGG"),
    agg("ARRAY_UNION_AGG"),
    agg("ARRAY_SUM"),
    agg("VECTOR_SUM"),
    agg("VECTOR_MIN"),
    agg("VECTOR_MAX"),
    agg("VECTOR_AVG"),
    window("CONDITIONAL_CHANGE_EVENT"),
    window("CONDITIONAL_TRUE_EVENT"),
    window("INTERPOLATE_BFILL"),
    window("INTERPOLATE_FFILL"),
    window("INTERPOLATE_LINEAR"),
    window("RATIO_TO_REPORT"),
    // Window
    window("ROW_NUMBER"),
    window("RANK"),
    window("DENSE_RANK"),
    window("PERCENT_RANK"),
    window("CUME_DIST"),
    window("NTILE"),
    window("LAG"),
    window("LEAD"),
    window("FIRST_VALUE"),
    window("LAST_VALUE"),
    window("NTH_VALUE"),
    // Hash and mask
    scalar("MD5"),
    scalar("SHA2"),
    scalar("MASK_SHAPE"),
    scalar("MASK_HASH"),
    scalar("MASK_YEAR"),
    // Context (CURRENT_ROLE appears in policies only in the role tests)
    stable("CURRENT_ROLE"),
    stable("CURRENT_USER"),
    stable("CURRENT_DATABASE"),
    stable("CURRENT_SCHEMA"),
    stable("CURRENT_QUERY_ID"),
    // Generation
    volatile("UUID_RANDOM"),
    // Snowflake spellings whose arguments or NULL rules differ from the
    // canonical function's, each lowered to what it means in Snowflake
    scalar("ZEROIFNULL"),
    scalar("NULLIFZERO"),
    scalar("NVL2"),
    scalar("DECODE"),
    scalar("DIV0"),
    scalar("DIV0NULL"),
    scalar("CHARINDEX"),
    scalar("CONCAT_WS"),
    scalar("ADD_MONTHS"),
    scalar("MONTHS_BETWEEN"),
    scalar("TO_NUMBER"),
    scalar("TO_DECIMAL"),
    scalar("TO_NUMERIC"),
    scalar("TRY_TO_NUMBER"),
    scalar("TRY_TO_DECIMAL"),
    scalar("TRY_TO_NUMERIC"),
    scalar("OBJECT_CONSTRUCT_KEEP_NULL"),
];

/// Rejected spellings and the canonical call named in the hint (§4).
pub const SYNONYMS: &[(&str, &str)] = &[
    ("ISNULL", "COALESCE"),
    ("IF", "IFF"),
    ("CHAR_LENGTH", "LENGTH"),
    ("CHARACTER_LENGTH", "LENGTH"),
    ("UCASE", "UPPER"),
    ("LCASE", "LOWER"),
    ("MID", "SUBSTRING"),
    ("BTRIM", "TRIM"),
    ("INSTR", "POSITION"),
    ("STRPOS", "POSITION"),
    ("LOCATE", "POSITION"),
    ("REPLICATE", "REPEAT"),
    ("STRING_SPLIT", "SPLIT"),
    ("STRTOK", "SPLIT_PART"),
    ("REGEXP_EXTRACT", "REGEXP_SUBSTR"),
    ("REGEXP_MATCHES", "REGEXP_LIKE"),
    ("CEILING", "CEIL"),
    ("LOG10", "LOG(10, x)"),
    ("LOG2", "LOG(2, x)"),
    ("RAND", "RANDOM"),
    ("NOW", "CURRENT_TIMESTAMP"),
    ("TODAY", "CURRENT_DATE"),
    ("EOMONTH", "LAST_DAY"),
    ("MAKE_DATE", "DATE_FROM_PARTS"),
    ("DATEFROMPARTS", "DATE_FROM_PARTS"),
    ("FROM_UTC_TIMESTAMP", "CONVERT_TIMEZONE"),
    ("CONVERT", "CAST"),
    ("DATE_FORMAT", "TO_VARCHAR"),
    ("STRFTIME", "TO_VARCHAR"),
    ("STR_TO_DATE", "TO_DATE"),
    ("PARSE_DATE", "TO_DATE"),
    ("JSON_PARSE", "PARSE_JSON"),
    ("JSON_FORMAT", "TO_JSON"),
    ("GET", "GET_PATH"),
    ("JSON_EXTRACT", "GET_PATH"),
    ("JSON_EXTRACT_PATH_TEXT", "GET_PATH"),
    ("GET_JSON_OBJECT", "GET_PATH"),
    ("JSON_VALUE", "GET_PATH"),
    ("JSON_QUERY", "GET_PATH"),
    ("ROW", "STRUCT_CONSTRUCT"),
    ("NAMED_STRUCT", "STRUCT_CONSTRUCT"),
    ("CARDINALITY", "ARRAY_SIZE"),
    ("ARRAY_LENGTH", "ARRAY_SIZE"),
    ("ARRAY_JOIN", "ARRAY_TO_STRING"),
    ("UNNEST", "FLATTEN"),
    ("EXPLODE", "FLATTEN"),
    ("MEAN", "AVG"),
    ("COUNTIF", "COUNT_IF"),
    ("ARRAYAGG", "ARRAY_AGG"),
    ("LIST", "ARRAY_AGG"),
    ("COLLECT_LIST", "ARRAY_AGG"),
    ("STRING_AGG", "LISTAGG"),
    ("GROUP_CONCAT", "LISTAGG"),
    ("PERCENTILE", "PERCENTILE_CONT"),
    ("QUANTILE", "PERCENTILE_CONT"),
    ("APPROX_DISTINCT", "APPROX_COUNT_DISTINCT"),
    ("NDV", "APPROX_COUNT_DISTINCT"),
    ("ARBITRARY", "ANY_VALUE"),
    ("EVERY", "BOOL_AND"),
    ("ARG_MIN", "MIN_BY"),
    ("ARG_MAX", "MAX_BY"),
    ("SHA256", "SHA2(x, 256)"),
    ("SHA1", "SHA2(x, 256)"),
    ("IS_ROLE_IN_SESSION", "CURRENT_ROLE"),
    ("CURRENT_SECONDARY_ROLES", "CURRENT_ROLE"),
    ("USER", "CURRENT_USER"),
    ("SESSION_USER", "CURRENT_USER"),
    ("LAST_QUERY_ID", "CURRENT_QUERY_ID"),
    ("UUID", "UUID_RANDOM"),
    ("UUID_STRING", "UUID_RANDOM"),
    ("GEN_RANDOM_UUID", "UUID_RANDOM"),
    ("NEWID", "UUID_RANDOM"),
];

/// Snowflake spellings with the canonical function's arguments, renamed to
/// it before parsing.
pub const SPELLINGS: &[(&str, &str)] = &[
    ("NVL", "COALESCE"),
    ("IFNULL", "COALESCE"),
    ("LEN", "LENGTH"),
    ("CHAR", "CHR"),
    ("AS_CHAR", "AS_VARCHAR"),
    ("AS_NUMBER", "AS_DECIMAL"),
    ("AS_REAL", "AS_DOUBLE"),
    ("GROUPING_ID", "GROUPING"),
    ("SUBSTR", "SUBSTRING"),
    ("STARTSWITH", "STARTS_WITH"),
    ("ENDSWITH", "ENDS_WITH"),
    ("RLIKE", "REGEXP_LIKE"),
    ("TRUNCATE", "TRUNC"),
    ("POW", "POWER"),
    ("GETDATE", "CURRENT_TIMESTAMP"),
    ("SYSDATE", "CURRENT_TIMESTAMP"),
    ("SYSTIMESTAMP", "CURRENT_TIMESTAMP"),
    ("LOCALTIMESTAMP", "CURRENT_TIMESTAMP"),
    ("DATEADD", "DATE_ADD"),
    ("TIMEADD", "DATE_ADD"),
    ("TIMESTAMPADD", "DATE_ADD"),
    ("DATEDIFF", "DATE_DIFF"),
    ("TIMEDIFF", "DATE_DIFF"),
    ("TIMESTAMPDIFF", "DATE_DIFF"),
    ("TO_CHAR", "TO_VARCHAR"),
    ("TO_TIMESTAMP_NTZ", "TO_TIMESTAMP"),
    ("TO_TIMESTAMP_LTZ", "TO_TIMESTAMPTZ"),
    ("LOCALTIME", "CURRENT_TIME"),
    ("TIME", "TO_TIME"),
    ("ARRAY_CAT", "ARRAY_CONCAT"),
    ("TYPEOF", "VARIANT_TYPE"),
    ("IS_NULL_VALUE", "IS_VARIANT_NULL"),
    ("IS_REAL", "IS_DOUBLE"),
    ("IS_CHAR", "IS_VARCHAR"),
    ("IS_DATE_VALUE", "IS_DATE"),
    ("STDDEV", "STDDEV_SAMP"),
    ("VARIANCE", "VAR_SAMP"),
    ("HLL", "APPROX_COUNT_DISTINCT"),
    ("BOOLAND_AGG", "BOOL_AND"),
    ("BOOLOR_AGG", "BOOL_OR"),
];

/// Snowflake one-argument date part functions and the `DATE_PART` unit
/// each is written as: `YEAR(t)` is `DATE_PART(YEAR, t)`. `EXTRACT(unit FROM
/// t)` is `DATE_PART(unit, t)` as well.
pub const DATE_PART_SPELLINGS: &[(&str, &str)] = &[
    ("YEAR", "YEAR"),
    ("QUARTER", "QUARTER"),
    ("MONTH", "MONTH"),
    ("WEEK", "WEEK"),
    ("WEEKOFYEAR", "WEEK"),
    ("DAY", "DAY"),
    ("DAYOFMONTH", "DAY"),
    ("HOUR", "HOUR"),
    ("MINUTE", "MINUTE"),
    ("SECOND", "SECOND"),
    ("DAYOFWEEK", "DAYOFWEEK"),
    ("DAYOFWEEKISO", "DAYOFWEEKISO"),
    ("DAYOFYEAR", "DAYOFYEAR"),
    ("WEEKISO", "WEEKISO"),
    ("YEAROFWEEK", "YEAROFWEEK"),
    ("YEAROFWEEKISO", "YEAROFWEEKISO"),
];

/// Units only `DATE_PART` takes (Snowflake's): the day of the week with
/// Sunday as 0 (`DAYOFWEEK`) or Monday as 1 to Sunday as 7
/// (`DAYOFWEEKISO`), the day of the year, the ISO week and its year
/// (`YEAROFWEEK` follows the ISO week, as `WEEK` does), and the time since
/// 1970-01-01 00:00:00 in whole seconds, milliseconds, microseconds or
/// nanoseconds.
pub const DATE_PART_UNITS: &[&str] = &[
    "DAYOFWEEK",
    "DAYOFWEEKISO",
    "DAYOFYEAR",
    "WEEKISO",
    "YEAROFWEEK",
    "YEAROFWEEKISO",
    "EPOCH_SECOND",
    "EPOCH_MILLISECOND",
    "EPOCH_MICROSECOND",
    "EPOCH_NANOSECOND",
];

/// Whether `word` is a unit only `DATE_PART` takes ([`DATE_PART_UNITS`]).
pub fn date_part_unit(word: &str) -> Option<&'static str> {
    DATE_PART_UNITS
        .iter()
        .find(|u| u.eq_ignore_ascii_case(word))
        .copied()
}

/// The canonical function a Snowflake spelling is renamed to.
pub fn spelling(name: &str) -> Option<&'static str> {
    SPELLINGS
        .iter()
        .find(|(s, _)| s.eq_ignore_ascii_case(name))
        .map(|(_, c)| *c)
}

/// The `DATE_PART` unit a Snowflake date part function is written as.
pub fn date_part_spelling(name: &str) -> Option<&'static str> {
    DATE_PART_SPELLINGS
        .iter()
        .find(|(s, _)| s.eq_ignore_ascii_case(name))
        .map(|(_, u)| *u)
}

/// Date and time units, written as bare keywords (§4 rule 3).
pub const DATE_UNITS: &[&str] = &[
    "YEAR",
    "QUARTER",
    "MONTH",
    "WEEK",
    "DAY",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
    "NANOSECOND",
];

/// The canonical function named `name` (case-insensitive).
pub fn lookup(name: &str) -> Option<&'static Function> {
    FUNCTIONS.iter().find(|f| f.name.eq_ignore_ascii_case(name))
}

/// The canonical call for a rejected spelling.
pub fn synonym(name: &str) -> Option<&'static str> {
    SYNONYMS
        .iter()
        .find(|(s, _)| s.eq_ignore_ascii_case(name))
        .map(|(_, c)| *c)
}

/// The canonical unit for a written unit: `Ok` when canonical, `Err(Some)`
/// for a plural, `Err(None)` when it is not a unit.
pub fn date_unit(word: &str) -> Result<&'static str, Option<&'static str>> {
    let upper = word.to_ascii_uppercase();
    if let Some(u) = DATE_UNITS.iter().find(|u| **u == upper) {
        return Ok(u);
    }
    match upper
        .strip_suffix('S')
        .and_then(|s| DATE_UNITS.iter().find(|u| **u == s))
    {
        Some(u) => Err(Some(u)),
        None => Err(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn names_are_unique_and_disjoint() {
        let canonical: HashSet<&str> = FUNCTIONS.iter().map(|f| f.name).collect();
        assert_eq!(canonical.len(), FUNCTIONS.len(), "duplicate canonical name");
        let synonyms: HashSet<&str> = SYNONYMS.iter().map(|(s, _)| *s).collect();
        assert_eq!(synonyms.len(), SYNONYMS.len(), "duplicate synonym");
        for s in &synonyms {
            assert!(!canonical.contains(s), "{s} is both canonical and rejected");
        }
        for (s, c) in SYNONYMS {
            let head = c.split(['(', ' ']).next().unwrap_or_default();
            assert!(
                lookup(head).is_some() || ["CASE", "n"].contains(&head),
                "{s} points to {c}, which is not canonical"
            );
        }
    }

    #[test]
    fn spellings_are_disjoint_and_point_to_canonical_names() {
        let mut seen = HashSet::new();
        for (s, c) in SPELLINGS.iter().chain(DATE_PART_SPELLINGS) {
            assert!(seen.insert(*s), "{s} is listed twice");
            assert!(lookup(s).is_none(), "{s} is both canonical and a spelling");
            assert!(synonym(s).is_none(), "{s} is both accepted and rejected");
            let _ = c;
        }
        for (s, c) in SPELLINGS {
            assert!(lookup(c).is_some(), "{s} points to {c}, not canonical");
        }
        for (s, u) in DATE_PART_SPELLINGS {
            assert!(
                DATE_UNITS.contains(u) || DATE_PART_UNITS.contains(u),
                "{s} points to {u}, not a unit"
            );
        }
    }

    #[test]
    fn units() {
        assert_eq!(date_unit("month"), Ok("MONTH"));
        assert_eq!(date_unit("MONTHS"), Err(Some("MONTH")));
        assert_eq!(date_unit("mm"), Err(None));
    }
}

//! Canonical functions (ADR-002 §4) on DataFusion.
//!
//! Every function call in a validated query is checked against the LakeSpace
//! registry before planning, so only LakeSpace names reach DataFusion:
//!
//! - a canonical function implemented by DataFusion under the same name is
//!   left as written;
//! - one DataFusion implements under another name is renamed;
//! - one with a different shape is lowered to the expression it means (for
//!   example `IFF` to `CASE`, `COUNT_IF` to a filtered `COUNT`);
//! - one LakeSpace implements itself is a LakeSpace UDF of the same name;
//! - a user function the session registered (a SQL UDF or an AI function,
//!   [`super::function_calls`]) is left as written when no canonical
//!   function has its name;
//! - a canonical function not yet available fails with
//!   `LAKESPACE_FEATURE_UNSUPPORTED`, and a name outside the registry fails with
//!   `LAKESPACE_OBJECT_NOT_FOUND` and a `did you mean` hint.

use sqlparser::ast::helpers::attached_token::AttachedToken;
use sqlparser::ast::{
    BinaryOperator, CaseWhen, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgOperator,
    FunctionArgumentClause, FunctionArguments, Ident, ObjectName, ObjectNamePart, OrderByExpr,
    OrderByOptions, OrderBySort, Value, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowSpec, WindowType,
};

use crate::error::{ErrorCode, LakeSpaceError};
use crate::functions::{self as registry, DATE_UNITS};
use crate::parser::INTERNAL_PREFIX;

use super::datetime;
use super::variant::VARIANT_GET;

/// How the planner provides a canonical function.
enum Provision {
    /// DataFusion's function of the same name.
    Same,
    /// DataFusion's function of another name.
    Renamed(&'static str),
    /// Rewritten to another expression by [`lower_call`].
    Lowered,
    /// A LakeSpace UDF registered under the canonical name.
    LakeSpace,
    /// Parsed as an expression form (`CAST`, `CASE`, `SUBSTRING`, ...); never
    /// a function call.
    Syntax,
    /// A table function, planned in `FROM` by the `flatten` module; a call in
    /// an expression is a syntax error.
    Table,
    /// Not available yet.
    Pending,
}

fn provision(canonical: &str) -> Provision {
    use Provision::*;
    if let Some(internal) = super::arrays::internal_name(canonical) {
        return Renamed(internal);
    }
    if let Some(internal) = super::geo::internal_name(canonical) {
        return Renamed(internal);
    }
    match canonical {
        "COALESCE" | "NULLIF" | "GREATEST" | "LEAST" | "LENGTH" | "UPPER" | "LOWER" | "INITCAP"
        | "CONCAT" | "LTRIM" | "RTRIM" | "REPLACE" | "REVERSE" | "REPEAT" | "LPAD" | "RPAD"
        | "LEFT" | "RIGHT" | "SPLIT_PART" | "STARTS_WITH" | "ENDS_WITH" | "CONTAINS"
        | "REGEXP_LIKE" | "REGEXP_REPLACE" | "REGEXP_COUNT" | "ABS" | "ROUND" | "TRUNC"
        | "CEIL" | "FLOOR" | "POWER" | "SQRT" | "EXP" | "LN" | "LOG" | "RANDOM"
        | "CURRENT_DATE" | "CURRENT_TIMESTAMP" | "ARRAY_APPEND" | "ARRAY_CONCAT"
        | "ARRAY_SLICE" | "ARRAY_DISTINCT" | "ARRAY_SORT" | "ARRAY_TO_STRING" | "COUNT" | "SUM"
        | "AVG" | "MIN" | "MAX" | "ARRAY_AGG" | "STDDEV_SAMP" | "STDDEV_POP" | "VAR_SAMP"
        | "VAR_POP" | "MEDIAN" | "PERCENTILE_CONT" | "ANY_VALUE" | "BOOL_AND" | "BOOL_OR"
        | "ROW_NUMBER" | "RANK" | "DENSE_RANK" | "PERCENT_RANK" | "CUME_DIST" | "NTILE" | "LAG"
        | "LEAD" | "FIRST_VALUE" | "LAST_VALUE" | "NTH_VALUE" | "MD5" | "GROUPING" | "ACOS"
        | "ACOSH" | "ASIN" | "ASINH" | "ATAN" | "ATAN2" | "ATANH" | "CBRT" | "COS" | "COSH"
        | "COT" | "DEGREES" | "PI" | "RADIANS" | "SIN" | "SINH" | "TAN" | "TANH" | "CORR"
        | "COVAR_POP" | "COVAR_SAMP" | "REGR_AVGX" | "REGR_AVGY" | "REGR_COUNT"
        | "REGR_INTERCEPT" | "REGR_R2" | "REGR_SLOPE" | "REGR_SXX" | "REGR_SXY" | "REGR_SYY" => {
            Same
        }
        "ARRAY_CONSTRUCT" => Renamed("make_array"),
        "ARRAY_SIZE" => Renamed("cardinality"),
        "ARRAY_SUM" => Renamed("lakespace$array_sum"),
        "ARRAY_CONTAINS" => Renamed("array_has"),
        "DATE_FROM_PARTS" => Renamed("make_date"),
        "APPROX_COUNT_DISTINCT" => Renamed("approx_distinct"),
        "APPROX_PERCENTILE" => Renamed("approx_percentile_cont"),
        "VECTOR_L2_DISTANCE" => Renamed("array_distance"),
        "IFF"
        | "EQUAL_NULL"
        | "MOD"
        | "SIGN"
        | "COUNT_IF"
        | "SHA2"
        | "REGEXP_SUBSTR"
        | "STRUCT_CONSTRUCT"
        | "LISTAGG"
        | "MIN_BY"
        | "MAX_BY"
        | "DATE_TRUNC"
        | "DATE_PART"
        | "GET_PATH"
        | "TO_VARCHAR"
        | "DATE_ADD"
        | "DATE_DIFF"
        | "LAST_DAY"
        | "TIMESTAMP_FROM_PARTS"
        | "CONVERT_TIMEZONE"
        | "TO_DATE"
        | "TO_TIMESTAMP"
        | "TO_TIMESTAMPTZ"
        | "TRY_TO_DATE"
        | "TRY_TO_TIMESTAMP"
        | "TRY_TO_TIMESTAMPTZ"
        | "MASK_SHAPE"
        | "MASK_HASH"
        | "MASK_YEAR"
        | "PERCENTILE_DISC"
        | "OBJECT_AGG"
        | "VECTOR_COSINE_SIMILARITY"
        | "ZEROIFNULL"
        | "NULLIFZERO"
        | "NVL2"
        | "DECODE"
        | "DIV0"
        | "DIV0NULL"
        | "CHARINDEX"
        | "CONCAT_WS"
        | "ADD_MONTHS"
        | "MONTHS_BETWEEN"
        | "TO_NUMBER"
        | "TO_DECIMAL"
        | "TO_NUMERIC"
        | "TRY_TO_NUMBER"
        | "TRY_TO_DECIMAL"
        | "TRY_TO_NUMERIC"
        | "MONTHNAME"
        | "DAYNAME"
        | "NEXT_DAY"
        | "PREVIOUS_DAY"
        | "TIME_FROM_PARTS"
        | "TO_TIME"
        | "TRY_TO_TIME"
        | "CURRENT_TIME"
        | "ASCII"
        | "UNICODE"
        | "CHR"
        | "BIT_LENGTH"
        | "OCTET_LENGTH"
        | "SPACE"
        | "TRANSLATE"
        | "RTRIMMED_LENGTH"
        | "INSERT"
        | "BASE64_ENCODE"
        | "BASE64_DECODE_STRING"
        | "BASE64_DECODE_BINARY"
        | "TRY_BASE64_DECODE_STRING"
        | "TRY_BASE64_DECODE_BINARY"
        | "HEX_ENCODE"
        | "HEX_DECODE_STRING"
        | "HEX_DECODE_BINARY"
        | "TRY_HEX_DECODE_STRING"
        | "TRY_HEX_DECODE_BINARY"
        | "MD5_NUMBER_LOWER64"
        | "MD5_NUMBER_UPPER64"
        | "EDITDISTANCE"
        | "SOUNDEX"
        | "SOUNDEX_P123"
        | "PARSE_URL"
        | "STRTOK_TO_ARRAY"
        | "REGEXP_INSTR"
        | "REGEXP_SUBSTR_ALL"
        | "TO_BINARY"
        | "TRY_TO_BINARY"
        | "TO_DOUBLE"
        | "TRY_TO_DOUBLE"
        | "TO_UUID"
        | "TRY_TO_UUID"
        | "TO_VARIANT"
        | "BOOLAND"
        | "BOOLOR"
        | "BOOLXOR"
        | "BOOLNOT"
        | "REGR_VALX"
        | "REGR_VALY"
        | "SQUARE"
        | "BITAND_AGG"
        | "BITOR_AGG"
        | "BITXOR_AGG"
        | "BOOLXOR_AGG"
        | "CONDITIONAL_CHANGE_EVENT"
        | "CONDITIONAL_TRUE_EVENT"
        | "INTERPOLATE_BFILL"
        | "INTERPOLATE_FFILL"
        | "INTERPOLATE_LINEAR"
        | "RATIO_TO_REPORT"
        | "ARRAY_CONSTRUCT_COMPACT"
        | "SPLIT" => Lowered,
        "PARSE_JSON"
        | "TRY_PARSE_JSON"
        | "TO_JSON"
        | "VARIANT_TYPE"
        | "IS_ARRAY"
        | "IS_OBJECT"
        | "IS_VARIANT_NULL"
        | "IS_BOOLEAN"
        | "IS_INTEGER"
        | "IS_DECIMAL"
        | "IS_DOUBLE"
        | "IS_VARCHAR"
        | "IS_DATE"
        | "IS_TIME"
        | "IS_TIMESTAMP_NTZ"
        | "IS_TIMESTAMP_TZ"
        | "IS_BINARY"
        | "CURRENT_ROLE"
        | "CURRENT_USER"
        | "CURRENT_DATABASE"
        | "CURRENT_SCHEMA"
        | "UUID_RANDOM"
        | "OBJECT_CONSTRUCT"
        | "OBJECT_KEYS"
        | "OBJECT_INSERT"
        | "OBJECT_DELETE"
        | "CURRENT_QUERY_ID"
        | "OBJECT_CONSTRUCT_KEEP_NULL"
        | "TO_BOOLEAN"
        | "TRY_TO_BOOLEAN"
        | "TO_ARRAY"
        | "TO_OBJECT"
        | "GREATEST_IGNORE_NULLS"
        | "LEAST_IGNORE_NULLS"
        | "FACTORIAL"
        | "WIDTH_BUCKET"
        | "BITAND"
        | "BITOR"
        | "BITXOR"
        | "BITNOT"
        | "BITSHIFTLEFT"
        | "BITSHIFTRIGHT"
        | "GETBIT"
        | "UNIFORM"
        | "NORMAL"
        | "ZIPF"
        | "RANDSTR"
        | "MODE"
        | "SKEW"
        | "KURTOSIS"
        | "APPROX_TOP_K"
        | "ARRAY_UNIQUE_AGG"
        | "ARRAY_UNION_AGG"
        | "AS_ARRAY"
        | "AS_OBJECT"
        | "AS_BINARY"
        | "AS_BOOLEAN"
        | "AS_VARCHAR"
        | "AS_DATE"
        | "AS_DECIMAL"
        | "AS_DOUBLE"
        | "AS_INTEGER"
        | "AS_TIME"
        | "AS_TIMESTAMP_NTZ"
        | "AS_TIMESTAMP_TZ"
        | "CHECK_JSON"
        | "GET_IGNORE_CASE"
        | "OBJECT_PICK"
        | "STRIP_NULL_VALUE"
        | "VECTOR_SUM"
        | "VECTOR_MIN"
        | "VECTOR_MAX"
        | "VECTOR_AVG" => LakeSpace,
        "CAST" | "TRY_CAST" | "SUBSTRING" | "TRIM" | "POSITION" => Syntax,
        "FLATTEN" | "SPLIT_TO_TABLE" | "STRTOK_SPLIT_TO_TABLE" => Table,
        _ => Pending,
    }
}

fn err(code: ErrorCode, message: impl Into<String>) -> LakeSpaceError {
    LakeSpaceError::new(code, message)
}

/// The written name of a one-part, unquoted function name.
fn simple_name(f: &Function) -> Option<&str> {
    match f.name.0.as_slice() {
        [ObjectNamePart::Identifier(id)] if id.quote_style.is_none() => Some(&id.value),
        _ => None,
    }
}

fn name(s: &str) -> ObjectName {
    ObjectName(vec![ObjectNamePart::Identifier(Ident::new(s))])
}

fn unnamed(e: Expr) -> FunctionArg {
    FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
}

fn string(s: &str) -> Expr {
    Expr::value(Value::SingleQuotedString(s.to_owned()))
}

/// The plain positional arguments of a call, or an error naming it.
fn positional(f: &Function, canonical: &str) -> Result<Vec<Expr>, LakeSpaceError> {
    let FunctionArguments::List(list) = &f.args else {
        return Ok(vec![]);
    };
    list.args
        .iter()
        .map(|a| match a {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e.clone()),
            _ => Err(err(
                ErrorCode::SyntaxError,
                format!("{} takes positional arguments", canonical.to_lowercase()),
            )),
        })
        .collect()
}

fn arity(args: &[Expr], canonical: &str, allowed: &[usize]) -> Result<(), LakeSpaceError> {
    if allowed.contains(&args.len()) {
        return Ok(());
    }
    let counts: Vec<String> = allowed.iter().map(|n| n.to_string()).collect();
    Err(err(
        ErrorCode::SyntaxError,
        format!(
            "{} takes {} arguments",
            canonical.to_lowercase(),
            counts.join(" or ")
        ),
    ))
}

fn set_args(f: &mut Function, args: Vec<Expr>) {
    match &mut f.args {
        FunctionArguments::List(list) => {
            list.args = args.into_iter().map(unnamed).collect();
        }
        other => {
            *other = FunctionArguments::List(sqlparser::ast::FunctionArgumentList {
                duplicate_treatment: None,
                args: args.into_iter().map(unnamed).collect(),
                clauses: vec![],
            });
        }
    }
}

/// A plain call to a DataFusion or LakeSpace function.
fn call(fname: &str, args: Vec<Expr>) -> Expr {
    let mut f = Function {
        name: name(fname),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::None,
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    };
    set_args(&mut f, args);
    Expr::Function(f)
}

/// The `OVER (...)` of a window-only function: written in place, with an
/// `ORDER BY` when `ordered`, and without a frame.
fn window_spec(f: &Function, canonical: &str, ordered: bool) -> Result<WindowSpec, LakeSpaceError> {
    let lower = canonical.to_lowercase();
    let spec = match &f.over {
        Some(WindowType::WindowSpec(spec)) => spec.clone(),
        Some(WindowType::NamedWindow(_)) => {
            return Err(err(
                ErrorCode::FeatureUnsupported,
                format!("{lower} takes its OVER (...) written in place, not a named window"),
            ));
        }
        None => {
            return Err(err(
                ErrorCode::SyntaxError,
                format!("{lower} is a window function: add OVER (...)"),
            ));
        }
    };
    if ordered && spec.order_by.is_empty() {
        return Err(err(
            ErrorCode::SyntaxError,
            format!("{lower} needs ORDER BY in its OVER (...)"),
        ));
    }
    if spec.window_frame.is_some() {
        return Err(err(
            ErrorCode::FeatureUnsupported,
            format!("{lower} takes no window frame"),
        ));
    }
    Ok(spec)
}

/// `f` called as `fname` on `args`, keeping its OVER, FILTER and DISTINCT.
fn same_call(f: &Function, fname: &str, args: Vec<Expr>) -> Expr {
    let mut g = f.clone();
    g.name = name(fname);
    set_args(&mut g, args);
    Expr::Function(g)
}

/// A window call of `fname` over `spec`.
fn windowed(fname: &str, args: Vec<Expr>, spec: WindowSpec) -> Expr {
    match call(fname, args) {
        Expr::Function(mut g) => {
            g.over = Some(WindowType::WindowSpec(spec));
            Expr::Function(g)
        }
        other => other,
    }
}

/// `CAST(e AS DOUBLE)`.
fn double(e: Expr) -> Expr {
    Expr::Cast {
        kind: sqlparser::ast::CastKind::Cast,
        expr: Box::new(e),
        data_type: sqlparser::ast::DataType::Double(sqlparser::ast::ExactNumberInfo::None),
        format: None,
    }
}

fn number(n: &str) -> Expr {
    Expr::value(Value::Number(n.to_owned(), false))
}

fn nested(e: Expr) -> Expr {
    Expr::Nested(Box::new(e))
}

fn case_when(condition: Expr, result: Expr, otherwise: Option<Expr>) -> Expr {
    Expr::Case {
        case_token: AttachedToken::empty(),
        end_token: AttachedToken::empty(),
        operand: None,
        conditions: vec![CaseWhen { condition, result }],
        else_result: otherwise.map(Box::new),
    }
}

/// The internal `strings` function for a canonical name.
fn strings_fn(canonical: &str) -> Result<&'static str, LakeSpaceError> {
    super::strings::Op::of(canonical)
        .map(super::strings::Op::name)
        .ok_or_else(|| {
            err(
                ErrorCode::Internal,
                format!("no internal function for {canonical}"),
            )
        })
}

/// `args` with the defaults of the optional arguments after the first
/// `required` appended where the call left them out.
fn with_defaults(mut args: Vec<Expr>, defaults: &[Expr], required: usize) -> Vec<Expr> {
    let given = args.len() - required;
    args.extend(defaults[given..].iter().cloned());
    args
}

/// A date unit argument as DataFusion's unit string.
/// An unquoted unit keyword, upper-cased.
fn unit_word(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(id) if id.quote_style.is_none() => Some(id.value.to_ascii_uppercase()),
        _ => None,
    }
}

fn unit_string(e: &Expr, canonical: &str) -> Result<Expr, LakeSpaceError> {
    let unit = match e {
        Expr::Identifier(id) if id.quote_style.is_none() => id.value.to_ascii_uppercase(),
        _ => {
            return Err(err(
                ErrorCode::SyntaxError,
                format!("{} takes a unit keyword first", canonical.to_lowercase()),
            ));
        }
    };
    if !DATE_UNITS.contains(&unit.as_str()) {
        return Err(err(
            ErrorCode::SyntaxError,
            format!("{} is not a date unit", unit.to_lowercase()),
        ));
    }
    if canonical == "DATE_TRUNC" && unit == "NANOSECOND" {
        return Err(err(
            ErrorCode::FeatureUnsupported,
            "date_trunc to nanosecond is not supported yet",
        ));
    }
    Ok(string(&unit.to_lowercase()))
}

/// Parses a `GET_PATH` path literal (`a.b[0]."c d"`) into variant path keys.
fn path_keys(path: &str) -> Result<Vec<Expr>, LakeSpaceError> {
    let bad = || {
        err(
            ErrorCode::SyntaxError,
            "a variant path is keys separated by '.', with [n] for an index",
        )
    };
    let chars: Vec<char> = path.chars().collect();
    let mut keys = Vec::new();
    let mut i = 0;
    let mut expect_key = true;
    while i < chars.len() {
        match chars[i] {
            '.' if !expect_key => {
                expect_key = true;
                i += 1;
            }
            '[' => {
                let end = chars[i..].iter().position(|c| *c == ']').ok_or_else(bad)? + i;
                let inner: String = chars[i + 1..end].iter().collect();
                let inner = inner.trim();
                if let Some(q) = inner.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
                    keys.push(string(q));
                } else {
                    let n: u64 = inner.parse().map_err(|_| bad())?;
                    keys.push(Expr::value(Value::Number(n.to_string(), false)));
                }
                i = end + 1;
                expect_key = false;
            }
            '"' if expect_key => {
                let end = chars[i + 1..]
                    .iter()
                    .position(|c| *c == '"')
                    .ok_or_else(bad)?
                    + i
                    + 1;
                keys.push(string(&chars[i + 1..end].iter().collect::<String>()));
                i = end + 1;
                expect_key = false;
            }
            _ if expect_key => {
                let start = i;
                while i < chars.len() && !matches!(chars[i], '.' | '[') {
                    i += 1;
                }
                let key: String = chars[start..i].iter().collect();
                if key.is_empty() {
                    return Err(bad());
                }
                keys.push(string(&key));
                expect_key = false;
            }
            _ => return Err(bad()),
        }
    }
    if keys.is_empty() || expect_key {
        return Err(bad());
    }
    Ok(keys)
}

/// Checks a call against the registry and rewrites it for DataFusion. A
/// name outside the registry passes as written when it is one of the
/// session's `user_functions` (folded names), or the quoted qualified name
/// of a SQL function the statement resolved.
pub(crate) fn lower_call(
    e: &mut Expr,
    user_functions: &std::collections::BTreeSet<String>,
) -> Result<(), LakeSpaceError> {
    let Expr::Function(f) = e else {
        return Ok(());
    };
    // A SQL function the statement resolved, by its qualified name
    // (sql_functions.rs).
    if let [ObjectNamePart::Identifier(id)] = f.name.0.as_slice()
        && id.quote_style.is_some()
        && id.value.contains('.')
        && user_functions.contains(&id.value)
    {
        return Ok(());
    }
    let Some(written) = simple_name(f).map(str::to_owned) else {
        return Err(err(
            ErrorCode::ObjectNotFound,
            format!("function {} does not exist", f.name),
        ));
    };
    if written.to_lowercase().starts_with(INTERNAL_PREFIX) {
        return Ok(());
    }
    let Some(def) = registry::lookup(&written) else {
        if user_functions.contains(&written.to_lowercase()) {
            return Ok(());
        }
        let mut e = err(
            ErrorCode::ObjectNotFound,
            format!("function {} does not exist", written.to_lowercase()),
        );
        if let Some(c) = super::closest(
            &written,
            registry::FUNCTIONS
                .iter()
                .filter(|f| !matches!(provision(f.name), Provision::Syntax))
                .map(|f| f.name),
        ) {
            e = e.with_hint(format!("did you mean {}?", c.to_lowercase()));
        }
        return Err(e);
    };
    let canonical = def.name;
    match provision(canonical) {
        Provision::Same | Provision::LakeSpace => Ok(()),
        Provision::Renamed(df) => {
            f.name = name(df);
            Ok(())
        }
        Provision::Syntax => Err(err(
            ErrorCode::SyntaxError,
            format!("{} is written as an expression", canonical.to_lowercase()),
        )),
        Provision::Table => Err(err(
            ErrorCode::SyntaxError,
            format!("{} is a table function", canonical.to_lowercase()),
        )
        .with_hint("use , LATERAL FLATTEN(INPUT => ...) or TABLE(FLATTEN(INPUT => ...)) in FROM")),
        Provision::Pending => Err(err(
            ErrorCode::FeatureUnsupported,
            format!("function {} is not available yet", canonical.to_lowercase()),
        )),
        Provision::Lowered => {
            let lowered = lower(f, canonical)?;
            *e = lowered;
            Ok(())
        }
    }
}

/// `condition`, and the call's own `FILTER` if it has one.
fn and_filter(f: &mut Function, condition: Expr) -> Expr {
    match f.filter.take() {
        Some(existing) => Expr::BinaryOp {
            left: Box::new(nested(*existing)),
            op: BinaryOperator::And,
            right: Box::new(nested(condition)),
        },
        None => condition,
    }
}

/// An aggregate call with a filter and an optional ordering.
fn aggregate(fname: &str, args: Vec<Expr>, filter: Expr, order: Vec<OrderByExpr>) -> Expr {
    let mut call = match call(fname, args) {
        Expr::Function(f) => f,
        _ => unreachable!(),
    };
    if !order.is_empty()
        && let FunctionArguments::List(list) = &mut call.args
    {
        list.clauses.push(FunctionArgumentClause::OrderBy(order));
    }
    call.filter = Some(Box::new(filter));
    Expr::Function(call)
}

fn no_window(f: &Function, canonical: &str) -> Result<(), LakeSpaceError> {
    if f.over.is_some() {
        return Err(err(
            ErrorCode::FeatureUnsupported,
            format!(
                "{} is not available as a window function yet",
                canonical.to_lowercase()
            ),
        ));
    }
    Ok(())
}

fn lower(f: &mut Function, canonical: &str) -> Result<Expr, LakeSpaceError> {
    Ok(match canonical {
        "IFF" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[3])?;
            let (c, t, o) = (a.remove(0), a.remove(0), a.remove(0));
            case_when(c, t, Some(o))
        }
        "EQUAL_NULL" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (l, r) = (a.remove(0), a.remove(0));
            Expr::IsNotDistinctFrom(Box::new(l), Box::new(r))
        }
        "MOD" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (l, r) = (a.remove(0), a.remove(0));
            nested(Expr::BinaryOp {
                left: Box::new(nested(l)),
                op: BinaryOperator::Modulo,
                right: Box::new(nested(r)),
            })
        }
        "COUNT_IF" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let one = Expr::value(Value::Number("1".into(), false));
            f.name = name("count");
            set_args(f, vec![case_when(a.remove(0), one, None)]);
            Expr::Function(f.clone())
        }
        "SHA2" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            let bits = match a.get(1) {
                None => "256".to_owned(),
                Some(Expr::Value(v)) => match &v.value {
                    Value::Number(n, _) => n.clone(),
                    _ => String::new(),
                },
                Some(_) => String::new(),
            };
            if !matches!(bits.as_str(), "224" | "256" | "384" | "512") {
                return Err(err(
                    ErrorCode::InvalidProperty,
                    "sha2 takes 224, 256, 384 or 512 bits",
                ));
            }
            let digest = call(&format!("sha{bits}"), vec![a.remove(0)]);
            call("encode", vec![digest, string("hex")])
        }
        "REGEXP_SUBSTR" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (s, p) = (a.remove(0), a.remove(0));
            // The whole match: the pattern wrapped in one capture group.
            let grouped = call("concat", vec![string("("), p, string(")")]);
            call(
                "array_element",
                vec![
                    call("regexp_match", vec![s, grouped]),
                    Expr::value(Value::Number("1".into(), false)),
                ],
            )
        }
        "STRUCT_CONSTRUCT" => {
            let FunctionArguments::List(list) = &f.args else {
                return Err(err(
                    ErrorCode::SyntaxError,
                    "struct_construct takes name => value arguments",
                ));
            };
            let mut args = Vec::new();
            for a in &list.args {
                match a {
                    FunctionArg::Named {
                        name,
                        arg: FunctionArgExpr::Expr(v),
                        operator: FunctionArgOperator::RightArrow,
                    } => {
                        let field = if name.quote_style.is_some() {
                            name.value.clone()
                        } else {
                            name.value.to_lowercase()
                        };
                        args.push(string(&field));
                        args.push(v.clone());
                    }
                    _ => {
                        return Err(err(
                            ErrorCode::SyntaxError,
                            "struct_construct takes name => value arguments",
                        ));
                    }
                }
            }
            if args.is_empty() {
                return Err(err(
                    ErrorCode::SyntaxError,
                    "struct_construct needs at least one field",
                ));
            }
            call("named_struct", args)
        }
        "LISTAGG" => {
            no_window(f, canonical)?;
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            if a.len() == 1 {
                a.push(string(""));
            }
            let order = std::mem::take(&mut f.within_group);
            f.name = name("string_agg");
            set_args(f, a);
            if !order.is_empty()
                && let FunctionArguments::List(list) = &mut f.args
            {
                list.clauses.push(FunctionArgumentClause::OrderBy(order));
            }
            Expr::Function(f.clone())
        }
        "MIN_BY" | "MAX_BY" => {
            no_window(f, canonical)?;
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (value, key) = (a.remove(0), a.remove(0));
            let order = OrderByExpr {
                expr: key.clone(),
                options: OrderByOptions {
                    sort: Some(if canonical == "MIN_BY" {
                        OrderBySort::Asc
                    } else {
                        OrderBySort::Desc
                    }),
                    nulls_first: Some(false),
                },
                with_fill: None,
            };
            // Rows whose key is NULL never win.
            let keyed = Expr::IsNotNull(Box::new(key));
            let filter = match f.filter.take() {
                Some(existing) => Expr::BinaryOp {
                    left: Box::new(nested(*existing)),
                    op: BinaryOperator::And,
                    right: Box::new(keyed),
                },
                None => keyed,
            };
            f.name = name("first_value");
            set_args(f, vec![value]);
            if let FunctionArguments::List(list) = &mut f.args {
                list.clauses
                    .push(FunctionArgumentClause::OrderBy(vec![order]));
            }
            f.filter = Some(Box::new(filter));
            Expr::Function(f.clone())
        }
        // The ceil(p * n)-th value (at least the first) of the non-NULL
        // values in the group's order.
        "PERCENTILE_DISC" => {
            no_window(f, canonical)?;
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let fraction = match &a[0] {
                Expr::Value(v) => match &v.value {
                    Value::Number(n, _) => n.parse::<f64>().ok(),
                    _ => None,
                },
                _ => None,
            };
            if !fraction.is_some_and(|p| (0.0..=1.0).contains(&p)) {
                return Err(err(
                    ErrorCode::InvalidProperty,
                    "percentile_disc takes a literal fraction from 0 to 1",
                ));
            }
            let order = std::mem::take(&mut f.within_group);
            let [key] = order.as_slice() else {
                return Err(err(
                    ErrorCode::SyntaxError,
                    "percentile_disc needs WITHIN GROUP (ORDER BY one expression)",
                ));
            };
            let present = Expr::IsNotNull(Box::new(key.expr.clone()));
            let filter = and_filter(f, present);
            let values = aggregate("array_agg", vec![key.expr.clone()], filter, order.clone());
            let rank = call(
                "ceil",
                vec![Expr::BinaryOp {
                    left: Box::new(Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        expr: Box::new(a[0].clone()),
                        data_type: sqlparser::ast::DataType::Double(
                            sqlparser::ast::ExactNumberInfo::None,
                        ),
                        format: None,
                    }),
                    op: BinaryOperator::Multiply,
                    right: Box::new(call("cardinality", vec![values.clone()])),
                }],
            );
            let index = Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(call(
                    "greatest",
                    vec![rank, Expr::value(Value::Number("1".into(), false))],
                )),
                data_type: sqlparser::ast::DataType::BigInt(None),
                format: None,
            };
            call("array_element", vec![values, index])
        }
        "OBJECT_AGG" => {
            no_window(f, canonical)?;
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (k, v) = (a.remove(0), a.remove(0));
            let both = Expr::BinaryOp {
                left: Box::new(Expr::IsNotNull(Box::new(k.clone()))),
                op: BinaryOperator::And,
                right: Box::new(Expr::IsNotNull(Box::new(v.clone()))),
            };
            let filter = and_filter(f, both);
            // As a VARIANT, so the pair UDF reads every value the same way;
            // the extension type does not survive the struct and the list.
            let v = Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(v),
                data_type: sqlparser::ast::DataType::Custom(
                    name(super::RESOLVED_TYPE),
                    vec!["VARIANT".to_owned()],
                ),
                format: None,
            };
            let pair = call("named_struct", vec![string("k"), k, string("v"), v]);
            let pairs = aggregate("array_agg", vec![pair], filter, vec![]);
            call(super::object::OBJECT_FROM_PAIRS, vec![pairs])
        }
        "DATE_PART"
            if positional(f, canonical)
                .ok()
                .and_then(|a| a.first().and_then(unit_word))
                .is_some_and(|u| crate::functions::date_part_unit(&u).is_some()) =>
        {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let unit = unit_word(&a[0]).unwrap_or_default();
            let t = a.remove(1);
            match unit.as_str() {
                "EPOCH_SECOND" | "EPOCH_MILLISECOND" | "EPOCH_MICROSECOND" | "EPOCH_NANOSECOND" => {
                    call(datetime::EPOCH, vec![string(&unit.to_lowercase()), t])
                }
                // DataFusion's parts with Snowflake's numbering.
                _ => {
                    let part = match unit.as_str() {
                        "DAYOFWEEK" => "dow",
                        "DAYOFWEEKISO" => "isodow",
                        "DAYOFYEAR" => "doy",
                        "WEEKISO" => "isoweek",
                        _ => "isoyear",
                    };
                    call("date_part", vec![string(part), t])
                }
            }
        }
        "DATE_TRUNC" | "DATE_PART" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            a[0] = unit_string(&a[0], canonical)?;
            f.name = name(&canonical.to_lowercase());
            set_args(f, a);
            Expr::Function(f.clone())
        }
        "GET_PATH" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let path = match &a[1] {
                Expr::Value(v) => match &v.value {
                    Value::SingleQuotedString(s) => s.clone(),
                    _ => String::new(),
                },
                _ => {
                    return Err(err(
                        ErrorCode::SyntaxError,
                        "get_path takes a string literal path",
                    ));
                }
            };
            let mut args = vec![a.remove(0)];
            args.extend(path_keys(&path)?);
            call(VARIANT_GET, args)
        }
        "DATE_ADD" | "DATE_DIFF" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[3])?;
            a[0] = unit_string(&a[0], canonical)?;
            let internal = if canonical == "DATE_ADD" {
                datetime::DATE_ADD
            } else {
                datetime::DATE_DIFF
            };
            call(internal, a)
        }
        "LAST_DAY" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            let unit = if a.len() == 2 {
                let u = unit_string(&a.remove(1), canonical)?;
                let ok = matches!(&u, Expr::Value(v) if matches!(&v.value,
                    Value::SingleQuotedString(s) if datetime::LAST_DAY_UNITS
                        .iter()
                        .any(|l| l.eq_ignore_ascii_case(s))));
                if !ok {
                    return Err(err(
                        ErrorCode::SyntaxError,
                        "last_day takes YEAR, QUARTER, MONTH or WEEK",
                    ));
                }
                u
            } else {
                string("month")
            };
            call(datetime::LAST_DAY, vec![unit, a.remove(0)])
        }
        "TIMESTAMP_FROM_PARTS" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[6, 7])?;
            call(datetime::TIMESTAMP_FROM_PARTS, a)
        }
        "CONVERT_TIMEZONE" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            call(datetime::CONVERT_TIMEZONE, a)
        }
        "TO_DATE" | "TO_TIMESTAMP" | "TO_TIMESTAMPTZ" | "TRY_TO_DATE" | "TRY_TO_TIMESTAMP"
        | "TRY_TO_TIMESTAMPTZ" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            call(datetime::parse_function(canonical).unwrap_or_default(), a)
        }
        "MASK_SHAPE" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call(datetime::MASK_SHAPE, a)
        }
        "MASK_HASH" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let text = Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(a.into_iter().next().unwrap_or(Expr::value(Value::Null))),
                data_type: sqlparser::ast::DataType::Varchar(None),
                format: None,
            };
            call("encode", vec![call("sha256", vec![text]), string("hex")])
        }
        "MASK_YEAR" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call(datetime::MASK_YEAR, a)
        }
        // DataFusion has the cosine distance; the similarity is one minus it.
        "VECTOR_COSINE_SIMILARITY" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            nested(Expr::BinaryOp {
                left: Box::new(Expr::value(Value::Number("1".into(), false))),
                op: BinaryOperator::Minus,
                right: Box::new(call("cosine_distance", a)),
            })
        }
        // DataFusion's signum is a float; SIGN is -1, 0 or 1 as an INT.
        "SIGN" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(call("signum", a)),
                data_type: sqlparser::ast::DataType::Int(None),
                format: None,
            }
        }
        "TO_VARCHAR" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            if a.len() == 2 {
                f.name = name("to_char");
                set_args(f, a);
                Expr::Function(f.clone())
            } else {
                Expr::Cast {
                    kind: sqlparser::ast::CastKind::Cast,
                    expr: Box::new(a.remove(0)),
                    data_type: sqlparser::ast::DataType::Varchar(None),
                    format: None,
                }
            }
        }
        "ZEROIFNULL" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call("coalesce", vec![a[0].clone(), number("0")])
        }
        "NULLIFZERO" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call("nullif", vec![a[0].clone(), number("0")])
        }
        // NVL2(e, a, b): a when e is not NULL, else b.
        "NVL2" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[3])?;
            let (e, then, otherwise) = (a.remove(0), a.remove(0), a.remove(0));
            case_when(Expr::IsNotNull(Box::new(e)), then, Some(otherwise))
        }
        // DECODE(e, s1, r1, ... [, default]): a NULL search value matches a
        // NULL `e`, unlike CASE.
        "DECODE" => {
            let mut a = positional(f, canonical)?;
            if a.len() < 3 {
                return Err(err(
                    ErrorCode::SyntaxError,
                    "decode takes an expression and at least one search and result pair",
                ));
            }
            let subject = a.remove(0);
            let otherwise = (a.len() % 2 == 1).then(|| a.pop()).flatten();
            let mut conditions = Vec::new();
            while !a.is_empty() {
                let (search, result) = (a.remove(0), a.remove(0));
                conditions.push(CaseWhen {
                    condition: Expr::IsNotDistinctFrom(
                        Box::new(nested(subject.clone())),
                        Box::new(nested(search)),
                    ),
                    result,
                });
            }
            Expr::Case {
                case_token: AttachedToken::empty(),
                end_token: AttachedToken::empty(),
                operand: None,
                conditions,
                else_result: otherwise.map(Box::new),
            }
        }
        // DIV0(n, d): 0 when d is 0. DIV0NULL also when d is NULL.
        "DIV0" | "DIV0NULL" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (n, d) = (a.remove(0), a.remove(0));
            let mut zero = Expr::BinaryOp {
                left: Box::new(nested(d.clone())),
                op: BinaryOperator::Eq,
                right: Box::new(number("0")),
            };
            if canonical == "DIV0NULL" {
                zero = Expr::BinaryOp {
                    left: Box::new(zero),
                    op: BinaryOperator::Or,
                    right: Box::new(Expr::IsNull(Box::new(nested(d.clone())))),
                };
            }
            let quotient = nested(Expr::BinaryOp {
                left: Box::new(nested(n)),
                op: BinaryOperator::Divide,
                right: Box::new(nested(d)),
            });
            case_when(zero, number("0"), Some(quotient))
        }
        // CHARINDEX(sub, s [, start]): the 1-based position of sub in s from
        // start, 0 when absent.
        "CHARINDEX" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2, 3])?;
            let (sub, s) = (a.remove(0), a.remove(0));
            match a.pop() {
                None => call("strpos", vec![s, sub]),
                Some(start) => {
                    let start = call("greatest", vec![start, number("1")]);
                    let found = call("strpos", vec![call("substr", vec![s, start.clone()]), sub]);
                    let shifted = nested(Expr::BinaryOp {
                        left: Box::new(Expr::BinaryOp {
                            left: Box::new(found.clone()),
                            op: BinaryOperator::Plus,
                            right: Box::new(start),
                        }),
                        op: BinaryOperator::Minus,
                        right: Box::new(number("1")),
                    });
                    case_when(
                        Expr::BinaryOp {
                            left: Box::new(found),
                            op: BinaryOperator::Eq,
                            right: Box::new(number("0")),
                        },
                        number("0"),
                        Some(shifted),
                    )
                }
            }
        }
        // CONCAT_WS(sep, a, ...): NULL when any argument is NULL.
        "CONCAT_WS" => {
            let a = positional(f, canonical)?;
            if a.len() < 2 {
                return Err(err(
                    ErrorCode::SyntaxError,
                    "concat_ws takes a separator and at least one value",
                ));
            }
            let any_null = a
                .iter()
                .map(|x| Expr::IsNull(Box::new(nested(x.clone()))))
                .reduce(|l, r| Expr::BinaryOp {
                    left: Box::new(l),
                    op: BinaryOperator::Or,
                    right: Box::new(r),
                })
                .unwrap_or(Expr::value(Value::Boolean(false)));
            let text: Vec<Expr> = a
                .into_iter()
                .map(|x| Expr::Cast {
                    kind: sqlparser::ast::CastKind::Cast,
                    expr: Box::new(x),
                    data_type: sqlparser::ast::DataType::Varchar(None),
                    format: None,
                })
                .collect();
            case_when(
                any_null,
                Expr::value(Value::Null),
                Some(call("concat_ws", text)),
            )
        }
        "ADD_MONTHS" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (t, n) = (a.remove(0), a.remove(0));
            call(datetime::ADD_MONTHS, vec![n, t])
        }
        "MONTHS_BETWEEN" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            call(datetime::MONTHS_BETWEEN, a)
        }
        // TO_NUMBER(x [, p [, s]]): a cast to DECIMAL(p, s), (38, 0) by default.
        // Snowflake's three-letter English names: 'Mar', 'Tue'.
        "MONTHNAME" | "DAYNAME" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let format = if canonical == "MONTHNAME" { "%b" } else { "%a" };
            call("to_char", vec![a.remove(0), string(format)])
        }
        "NEXT_DAY" | "PREVIOUS_DAY" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let internal = if canonical == "NEXT_DAY" {
                datetime::NEXT_DAY
            } else {
                datetime::PREVIOUS_DAY
            };
            call(internal, a)
        }
        "TIME_FROM_PARTS" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[3, 4])?;
            call(datetime::TIME_FROM_PARTS, a)
        }
        // Without a format, a cast: text, a TIMESTAMP's or a TIMESTAMPTZ's
        // time of day (in the session zone).
        "TO_TIME" | "TRY_TO_TIME" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            if a.len() == 2 {
                call(datetime::parse_function(canonical).unwrap_or_default(), a)
            } else {
                Expr::Cast {
                    kind: if canonical == "TRY_TO_TIME" {
                        sqlparser::ast::CastKind::TryCast
                    } else {
                        sqlparser::ast::CastKind::Cast
                    },
                    expr: Box::new(a.remove(0)),
                    data_type: sqlparser::ast::DataType::Time(
                        None,
                        sqlparser::ast::TimezoneInfo::None,
                    ),
                    format: None,
                }
            }
        }
        // The statement's CURRENT_TIMESTAMP as a time of day in the session
        // zone, so every row and worker sees one value (NSQL-FN-005).
        // Snowflake string, binary and regular-expression functions
        // (batch 2): DataFusion's where it has Snowflake's meaning, else the
        // `strings` module with every optional argument filled in.
        "ASCII" | "UNICODE" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call("ascii", a)
        }
        "SPACE" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call("repeat", vec![string(" "), a.remove(0)])
        }
        // Trailing blanks only, as RTRIM without characters.
        "RTRIMMED_LENGTH" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            call("length", vec![call("rtrim", a)])
        }
        // INSERT(base, pos, len, insert): DataFusion's OVERLAY, NULL when any
        // argument is.
        "INSERT" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[4])?;
            let (base, pos, len, insert) = (a.remove(0), a.remove(0), a.remove(0), a.remove(0));
            call("overlay", vec![base, insert, pos, len])
        }
        // A negative bound counts as 0 (GREATEST and LEAST are NULL-strict).
        "EDITDISTANCE" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2, 3])?;
            let bound = if a.len() == 3 { a.pop() } else { None };
            let distance = call("levenshtein", a);
            match bound {
                None => distance,
                Some(max) => call(
                    "least",
                    vec![distance, call("greatest", vec![max, number("0")])],
                ),
            }
        }
        "MD5_NUMBER_LOWER64" | "MD5_NUMBER_UPPER64" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let digest = call("digest", vec![a.remove(0), string("md5")]);
            call(strings_fn(canonical)?, vec![digest])
        }
        "PARSE_URL" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            let a = with_defaults(a, &[number("0")], 1);
            call("parse_json", vec![call(strings_fn(canonical)?, a)])
        }
        "CHR"
        | "BIT_LENGTH"
        | "OCTET_LENGTH"
        | "SOUNDEX"
        | "SOUNDEX_P123"
        | "HEX_DECODE_STRING"
        | "HEX_DECODE_BINARY"
        | "TRY_HEX_DECODE_STRING"
        | "TRY_HEX_DECODE_BINARY"
        | "TRANSLATE" => {
            let a = positional(f, canonical)?;
            arity(
                &a,
                canonical,
                &[if canonical == "TRANSLATE" { 3 } else { 1 }],
            )?;
            call(strings_fn(canonical)?, a)
        }
        "BASE64_ENCODE"
        | "BASE64_DECODE_STRING"
        | "BASE64_DECODE_BINARY"
        | "TRY_BASE64_DECODE_STRING"
        | "TRY_BASE64_DECODE_BINARY"
        | "HEX_ENCODE"
        | "STRTOK_TO_ARRAY"
        | "REGEXP_INSTR"
        | "REGEXP_SUBSTR_ALL" => {
            let a = positional(f, canonical)?;
            // The defaults of the optional arguments, and the arguments
            // always required.
            let (defaults, required) = match canonical {
                "BASE64_ENCODE" => (vec![number("0"), string("")], 1),
                "HEX_ENCODE" => (vec![number("1")], 1),
                "STRTOK_TO_ARRAY" => (vec![string(" ")], 1),
                "REGEXP_INSTR" => (
                    vec![
                        number("1"),
                        number("1"),
                        number("0"),
                        string("c"),
                        number("0"),
                    ],
                    2,
                ),
                "REGEXP_SUBSTR_ALL" => {
                    (vec![number("1"), number("1"), string("c"), number("0")], 2)
                }
                _ => (vec![string("")], 1),
            };
            let allowed: Vec<usize> = (required..=required + defaults.len()).collect();
            arity(&a, canonical, &allowed)?;
            let a = with_defaults(a, &defaults, required);
            call(strings_fn(canonical)?, a)
        }
        // Snowflake's boolean logic on numbers: a number is true when it
        // rounds to anything but 0, with SQL's three-valued AND, OR and NOT.
        "BOOLAND" | "BOOLOR" | "BOOLXOR" | "BOOLNOT" => {
            let a = positional(f, canonical)?;
            arity(
                &a,
                canonical,
                if canonical == "BOOLNOT" { &[1] } else { &[2] },
            )?;
            let truth = |e: Expr, op: BinaryOperator| Expr::BinaryOp {
                left: Box::new(call("round", vec![e])),
                op,
                right: Box::new(number("0")),
            };
            let mut a = a.into_iter();
            let first = a.next().unwrap_or(Expr::value(Value::Null));
            if canonical == "BOOLNOT" {
                nested(truth(first, BinaryOperator::Eq))
            } else {
                let second = a.next().unwrap_or(Expr::value(Value::Null));
                nested(Expr::BinaryOp {
                    left: Box::new(nested(truth(first, BinaryOperator::NotEq))),
                    op: match canonical {
                        "BOOLAND" => BinaryOperator::And,
                        "BOOLOR" => BinaryOperator::Or,
                        _ => BinaryOperator::NotEq,
                    },
                    right: Box::new(nested(truth(second, BinaryOperator::NotEq))),
                })
            }
        }
        // REGR_VALX(y, x) is x as a DOUBLE, NULL when either is NULL;
        // REGR_VALY(y, x) is y.
        "REGR_VALX" | "REGR_VALY" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (y, x) = (a.remove(0), a.remove(0));
            let (other, value) = if canonical == "REGR_VALX" {
                (y, x)
            } else {
                (x, y)
            };
            case_when(
                Expr::IsNull(Box::new(nested(other))),
                Expr::value(Value::Null),
                Some(double(value)),
            )
        }
        "SQUARE" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let x = double(a.remove(0));
            nested(Expr::BinaryOp {
                left: Box::new(x.clone()),
                op: BinaryOperator::Multiply,
                right: Box::new(x),
            })
        }
        // Snowflake's SPLIT: an empty string is one empty part, and a NULL
        // delimiter gives NULL (DataFusion's string_to_array returns no
        // parts and splits into characters).
        "SPLIT" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[2])?;
            let (text, delimiter) = (a.remove(0), a.remove(0));
            let empty = Expr::BinaryOp {
                left: Box::new(text.clone()),
                op: BinaryOperator::Eq,
                right: Box::new(string("")),
            };
            case_when(
                Expr::IsNull(Box::new(delimiter.clone())),
                Expr::value(Value::Null),
                Some(case_when(
                    empty,
                    call("make_array", vec![string("")]),
                    Some(call("string_to_array", vec![text, delimiter])),
                )),
            )
        }
        // The array of the arguments that are not NULL.
        "ARRAY_CONSTRUCT_COMPACT" => {
            let a = positional(f, canonical)?;
            call("lakespace$array_compact", vec![call("make_array", a)])
        }
        // The bit aggregates take integers, rounding other numbers.
        "BITAND_AGG" | "BITOR_AGG" | "BITXOR_AGG" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let integer = Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(call("round", vec![a.remove(0)])),
                data_type: sqlparser::ast::DataType::BigInt(None),
                format: None,
            };
            let fname = match canonical {
                "BITAND_AGG" => "bit_and",
                "BITOR_AGG" => "bit_or",
                _ => "bit_xor",
            };
            same_call(f, fname, vec![integer])
        }
        // TRUE when exactly one value is true, NULL when every value is NULL.
        "BOOLXOR_AGG" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let x = a.remove(0);
            let trues = same_call(
                f,
                "count",
                vec![case_when(
                    call("to_boolean", vec![x.clone()]),
                    number("1"),
                    None,
                )],
            );
            let values = same_call(f, "count", vec![x]);
            case_when(
                Expr::BinaryOp {
                    left: Box::new(values),
                    op: BinaryOperator::Eq,
                    right: Box::new(number("0")),
                },
                Expr::value(Value::Null),
                Some(nested(Expr::BinaryOp {
                    left: Box::new(trues),
                    op: BinaryOperator::Eq,
                    right: Box::new(number("1")),
                })),
            )
        }
        // A running count of true rows, the current row included.
        "CONDITIONAL_TRUE_EVENT" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let mut spec = window_spec(f, canonical, true)?;
            spec.window_frame = Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start_bound: WindowFrameBound::Preceding(None),
                end_bound: Some(WindowFrameBound::CurrentRow),
            });
            let flag = case_when(
                call("to_boolean", vec![a.remove(0)]),
                number("1"),
                Some(number("0")),
            );
            windowed("sum", vec![flag], spec)
        }
        "CONDITIONAL_CHANGE_EVENT" | "INTERPOLATE_FFILL" | "INTERPOLATE_BFILL" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            window_spec(f, canonical, true)?;
            f.name = name(&canonical.to_lowercase());
            Expr::Function(f.clone())
        }
        // The ORDER BY key is the second argument.
        "INTERPOLATE_LINEAR" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let spec = window_spec(f, canonical, true)?;
            if spec.order_by.len() != 1 {
                return Err(err(
                    ErrorCode::SyntaxError,
                    "interpolate_linear takes exactly one ORDER BY expression",
                ));
            }
            a.push(spec.order_by[0].expr.clone());
            f.name = name("interpolate_linear");
            set_args(f, a);
            Expr::Function(f.clone())
        }
        // x / SUM(x) over the partition; NULL when the sum is 0.
        "RATIO_TO_REPORT" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1])?;
            let mut spec = window_spec(f, canonical, false)?;
            spec.order_by.clear();
            let x = a.remove(0);
            let total = windowed("sum", vec![x.clone()], spec);
            nested(Expr::BinaryOp {
                left: Box::new(nested(x)),
                op: BinaryOperator::Divide,
                right: Box::new(call("nullif", vec![total, number("0")])),
            })
        }
        // Casts: TO_VARIANT, TO_UUID and TO_DOUBLE (without a format).
        "TO_VARIANT" | "TO_UUID" | "TRY_TO_UUID" | "TO_DOUBLE" | "TRY_TO_DOUBLE" => {
            let mut a = positional(f, canonical)?;
            let doubles = canonical.ends_with("DOUBLE");
            let allowed: &[usize] = if doubles { &[1, 2] } else { &[1] };
            arity(&a, canonical, allowed)?;
            if a.len() == 2 {
                let lower = canonical.to_lowercase();
                return Err(err(
                    ErrorCode::FeatureUnsupported,
                    format!("{lower} with a format is not supported yet"),
                )
                .with_hint(format!("write {lower}(x) for decimal or scientific text")));
            }
            let data_type = match canonical {
                "TO_VARIANT" => sqlparser::ast::DataType::Custom(
                    ObjectName::from(vec![Ident::new("VARIANT")]),
                    vec![],
                ),
                "TO_UUID" | "TRY_TO_UUID" => sqlparser::ast::DataType::Uuid,
                _ => sqlparser::ast::DataType::Double(sqlparser::ast::ExactNumberInfo::None),
            };
            Expr::Cast {
                kind: if canonical.starts_with("TRY_") {
                    sqlparser::ast::CastKind::TryCast
                } else {
                    sqlparser::ast::CastKind::Cast
                },
                expr: Box::new(a.remove(0)),
                data_type,
                format: None,
            }
        }
        // TO_BINARY(text [, 'HEX' | 'BASE64' | 'UTF-8']): HEX by default. The
        // TRY_ form returns NULL for an unknown format, as Snowflake does.
        "TO_BINARY" | "TRY_TO_BINARY" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2])?;
            let safe = canonical == "TRY_TO_BINARY";
            let lower = canonical.to_lowercase();
            let format = match a.get(1) {
                None => "HEX".to_string(),
                Some(Expr::Value(v)) => match &v.value {
                    Value::SingleQuotedString(s) => s.to_ascii_uppercase(),
                    _ => String::new(),
                },
                Some(_) => {
                    return Err(err(
                        ErrorCode::SyntaxError,
                        format!("{lower} takes its format as a string literal"),
                    ));
                }
            };
            let text = a.remove(0);
            let binary = sqlparser::ast::DataType::Binary(None);
            match (format.as_str(), safe) {
                ("HEX", _) => call(
                    strings_fn(if safe {
                        "TRY_HEX_DECODE_BINARY"
                    } else {
                        "HEX_DECODE_BINARY"
                    })?,
                    vec![text],
                ),
                ("BASE64", _) => call(
                    strings_fn(if safe {
                        "TRY_BASE64_DECODE_BINARY"
                    } else {
                        "BASE64_DECODE_BINARY"
                    })?,
                    vec![text, string("")],
                ),
                ("UTF-8" | "UTF8", _) => Expr::Cast {
                    kind: sqlparser::ast::CastKind::Cast,
                    expr: Box::new(Expr::Cast {
                        kind: sqlparser::ast::CastKind::Cast,
                        expr: Box::new(text),
                        data_type: sqlparser::ast::DataType::Varchar(None),
                        format: None,
                    }),
                    data_type: binary,
                    format: None,
                },
                (_, true) => Expr::Cast {
                    kind: sqlparser::ast::CastKind::Cast,
                    expr: Box::new(Expr::value(Value::Null)),
                    data_type: binary,
                    format: None,
                },
                (_, false) => {
                    return Err(err(
                        ErrorCode::SyntaxError,
                        format!("{lower} takes the format 'HEX', 'BASE64' or 'UTF-8'"),
                    ));
                }
            }
        }
        "CURRENT_TIME" => {
            let a = positional(f, canonical)?;
            arity(&a, canonical, &[0])?;
            let mut now = f.clone();
            now.name = name("current_timestamp");
            Expr::Cast {
                kind: sqlparser::ast::CastKind::Cast,
                expr: Box::new(Expr::Function(now)),
                data_type: sqlparser::ast::DataType::Time(None, sqlparser::ast::TimezoneInfo::None),
                format: None,
            }
        }
        "TO_NUMBER" | "TO_DECIMAL" | "TO_NUMERIC" | "TRY_TO_NUMBER" | "TRY_TO_DECIMAL"
        | "TRY_TO_NUMERIC" => {
            let mut a = positional(f, canonical)?;
            arity(&a, canonical, &[1, 2, 3])?;
            let lower = canonical.to_lowercase();
            let literal = |e: &Expr| -> Result<u64, LakeSpaceError> {
                match e {
                    Expr::Value(v) => match &v.value {
                        Value::Number(n, _) => n.parse::<u64>().ok(),
                        _ => None,
                    },
                    _ => None,
                }
                .ok_or_else(|| {
                    let format = matches!(e, Expr::Value(v)
                        if matches!(v.value, Value::SingleQuotedString(_)));
                    if format {
                        err(
                            ErrorCode::FeatureUnsupported,
                            format!("{lower} with a format is not supported yet"),
                        )
                        .with_hint(format!("write {lower}(x, precision, scale)"))
                    } else {
                        err(
                            ErrorCode::SyntaxError,
                            format!("{lower} takes integer literals for precision and scale"),
                        )
                    }
                })
            };
            let precision = a.get(1).map(&literal).transpose()?.unwrap_or(38);
            let scale = a.get(2).map(&literal).transpose()?.unwrap_or(0);
            if !(1..=38).contains(&precision) || scale > precision {
                return Err(err(
                    ErrorCode::InvalidProperty,
                    format!("{lower} takes a precision from 1 to 38 and a scale up to it"),
                ));
            }
            Expr::Cast {
                kind: if canonical.starts_with("TRY_") {
                    sqlparser::ast::CastKind::TryCast
                } else {
                    sqlparser::ast::CastKind::Cast
                },
                expr: Box::new(a.remove(0)),
                data_type: sqlparser::ast::DataType::Decimal(
                    sqlparser::ast::ExactNumberInfo::PrecisionAndScale(precision, scale as i64),
                ),
                format: None,
            }
        }
        other => {
            return Err(err(
                ErrorCode::FeatureUnsupported,
                format!("function {} is not available yet", other.to_lowercase()),
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{Provision, path_keys, provision};

    /// Every §4 function is planned: none is pending (NSQL-FN-001 checks
    /// that each resolves in a session).
    #[test]
    fn pending_canonical_functions() {
        let pending: Vec<_> = crate::functions::FUNCTIONS
            .iter()
            .map(|f| f.name)
            .filter(|n| matches!(provision(n), Provision::Pending))
            .collect();
        assert!(pending.is_empty(), "{pending:?}");
    }

    #[test]
    fn get_path_literals_parse_to_keys() {
        let k = |p: &str| {
            path_keys(p)
                .map(|v| {
                    v.iter()
                        .map(|e| e.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .map_err(|e| e.message)
        };
        assert_eq!(k("a.b[0]").unwrap(), "'a','b',0");
        assert_eq!(k("\"first name\".x").unwrap(), "'first name','x'");
        assert_eq!(k("a['k']").unwrap(), "'a','k'");
        assert!(k("").is_err());
        assert!(k("a.").is_err());
        assert!(k("a[x]").is_err());
    }
}

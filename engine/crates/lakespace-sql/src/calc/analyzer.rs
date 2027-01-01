//! Type and level checking for calculation formulas.
//!
//! Every expression has a data type (number, string, date, datetime,
//! boolean) and an evaluation level: `const` (a literal), `row` (per source
//! row: fields, row functions and level-of-detail values joined back to each
//! row), `aggregate` (per mark) or `table` (over the marks after
//! aggregation). Row and aggregate values cannot be mixed, table
//! calculations take aggregated arguments and level-of-detail bodies must be
//! aggregates: the rules that make a view compile to one well-formed query.

use std::collections::{BTreeSet, HashMap};

use super::CalcError;
use super::functions::{FunctionSpec, function};
use super::syntax::{Expr, Node, parse};
use crate::semantic_compile::plan::repr;

pub const RESERVED_PREFIX: &str = "__lakespace_";

/// An internal function: `COUNT(*)`, the record-count measure.
pub const COUNT_ROWS: &str = "__COUNT_ROWS";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Typed {
    pub data_type: String,
    pub level: String,
}

fn typed(data_type: &str, level: &str) -> Typed {
    Typed {
        data_type: data_type.to_owned(),
        level: level.to_owned(),
    }
}

/// One checked calculated field.
#[derive(Clone, Debug)]
pub struct CalcInfo {
    pub name: String,
    pub formula: String,
    pub node: Node,
    pub expanded: Node,
    pub data_type: String,
    pub level: String,
    pub references: Vec<String>,
}

impl CalcInfo {
    pub fn role(&self) -> &'static str {
        if self.level == "aggregate" || self.level == "table" || self.data_type == "number" {
            "measure"
        } else {
            "dimension"
        }
    }
}

fn combine(levels: &[String], node: &Node) -> Result<String, CalcError> {
    let present: BTreeSet<&str> = levels
        .iter()
        .map(String::as_str)
        .filter(|l| *l != "const")
        .collect();
    if present.is_empty() {
        return Ok("const".into());
    }
    if present.contains("row") && (present.contains("aggregate") || present.contains("table")) {
        return Err(CalcError::at(
            "Cannot mix aggregate and non-aggregate values here. Aggregate the field (for \
             example SUM([Sales])) or wrap the aggregate in a level of detail expression.",
            node.start,
            node.end,
        ));
    }
    Ok(if present.contains("table") {
        "table"
    } else if present.contains("aggregate") {
        "aggregate"
    } else {
        "row"
    }
    .into())
}

fn loose(t: &str) -> bool {
    t == "unknown" || t == "null"
}

fn accepts(expected: &str, actual: &str) -> bool {
    if loose(actual) || expected == "any" {
        return true;
    }
    if expected == "date" {
        return matches!(actual, "date" | "datetime" | "string");
    }
    expected == actual
}

fn comparable(left: &str, right: &str) -> bool {
    if loose(left) || loose(right) || left == right {
        return true;
    }
    let temporal = |t: &str| matches!(t, "date" | "datetime" | "string");
    temporal(left) && temporal(right)
}

fn unify(types: &[String], node: &Node, what: &str) -> Result<String, CalcError> {
    let known: Vec<&String> = types.iter().filter(|t| !loose(t)).collect();
    let Some(first) = known.first() else {
        return Ok(if types.iter().any(|t| t == "unknown") {
            "unknown"
        } else {
            "null"
        }
        .into());
    };
    let mut first = (*first).clone();
    for other in &known[1..] {
        if **other == first {
            continue;
        }
        let pair = [first.as_str(), other.as_str()];
        if pair.iter().all(|t| matches!(*t, "date" | "datetime")) {
            first = "datetime".into();
            continue;
        }
        return Err(CalcError::at(
            format!("{what} must all return the same type ({first} and {other})."),
            node.start,
            node.end,
        ));
    }
    Ok(first)
}

pub fn type_name(data_type: &str) -> &str {
    match data_type {
        "number" => "a number",
        "string" => "text",
        "boolean" => "true/false",
        "date" => "a date",
        other => other,
    }
}

/// Resolves `[Field]` references to columns, calculated fields or constants.
pub struct Resolver {
    pub columns: Vec<(String, String)>,
    pub formulas: Vec<(String, String)>,
    /// Named values that are the same on every row, such as a dashboard's
    /// what-if parameters.
    pub constants: Vec<(String, String)>,
    done: HashMap<String, CalcInfo>,
    stack: Vec<String>,
    lower: HashMap<String, String>,
}

fn get<'a>(pairs: &'a [(String, String)], name: &str) -> Option<&'a String> {
    pairs.iter().find(|(k, _)| k == name).map(|(_, v)| v)
}

impl Resolver {
    pub fn new(
        columns: Vec<(String, String)>,
        formulas: Vec<(String, String)>,
        constants: Vec<(String, String)>,
    ) -> Self {
        let mut lower = HashMap::new();
        for (name, _) in columns.iter().chain(&formulas).chain(&constants) {
            lower.insert(name.to_lowercase(), name.clone());
        }
        Resolver {
            columns,
            formulas,
            constants,
            done: HashMap::new(),
            stack: vec![],
            lower,
        }
    }

    pub fn is_column(&self, name: &str) -> bool {
        get(&self.columns, name).is_some()
    }

    pub fn is_formula(&self, name: &str) -> bool {
        get(&self.formulas, name).is_some()
    }

    pub fn is_constant(&self, name: &str) -> bool {
        get(&self.constants, name).is_some()
    }

    pub fn canonical(&self, name: &str) -> Option<String> {
        if self.is_column(name) || self.is_formula(name) || self.is_constant(name) {
            return Some(name.to_owned());
        }
        self.lower.get(&name.to_lowercase()).cloned()
    }

    pub fn calc(&mut self, name: &str) -> Result<CalcInfo, CalcError> {
        if let Some(info) = self.done.get(name) {
            return Ok(info.clone());
        }
        if let Some(at) = self.stack.iter().position(|n| n == name) {
            let cycle: Vec<&str> = self.stack[at..]
                .iter()
                .map(String::as_str)
                .chain([name])
                .collect();
            return Err(CalcError::new(format!(
                "Calculated fields reference each other in a cycle: {}.",
                cycle.join(" → ")
            )));
        }
        self.stack.push(name.to_owned());
        let result = self.calc_inner(name);
        self.stack.pop();
        let info = result?;
        self.done.insert(name.to_owned(), info.clone());
        Ok(info)
    }

    fn calc_inner(&mut self, name: &str) -> Result<CalcInfo, CalcError> {
        let formula = get(&self.formulas, name).cloned().unwrap_or_default();
        let node = parse(&formula)?;
        let mut checker = Checker::new(self);
        let t = checker.check(&node)?;
        let mut references: Vec<String> = checker.references.into_iter().collect();
        references.sort();
        let expanded = self.expand(&node)?;
        Ok(CalcInfo {
            name: name.to_owned(),
            formula,
            node,
            expanded,
            data_type: if t.data_type == "null" {
                "number".into()
            } else {
                t.data_type
            },
            level: if t.level == "const" {
                "row".into()
            } else {
                t.level
            },
            references,
        })
    }

    /// Inline calculated-field references; columns stay field references.
    pub fn expand(&mut self, node: &Node) -> Result<Node, CalcError> {
        if let Expr::Field(name) = node.expr.as_ref() {
            let canonical = self.canonical(name);
            if let Some(found) = canonical.as_deref().filter(|f| self.is_formula(f)) {
                return Ok(self.calc(found)?.expanded);
            }
            return Ok(Node::new(
                Expr::Field(canonical.unwrap_or_else(|| name.clone())),
                node.start,
                node.end,
            ));
        }
        let kids = node
            .children()
            .into_iter()
            .map(|child| self.expand(child))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(node.rebuild(kids))
    }
}

pub struct Checker<'a> {
    resolver: &'a mut Resolver,
    pub references: BTreeSet<String>,
    in_fixed: usize,
    pub types: HashMap<Node, Typed>,
}

impl<'a> Checker<'a> {
    pub fn new(resolver: &'a mut Resolver) -> Self {
        Checker {
            resolver,
            references: BTreeSet::new(),
            in_fixed: 0,
            types: HashMap::new(),
        }
    }

    pub fn check(&mut self, node: &Node) -> Result<Typed, CalcError> {
        let result = match node.expr.as_ref() {
            Expr::Literal { kind, .. } => typed(kind, "const"),
            Expr::Field(name) => self.field(node, name)?,
            Expr::Unary { op, operand } => self.unary(node, op, operand)?,
            Expr::Binary { op, left, right } => self.binary(node, op, left, right)?,
            Expr::InList { subject, options } => self.in_list(node, subject, options)?,
            Expr::If {
                branches,
                otherwise,
            } => self.if_block(node, branches, otherwise)?,
            Expr::Case {
                subject,
                whens,
                otherwise,
            } => self.case_block(node, subject, whens, otherwise)?,
            Expr::Lod { kind, dims, body } => self.lod(node, kind, dims, body)?,
            Expr::Call { name, args } => self.call(node, name, args)?,
        };
        self.types.insert(node.clone(), result.clone());
        Ok(result)
    }

    fn field(&mut self, node: &Node, name: &str) -> Result<Typed, CalcError> {
        let Some(name) = self.resolver.canonical(name) else {
            return Err(CalcError::at(
                format!("The field [{name}] does not exist."),
                node.start,
                node.end,
            ));
        };
        self.references.insert(name.clone());
        if let Some(t) = get(&self.resolver.constants, &name) {
            return Ok(typed(t, "const"));
        }
        if let Some(t) = get(&self.resolver.columns, &name) {
            return Ok(typed(t, "row"));
        }
        match self.resolver.calc(&name) {
            Ok(info) => Ok(typed(&info.data_type, &info.level)),
            Err(e) if e.start != 0 || e.end != 0 => Err(CalcError::at(
                format!("[{name}] has an error: {}", e.message),
                node.start,
                node.end,
            )),
            Err(e) => Err(CalcError::at(e.message, node.start, node.end)),
        }
    }

    fn unary(&mut self, node: &Node, op: &str, operand: &Node) -> Result<Typed, CalcError> {
        let operand = self.check(operand)?;
        if op == "NOT" {
            if !accepts("boolean", &operand.data_type) {
                return Err(CalcError::at(
                    "NOT needs a true/false value.",
                    node.start,
                    node.end,
                ));
            }
            return Ok(typed("boolean", &operand.level));
        }
        if !accepts("number", &operand.data_type) || operand.data_type == "string" {
            return Err(CalcError::at(
                "Negation needs a number.",
                node.start,
                node.end,
            ));
        }
        Ok(typed("number", &operand.level))
    }

    fn binary(&mut self, node: &Node, op: &str, l: &Node, r: &Node) -> Result<Typed, CalcError> {
        let left = self.check(l)?;
        let right = self.check(r)?;
        let level = combine(&[left.level.clone(), right.level.clone()], node)?;
        let (lt, rt) = (left.data_type.as_str(), right.data_type.as_str());
        if op == "AND" || op == "OR" {
            if !(accepts("boolean", lt) && accepts("boolean", rt)) {
                return Err(CalcError::at(
                    format!("{op} needs true/false values on both sides."),
                    node.start,
                    node.end,
                ));
            }
            return Ok(typed("boolean", &level));
        }
        if matches!(op, "=" | "<>" | "<" | "<=" | ">" | ">=") {
            if !comparable(lt, rt) {
                return Err(CalcError::at(
                    format!("Cannot compare {} with {}.", type_name(lt), type_name(rt)),
                    node.start,
                    node.end,
                ));
            }
            return Ok(typed("boolean", &level));
        }
        Ok(typed(arithmetic(node, op, lt, rt)?, &level))
    }

    fn in_list(
        &mut self,
        node: &Node,
        subject: &Node,
        options: &[Node],
    ) -> Result<Typed, CalcError> {
        let subject = self.check(subject)?;
        let mut levels = vec![subject.level.clone()];
        for option in options {
            let t = self.check(option)?;
            if !comparable(&subject.data_type, &t.data_type) {
                return Err(CalcError::at(
                    "IN values must match the type of the tested value.",
                    option.start,
                    option.end,
                ));
            }
            levels.push(t.level);
        }
        Ok(typed("boolean", &combine(&levels, node)?))
    }

    fn if_block(
        &mut self,
        node: &Node,
        branches: &[(Node, Node)],
        otherwise: &Option<Node>,
    ) -> Result<Typed, CalcError> {
        let mut levels = vec![];
        let mut values = vec![];
        for (condition, value) in branches {
            let test = self.check(condition)?;
            if !accepts("boolean", &test.data_type) {
                return Err(CalcError::at(
                    "An IF condition must be true/false.",
                    condition.start,
                    condition.end,
                ));
            }
            let result = self.check(value)?;
            levels.extend([test.level, result.level]);
            values.push(result.data_type);
        }
        if let Some(otherwise) = otherwise {
            let result = self.check(otherwise)?;
            levels.push(result.level);
            values.push(result.data_type);
        }
        Ok(Typed {
            data_type: unify(&values, node, "IF branches")?,
            level: combine(&levels, node)?,
        })
    }

    fn case_block(
        &mut self,
        node: &Node,
        subject: &Node,
        whens: &[(Node, Node)],
        otherwise: &Option<Node>,
    ) -> Result<Typed, CalcError> {
        let subject = self.check(subject)?;
        let mut levels = vec![subject.level.clone()];
        let mut values = vec![];
        for (matched, value) in whens {
            let t = self.check(matched)?;
            if !comparable(&subject.data_type, &t.data_type) {
                return Err(CalcError::at(
                    "A WHEN value must match the CASE value's type.",
                    matched.start,
                    matched.end,
                ));
            }
            let result = self.check(value)?;
            levels.extend([t.level, result.level]);
            values.push(result.data_type);
        }
        if let Some(otherwise) = otherwise {
            let result = self.check(otherwise)?;
            levels.push(result.level);
            values.push(result.data_type);
        }
        Ok(Typed {
            data_type: unify(&values, node, "CASE results")?,
            level: combine(&levels, node)?,
        })
    }

    fn lod(
        &mut self,
        node: &Node,
        kind: &str,
        dims: &[Node],
        body: &Node,
    ) -> Result<Typed, CalcError> {
        if (kind == "include" || kind == "exclude") && self.in_fixed > 0 {
            return Err(CalcError::at(
                format!(
                    "{} depends on the view, so it cannot appear inside FIXED.",
                    kind.to_uppercase()
                ),
                node.start,
                node.end,
            ));
        }
        for dim in dims {
            let t = self.check(dim)?;
            if t.level != "row" && t.level != "const" {
                return Err(CalcError::at(
                    "Level of detail dimensions must be row-level fields.",
                    dim.start,
                    dim.end,
                ));
            }
            if self.resolver.expand(dim)?.contains_lod() {
                return Err(CalcError::at(
                    "A level of detail dimension cannot itself be a level of detail expression.",
                    dim.start,
                    dim.end,
                ));
            }
        }
        let fixed = kind == "fixed" || kind == "table";
        self.in_fixed += usize::from(fixed);
        let result = self.check(body);
        self.in_fixed -= usize::from(fixed);
        let result = result?;
        if result.level != "aggregate" {
            return Err(CalcError::at(
                "The expression inside a level of detail must be an aggregate, for example \
                 SUM([Sales]).",
                body.start,
                body.end,
            ));
        }
        Ok(typed(&result.data_type, "row"))
    }

    fn call(&mut self, node: &Node, name: &str, args: &[Node]) -> Result<Typed, CalcError> {
        if name == COUNT_ROWS {
            return Ok(typed("number", "aggregate"));
        }
        let Some(spec) = function(name) else {
            return Err(CalcError::at(
                format!("Unknown function {name}."),
                node.start,
                node.end,
            ));
        };
        let count = args.len();
        if count < spec.min_args || spec.max_args.is_some_and(|max| count > max) {
            return Err(CalcError::at(
                format!("{} is written {}.", spec.name, spec.syntax),
                node.start,
                node.end,
            ));
        }
        if (spec.name == "MIN" || spec.name == "MAX") && count == 2 {
            return self.row_call(node, spec, args);
        }
        match spec.kind {
            "aggregate" => self.aggregate_call(node, spec, args),
            "table" => self.table_call(node, spec, args),
            _ => self.row_call(node, spec, args),
        }
    }

    fn args(&mut self, spec: &FunctionSpec, args: &[Node]) -> Result<Vec<Typed>, CalcError> {
        let mut out = vec![];
        for (index, arg) in args.iter().enumerate() {
            let kind = spec.param(index);
            if matches!(kind, "part" | "int" | "direction") {
                out.push(constant_arg(arg, kind, spec)?);
                continue;
            }
            let result = self.check(arg)?;
            if !accepts(kind, &result.data_type) {
                return Err(CalcError::at(
                    format!(
                        "{} expects {} for argument {}, not {}.",
                        spec.name,
                        type_name(kind),
                        index + 1,
                        type_name(&result.data_type)
                    ),
                    arg.start,
                    arg.end,
                ));
            }
            out.push(result);
        }
        Ok(out)
    }

    fn row_call(
        &mut self,
        node: &Node,
        spec: &FunctionSpec,
        args: &[Node],
    ) -> Result<Typed, CalcError> {
        let t = self.args(spec, args)?;
        let levels: Vec<String> = t.iter().map(|x| x.level.clone()).collect();
        let level = combine(&levels, node)?;
        Ok(Typed {
            data_type: returns(spec, &t, node)?,
            level,
        })
    }

    fn aggregate_call(
        &mut self,
        node: &Node,
        spec: &FunctionSpec,
        args: &[Node],
    ) -> Result<Typed, CalcError> {
        let t = self.args(spec, args)?;
        for (arg, result) in args.iter().zip(&t) {
            if result.level == "aggregate" || result.level == "table" {
                return Err(CalcError::at(
                    format!(
                        "{} cannot aggregate a value that is already aggregated; use a level of \
                         detail expression for nested aggregation.",
                        spec.name
                    ),
                    arg.start,
                    arg.end,
                ));
            }
        }
        if spec.name == "PERCENTILE" && t[1].level != "const" {
            return Err(CalcError::at(
                "The percentile must be a constant between 0 and 1.",
                args[1].start,
                args[1].end,
            ));
        }
        Ok(Typed {
            data_type: returns(spec, &t, node)?,
            level: "aggregate".into(),
        })
    }

    fn table_call(
        &mut self,
        node: &Node,
        spec: &FunctionSpec,
        args: &[Node],
    ) -> Result<Typed, CalcError> {
        let t = self.args(spec, args)?;
        for (arg, result) in args.iter().zip(&t) {
            if result.level == "row" {
                return Err(CalcError::at(
                    format!(
                        "{} works on aggregated values, for example {}(SUM([Sales])).",
                        spec.name, spec.name
                    ),
                    arg.start,
                    arg.end,
                ));
            }
        }
        if spec.name == "TOTAL" && !args.is_empty() && t[0].level == "table" {
            return Err(CalcError::at(
                "TOTAL takes an aggregate, not another table calculation.",
                node.start,
                node.end,
            ));
        }
        Ok(Typed {
            data_type: returns(spec, &t, node)?,
            level: "table".into(),
        })
    }
}

fn arithmetic(node: &Node, op: &str, lt: &str, rt: &str) -> Result<&'static str, CalcError> {
    let temporal = |t: &str| t == "date" || t == "datetime";
    let numeric = |t: &str| t == "number" || loose(t);
    let owned = |t: &str| -> &'static str { if t == "date" { "date" } else { "datetime" } };
    if op == "+" {
        if lt == "string" || rt == "string" {
            if (lt == "string" || loose(lt)) && (rt == "string" || loose(rt)) {
                return Ok("string");
            }
            return Err(CalcError::at(
                "Cannot add text and a number; convert with STR() first.",
                node.start,
                node.end,
            ));
        }
        if temporal(lt) && numeric(rt) {
            return Ok(owned(lt));
        }
        if temporal(rt) && numeric(lt) {
            return Ok(owned(rt));
        }
    }
    if op == "-" {
        if temporal(lt) && temporal(rt) {
            return Ok("number");
        }
        if temporal(lt) && numeric(rt) {
            return Ok(owned(lt));
        }
    }
    if numeric(lt) && numeric(rt) {
        return Ok("number");
    }
    Err(CalcError::at(
        format!(
            "The {op} operator needs numbers here, not {} and {}.",
            type_name(lt),
            type_name(rt)
        ),
        node.start,
        node.end,
    ))
}

fn constant_arg(arg: &Node, kind: &str, spec: &FunctionSpec) -> Result<Typed, CalcError> {
    let literal = match arg.expr.as_ref() {
        Expr::Literal { kind, value } => Some((kind.as_str(), value.as_str())),
        _ => None,
    };
    if kind == "part" {
        let Some(("string", value)) = literal else {
            return Err(CalcError::at(
                format!(
                    "{} needs the date part as quoted text, like 'month'.",
                    spec.name
                ),
                arg.start,
                arg.end,
            ));
        };
        if !spec.parts.contains(&value.to_lowercase().as_str()) {
            let parts: Vec<String> = spec.parts.iter().map(|p| repr(p)).collect();
            return Err(CalcError::at(
                format!("{} accepts {}.", spec.name, parts.join(", ")),
                arg.start,
                arg.end,
            ));
        }
        return Ok(typed("string", "const"));
    }
    if kind == "direction" {
        if !literal.is_some_and(|(_, v)| matches!(v.to_lowercase().as_str(), "asc" | "desc")) {
            return Err(CalcError::at(
                "The rank direction is 'asc' or 'desc'.",
                arg.start,
                arg.end,
            ));
        }
        return Ok(typed("string", "const"));
    }
    if constant_int(arg).is_none() {
        return Err(CalcError::at(
            format!("{} needs a whole-number constant here.", spec.name),
            arg.start,
            arg.end,
        ));
    }
    Ok(typed("number", "const"))
}

fn returns(spec: &FunctionSpec, t: &[Typed], node: &Node) -> Result<String, CalcError> {
    let rule = spec.returns;
    if let Some(index) = rule.strip_prefix("arg:") {
        let index: usize = index.parse().unwrap_or(usize::MAX);
        let data_type = t.get(index).map_or("unknown", |x| x.data_type.as_str());
        return Ok(if data_type == "null" {
            "unknown"
        } else {
            data_type
        }
        .into());
    }
    if rule == "unify" {
        let mut values: Vec<String> = t.iter().map(|x| x.data_type.clone()).collect();
        if spec.name == "IIF" && !values.is_empty() {
            values.remove(0);
        }
        return unify(&values, node, &format!("{} results", spec.name));
    }
    Ok(rule.into())
}

/// The integer a constant node denotes (`3` or `-3`).
pub fn constant_int(node: &Node) -> Option<i64> {
    match node.expr.as_ref() {
        Expr::Unary { op, operand } if op == "-" => constant_int(operand).map(|v| -v),
        Expr::Literal { kind, value } if kind == "number" => {
            let value: f64 = value.parse().ok()?;
            (value.is_finite() && value.fract() == 0.0 && value.abs() < 9.0e18)
                .then_some(value as i64)
        }
        _ => None,
    }
}

//! Compile a validated semantic plan into one LakeSpace SQL query.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

use super::graph::Graph;
use super::ir::{Additivity, Field, Metric, Model, Relationship};
use super::plan::{Plan, Time, repr, validate};
use super::time::{self, comparison_bounds, resolve};
use super::{CompileError, Compiled, TimeContext, calc, expr};

static IDENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z_][A-Za-z0-9_$]*$").expect("regex"));

struct Core {
    sql: String,
    columns: Vec<String>,
    relationships: Vec<String>,
    warnings: Vec<String>,
}

pub(super) fn compile(
    model: &Model,
    plan: &Plan,
    time_context: Option<&TimeContext>,
) -> Result<Compiled, CompileError> {
    let offset = super::plan::int(&plan.offset);
    if offset.is_none_or(|o| !(0..=20_000_000).contains(&o)) {
        return Err(CompileError::plan("Invalid query page offset."));
    }
    if plan.offset() != 0 && (plan.limit.is_none_or(|l| l == 0) || plan.order_by.is_empty()) {
        return Err(CompileError::plan(
            "Pagination requires a limit and stable ordering.",
        ));
    }
    if super::plan::int(&plan.fiscal_start_month).is_none_or(|m| !(1..=12).contains(&m)) {
        return Err(CompileError::plan("Invalid fiscal start month."));
    }
    if super::plan::int(&plan.week_start).is_none_or(|w| !(0..=6).contains(&w)) {
        return Err(CompileError::plan("Invalid week start."));
    }
    let range = plan.time.as_ref().and_then(|t| t.range.as_deref());
    if range.is_some()
        && (plan.fiscal_start_month() != 1 || plan.week_start() != 0)
        && time_context.is_none()
    {
        return Err(CompileError::plan(
            "Custom calendars require a pinned execution time context.",
        ));
    }
    if let Some(context) = time_context {
        let matches = plan.time.as_ref().is_some_and(|t| {
            t.range.as_deref() == Some(context.range.as_str())
                && t.compare == context.comparison
                && plan.fiscal_start_month() == context.fiscal_start_month
                && plan.week_start() == context.week_start
        });
        if !matches {
            return Err(CompileError::plan(
                "Execution time context does not match the validated plan.",
            ));
        }
    }
    let errors = validate(model, plan);
    if !errors.is_empty() {
        return Err(CompileError::plan(errors.join("; ")));
    }
    let metrics: Vec<&Metric> = plan
        .metrics
        .iter()
        .filter_map(|n| model.metric(n))
        .collect();
    let bases: BTreeSet<&str> = metrics
        .iter()
        .map(|m| m.base_dataset.as_str())
        .filter(|b| !b.is_empty())
        .collect();
    let core = if bases.len() > 1 {
        drill_across(model, plan, time_context)?
    } else {
        single(model, plan, &BTreeMap::new(), time_context)?
    };
    let (mut sql, mut columns) = (core.sql, core.columns);
    if !plan.having.is_empty() || !plan.transforms.is_empty() || plan.top_n_per_group.is_some() {
        (sql, columns) = wrap(&sql, &columns, plan)?;
    }
    if !plan.calculations.is_empty() {
        (sql, columns) = calc::compile(sql, &columns, &plan.calculations)?;
    }
    let mut lines = vec![sql];
    let mut order_by: Vec<(String, String)> = plan
        .order_by
        .iter()
        .map(|o| (o.field.clone(), o.direction.clone()))
        .collect();
    if plan.limit.is_some_and(|l| l != 0) && order_by.is_empty() && !plan.metrics.is_empty() {
        // LIMIT without ORDER BY returns arbitrary rows; a limit means "the top".
        order_by.push((plan.metrics[0].clone(), "desc".to_owned()));
    }
    if !order_by.is_empty() {
        let mut parts = vec![];
        for (field, direction) in &order_by {
            let Some(column) = selected_column(field, &columns) else {
                return Err(CompileError::plan(format!(
                    "Order field {} is not selected.",
                    repr(field)
                )));
            };
            parts.push(format!(
                "{} {}",
                quote_output(&column)?,
                direction.to_uppercase()
            ));
        }
        lines.push(format!("ORDER BY {}", parts.join(", ")));
    }
    if let Some(limit) = plan.limit.filter(|l| *l != 0) {
        lines.push(format!("LIMIT {limit}"));
        if plan.offset() != 0 {
            lines.push(format!("OFFSET {}", plan.offset()));
        }
    }
    let mut warnings: Vec<String> = vec![];
    for w in core.warnings.iter().chain(
        time_context
            .map(|c| c.warnings.as_slice())
            .unwrap_or_default(),
    ) {
        if !warnings.contains(w) {
            warnings.push(w.clone());
        }
    }
    Ok(Compiled {
        sql: lines.join("\n"),
        model_fingerprint: model.fingerprint.clone(),
        warnings,
        relationship_path: core.relationships,
    })
}

fn dataset_fields<'a>(model: &'a Model, dataset: &str) -> &'a [Field] {
    model.dataset(dataset).map_or(&[], |d| d.fields.as_slice())
}

fn any_field(model: &Model, dataset: &str) -> String {
    model
        .dataset(dataset)
        .and_then(|d| d.fields.first())
        .map(|f| f.name.clone())
        .unwrap_or_default()
}

/// Metrics of several fact datasets, each aggregated alone at the requested
/// grain and joined on the requested dimensions, which every fact reaches
/// directly or through a declared conformed dimension.
fn drill_across(
    model: &Model,
    plan: &Plan,
    time_context: Option<&TimeContext>,
) -> Result<Core, CompileError> {
    if plan.compare().is_some() {
        return Err(CompileError::multi_fact(
            "Period comparison across metrics of different fact datasets is not supported.",
        ));
    }
    let mut groups: Vec<(String, Vec<String>)> = vec![];
    for name in &plan.metrics {
        let metric = model
            .metric(name)
            .ok_or_else(|| CompileError::plan(format!("Unknown metric {}.", repr(name))))?;
        match groups.iter_mut().find(|(b, _)| *b == metric.base_dataset) {
            Some((_, names)) => names.push(name.clone()),
            None => groups.push((metric.base_dataset.clone(), vec![name.clone()])),
        }
    }
    let graph = Graph::new(model);
    let reach = |base: &str, field_name: &str| -> Option<String> {
        let mut candidates = vec![field_name.to_owned()];
        for group in &model.conformed_dimensions {
            if group.iter().any(|g| g == field_name) {
                candidates.extend(group.iter().filter(|m| *m != field_name).cloned());
            }
        }
        for candidate in candidates {
            let Some(field) = model.field(&candidate) else {
                continue;
            };
            if field.dataset == base {
                return Some(candidate);
            }
            if let Ok(path) = graph.path(base, &field.dataset, &[])
                && !path.ambiguous
            {
                return Some(candidate);
            }
        }
        None
    };
    let mut keys: Vec<String> = vec![];
    if plan.grain().is_some() {
        keys.push("period".to_owned());
    }
    keys.extend(plan.dimensions.iter().cloned());
    let mut cores: Vec<(String, Core, Vec<String>)> = vec![];
    for (index, (base, names)) in groups.iter().enumerate() {
        let mut mapped_dimensions = vec![];
        let mut alias_map = BTreeMap::new();
        for name in &plan.dimensions {
            let target = reach(base, name).ok_or_else(|| {
                CompileError::multi_fact(format!(
                    "Dimension {} is not shared with {}. Declare it in conformed_dimensions \
                     to compare these metrics by it.",
                    repr(name),
                    repr(base)
                ))
            })?;
            alias_map.insert(target.clone(), name.clone());
            mapped_dimensions.push(target);
        }
        let mut mapped_filters = vec![];
        for item in &plan.filters {
            let target = reach(base, &item.field).ok_or_else(|| {
                CompileError::multi_fact(format!(
                    "Filter field {} does not apply to {}.",
                    repr(&item.field),
                    repr(base)
                ))
            })?;
            let mut item = item.clone();
            item.field = target;
            mapped_filters.push(item);
        }
        let mut named = vec![];
        for name in &plan.named_filters {
            let applies = model.named_filter(name).is_some_and(|f| {
                f.dataset
                    .as_deref()
                    .filter(|d| !d.is_empty())
                    .is_none_or(|d| reach(base, &any_field(model, d)).is_some())
            });
            if !applies {
                return Err(CompileError::multi_fact(format!(
                    "Named filter {} does not apply to {}.",
                    repr(name),
                    repr(base)
                )));
            }
            named.push(name.clone());
        }
        let mut time = None;
        if let Some(t) = &plan.time {
            let metric = model.metric(&names[0]);
            let dimension = metric
                .and_then(|m| m.default_time_dimension.clone().filter(|d| !d.is_empty()))
                .or_else(|| {
                    dataset_fields(model, base)
                        .iter()
                        .find(|f| f.is_time)
                        .map(|f| f.name.clone())
                })
                .ok_or_else(|| {
                    CompileError::multi_fact(format!("{} has no time dimension.", repr(base)))
                })?;
            alias_map.insert(dimension.clone(), "period".to_owned());
            time = Some(Time {
                dimension,
                ..t.clone()
            });
        }
        let sub_plan = Plan {
            metrics: names.clone(),
            dimensions: mapped_dimensions,
            filters: mapped_filters,
            named_filters: named,
            time,
            ..Plan::default()
        };
        cores.push((
            format!("f{index}"),
            single(model, &sub_plan, &alias_map, time_context)?,
            names.clone(),
        ));
    }
    let ctes = cores
        .iter()
        .map(|(alias, core, _)| format!("{alias} AS (\n{}\n)", core.sql))
        .collect::<Vec<_>>()
        .join(",\n");
    let mut select = vec![];
    for key in &keys {
        let quoted = quote_output(key)?;
        let parts: Vec<String> = cores
            .iter()
            .map(|(alias, _, _)| format!("{alias}.{quoted}"))
            .collect();
        select.push(format!("COALESCE({}) AS {quoted}", parts.join(", ")));
    }
    for (alias, _, names) in &cores {
        for name in names {
            let q = quote(name)?;
            select.push(format!("{alias}.{q} AS {q}"));
        }
    }
    let mut body = format!("FROM {}", cores[0].0);
    for position in 1..cores.len() {
        let alias = &cores[position].0;
        if keys.is_empty() {
            body.push_str(&format!("\nCROSS JOIN {alias}"));
            continue;
        }
        let previous: Vec<&str> = cores[..position].iter().map(|c| c.0.as_str()).collect();
        let mut conditions = vec![];
        for key in &keys {
            let quoted = quote_output(key)?;
            let left = if previous.len() > 1 {
                format!(
                    "COALESCE({})",
                    previous
                        .iter()
                        .map(|p| format!("{p}.{quoted}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            } else {
                format!("{}.{quoted}", previous[0])
            };
            conditions.push(format!("{left} <=> {alias}.{quoted}"));
        }
        body.push_str(&format!(
            "\nFULL OUTER JOIN {alias} ON {}",
            conditions.join(" AND ")
        ));
    }
    let sql = format!("WITH {ctes}\nSELECT\n  {}\n{body}", select.join(",\n  "));
    let mut columns = keys;
    columns.extend(plan.metrics.iter().cloned());
    Ok(Core {
        sql,
        columns,
        relationships: cores
            .iter()
            .flat_map(|(_, c, _)| c.relationships.iter().cloned())
            .collect(),
        warnings: cores
            .iter()
            .flat_map(|(_, c, _)| c.warnings.iter().cloned())
            .collect(),
    })
}

fn single(
    model: &Model,
    plan: &Plan,
    alias_map: &BTreeMap<String, String>,
    time_context: Option<&TimeContext>,
) -> Result<Core, CompileError> {
    let errors = validate(model, plan);
    if !errors.is_empty() {
        return Err(CompileError::plan(errors.join("; ")));
    }
    let mut alias_map = alias_map.clone();
    if let (Some(t), Some(output)) = (
        &plan.time,
        plan.time_output.as_deref().filter(|o| !o.is_empty()),
    ) {
        quote_output(output)?;
        alias_map.insert(t.dimension.clone(), output.to_owned());
    }
    let alias = |name: &str, alias_map: &BTreeMap<String, String>| {
        alias_map
            .get(name)
            .cloned()
            .unwrap_or_else(|| name.to_owned())
    };
    let metrics: Vec<&Metric> = plan
        .metrics
        .iter()
        .filter_map(|n| model.metric(n))
        .collect();
    let dimensions: Vec<Option<&Field>> = plan.dimensions.iter().map(|n| model.field(n)).collect();
    let filter_fields: Vec<Option<&Field>> =
        plan.filters.iter().map(|f| model.field(&f.field)).collect();
    let time_field = plan.time.as_ref().and_then(|t| model.field(&t.dimension));
    let base_dataset = metrics
        .first()
        .map(|m| m.base_dataset.clone())
        .filter(|b| !b.is_empty())
        .or_else(|| {
            dimension_root(
                model,
                &dimensions,
                &filter_fields,
                time_field,
                &plan.join_datasets,
            )
        })
        .filter(|b| !b.is_empty())
        .ok_or_else(|| CompileError::plan("The plan has no resolvable base dataset."))?;
    let base = model.dataset(&base_dataset).ok_or_else(|| {
        CompileError::plan(format!("Unknown base dataset {}.", repr(&base_dataset)))
    })?;
    for metric in &metrics {
        validate_additivity(metric, plan)?;
    }
    let metric_datasets: BTreeSet<&str> = metrics
        .iter()
        .map(|m| m.base_dataset.as_str())
        .filter(|b| !b.is_empty())
        .collect();
    if metric_datasets.len() > 1 {
        return Err(CompileError::multi_fact(
            "Metrics span multiple base datasets. LakeSpace will not join fact metrics \
             without a proven shared aggregation grain.",
        ));
    }
    let mut needed: BTreeSet<String> = dimensions
        .iter()
        .chain(filter_fields.iter())
        .chain(std::iter::once(&time_field))
        .flatten()
        .filter(|f| f.dataset != base_dataset)
        .map(|f| f.dataset.clone())
        .collect();
    needed.extend(
        metric_datasets
            .iter()
            .filter(|d| **d != base_dataset)
            .map(|d| (*d).to_owned()),
    );
    needed.extend(
        plan.join_datasets
            .iter()
            .filter(|d| **d != base_dataset)
            .cloned(),
    );
    let mut metric_sql = BTreeMap::new();
    for metric in &metrics {
        let expression = expr::metric_expression(model, metric, &[])?;
        for text in std::iter::once(&expression).chain(metric.filters.iter()) {
            needed.extend(
                expr::referenced_datasets(text, &metric.base_dataset)?
                    .into_iter()
                    .filter(|d| *d != base_dataset),
            );
        }
        metric_sql.insert(metric.name.clone(), expression);
    }
    for name in &plan.named_filters {
        if let Some(named) = model.named_filter(name)
            && let Some(dataset) = named.dataset.as_deref().filter(|d| !d.is_empty())
            && dataset != base_dataset
        {
            needed.insert(dataset.to_owned());
        }
    }
    let graph = Graph::new(model);
    let mut relationships: Vec<&Relationship> = vec![];
    let mut warnings = vec![];
    let preferred: &[String] = metrics
        .first()
        .map_or(&[], |m| m.preferred_relationship_path.as_slice());
    for target in &needed {
        let resolved = graph.path(&base_dataset, target, preferred)?;
        if resolved.ambiguous {
            return Err(CompileError::plan(format!(
                "More than one relationship path connects {} to {}; set \
                 preferred_relationship_path.",
                repr(&base_dataset),
                repr(target)
            )));
        }
        for relationship in &resolved.relationships {
            if !relationships
                .iter()
                .any(|r| std::ptr::eq(*r, *relationship))
            {
                relationships.push(relationship);
            }
        }
        for metric in &metrics {
            validate_fanout(&metric.base_dataset, &resolved.relationships)?;
        }
    }
    let mut select = vec![];
    let mut group = vec![];
    let compare = plan.compare();
    let range = plan.time.as_ref().and_then(|t| t.range.as_deref());
    if let (Some(field), Some(compare)) = (time_field, compare) {
        let bounds = comparison_sql_bounds(time_context, range, Some(compare))?;
        let comparison = format!(
            "CASE WHEN {} >= {} THEN 'current_period' ELSE 'previous_period' END",
            qualified_field(field)?,
            bounds[0]
        );
        select.push(format!("{comparison} AS `comparison_period`"));
        group.push(comparison);
        if let Some(range) = range
            && resolve(range)?.in_progress
        {
            warnings.push(format!(
                "{range} is still in progress, so both periods cover the same days to date; \
                 the previous period is not a full period."
            ));
        }
    }
    if let (Some(field), Some(grain), Some(t)) = (time_field, plan.grain(), &plan.time) {
        let expression = qualified_field(field)?;
        let grain = safe_grain(grain)?;
        let mut grouped = format!("DATE_TRUNC('{grain}', {expression})");
        let (amount, unit) = match grain {
            "quarter" | "year" => (plan.fiscal_start_month() - 1, "MONTH"),
            "week" => (plan.week_start(), "DAY"),
            _ => (0, "DAY"),
        };
        if amount != 0 {
            grouped = format!(
                "DATE_ADD(DATE_TRUNC('{grain}', DATE_SUB({expression}, INTERVAL {amount} \
                 {unit})), INTERVAL {amount} {unit})"
            );
        }
        let time_alias = alias(&t.dimension, &alias_map);
        select.push(format!("{grouped} AS {}", quote_output(&time_alias)?));
        group.push(grouped);
    }
    let grain_field = |field: &Field| {
        plan.grain().is_some() && time_field.is_some_and(|t| std::ptr::eq(t, field))
    };
    for (requested, field) in plan.dimensions.iter().zip(&dimensions) {
        let Some(field) = field else { continue };
        if grain_field(field) {
            continue;
        }
        let expression = qualified_field(field)?;
        select.push(format!(
            "{expression} AS {}",
            quote_output(&alias(requested, &alias_map))?
        ));
        group.push(expression);
    }
    for metric in &metrics {
        select.push(format!(
            "{} AS {}",
            metric_sql[&metric.name],
            quote(&metric.name)?
        ));
    }
    if select.is_empty() {
        return Err(CompileError::plan(
            "The semantic plan produces no projection.",
        ));
    }
    let mut joins = vec![];
    let mut joined = BTreeSet::from([base_dataset.clone()]);
    let mut pending = relationships.clone();
    while !pending.is_empty() {
        let mut progress = false;
        let mut index = 0;
        while index < pending.len() {
            let relationship = pending[index];
            let (left, right, from, to) = if joined.contains(&relationship.from_dataset) {
                (
                    &relationship.from_dataset,
                    &relationship.to_dataset,
                    &relationship.from_columns,
                    &relationship.to_columns,
                )
            } else if joined.contains(&relationship.to_dataset) {
                (
                    &relationship.to_dataset,
                    &relationship.from_dataset,
                    &relationship.to_columns,
                    &relationship.from_columns,
                )
            } else {
                index += 1;
                continue;
            };
            let target = model.dataset(right).ok_or_else(|| {
                CompileError::plan(format!(
                    "Relationship references unknown dataset {}.",
                    repr(right)
                ))
            })?;
            if from.len() != to.len() {
                return Err(CompileError::value(
                    "zip() argument 2 is shorter than argument 1",
                ));
            }
            let mut predicates = vec![];
            for (l, r) in from.iter().zip(to) {
                predicates.push(format!(
                    "{} = {}",
                    relationship_expression(model, left, l)?,
                    relationship_expression(model, right, r)?
                ));
            }
            joins.push(format!(
                "LEFT JOIN {} AS {} ON {}",
                quote_source(&target.source)?,
                quote(right)?,
                predicates.join(" AND ")
            ));
            joined.insert(right.clone());
            pending.remove(index);
            progress = true;
        }
        if !progress {
            return Err(CompileError::plan(
                "Relationship path could not be ordered from the base dataset.",
            ));
        }
    }
    let mut filters = vec![];
    for (item, field) in plan.filters.iter().zip(&filter_fields) {
        let field = field.ok_or_else(|| CompileError::plan("Unknown filter field."))?;
        filters.push(filter_sql(
            &qualified_field(field)?,
            &item.operator,
            &item.value,
        )?);
    }
    for name in &plan.named_filters {
        if let Some(named) = model.named_filter(name) {
            let dataset = named
                .dataset
                .as_deref()
                .filter(|d| !d.is_empty())
                .unwrap_or(&base_dataset);
            filters.push(format!(
                "({})",
                expr::qualify(&named.expression, dataset, None)?
            ));
        }
    }
    for metric in &metrics {
        for metric_filter in &metric.filters {
            let named = model.named_filter(metric_filter);
            let expression = named.map_or(metric_filter.as_str(), |n| n.expression.as_str());
            let dataset = named
                .and_then(|n| n.dataset.as_deref())
                .filter(|d| !d.is_empty())
                .unwrap_or(&metric.base_dataset);
            let dataset = if dataset.is_empty() {
                metric.base_dataset.as_str()
            } else {
                dataset
            };
            filters.push(format!("({})", expr::qualify(expression, dataset, None)?));
        }
    }
    if let (Some(field), Some(range)) = (time_field, range) {
        let expression = qualified_field(field)?;
        if compare.is_some() {
            let b = comparison_sql_bounds(time_context, Some(range), compare)?;
            filters.push(format!(
                "(({expression} >= {} AND {expression} < {}) OR ({expression} >= {} AND \
                 {expression} < {}))",
                b[0], b[1], b[2], b[3]
            ));
        } else if let Some(context) = time_context {
            filters.push(format!("{expression} >= {}", context.current.0));
            filters.push(format!("{expression} < {}", context.current.1));
        } else {
            filters.extend(time::range_predicates(&expression, range)?);
        }
    }
    let mut lines = vec![
        if plan.distinct() {
            "SELECT DISTINCT".to_owned()
        } else {
            "SELECT".to_owned()
        },
        format!("  {}", select.join(",\n  ")),
        format!(
            "FROM {} AS {}",
            quote_source(&base.source)?,
            quote(&base_dataset)?
        ),
    ];
    lines.extend(joins);
    if !filters.is_empty() {
        lines.push(format!("WHERE {}", filters.join("\n  AND ")));
    }
    if !group.is_empty() && !metrics.is_empty() {
        lines.push(format!("GROUP BY {}", group.join(", ")));
    }
    let mut columns = vec![];
    if compare.is_some() {
        columns.push("comparison_period".to_owned());
    }
    if let (Some(t), Some(_), Some(_)) = (&plan.time, plan.grain(), time_field) {
        columns.push(alias(&t.dimension, &alias_map));
    }
    for (requested, field) in plan.dimensions.iter().zip(&dimensions) {
        if let Some(field) = field
            && !grain_field(field)
        {
            columns.push(alias(requested, &alias_map));
        }
    }
    columns.extend(metrics.iter().map(|m| m.name.clone()));
    Ok(Core {
        sql: lines.join("\n"),
        columns,
        relationships: relationships.iter().map(|r| r.name.clone()).collect(),
        warnings,
    })
}

/// Without a metric, the first requested dataset from which one safe path
/// reaches every other requested dataset; the first requested dataset when
/// none does, so the path search explains why.
fn dimension_root(
    model: &Model,
    dimensions: &[Option<&Field>],
    filters: &[Option<&Field>],
    time: Option<&Field>,
    joins: &[String],
) -> Option<String> {
    let mut datasets: Vec<&str> = vec![];
    let named = dimensions
        .iter()
        .chain(filters)
        .flatten()
        .copied()
        .chain(time);
    for dataset in named
        .map(|f| f.dataset.as_str())
        .chain(joins.iter().map(String::as_str))
    {
        if !datasets.contains(&dataset) {
            datasets.push(dataset);
        }
    }
    let graph = Graph::new(model);
    datasets
        .iter()
        .find(|root| {
            datasets.iter().all(|other| {
                graph
                    .path(root, other, &[])
                    .is_ok_and(|path| !path.ambiguous)
            })
        })
        .or(datasets.first())
        .map(|d| (*d).to_owned())
}

fn normalise(cardinality: &str) -> String {
    cardinality.replace('-', "_").to_lowercase()
}

pub(super) fn validate_fanout(
    base: &str,
    relationships: &[&Relationship],
) -> Result<(), CompileError> {
    let mut current = base;
    for relationship in relationships {
        let cardinality = normalise(&relationship.cardinality);
        if matches!(
            cardinality.as_str(),
            "" | "unknown" | "many_to_many" | "n:n"
        ) {
            return Err(CompileError::fanout(format!(
                "Relationship {} does not prove a fanout-safe cardinality for this metric.",
                repr(&relationship.name)
            )));
        }
        if current == relationship.from_dataset {
            if matches!(cardinality.as_str(), "one_to_many" | "1_to_many" | "1:n") {
                return Err(CompileError::fanout(format!(
                    "Metric grain would fan out across relationship {}.",
                    repr(&relationship.name)
                )));
            }
            current = &relationship.to_dataset;
        } else {
            // Reverse traversal of many-to-one is a one-to-many fanout.
            if matches!(cardinality.as_str(), "many_to_one" | "many_to_1" | "n:1") {
                return Err(CompileError::fanout(format!(
                    "Metric grain would fan out across relationship {}.",
                    repr(&relationship.name)
                )));
            }
            current = &relationship.from_dataset;
        }
    }
    Ok(())
}

fn validate_additivity(metric: &Metric, plan: &Plan) -> Result<(), CompileError> {
    if metric.additivity == Additivity::NonAdditive
        && !plan.dimensions.is_empty()
        && (metric.allowed_dimensions.is_empty()
            || plan
                .dimensions
                .iter()
                .any(|d| !metric.allowed_dimensions.contains(d)))
    {
        return Err(CompileError::additivity(format!(
            "Metric {} is non-additive for the requested dimensions.",
            repr(&metric.name)
        )));
    }
    if metric.additivity == Additivity::SemiAdditive
        && let (Some(t), Some(grain)) = (&plan.time, plan.grain())
        && (metric.non_additive_dimensions.contains(&t.dimension)
            || (metric.non_additive_dimensions.is_empty()
                && !metric.allowed_dimensions.contains(&t.dimension)))
    {
        return Err(CompileError::additivity(format!(
            "Metric {} cannot be summed across time grain {}.",
            repr(&metric.name),
            repr(grain)
        )));
    }
    Ok(())
}

/// The output column an order field names, qualified or not: `stock_date`
/// and `outlet_stock_daily.stock_date` are one column when one output matches.
fn selected_column(field: &str, columns: &[String]) -> Option<String> {
    if columns.iter().any(|c| c == field) {
        return Some(field.to_owned());
    }
    let bare = field.rsplit('.').next().unwrap_or(field);
    let matches: Vec<&String> = columns
        .iter()
        .filter(|c| c.as_str() == bare || (c.rsplit('.').next() == Some(bare) && c.contains('.')))
        .collect();
    (matches.len() == 1).then(|| matches[0].clone())
}

/// Window calculations, metric conditions, and top-N per group over an
/// aggregate: windows see every aggregated row, so a share is a share of the
/// full total; `having` and the top-N filter apply afterwards.
fn wrap(sql: &str, columns: &[String], plan: &Plan) -> Result<(String, Vec<String>), CompileError> {
    let compare = plan.compare().is_some();
    let time_column = plan.time.as_ref().and_then(|t| {
        columns
            .iter()
            .find(|c| **c == t.dimension || c.as_str() == "period")
            .cloned()
    });
    let other: Vec<&String> = columns
        .iter()
        .filter(|c| plan.dimensions.contains(c) && Some(*c) != time_column.as_ref())
        .collect();
    let mut windows = vec![];
    let mut added = vec![];
    for transform in &plan.transforms {
        let metric = quote(&transform.metric)?;
        let mut partition = if compare {
            "PARTITION BY q.`comparison_period`".to_owned()
        } else {
            String::new()
        };
        let (name, expression) = match transform.kind.as_str() {
            "share_of_total" => (
                format!("{}_share_pct", transform.metric),
                format!("100.0 * q.{metric} / NULLIF(SUM(q.{metric}) OVER ({partition}), 0)"),
            ),
            "rank" => {
                if let Some(top) = &plan.top_n_per_group {
                    // Ranked within the same groups the top-N keeps.
                    partition = format!(
                        "PARTITION BY {}",
                        top.partition_by
                            .iter()
                            .map(|c| Ok(format!("q.{}", quote_output(c)?)))
                            .collect::<Result<Vec<_>, CompileError>>()?
                            .join(", ")
                    );
                }
                let prefix = if partition.is_empty() {
                    String::new()
                } else {
                    format!("{partition} ")
                };
                (
                    format!("{}_rank", transform.metric),
                    format!("RANK() OVER ({prefix}ORDER BY q.{metric} DESC)"),
                )
            }
            _ => {
                let by = other
                    .iter()
                    .map(|c| Ok(format!("q.{}", quote_output(c)?)))
                    .collect::<Result<Vec<_>, CompileError>>()?
                    .join(", ");
                let partition = if by.is_empty() {
                    String::new()
                } else {
                    format!("PARTITION BY {by} ")
                };
                let time = quote_output(time_column.as_deref().unwrap_or("None"))?;
                (
                    format!("{}_running_total", transform.metric),
                    format!(
                        "SUM(q.{metric}) OVER ({partition}ORDER BY q.{time} ROWS BETWEEN \
                         UNBOUNDED PRECEDING AND CURRENT ROW)"
                    ),
                )
            }
        };
        windows.push(format!("{expression} AS {}", quote(&name)?));
        added.push(name);
    }
    if let Some(top) = &plan.top_n_per_group {
        let partition = top
            .partition_by
            .iter()
            .map(|c| Ok(format!("q.{}", quote_output(c)?)))
            .collect::<Result<Vec<_>, CompileError>>()?
            .join(", ");
        windows.push(format!(
            "ROW_NUMBER() OVER (PARTITION BY {partition} ORDER BY q.{} DESC) AS `_lakespace_row`",
            quote(&top.metric)?
        ));
    }
    let mut inner = columns
        .iter()
        .map(|c| Ok(format!("q.{}", quote_output(c)?)))
        .collect::<Result<Vec<_>, CompileError>>()?;
    inner.extend(windows);
    let mut conditions = vec![];
    for item in &plan.having {
        conditions.push(format!(
            "w.{} {} {}",
            quote(&item.metric)?,
            item.operator,
            literal(&item.value)?
        ));
    }
    if let Some(top) = &plan.top_n_per_group {
        conditions.push(format!("w.`_lakespace_row` <= {}", top.n));
    }
    let mut output = columns.to_vec();
    output.extend(added);
    let mut wrapped = format!(
        "SELECT {}\nFROM (\nSELECT {}\nFROM (\n{sql}\n) AS q\n) AS w",
        output
            .iter()
            .map(|c| Ok(format!("w.{}", quote_output(c)?)))
            .collect::<Result<Vec<_>, CompileError>>()?
            .join(", "),
        inner.join(", ")
    );
    if !conditions.is_empty() {
        wrapped.push_str(&format!("\nWHERE {}", conditions.join(" AND ")));
    }
    Ok((wrapped, output))
}

/// A qualified semantic time name is one output alias, not SQL qualification.
pub fn quote_output(identifier: &str) -> Result<String, CompileError> {
    if !identifier.split('.').all(|part| IDENT.is_match(part)) {
        return Err(CompileError::plan(format!(
            "Unsafe semantic output identifier {}.",
            repr(identifier)
        )));
    }
    Ok(format!("`{identifier}`"))
}

pub fn quote(identifier: &str) -> Result<String, CompileError> {
    if !IDENT.is_match(identifier) {
        return Err(CompileError::plan(format!(
            "Unsafe semantic identifier {}.",
            repr(identifier)
        )));
    }
    Ok(format!("`{identifier}`"))
}

pub fn quote_source(source: &str) -> Result<String, CompileError> {
    let parts: Vec<&str> = source.split('.').collect();
    if !(1..=3).contains(&parts.len()) {
        return Err(CompileError::plan(format!(
            "Invalid dataset source {}.",
            repr(source)
        )));
    }
    Ok(parts
        .iter()
        .map(|p| quote(p))
        .collect::<Result<Vec<_>, _>>()?
        .join("."))
}

fn qualified_field(field: &Field) -> Result<String, CompileError> {
    let expression = field.expression.trim();
    if IDENT.is_match(expression) {
        return Ok(format!("{}.{}", quote(&field.dataset)?, quote(expression)?));
    }
    expr::qualify(expression, &field.dataset, None)
}

fn relationship_expression(
    model: &Model,
    dataset: &str,
    name: &str,
) -> Result<String, CompileError> {
    let dataset_ir = model.dataset(dataset).ok_or_else(|| {
        CompileError::plan(format!(
            "Relationship references unknown dataset {}.",
            repr(dataset)
        ))
    })?;
    let field = dataset_ir.field(name).ok_or_else(|| {
        CompileError::plan(format!(
            "Relationship field {dataset}.{name} is not defined in the semantic model."
        ))
    })?;
    qualified_field(field)
}

fn filter_sql(expression: &str, operator: &str, value: &Value) -> Result<String, CompileError> {
    if matches!(operator, "IS NULL" | "IS NOT NULL") {
        if !value.is_null() {
            return Err(CompileError::plan("Null filters cannot have a value."));
        }
        return Ok(format!("{expression} {operator}"));
    }
    if matches!(operator, "IN" | "NOT IN") {
        let Some(items) = value.as_array() else {
            return Err(CompileError::plan("Set filters require a list."));
        };
        if items.is_empty() {
            return Ok(if operator == "IN" { "FALSE" } else { "TRUE" }.to_owned());
        }
        let nonnull: Vec<&Value> = items.iter().filter(|v| !v.is_null()).collect();
        let mut parts = vec![];
        if !nonnull.is_empty() {
            let literals = nonnull
                .iter()
                .map(|v| literal(v))
                .collect::<Result<Vec<_>, _>>()?;
            parts.push(format!("{expression} {operator} ({})", literals.join(", ")));
        }
        if items.iter().any(Value::is_null) {
            parts.push(format!(
                "{expression} IS {}NULL",
                if operator == "NOT IN" { "NOT " } else { "" }
            ));
        }
        let joiner = if operator == "NOT IN" {
            " AND "
        } else {
            " OR "
        };
        return Ok(format!("({})", parts.join(joiner)));
    }
    if value.is_null() {
        // "= NULL" is never true in SQL: equality with a missing value is IS NULL.
        if matches!(operator, "=" | "!=") {
            return Ok(format!(
                "{expression} IS {}NULL",
                if operator == "!=" { "NOT " } else { "" }
            ));
        }
        return Err(CompileError::plan(format!(
            "A {operator} filter needs a value; use IS NULL or IS NOT NULL for a missing one."
        )));
    }
    Ok(format!("{expression} {operator} {}", literal(value)?))
}

/// A SQL literal for a JSON value, as the app prints one.
fn literal(value: &Value) -> Result<String, CompileError> {
    Ok(match value {
        Value::Null => "NULL".to_owned(),
        Value::Bool(b) => if *b { "TRUE" } else { "FALSE" }.to_owned(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.to_string()
            } else if let Some(u) = n.as_u64() {
                u.to_string()
            } else {
                let f = n.as_f64().unwrap_or(f64::NAN);
                if !f.is_finite() {
                    return Err(CompileError::plan("Numeric filters must be finite."));
                }
                python_float(f)
            }
        }
        Value::String(s) => format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''")),
        other => {
            let text = python_str(other);
            format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
        }
    })
}

/// Python's `str` of a float: shortest round-trip digits, `1.0` for whole
/// numbers, exponent form outside 1e-4..1e16.
pub(crate) fn python_float(f: f64) -> String {
    let abs = f.abs();
    if abs != 0.0 && !(1e-4..1e16).contains(&abs) {
        let s = format!("{f:e}");
        let (mantissa, exponent) = s.split_once('e').unwrap_or((&s, "0"));
        let exp: i32 = exponent.parse().unwrap_or(0);
        return format!(
            "{mantissa}e{}{:02}",
            if exp < 0 { '-' } else { '+' },
            exp.abs()
        );
    }
    let s = format!("{f}");
    if s.contains('.') { s } else { format!("{s}.0") }
}

/// Python's `str` of a JSON list or object, as the app would print it.
fn python_str(value: &Value) -> String {
    match value {
        Value::Null => "None".to_owned(),
        Value::Bool(b) => if *b { "True" } else { "False" }.to_owned(),
        Value::Number(n) => n
            .as_i64()
            .map(|i| i.to_string())
            .unwrap_or_else(|| python_float(n.as_f64().unwrap_or(0.0))),
        Value::String(s) => repr(s),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(python_str).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(map) => format!(
            "{{{}}}",
            map.iter()
                .map(|(k, v)| format!("{}: {}", repr(k), python_str(v)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn safe_grain(value: &str) -> Result<&'static str, CompileError> {
    let grain = value.to_lowercase();
    time::UNITS
        .iter()
        .find(|u| **u == grain)
        .copied()
        .ok_or_else(|| CompileError::plan(format!("Unsupported time grain {}.", repr(value))))
}

fn comparison_sql_bounds(
    time_context: Option<&TimeContext>,
    range: Option<&str>,
    compare: Option<&str>,
) -> Result<[String; 4], CompileError> {
    if let Some(context) = time_context {
        if range != Some(context.range.as_str()) || compare != context.comparison.as_deref() {
            return Err(CompileError::plan(
                "Execution time context does not match the validated plan.",
            ));
        }
        let Some(baseline) = &context.baseline else {
            return Err(CompileError::plan("Comparison has no pinned baseline."));
        };
        return Ok([
            context.current.0.clone(),
            context.current.1.clone(),
            baseline.0.clone(),
            baseline.1.clone(),
        ]);
    }
    comparison_bounds(range, compare)
}

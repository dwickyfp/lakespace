//! The time-range grammar of semantic plans, as SQL bounds.
//!
//! Ranges (case-insensitive, spaces or hyphens accepted in word forms):
//! `current_{day,week,month,quarter,year}` and `previous_*` (aliases today,
//! yesterday, this_month, last_month, ...), `last_N_{days,...,years}` (N
//! complete periods before the current one), `ytd`, `qtd`, `mtd`, and the
//! absolute `YYYY`, `YYYY-Qn`, `YYYY-MM`, `YYYY-MM-DD..YYYY-MM-DD` (inclusive
//! end), `since_YYYY` and `YYYY-MM-DD+` (through today). Every window is
//! half-open: `start <= value < end`.

use chrono::{Datelike, Duration, NaiveDate};
use regex::Regex;
use std::sync::LazyLock;

use super::CompileError;
use super::plan::repr;

pub const UNITS: [&str; 5] = ["day", "week", "month", "quarter", "year"];

pub const RANGE_GRAMMAR_HELP: &str = "time.range grammar: current_day|current_week|current_month|current_quarter|\
current_year, previous_day|previous_week|previous_month|previous_quarter|\
previous_year, last_N_days|last_N_weeks|last_N_months|last_N_quarters|\
last_N_years (N complete periods before the current one), ytd, qtd, mtd, \
YYYY, YYYY-Qn, YYYY-MM, YYYY-MM-DD..YYYY-MM-DD (inclusive end), since_YYYY, \
YYYY-MM-DD+ (through today). 'Last quarter' is previous_quarter, not a grain.";

fn max_count(unit: &str) -> i64 {
    match unit {
        "day" => 3660,
        "week" => 520,
        "month" => 120,
        "quarter" => 40,
        _ => 10,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Interval {
    pub amount: i64,
    pub unit: &'static str,
}

impl Interval {
    fn sql(self) -> String {
        format!("{} {}", self.amount, self.unit)
    }
}

fn unit_interval(unit: &str) -> Interval {
    match unit {
        "day" => Interval {
            amount: 1,
            unit: "DAY",
        },
        "week" => Interval {
            amount: 1,
            unit: "WEEK",
        },
        "month" => Interval {
            amount: 1,
            unit: "MONTH",
        },
        "quarter" => Interval {
            amount: 3,
            unit: "MONTH",
        },
        _ => Interval {
            amount: 1,
            unit: "YEAR",
        },
    }
}

#[derive(Clone, Debug)]
pub struct Window {
    pub start: String,
    pub end: String,
    pub period: Option<Interval>,
    pub granularity: Option<&'static str>,
    dates: Option<(NaiveDate, NaiveDate)>,
    pub in_progress: bool,
}

impl Window {
    fn shifted(&self, interval: Interval) -> (String, String) {
        if let Some((start, end)) = self.dates {
            return (
                literal(shift_date(start, interval)),
                literal(shift_date(end, interval)),
            );
        }
        (
            format!("DATE_SUB({}, INTERVAL {})", self.start, interval.sql()),
            format!("DATE_SUB({}, INTERVAL {})", self.end, interval.sql()),
        )
    }
}

fn literal(value: NaiveDate) -> String {
    format!("'{}'", value.format("%Y-%m-%d"))
}

fn add_months(value: NaiveDate, months: i64) -> NaiveDate {
    let index = i64::from(value.year()) * 12 + i64::from(value.month()) - 1 + months;
    let (year, month) = (index.div_euclid(12), index.rem_euclid(12) + 1);
    let year = i32::try_from(year).unwrap_or(9999);
    let month = u32::try_from(month).unwrap_or(1);
    let mut day = value.day();
    loop {
        if let Some(date) = NaiveDate::from_ymd_opt(year, month, day) {
            return date;
        }
        day -= 1;
    }
}

fn shift_date(value: NaiveDate, interval: Interval) -> NaiveDate {
    match interval.unit {
        "DAY" => value - Duration::days(interval.amount),
        "WEEK" => value - Duration::weeks(interval.amount),
        "MONTH" => add_months(value, -interval.amount),
        _ => add_months(value, -12 * interval.amount),
    }
}

fn trunc(unit: &str) -> String {
    if unit == "day" {
        "CURRENT_DATE()".to_owned()
    } else {
        format!("DATE_TRUNC('{unit}', CURRENT_DATE())")
    }
}

fn plus(expression: &str, interval: Interval) -> String {
    format!("DATE_ADD({expression}, INTERVAL {})", interval.sql())
}

fn minus(expression: &str, interval: Interval) -> String {
    format!("DATE_SUB({expression}, INTERVAL {})", interval.sql())
}

fn absolute(
    start: NaiveDate,
    end: NaiveDate,
    period: Interval,
    granularity: Option<&'static str>,
) -> Window {
    Window {
        start: literal(start),
        end: literal(end),
        period: Some(period),
        granularity,
        dates: Some((start, end)),
        in_progress: false,
    }
}

fn tomorrow() -> String {
    plus("CURRENT_DATE()", unit_interval("day"))
}

/// The word form of a range: lower case, underscores, aliases resolved.
pub fn word_form(value: &str) -> String {
    let lowered = value.trim().to_lowercase().replace('-', " ");
    let text = lowered.split_whitespace().collect::<Vec<_>>().join("_");
    let text = match text.as_str() {
        "today" => "current_day".to_owned(),
        "yesterday" => "previous_day".to_owned(),
        "year_to_date" => "ytd".to_owned(),
        "quarter_to_date" => "qtd".to_owned(),
        "month_to_date" => "mtd".to_owned(),
        _ => text,
    };
    let (prefix, unit) = text.split_once('_').unwrap_or((text.as_str(), ""));
    let mapped = match prefix {
        "this" | "current" => Some("current"),
        "last" | "previous" | "prior" => Some("previous"),
        _ => None,
    };
    match mapped {
        Some(p) if UNITS.contains(&unit) => format!("{p}_{unit}"),
        _ => text,
    }
}

fn to_date(unit: &str) -> Option<&'static str> {
    match unit {
        "ytd" => Some("year"),
        "qtd" => Some("quarter"),
        "mtd" => Some("month"),
        _ => None,
    }
}

static EXPLICIT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\d{4}-\d{2}-\d{2})\s*(?:\.\.|_to_| to )\s*(\d{4}-\d{2}-\d{2})$").expect("regex")
});
static OPEN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\d{4}-\d{2}-\d{2})\+$").expect("regex"));
static QUARTER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:(\d{4})[-_ ]?q([1-4])|q([1-4])[-_ ]?(\d{4}))$").expect("regex")
});
static MONTH: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(\d{4})-(\d{2})$").expect("regex"));
static YEAR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[12]\d{3}$").expect("regex"));
static SINCE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^since_([12]\d{3})$").expect("regex"));
static RECENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:last|past|previous)_(\d{1,4})_(day|week|month|quarter|year)s?$")
        .expect("regex")
});

fn parse_date(value: &str) -> Result<NaiveDate, CompileError> {
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .filter(|_| value.len() == 10)
        .ok_or_else(|| CompileError::plan("The time range has an invalid date."))
}

/// A plan range as SQL bounds, or the app's message for why it is not one.
pub fn resolve(value: &str) -> Result<Window, CompileError> {
    let raw = value.trim();
    if raw.is_empty() {
        return Err(CompileError::plan("The time range is empty."));
    }
    let lowered = raw.to_lowercase();
    if let Some(m) = EXPLICIT.captures(&lowered) {
        let (start, last) = (parse_date(&m[1])?, parse_date(&m[2])?);
        if last < start {
            return Err(CompileError::plan("The time range ends before it starts."));
        }
        let end = last + Duration::days(1);
        let days = (end - start).num_days();
        return Ok(absolute(
            start,
            end,
            Interval {
                amount: days,
                unit: "DAY",
            },
            None,
        ));
    }
    if let Some(m) = OPEN.captures(&lowered) {
        let start = parse_date(&m[1])?;
        return Ok(Window {
            start: literal(start),
            end: tomorrow(),
            period: None,
            granularity: None,
            dates: None,
            in_progress: false,
        });
    }
    if let Some(m) = QUARTER.captures(&lowered) {
        let year: i32 = m
            .get(1)
            .or(m.get(4))
            .map_or("0", |x| x.as_str())
            .parse()
            .unwrap_or(0);
        let quarter: u32 = m
            .get(2)
            .or(m.get(3))
            .map_or("1", |x| x.as_str())
            .parse()
            .unwrap_or(1);
        let start = NaiveDate::from_ymd_opt(year, 3 * quarter - 2, 1)
            .ok_or_else(|| CompileError::plan("The time range has an invalid date."))?;
        return Ok(absolute(
            start,
            add_months(start, 3),
            unit_interval("quarter"),
            Some("quarter"),
        ));
    }
    if let Some(m) = MONTH.captures(&lowered) {
        let month: u32 = m[2].parse().unwrap_or(0);
        if !(1..=12).contains(&month) {
            return Err(CompileError::plan("The time range has an invalid month."));
        }
        let year: i32 = m[1].parse().unwrap_or(0);
        let start = NaiveDate::from_ymd_opt(year, month, 1)
            .ok_or_else(|| CompileError::plan("The time range has an invalid date."))?;
        return Ok(absolute(
            start,
            add_months(start, 1),
            unit_interval("month"),
            Some("month"),
        ));
    }
    if YEAR.is_match(&lowered) {
        let year: i32 = lowered.parse().unwrap_or(1970);
        let (start, end) = (
            NaiveDate::from_ymd_opt(year, 1, 1),
            NaiveDate::from_ymd_opt(year + 1, 1, 1),
        );
        let (Some(start), Some(end)) = (start, end) else {
            return Err(CompileError::plan("The time range has an invalid date."));
        };
        return Ok(absolute(start, end, unit_interval("year"), Some("year")));
    }
    let text = word_form(raw);
    if let Some(m) = SINCE.captures(&text) {
        let year: i32 = m[1].parse().unwrap_or(1970);
        let start = NaiveDate::from_ymd_opt(year, 1, 1)
            .ok_or_else(|| CompileError::plan("The time range has an invalid date."))?;
        return Ok(Window {
            start: literal(start),
            end: tomorrow(),
            period: None,
            granularity: None,
            dates: None,
            in_progress: false,
        });
    }
    if let Some(unit) = to_date(&text) {
        return Ok(Window {
            start: trunc(unit),
            end: tomorrow(),
            period: Some(unit_interval(unit)),
            granularity: None,
            dates: None,
            in_progress: false,
        });
    }
    if let Some((position, unit)) = text.split_once('_')
        && matches!(position, "current" | "previous")
        && let Some(&unit) = UNITS.iter().find(|u| **u == unit)
    {
        let step = unit_interval(unit);
        return Ok(if position == "current" {
            Window {
                start: trunc(unit),
                end: plus(&trunc(unit), step),
                period: Some(step),
                granularity: Some(unit),
                dates: None,
                in_progress: unit != "day",
            }
        } else {
            Window {
                start: minus(&trunc(unit), step),
                end: trunc(unit),
                period: Some(step),
                granularity: Some(unit),
                dates: None,
                in_progress: false,
            }
        });
    }
    if let Some(m) = RECENT.captures(&text) {
        let count: i64 = m[1].parse().unwrap_or(0);
        let unit = UNITS
            .iter()
            .find(|u| **u == &m[2])
            .copied()
            .unwrap_or("day");
        if !(1..=max_count(unit)).contains(&count) {
            return Err(CompileError::plan(format!(
                "last_N_{unit}s supports N from 1 to {}.",
                max_count(unit)
            )));
        }
        let step = unit_interval(unit);
        let span = Interval {
            amount: step.amount * count,
            unit: step.unit,
        };
        return Ok(Window {
            start: minus(&trunc(unit), span),
            end: trunc(unit),
            period: Some(span),
            granularity: (count == 1).then_some(unit),
            dates: None,
            in_progress: false,
        });
    }
    Err(CompileError::plan(format!(
        "Unsupported time range {}. {RANGE_GRAMMAR_HELP}",
        repr(raw)
    )))
}

pub fn range_predicates(expression: &str, value: &str) -> Result<Vec<String>, CompileError> {
    let window = resolve(value)?;
    Ok(vec![
        format!("{expression} >= {}", window.start),
        format!("{expression} < {}", window.end),
    ])
}

fn comparison(kind: &str) -> Option<(Option<Interval>, Option<&'static str>)> {
    Some(match kind {
        "previous_period" => (None, None),
        "year_over_year" => (
            Some(Interval {
                amount: 1,
                unit: "YEAR",
            }),
            None,
        ),
        "quarter_over_quarter" => (
            Some(Interval {
                amount: 3,
                unit: "MONTH",
            }),
            Some("quarter"),
        ),
        "month_over_month" => (
            Some(Interval {
                amount: 1,
                unit: "MONTH",
            }),
            Some("month"),
        ),
        "week_over_week" => (
            Some(Interval {
                amount: 1,
                unit: "WEEK",
            }),
            Some("week"),
        ),
        _ => return None,
    })
}

/// `(current_start, current_end, prior_start, prior_end)` SQL for a comparison.
pub fn comparison_bounds(
    value: Option<&str>,
    compare: Option<&str>,
) -> Result<[String; 4], CompileError> {
    let Some(value) = value.filter(|v| !v.is_empty()) else {
        return Err(CompileError::plan(
            "Comparison needs an explicit time range.",
        ));
    };
    let kind = compare
        .filter(|c| !c.is_empty())
        .unwrap_or("previous_period")
        .to_lowercase();
    if kind == "custom" {
        return Err(CompileError::plan(
            "Custom comparison needs explicit bounded dates.",
        ));
    }
    let Some((shift, required)) = comparison(&kind) else {
        return Err(CompileError::plan(format!(
            "Unsupported comparison {}.",
            repr(compare.unwrap_or_default())
        )));
    };
    let window = resolve(value)?;
    if required.is_some() && window.granularity != required {
        return Err(CompileError::plan(format!(
            "{kind} is incompatible with semantic range {}.",
            repr(value)
        )));
    }
    let Some(shift) = shift.or(window.period) else {
        return Err(CompileError::plan(
            "An open-ended time range has no previous period to compare.",
        ));
    };
    if window.in_progress {
        let today_end = tomorrow();
        return Ok([
            window.start.clone(),
            today_end.clone(),
            minus(&window.start, shift),
            minus(&today_end, shift),
        ]);
    }
    let (prior_start, prior_end) = window.shifted(shift);
    Ok([window.start, window.end, prior_start, prior_end])
}

// ── Metadata and pinned execution windows ──────────────────────────────────

use chrono::{DateTime, NaiveDateTime, NaiveTime, Offset, TimeZone, Utc};
use chrono_tz::Tz;
use serde_json::{Value, json};

impl Window {
    /// The window as the app reads it: SQL bounds, period, calendar unit,
    /// literal dates for absolute ranges and whether it is still in progress.
    pub fn json(&self) -> Value {
        json!({
            "start": self.start,
            "end": self.end,
            "period": self.period.map(|p| json!({"amount": p.amount, "unit": p.unit})),
            "granularity": self.granularity,
            "start_date": self.dates.map(|(s, _)| s.format("%Y-%m-%d").to_string()),
            "end_date": self.dates.map(|(_, e)| e.format("%Y-%m-%d").to_string()),
            "in_progress": self.in_progress,
        })
    }
}

/// A range counted from the clock (`last_7_days`, `current_month`, `ytd`).
pub fn is_relative(value: &str) -> bool {
    let text = word_form(value);
    if to_date(&text).is_some() {
        return true;
    }
    if let Some((position, unit)) = text.split_once('_')
        && matches!(position, "current" | "previous")
        && UNITS.contains(&unit)
    {
        return true;
    }
    RECENT.is_match(&text)
}

fn calendar_start(value: NaiveDateTime, unit: &str, fiscal: u32, week_start: u32) -> NaiveDateTime {
    let mut day = value.date();
    if unit == "week" {
        let back =
            (i64::from(day.weekday().num_days_from_monday()) - i64::from(week_start)).rem_euclid(7);
        day -= Duration::days(back);
    } else if matches!(unit, "quarter" | "year") && fiscal != 1 {
        let year = day.year() - i32::from(day.month() < fiscal);
        let start = NaiveDate::from_ymd_opt(year, fiscal, 1).unwrap_or(day);
        let offset = if unit == "quarter" {
            ((i64::from(day.month()) - i64::from(fiscal)).rem_euclid(12) / 3) * 3
        } else {
            0
        };
        day = add_months(start, offset);
    } else if matches!(unit, "month" | "quarter" | "year") {
        let month = match unit {
            "year" => 1,
            "quarter" => 3 * ((day.month() - 1) / 3) + 1,
            _ => day.month(),
        };
        day = NaiveDate::from_ymd_opt(day.year(), month, 1).unwrap_or(day);
    }
    day.and_time(NaiveTime::MIN)
}

/// Moves a wall-clock time by a calendar interval: days and weeks as days,
/// months and years clamped to the month's length.
fn calendar_shift(value: NaiveDateTime, interval: Interval, direction: i64) -> NaiveDateTime {
    match interval.unit {
        "DAY" => value + Duration::days(direction * interval.amount),
        "WEEK" => value + Duration::days(direction * interval.amount * 7),
        unit => {
            let months = direction * interval.amount * if unit == "YEAR" { 12 } else { 1 };
            add_months(value.date(), months).and_time(value.time())
        }
    }
}

/// A wall-clock time in a zone: an ambiguous time takes its first offset and
/// a skipped time the offset before the change, as the app's calendar does.
pub(crate) fn zoned(zone: Tz, wall: NaiveDateTime) -> DateTime<Tz> {
    use chrono::LocalResult;
    match zone.from_local_datetime(&wall) {
        LocalResult::Single(t) => t,
        LocalResult::Ambiguous(first, _) => first,
        LocalResult::None => {
            let before = zone
                .from_local_datetime(&(wall - Duration::hours(3)))
                .earliest()
                .map(|t| t.offset().fix())
                .unwrap_or_else(|| zone.offset_from_utc_datetime(&wall).fix());
            let utc = wall - Duration::seconds(i64::from(before.local_minus_utc()));
            zone.from_utc_datetime(&utc)
        }
    }
}

fn iso(value: DateTime<Tz>) -> String {
    value.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

fn sql_bound(value: NaiveDateTime) -> String {
    format!("'{}'", value.format("%Y-%m-%d %H:%M:%S%.6f"))
}

fn window_value(zone: Tz, start: NaiveDateTime, end: NaiveDateTime) -> Value {
    json!({
        "start": iso(zoned(zone, start)),
        "end": iso(zoned(zone, end)),
        "sql": [sql_bound(start), sql_bound(end)],
    })
}

fn comparison_kind(kind: &str) -> bool {
    comparison(kind).is_some()
}

/// Pins a range to the caller's clock and local calendar: concrete windows
/// for the range and, with a comparison, the period it is compared with.
pub fn pin(
    value: &str,
    compare: Option<&str>,
    now: &str,
    timezone: &str,
    fiscal_start_month: i64,
    week_start: i64,
) -> Result<Value, CompileError> {
    let now = DateTime::parse_from_rfc3339(now)
        .map_err(|_| CompileError::plan("The execution clock must include a timezone."))?;
    if !(1..=12).contains(&fiscal_start_month) {
        return Err(CompileError::plan(
            "Fiscal start month must be between 1 and 12.",
        ));
    }
    if !(0..=6).contains(&week_start) {
        return Err(CompileError::plan(
            "Week start must be between Monday (0) and Sunday (6).",
        ));
    }
    let zone: Tz = timezone
        .parse()
        .map_err(|_| CompileError::plan("Use a named IANA timezone."))?;
    let (fiscal, week) = (fiscal_start_month as u32, week_start as u32);
    let now_zoned = now.with_timezone(&zone);
    let local = now_zoned.naive_local();
    let symbolic = resolve(value)?;
    let token = word_form(value);
    let (start, mut end) = if let Some((start, end)) = symbolic.dates {
        (start.and_time(NaiveTime::MIN), end.and_time(NaiveTime::MIN))
    } else if let Some(unit) = to_date(&token) {
        (calendar_start(local, unit, fiscal, week), local)
    } else if token.starts_with("since_") || value.trim().ends_with('+') {
        let day = if let Some(year) = token.strip_prefix("since_") {
            NaiveDate::from_ymd_opt(year.parse().unwrap_or(1970), 1, 1)
                .ok_or_else(|| CompileError::plan("The time range has an invalid date."))?
        } else {
            parse_date(value.trim().trim_end_matches('+'))?
        };
        (day.and_time(NaiveTime::MIN), local)
    } else if let Some((position, unit)) = token.split_once('_')
        && matches!(position, "current" | "previous")
        && UNITS.contains(&unit)
    {
        let boundary = calendar_start(local, unit, fiscal, week);
        if position == "current" {
            (boundary, local)
        } else {
            (calendar_shift(boundary, unit_interval(unit), -1), boundary)
        }
    } else {
        let m = RECENT
            .captures(&token)
            .ok_or_else(|| CompileError::plan("The time range is not supported."))?;
        let unit = UNITS
            .iter()
            .find(|u| **u == &m[2])
            .copied()
            .unwrap_or("day");
        let step = unit_interval(unit);
        let count: i64 = m[1].parse().unwrap_or(1);
        let end = calendar_start(local, unit, fiscal, week);
        let span = Interval {
            amount: step.amount * count,
            unit: step.unit,
        };
        (calendar_shift(end, span, -1), end)
    };
    end = end.min(local);
    if start >= end {
        return Err(CompileError::plan(
            "The execution window has no elapsed observations.",
        ));
    }
    let mut current = (start, end);
    let mut baseline = None;
    let mut warnings: Vec<&str> = vec![];
    if let Some(compare) = compare.filter(|c| !c.is_empty()) {
        let kind = compare.to_lowercase();
        comparison_bounds(Some(value), Some(&kind))?;
        if !comparison_kind(&kind) {
            return Err(CompileError::plan(format!(
                "Unsupported comparison {}.",
                repr(compare)
            )));
        }
        let shift = comparison(&kind)
            .and_then(|(s, _)| s)
            .or(symbolic.period)
            .ok_or_else(|| {
                CompileError::plan("An open-ended time range has no previous period to compare.")
            })?;
        let prior_start = calendar_shift(start, shift, -1);
        let period_end = symbolic.period.map_or(end, |p| calendar_shift(start, p, 1));
        let prior_end = calendar_shift(period_end, shift, -1);
        let current_span = end - start;
        let available = prior_end - prior_start;
        let shared = current_span.min(available);
        if shared < current_span {
            warnings.push("calendar_span_clamped");
        }
        current = (start, start + shared);
        let prior = (prior_start, prior_start + shared);
        if prior.1 > current.0 {
            return Err(CompileError::plan(
                "Comparison windows overlap; use nonoverlapping periods.",
            ));
        }
        let real = |w: (NaiveDateTime, NaiveDateTime)| {
            zoned(zone, w.1).with_timezone(&Utc) - zoned(zone, w.0).with_timezone(&Utc)
        };
        if real(current) != real(prior) {
            warnings.push("dst_duration_difference");
        }
        baseline = Some(prior);
    }
    Ok(json!({
        "now": iso(now_zoned),
        "timezone": timezone,
        "range": value,
        "comparison": compare,
        "current": window_value(zone, current.0, current.1),
        "baseline": baseline.map(|b| window_value(zone, b.0, b.1)),
        "warnings": warnings,
        "fiscal_start_month": fiscal_start_month,
        "week_start": week_start,
    }))
}

// ── Harmonized comparisons ─────────────────────────────────────────────────

static DATE_SPAN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\d{4})-(\d{2})-(\d{2})\.\.(\d{4})-(\d{2})-(\d{2})$").expect("regex")
});
static RECENT_UNIT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?:last|past|previous)[_ -](\d{1,4})[_ -]([a-z]+?)s?$").expect("regex")
});

fn comparison_unit(compare: &str) -> Option<&'static str> {
    match compare {
        "week_over_week" => Some("week"),
        "month_over_month" => Some("month"),
        "quarter_over_quarter" => Some("quarter"),
        "year_over_year" => Some("year"),
        _ => None,
    }
}

/// How many whole calendar units `start..=end` covers, when exactly whole.
fn whole_units(start: NaiveDate, end: NaiveDate, unit: &str) -> Option<i64> {
    if unit == "week" {
        let days = (end - start).num_days() + 1;
        return (days % 7 == 0 && start.weekday() == chrono::Weekday::Mon).then_some(days / 7);
    }
    let months = match unit {
        "month" => 1,
        "quarter" => 3,
        _ => 12,
    };
    if start.day() != 1 || !(start.month() - 1).is_multiple_of(months) {
        return None;
    }
    let following = end + Duration::days(1);
    if following.day() != 1 {
        return None;
    }
    let span = (i64::from(following.year()) - i64::from(start.year())) * 12
        + i64::from(following.month())
        - i64::from(start.month());
    let months = i64::from(months);
    if span <= 0 || span % months != 0 || (i64::from(following.month()) - 1) % months != 0 {
        return None;
    }
    Some(span / months)
}

fn range_token(start: NaiveDate, unit: &str) -> String {
    match unit {
        "month" => format!("{:04}-{:02}", start.year(), start.month()),
        "quarter" => format!("{:04}-Q{}", start.year(), (start.month() - 1) / 3 + 1),
        _ => format!("{:04}", start.year()),
    }
}

fn unit_days(unit: &str) -> i64 {
    match unit {
        "week" => 7,
        "month" => 31,
        _ => 92,
    }
}

/// A period comparison in the shape the compiler can answer: two named
/// periods become those periods as groups, a whole period written as dates
/// becomes that period, and a unit comparison over several periods becomes a
/// series by that unit.
pub fn harmonize(time: &super::plan::Time) -> super::plan::Time {
    use super::plan::Time;
    let (Some(range), Some(compare)) = (time.range.as_deref(), time.compare.as_deref()) else {
        return time.clone();
    };
    let unit = comparison_unit(compare);
    let span = DATE_SPAN.captures(range.trim()).and_then(|m| {
        let date = |y: &str, mo: &str, d: &str| {
            NaiveDate::from_ymd_opt(y.parse().ok()?, mo.parse().ok()?, d.parse().ok()?)
        };
        Some((date(&m[1], &m[2], &m[3])?, date(&m[4], &m[5], &m[6])?))
    });
    if DATE_SPAN.is_match(range.trim()) && span.is_none() {
        return time.clone();
    }
    if let Some((start, end)) = span {
        let units: Vec<&str> = unit.map_or(vec!["month", "quarter", "year"], |u| vec![u]);
        for candidate in units {
            let count = if end >= start {
                whole_units(start, end, candidate)
            } else {
                None
            };
            if count == Some(2) && (unit.is_some() || time.grain.is_none()) {
                return Time {
                    dimension: time.dimension.clone(),
                    grain: Some(candidate.to_owned()),
                    range: time.range.clone(),
                    compare: None,
                };
            }
            if count == Some(1) && unit.is_some() && candidate != "week" {
                return Time {
                    dimension: time.dimension.clone(),
                    grain: time.grain.clone(),
                    range: Some(range_token(start, candidate)),
                    compare: time.compare.clone(),
                };
            }
            if count.is_some_and(|c| c > 2) && unit.is_some() {
                return Time {
                    dimension: time.dimension.clone(),
                    grain: unit.map(str::to_owned),
                    range: time.range.clone(),
                    compare: None,
                };
            }
        }
        if unit.is_none() {
            return time.clone();
        }
    }
    let Some(unit) = unit.filter(|u| *u != "year") else {
        return time.clone();
    };
    let Ok(window) = resolve(range) else {
        return time.clone();
    };
    if window.granularity == Some(unit) {
        return time.clone();
    }
    let lowered = range.trim().to_lowercase();
    let recent = RECENT_UNIT.captures(&lowered);
    let longer = recent
        .as_ref()
        .is_some_and(|m| &m[2] == unit && m[1].parse::<i64>().unwrap_or(0) > 1)
        || span.is_some_and(|(start, end)| (end - start).num_days() + 1 > unit_days(unit));
    if longer {
        return Time {
            dimension: time.dimension.clone(),
            grain: Some(unit.to_owned()),
            range: time.range.clone(),
            compare: None,
        };
    }
    if window.period.is_some() {
        return Time {
            dimension: time.dimension.clone(),
            grain: time.grain.clone(),
            range: time.range.clone(),
            compare: Some("previous_period".to_owned()),
        };
    }
    time.clone()
}

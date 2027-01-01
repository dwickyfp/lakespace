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
    let kind = compare.unwrap_or("previous_period").to_lowercase();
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

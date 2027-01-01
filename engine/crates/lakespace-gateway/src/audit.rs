//! Structured audit records: one JSON object per line on stderr, after the
//! prefix `lakespace-gateway audit: `.
//!
//! Every record has `ts_ms` (Unix milliseconds), `event` and `outcome`; the
//! other fields appear when they apply:
//!
//! | field | meaning |
//! |---|---|
//! | `principal`, `role` | the signed-in principal and its active role |
//! | `session` | the gateway session ID: not the bearer token, and useless as one |
//! | `lakespace_session`, `scv`, `purpose` | from the identity assertion (`sid`, security context version, service purpose) |
//! | `service`, `service_role`, `owner`, `task` | a task worker acting as a task's owner: the service and its role, the owner (the session's `principal` once signed in) and the task |
//! | `method` | sign-in by `basic` or `assertion` |
//! | `query_id` | the statement's LakeSpace query ID |
//! | `trace_id`, `parent_span_id` | sampled W3C trace and calling span of this Flight SQL statement |
//! | `code`, `sqlstate` | the LakeSpace error of a failed statement |
//! | `reason`, `kid`, `jti` | why an assertion was refused, and which |
//! | `duration_ms` | how long the statement took to be ready |
//! | `protocol` | `spark_connect` for a Spark Connect call (Flight SQL has none) |
//! | `operation_id` | the Spark Connect client's operation ID |
//! | `plan_digest` | SHA-256 of the Spark plan as sent: identifies it, shows nothing of it |
//! | `statement_text` | a statement's literal-free text (`lakespace_sql::audit_text`): every value written `?`, the grantee of a `GRANT` or `REVOKE` hidden; absent when the statement is not one the audit shows |
//!
//! Never in a record: a password, a token, an assertion, a statement's text
//! as written or a value it reads or writes. Events: `sign_in`, `statement`, `session_closed`,
//! `authorize_create_model`, `authorize_create_semantic_view`, `analyze_statements`, `analyze_audit_text`, `execute_task` (a manual
//! task run queued: `principal` and `role` are the requester and its active
//! role, `owner` the task's owner role, `object` the task and `task` the
//! run ID).

use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use tonic::metadata::MetadataMap;

/// Correlation only. Keep the two validated IDs together, never the header.
#[derive(Debug, Serialize)]
pub struct StatementTrace {
    trace_id: String,
    parent_span_id: String,
}

impl StatementTrace {
    pub(crate) fn from_metadata(metadata: &MetadataMap) -> Option<Self> {
        let mut values = metadata.get_all("traceparent").iter();
        let value = values.next()?.to_str().ok()?;
        // Version 00 has exactly four fields. Reject ambiguous metadata
        // rather than attributing the statement to one of several callers.
        if values.next().is_some() || value.len() != 55 {
            return None;
        }
        let mut fields = value.strip_prefix("00-")?.split('-');
        let trace = fields.next()?;
        let span = fields.next()?;
        let flags = fields.next()?;
        let hex = |s: &str, len| {
            s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        };
        if !hex(trace, 32)
            || !hex(span, 16)
            || !hex(flags, 2)
            || trace.bytes().all(|b| b == b'0')
            || span.bytes().all(|b| b == b'0')
            || u8::from_str_radix(flags, 16).ok()? & 1 == 0
        {
            return None;
        }
        Some(Self {
            trace_id: trace.to_owned(),
            parent_span_id: span.to_owned(),
        })
    }
}

/// One audit record. Empty fields are left out.
#[derive(Debug, Default, Serialize)]
pub struct AuditRecord<'a> {
    pub event: &'a str,
    pub outcome: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub principal: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lakespace_session: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scv: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<&'a str>,
    /// The service principal acting as `owner` for `task`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_role: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub autopilot_job: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub autopilot_sandbox_job: Option<&'a str>,
    /// The Feature View a scheduled build runs for, as the view's owner.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feature_view: Option<&'a str>,
    /// The Studio agent automation a scheduled run acts for, as its owner.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub automation: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_id: Option<&'a str>,
    #[serde(flatten)]
    pub trace: Option<&'a StatementTrace>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sqlstate: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<&'a str>,
    /// An engine object, by its object catalog ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object: Option<&'a str>,
    /// The workload pool a statement ran in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kid: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub jti: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Stream completion fields. Pool samples are shared across concurrent statements.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_partitions: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_poll_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_batch_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_poll_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepare_after_admission_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_reserved_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pool_spill_bytes: Option<u64>,
    /// Local plan counters only when the workload pool opts in.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory: Option<lakespace_sql::plan::progress::memory::MemorySnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protocol: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub plan_digest: Option<&'a str>,
    /// SHA-256 of an analysed script's text (`analyze_statements`); the
    /// text itself is never recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text_sha256: Option<&'a str>,
    /// A statement's text with every value replaced by `?`
    /// ([`lakespace_sql::audit_text::literal_free`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statement_text: Option<&'a str>,
    /// How many statements an analysed script holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub statements: Option<u64>,
}

impl AuditRecord<'_> {
    /// The record as its JSON line, with the time.
    pub fn line(&self) -> String {
        let ts_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut value = serde_json::to_value(self).unwrap_or_default();
        if let Some(map) = value.as_object_mut() {
            map.insert("ts_ms".into(), ts_ms.into());
        }
        format!("lakespace-gateway audit: {value}")
    }

    /// Writes the record to stderr.
    pub fn emit(&self) {
        eprintln!("{}", self.line());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const SPAN: &str = "00f067aa0ba902b7";

    fn audit(headers: &[&str]) -> serde_json::Value {
        let mut metadata = MetadataMap::new();
        for header in headers {
            metadata.append("traceparent", header.parse().unwrap());
        }
        let trace = StatementTrace::from_metadata(&metadata);
        let record = AuditRecord {
            event: "statement",
            outcome: "ok",
            trace: trace.as_ref(),
            ..Default::default()
        };
        serde_json::to_value(record).unwrap()
    }

    #[test]
    fn only_sampled_statement_ids_reach_the_audit() {
        for flags in ["01", "03"] {
            assert_eq!(
                audit(&[&format!("00-{TRACE}-{SPAN}-{flags}")]),
                serde_json::json!({
                    "event": "statement", "outcome": "ok",
                    "trace_id": TRACE, "parent_span_id": SPAN,
                })
            );
        }
        assert_eq!(
            audit(&[]),
            serde_json::json!({"event":"statement", "outcome":"ok"})
        );
    }

    #[test]
    fn invalid_or_ambiguous_metadata_is_omitted_without_echoing_it() {
        let valid = format!("00-{TRACE}-{SPAN}-01");
        let plain = audit(&[]);
        assert_eq!(audit(&[&valid, &valid]), plain);
        for header in [
            format!("00-{TRACE}-{SPAN}-00"),
            format!("00-{TRACE}-{SPAN}-02"),
            format!("00-{TRACE}-{SPAN}-+1"),
            format!("ff-{TRACE}-{SPAN}-01"),
            format!("00-{}-{SPAN}-01", "0".repeat(32)),
            format!("00-{TRACE}-{}-01", "0".repeat(16)),
            format!("00-{TRACE}-{}-01", SPAN.to_uppercase()),
            format!("00-{}-{SPAN}-01", TRACE.to_uppercase()),
            format!("00-{TRACE}-not-a-valid-span-01"),
            format!("{valid}-extra"),
            "Bearer private".into(),
        ] {
            assert_eq!(audit(&[&header]), plain);
        }
    }
}

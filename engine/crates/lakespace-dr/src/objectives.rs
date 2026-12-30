//! Compare a completed recovery drill with the W5 R13 time objectives.
//! This offline calculation neither authorizes writes nor changes the restore.

use std::path::Path;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::{Result, checkpoint, fail, restore};

const HOUR_MS: u64 = 3_600_000;
pub(crate) const RPO_MS: u64 = 24 * HOUR_MS;

#[derive(Deserialize)]
struct Report {
    format: String,
    drill: String,
    checkpoint_id: String,
    status: String,
    reasons: Vec<String>,
    blocked_tables: Vec<String>,
    checks: Vec<Check>,
    incident_source: String,
    recovery_point_ms: u64,
    incident_at_ms: u64,
    restore_started_at_ms: u64,
    restore_finished_at_ms: u64,
    rpo_ms: u64,
    rto_ms: u64,
}

#[derive(Deserialize)]
struct Check {
    ok: bool,
}

/// Read only the named checkpoint and restore report. The operator supplies
/// the incident class and the observed time when writes became available.
pub async fn assess(dir: &Path, name: &str, loss: &str, resumed_ms: u64) -> Result<Value> {
    restore::targets(name)?;
    let manifest = restore::read_manifest(dir).await?;
    let bytes = tokio::fs::read(dir.join(format!("restore-{name}.json")))
        .await
        .map_err(|_| fail("missing or unreadable restore report"))?;
    let report: Report =
        serde_json::from_slice(&bytes).map_err(|_| fail("incomplete restore timing evidence"))?;
    report.compare(&manifest, name, loss, resumed_ms, checkpoint::now_ms())
}

impl Report {
    fn compare(
        &self,
        manifest: &Value,
        name: &str,
        loss: &str,
        resumed: u64,
        now: u64,
    ) -> Result<Value> {
        let rto_limit = match loss {
            "host" => 4 * HOUR_MS,
            "service" => HOUR_MS,
            _ => return Err(fail("loss must be host or service")),
        };
        if manifest["format"] != checkpoint::FORMAT
            || manifest["status"] != "VERIFIED"
            || self.format != "lakespace-dr-restore/2"
            || self.drill != name
            || uuid::Uuid::parse_str(&self.checkpoint_id).is_err()
            || manifest["checkpoint_id"] != self.checkpoint_id
            || manifest["recovery_point_ms"] != self.recovery_point_ms
            || self.status != "VERIFIED"
            || !self.reasons.is_empty()
            || !self.blocked_tables.is_empty()
            || self.checks.is_empty()
            || !self.checks.iter().all(|check| check.ok)
        {
            return Err(fail(
                "a matching verified checkpoint and restore are required",
            ));
        }
        if self.incident_source != "recorded" {
            return Err(fail("the restore needs a recorded incident time"));
        }
        if manifest["created_at_ms"]
            .as_u64()
            .is_none_or(|time| time > self.incident_at_ms)
            || self.recovery_point_ms.checked_add(self.rpo_ms) != Some(self.incident_at_ms)
            || self.incident_at_ms > self.restore_started_at_ms
            || self.restore_started_at_ms > self.restore_finished_at_ms
            || self.restore_finished_at_ms > resumed
            || resumed > now
            // Allow one millisecond for clock precision at the sample boundaries.
            || self.rto_ms > (self.restore_finished_at_ms - self.restore_started_at_ms).saturating_add(1)
        {
            return Err(fail("inconsistent recovery timeline"));
        }
        let rto = resumed - self.incident_at_ms;
        let rpo_met = self.rpo_ms <= RPO_MS;
        let rto_met = rto <= rto_limit;
        Ok(json!({
            "format": "lakespace-dr-objectives/1",
            "status": if rpo_met && rto_met { "MET" } else { "MISSED" },
            "checkpoint_id": self.checkpoint_id, "drill": name, "loss": loss,
            "recovery_point_ms": self.recovery_point_ms, "incident_at_ms": self.incident_at_ms,
            "writes_resumed_at_ms": resumed, "scratch_restore_ms": self.rto_ms,
            "rpo_ms": self.rpo_ms, "rpo_target_ms": RPO_MS, "rpo_met": rpo_met,
            "rto_ms": rto, "rto_target_ms": rto_limit, "rto_met": rto_met,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::{MANIFEST, MANIFEST_DIGEST};

    const POINT: u64 = 100_000;
    const ID: &str = "01900000-0000-7000-8000-000000000001";

    fn manifest() -> Value {
        json!({
            "format": checkpoint::FORMAT, "status": "VERIFIED", "checkpoint_id": ID,
            "recovery_point_ms": POINT, "created_at_ms": POINT + 10
        })
    }

    fn report(rpo: u64) -> Value {
        let incident = POINT + rpo;
        json!({
            "format": "lakespace-dr-restore/2", "status": "VERIFIED", "checkpoint_id": ID,
            "drill": "test", "checks": [{"ok": true}], "reasons": [], "blocked_tables": [],
            "recovery_point_ms": POINT, "incident_at_ms": incident, "incident_source": "recorded",
            "restore_started_at_ms": incident + 1000, "restore_finished_at_ms": incident + 1500,
            "rpo_ms": rpo, "rto_ms": 500,
        })
    }

    #[tokio::test]
    async fn objectives_include_the_whole_outage_and_do_not_change_verification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let bytes = serde_json::to_vec(&manifest()).unwrap();
        std::fs::write(path.join(MANIFEST_DIGEST), crate::sha256(&bytes)).unwrap();
        std::fs::write(path.join(MANIFEST), bytes).unwrap();
        let file = path.join("restore-test.json");
        for (loss, limit) in [("host", 4 * HOUR_MS), ("service", HOUR_MS)] {
            for (gap, elapsed, expected) in [
                (RPO_MS, limit, "MET"),
                (RPO_MS + 1, limit, "MISSED"),
                (RPO_MS, limit + 1, "MISSED"),
            ] {
                let original = report(gap).to_string();
                std::fs::write(&file, &original).unwrap();
                let result = assess(path, "test", loss, POINT + gap + elapsed)
                    .await
                    .unwrap();
                assert_eq!(result["status"], expected);
                assert_eq!(result["rpo_met"], gap <= RPO_MS);
                assert_eq!(result["rto_met"], elapsed <= limit);
                assert_eq!(result["rto_ms"], elapsed);
                assert_eq!(result["scratch_restore_ms"], 500);
                assert_eq!(std::fs::read_to_string(&file).unwrap(), original);
            }
        }
        assert!(assess(path, "../test", "host", 0).await.is_err());
    }

    #[test]
    fn inconsistent_or_held_reports_cannot_meet_an_objective() {
        let end = POINT + HOUR_MS;
        let valid = report(5000);
        for (field, value) in [
            ("status", json!("SAFE_HOLD")),
            ("checkpoint_id", json!(uuid::Uuid::new_v4().to_string())),
            ("drill", json!("other")),
            ("blocked_tables", json!(["t"])),
            ("reasons", json!(["hold"])),
            ("checks", json!([])),
            ("checks", json!([{"ok":false}])),
            ("incident_source", json!("restore_start")),
            ("rpo_ms", json!(0)),
            ("recovery_point_ms", json!(POINT - 1)),
            ("incident_at_ms", json!(u64::MAX)),
            ("restore_finished_at_ms", json!(POINT)),
            ("restore_started_at_ms", json!(0)),
            ("rto_ms", json!(502)),
            ("rto_ms", json!(u64::MAX)),
        ] {
            let mut invalid = valid.clone();
            invalid[field] = value;
            let report: Report = serde_json::from_value(invalid).unwrap();
            assert!(
                report
                    .compare(&manifest(), "test", "host", end, end)
                    .is_err(),
                "{field}"
            );
        }
        let report: Report = serde_json::from_value(valid).unwrap();
        for (loss, resumed) in [("service", POINT), ("host", end + 1), ("unknown", end)] {
            assert!(
                report
                    .compare(&manifest(), "test", loss, resumed, end)
                    .is_err()
            );
        }
    }
}

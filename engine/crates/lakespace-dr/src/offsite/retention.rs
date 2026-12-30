//! Verify Object Lock on the actual bytes of a complete off-host copy.
//! A bucket default alone says nothing about versions already in the bucket.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use chrono::DateTime;
use futures::{StreamExt, TryStreamExt, stream};
use http::HeaderMap;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{Target, checkpoint_files, objects};
use crate::checkpoint::{FORMAT, INVENTORY, MANIFEST, MANIFEST_DIGEST, now_ms};
use crate::restore::read_manifest_and_marker;
use crate::{Result, fail, sha256};

const DAYS: u64 = 90;
const WINDOW_MS: u64 = DAYS * 86_400_000;
// HTTP Last-Modified omits the fraction of a second. Count coverage from
// the end of that second, even when the lock deadline has subsecond precision.
const WRITE_PRECISION_MS: u64 = 1_000;

struct Lock {
    written_ms: u64,
    until_ms: u64,
    governance: bool,
}

fn version(headers: &HeaderMap) -> Result<&str> {
    let mut values = headers.get_all("x-amz-version-id").iter();
    values
        .next()
        .and_then(|v| v.to_str().ok())
        .filter(|v| {
            !v.trim().is_empty()
                && !v.trim().eq_ignore_ascii_case("null")
                && values.next().is_none()
        })
        .ok_or_else(|| fail("object lock requires a versioned object"))
}

fn lock_headers(headers: &HeaderMap) -> Result<Lock> {
    let header = |name: &str| {
        let mut values = headers.get_all(name).iter();
        let value = values.next().and_then(|v| v.to_str().ok());
        value
            .filter(|s| !s.trim().is_empty() && values.next().is_none())
            .ok_or_else(|| fail(format!("missing or ambiguous object lock evidence: {name}")))
    };
    let governance = match header("x-amz-object-lock-mode")? {
        "COMPLIANCE" => false,
        "GOVERNANCE" => true,
        _ => return Err(fail("unknown object lock mode")),
    };
    version(headers)?;
    let written_ms = DateTime::parse_from_rfc2822(header("last-modified")?)
        .ok()
        .and_then(|t| u64::try_from(t.timestamp_millis()).ok())
        .ok_or_else(|| fail("invalid object lock modification time"))?;
    let until_ms = DateTime::parse_from_rfc3339(header("x-amz-object-lock-retain-until-date")?)
        .ok()
        .and_then(|t| u64::try_from(t.timestamp_millis()).ok())
        .ok_or_else(|| fail("invalid object lock retention deadline"))?;
    Ok(Lock {
        written_ms,
        until_ms,
        governance,
    })
}

// RustFS exposes lock headers only on HEAD. Match the version on GET so
// an intervening upload cannot mix one version's lock with another's bytes.
async fn verify_version(
    target: &Target,
    client: &reqwest::Client,
    key: &str,
    digest: &str,
) -> Result<Lock> {
    // Never put the signed URL, response body or transport error in a report.
    let refused = || fail(format!("object lock verification failed for {key}"));
    let stat = target
        .op
        .presign_stat(key, Duration::from_secs(60))
        .await
        .map_err(|_| refused())?;
    let request: http::Request<Vec<u8>> = stat.into();
    let metadata = client
        .execute(request.try_into().map_err(|_| refused())?)
        .await
        .map_err(|_| refused())?;
    if metadata.status() != http::StatusCode::OK {
        return Err(refused());
    }
    let lock = lock_headers(metadata.headers()).map_err(|e| fail(format!("{key}: {e}")))?;
    let signed = target
        .op
        .presign_read(key, Duration::from_secs(60))
        .await
        .map_err(|_| refused())?;
    let request: http::Request<Vec<u8>> = signed.into();
    let mut response = client
        .execute(request.try_into().map_err(|_| refused())?)
        .await
        .map_err(|_| refused())?;
    if response.status() != http::StatusCode::OK {
        return Err(refused());
    }
    if version(metadata.headers())? != version(response.headers())? {
        return Err(fail(format!(
            "{key}: object lock version changed during verification"
        )));
    }
    let mut hash = Sha256::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| refused())? {
        hash.update(chunk);
    }
    if hex::encode(hash.finalize()) != digest {
        return Err(fail(format!(
            "{key}: object lock bytes do not match the checkpoint"
        )));
    }
    Ok(lock)
}

#[derive(Default)]
struct Coverage {
    last_write_ms: u64,
    first_expiry_ms: Option<u64>,
    governance: usize,
    versions: usize,
}

impl Coverage {
    fn include(&mut self, lock: Lock) {
        self.last_write_ms = self.last_write_ms.max(lock.written_ms);
        self.first_expiry_ms = Some(self.first_expiry_ms.unwrap_or(u64::MAX).min(lock.until_ms));
        self.governance += usize::from(lock.governance);
        self.versions += 1;
    }

    fn deadline(&self, now: u64) -> Result<u64> {
        // The complete set must be locked together, including the marker
        // written after the data. Individual 90-day windows can overlap less.
        self.first_expiry_ms
            .filter(|until| {
                self.last_write_ms <= now
                    && *until > now
                    && until.saturating_sub(self.last_write_ms) >= WINDOW_MS + WRITE_PRECISION_MS
            })
            .ok_or_else(|| fail("object lock does not prove 90 days for the complete copy"))
    }
}

/// Verify the current versions against a trusted checkpoint without changing
/// the bucket, the checkpoint, or the ability to fetch an unlocked backup.
pub async fn verify_retention(target: &Target, dir: &Path) -> Result<Value> {
    let (manifest, marker) = read_manifest_and_marker(dir).await?;
    if manifest["format"] != FORMAT || manifest["status"] != "VERIFIED" {
        return Err(fail(
            "object lock verification requires a VERIFIED v2 checkpoint",
        ));
    }
    let id = manifest["checkpoint_id"]
        .as_str()
        .filter(|id| uuid::Uuid::parse_str(id).is_ok())
        .ok_or_else(|| fail("the manifest has no checkpoint ID"))?;
    let inventory = tokio::fs::read_to_string(dir.join(INVENTORY))
        .await
        .map_err(|_| fail("missing checkpoint inventory"))?;
    let mut files = checkpoint_files(dir, &manifest).await?;
    for (name, expected) in &files {
        if (*name == INVENTORY && sha256(inventory.as_bytes()) != *expected)
            || (*name == MANIFEST && marker.trim() != expected)
        {
            return Err(fail("checkpoint inventory or manifest changed"));
        }
    }
    let entries = objects(&inventory)?;
    if manifest["catalog"]["files"].as_u64() != Some(entries.len() as u64) {
        return Err(fail(
            "checkpoint inventory count does not match the manifest",
        ));
    }
    let distinct: BTreeSet<_> = entries.into_iter().map(|o| o.digest).collect();
    files.push((MANIFEST_DIGEST, sha256(marker.as_bytes())));
    let expected = files
        .into_iter()
        .map(|(name, digest)| (format!("{id}/{name}"), digest))
        .chain(
            distinct
                .into_iter()
                .map(|digest| (format!("{id}/objects/{digest}"), digest)),
        );
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| fail("cannot initialize the object lock client"))?;
    let mut checks = stream::iter(expected)
        .map(|(key, digest)| {
            let client = &client;
            async move { verify_version(target, client, &key, &digest).await }
        })
        .buffer_unordered(4);
    let mut coverage = Coverage::default();
    while let Some(lock) = checks.try_next().await? {
        coverage.include(lock);
    }
    let checked_ms = now_ms();
    let until = coverage.deadline(checked_ms)?;
    Ok(json!({
        "format": "lakespace-dr-retention/1", "status": "VERIFIED",
        "checkpoint_id": id, "manifest_sha256": marker.trim(),
        "target": format!("{}{id}/", target.url()), "checked_at_ms": checked_ms,
        "versions_checked": coverage.versions, "governance_versions": coverage.governance,
        "compliance_versions": coverage.versions - coverage.governance,
        "last_write_ms": coverage.last_write_ms, "earliest_expiry_ms": until,
        "required_days": DAYS
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-amz-object-lock-mode", "COMPLIANCE"),
            ("x-amz-version-id", "version-1"),
            ("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT"),
            (
                "x-amz-object-lock-retain-until-date",
                "2025-04-01T00:00:00Z",
            ),
        ] {
            headers.insert(name, value.parse().unwrap());
        }
        headers
    }

    #[test]
    fn lock_evidence_must_be_complete_and_unambiguous() {
        let mut h = headers();
        let lock = lock_headers(&h).unwrap();
        assert!(!lock.governance);
        assert_eq!(lock.until_ms - lock.written_ms, WINDOW_MS);
        let mut coverage = Coverage::default();
        let checked = lock.written_ms + 1000;
        coverage.include(lock);
        assert!(coverage.deadline(checked).is_err());
        h.insert("x-amz-object-lock-mode", "GOVERNANCE".parse().unwrap());
        assert!(lock_headers(&h).unwrap().governance);
        for (name, value) in &h {
            let mut copy = h.clone();
            copy.remove(name);
            assert!(lock_headers(&copy).is_err());
            copy.insert(name, "null".parse().unwrap());
            assert!(lock_headers(&copy).is_err());
            copy.append(name, value.clone());
            assert!(lock_headers(&copy).is_err());
        }
    }

    #[test]
    fn all_versions_must_share_a_live_ninety_day_window() {
        let mut coverage = Coverage::default();
        assert!(coverage.deadline(1).is_err());
        coverage.include(Lock {
            written_ms: 10,
            until_ms: WINDOW_MS + 1010,
            governance: true,
        });
        assert_eq!(coverage.deadline(10).unwrap(), WINDOW_MS + 1010);
        assert!(coverage.deadline(9).is_err());
        assert!(coverage.deadline(WINDOW_MS + 1010).is_err());
        coverage.include(Lock {
            written_ms: 11,
            until_ms: WINDOW_MS + 1011,
            governance: false,
        });
        assert!(coverage.deadline(11).is_err());
    }
}

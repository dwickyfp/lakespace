//! Notification integrations: the sealed webhook URLs behind
//! `CREATE NOTIFICATION INTEGRATION` (grammar/ddl.md §5a) and the worker
//! that delivers queued messages.
//!
//! - **Sealed URLs.** A webhook URL usually carries the service's token. It
//!   is sealed with AES-256-GCM under the gateway's notification key (the
//!   file [`KEY_FILE_ENV`] names: 32 bytes as 64 hex digits), with the
//!   integration's ID as additional data, so a sealed URL cannot be moved to
//!   another integration. The row keeps `nonce || ciphertext || tag` and the
//!   key's ID (the first 16 hex digits of its SHA-256), never the key. A
//!   gateway without the key does not serve integrations; one with another
//!   key fails the messages of integrations it cannot open ("the URL cannot
//!   be read with this gateway's key") and delivers nothing.
//! - **Delivery.** Each gateway claims due messages under a lease, posts
//!   each one and records the outcome under its claim (the attempt number
//!   fences a worker whose lease lapsed). The host is resolved first, every
//!   address it resolves to is checked against the internal ranges, and the
//!   client connects only to a checked address, so a name that resolves to
//!   an internal address (or is changed to one between checks) is never
//!   reached. HTTPS only, no proxy, no redirect, 10 seconds per attempt. A
//!   2xx answer delivers the message; 408, 429, 5xx and network failures are
//!   tried again after 30 seconds, doubling up to an hour, 8 attempts in
//!   all; anything else fails it at once. Only a fixed reason is kept
//!   (`HTTP 404`, `timed out`), never an answer body.
//! - **Email.** An integration of `TYPE = EMAIL` seals its SMTP relay URL
//!   the same way and delivers through [`crate::smtp`], with the same
//!   retries, to the recipients a message names that are still among its
//!   allowed recipients, or to all of them.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use async_trait::async_trait;
use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use lakespace_sql::error::{ErrorCode, LakeSpaceError, Result};
use lakespace_sql::plan::notifications::{
    EmailSettings, IntegrationChange, IntegrationInfo, NewIntegration, NotificationCatalog,
    OutgoingMessage, internal_address, webhook_url,
};
use zeroize::Zeroizing;

use crate::objects::ObjectCatalog;
use crate::objects::notifications::{ClaimedNotification, Delivery, SealedUrl};

/// The environment variable naming the notification key's file.
pub const KEY_FILE_ENV: &str = "LAKESPACE_NOTIFICATION_KEY_FILE";

/// Attempts before a message fails for good.
pub const MAX_ATTEMPTS: i32 = 8;
const FIRST_RETRY: Duration = Duration::from_secs(30);
const LONGEST_RETRY: Duration = Duration::from_secs(3600);
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
const CLAIM_LEASE: Duration = Duration::from_secs(60);
const CLAIM_BATCH: i64 = 16;
const POLL: Duration = Duration::from_secs(2);
/// Delivered and failed messages are kept this long.
const KEEP: Duration = Duration::from_secs(30 * 86_400);

/// Seals and opens webhook URLs under the notification key.
pub struct Sealer {
    key: LessSafeKey,
    key_id: String,
    random: SystemRandom,
}

impl Sealer {
    /// The key from 64 hex digits (surrounding whitespace ignored).
    pub fn from_hex(text: &str) -> std::result::Result<Self, String> {
        let text = text.trim();
        if text.len() != 64 || !text.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err("the notification key must be 32 bytes written as 64 hex digits".into());
        }
        let bytes = Zeroizing::new(
            (0..32)
                .map(|i| u8::from_str_radix(&text[2 * i..2 * i + 2], 16))
                .collect::<std::result::Result<Vec<u8>, _>>()
                .map_err(|_| "the notification key is not hex")?,
        );
        let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &bytes);
        let key_id = digest.as_ref()[..8]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let key = LessSafeKey::new(
            UnboundKey::new(&AES_256_GCM, &bytes).map_err(|_| "invalid notification key")?,
        );
        Ok(Self {
            key,
            key_id,
            random: SystemRandom::new(),
        })
    }

    /// The key from the file [`KEY_FILE_ENV`] names; `None` without one.
    pub fn from_env() -> std::result::Result<Option<Self>, String> {
        let Some(path) = std::env::var_os(KEY_FILE_ENV) else {
            return Ok(None);
        };
        let text = Zeroizing::new(
            std::fs::read_to_string(&path).map_err(|_| format!("{KEY_FILE_ENV} cannot be read"))?,
        );
        Self::from_hex(&text).map(Some)
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    /// Seals `url` for the integration `id`.
    pub fn seal(&self, id: &str, url: &str) -> Result<Vec<u8>> {
        let mut nonce = [0u8; NONCE_LEN];
        self.random.fill(&mut nonce).map_err(|_| sealing())?;
        let mut sealed = url.as_bytes().to_vec();
        self.key
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(nonce),
                Aad::from(id.as_bytes()),
                &mut sealed,
            )
            .map_err(|_| sealing())?;
        let mut out = nonce.to_vec();
        out.extend_from_slice(&sealed);
        Ok(out)
    }

    /// Opens a URL sealed for the integration `id`; `None` when it was
    /// sealed with another key, for another integration or is damaged.
    pub fn open(&self, id: &str, key_id: &str, sealed: &[u8]) -> Option<Zeroizing<String>> {
        if key_id != self.key_id || sealed.len() <= NONCE_LEN {
            return None;
        }
        let (nonce, body) = sealed.split_at(NONCE_LEN);
        let nonce = Nonce::try_assume_unique_for_key(nonce).ok()?;
        let mut body = Zeroizing::new(body.to_vec());
        let plain = self
            .key
            .open_in_place(nonce, Aad::from(id.as_bytes()), &mut body)
            .ok()?;
        String::from_utf8(plain.to_vec()).ok().map(Zeroizing::new)
    }
}

fn sealing() -> LakeSpaceError {
    LakeSpaceError::new(ErrorCode::Internal, "the URL could not be sealed")
}

/// The account's integrations, served from the engine database.
pub struct Notifications {
    objects: ObjectCatalog,
    sealer: Sealer,
}

impl Notifications {
    pub async fn connect(db: &str, sealer: Sealer) -> Result<Self> {
        Ok(Self {
            objects: ObjectCatalog::connect(db).await?,
            sealer,
        })
    }

    fn sealed(
        &self,
        id: &str,
        url: &lakespace_sql::plan::notifications::WebhookUrl,
    ) -> Result<SealedUrl> {
        Ok(SealedUrl {
            host: url.host().to_owned(),
            sealed: self.sealer.seal(id, url.expose())?,
            key_id: self.sealer.key_id().to_owned(),
        })
    }

    /// Delivers due messages until the process ends.
    pub fn run(self: Arc<Self>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut last_prune = std::time::Instant::now();
            loop {
                match self.deliver_due().await {
                    Ok(0) => tokio::time::sleep(POLL).await,
                    Ok(_) => {}
                    Err(e) => {
                        log::warn!("notification delivery: {}", e.code);
                        tokio::time::sleep(POLL).await;
                    }
                }
                if last_prune.elapsed() > Duration::from_secs(3600) {
                    last_prune = std::time::Instant::now();
                    if let Err(e) = self.objects.prune_notifications(KEEP).await {
                        log::warn!("notification pruning: {}", e.code);
                    }
                }
            }
        })
    }

    /// Claims and delivers one batch; returns how many were claimed.
    pub async fn deliver_due(&self) -> Result<usize> {
        let claimed = self
            .objects
            .claim_notifications(CLAIM_BATCH, CLAIM_LEASE)
            .await?;
        let n = claimed.len();
        let sends = claimed.into_iter().map(|c| async move {
            let outcome = self.deliver(&c).await;
            if let Err(e) = self
                .objects
                .finish_notification(&c.id, c.attempt, &outcome)
                .await
            {
                log::warn!("notification {}: outcome not recorded: {}", c.id, e.code);
            }
        });
        futures::future::join_all(sends).await;
        Ok(n)
    }

    async fn deliver(&self, c: &ClaimedNotification) -> Delivery {
        let Ok(Some(target)) = self.objects.delivery_target(&c.integration_id).await else {
            return Delivery::Failed("the integration no longer exists".into());
        };
        let sealed = &target.sealed;
        let Some(url) = self
            .sealer
            .open(&c.integration_id, &sealed.key_id, &sealed.sealed)
        else {
            return Delivery::Failed("the URL cannot be read with this gateway's key".into());
        };
        let outcome = if target.integration_type == "EMAIL" {
            match mail(&target, c) {
                Ok(mail) => crate::smtp::deliver(&url, &mail, &Resolver).await,
                Err(why) => Err(Attempt::Refused(why)),
            }
        } else {
            post(&url, &c.id, &body(&target.name, c), &Resolver).await
        };
        match outcome {
            Ok(()) => Delivery::Sent,
            Err(Attempt::Retry(why)) if c.attempt < MAX_ATTEMPTS => {
                Delivery::Retry(retry_delay(c.attempt), why)
            }
            Err(Attempt::Retry(why) | Attempt::Refused(why)) => Delivery::Failed(why),
        }
    }
}

/// The mail of message `c` to an email integration: to the recipients it
/// names that the integration still allows, or to every allowed one.
pub fn mail(
    target: &crate::objects::notifications::DeliveryTarget,
    c: &ClaimedNotification,
) -> std::result::Result<crate::smtp::Mail, String> {
    let from = target
        .from_address
        .clone()
        .ok_or("the integration has no sender address")?;
    let named: Option<Vec<String>> = c.details.get("recipients").and_then(|r| {
        r.as_array().map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
    });
    let to: Vec<String> = match named {
        Some(named) => target
            .allowed_recipients
            .iter()
            .filter(|a| named.iter().any(|n| n.eq_ignore_ascii_case(a)))
            .cloned()
            .collect(),
        None => target.allowed_recipients.clone(),
    };
    if to.is_empty() {
        return Err("no recipient of the message is allowed any more".into());
    }
    let subject = c
        .details
        .get("subject")
        .and_then(|s| s.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("LakeSpace {}: {}", c.source, c.source_id));
    Ok(crate::smtp::Mail {
        id: c.id.clone(),
        from,
        to,
        subject,
        text: c.message.clone(),
    })
}

/// The wait after failed attempt `attempt` (from 1): 30 seconds, doubling,
/// at most an hour.
pub fn retry_delay(attempt: i32) -> Duration {
    let doublings = u32::try_from(attempt.saturating_sub(1))
        .unwrap_or(0)
        .min(16);
    (FIRST_RETRY * 2u32.pow(doublings)).min(LONGEST_RETRY)
}

/// The JSON body of a message: `text` (Slack, Teams workflows), `content`
/// (Discord) and a `lakespace` object for any other receiver.
pub fn body(integration: &str, c: &ClaimedNotification) -> serde_json::Value {
    let at = c
        .created_at
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default();
    serde_json::json!({
        "text": c.message,
        "content": c.message,
        "lakespace": {
            "notification_id": c.id,
            "integration": integration,
            "source": c.source,
            "source_id": c.source_id,
            "created_at": chrono::DateTime::<chrono::Utc>::from(UNIX_EPOCH + Duration::from_secs(at)).to_rfc3339(),
            "details": c.details,
        },
    })
}

/// Why an attempt failed.
#[derive(Debug, PartialEq, Eq)]
pub enum Attempt {
    /// Worth trying again later.
    Retry(String),
    /// Never worth trying again.
    Refused(String),
}

/// Resolves a host to addresses; a test replaces it.
#[async_trait]
pub trait Resolve: Send + Sync {
    async fn resolve(&self, host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>>;
}

/// The system resolver.
pub struct Resolver;

#[async_trait]
impl Resolve for Resolver {
    async fn resolve(&self, host: &str, port: u16) -> std::io::Result<Vec<SocketAddr>> {
        Ok(tokio::net::lookup_host((host, port)).await?.collect())
    }
}

/// The address to connect to for `host`: one it resolves to, when every
/// address it resolves to is public.
pub async fn checked_address(
    resolver: &dyn Resolve,
    host: &str,
    port: u16,
) -> std::result::Result<SocketAddr, Attempt> {
    let addrs = match tokio::time::timeout(ATTEMPT_TIMEOUT, resolver.resolve(host, port)).await {
        Ok(Ok(a)) if !a.is_empty() => a,
        Ok(_) => return Err(Attempt::Retry("the host does not resolve".into())),
        Err(_) => return Err(Attempt::Retry("the host did not resolve in time".into())),
    };
    if addrs.iter().any(|a| internal_address(a.ip())) {
        return Err(Attempt::Refused(
            "the host resolves to an internal network address".into(),
        ));
    }
    Ok(addrs[0])
}

/// Posts `body` to `url` with the message's ID, connecting only to a
/// checked address.
pub async fn post(
    url: &str,
    id: &str,
    body: &serde_json::Value,
    resolver: &dyn Resolve,
) -> std::result::Result<(), Attempt> {
    // Checked when stored; checked again, since the row is only data.
    let checked = webhook_url(url).map_err(|_| Attempt::Refused("the URL is not valid".into()))?;
    let parsed =
        reqwest::Url::parse(url).map_err(|_| Attempt::Refused("the URL is not valid".into()))?;
    let port = parsed.port_or_known_default().unwrap_or(443);
    let addr = checked_address(resolver, checked.host(), port).await?;
    let client = reqwest::Client::builder()
        .https_only(true)
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(ATTEMPT_TIMEOUT)
        .connect_timeout(Duration::from_secs(5))
        .resolve(checked.host(), addr)
        .user_agent("LakeSpace-Notifications/1")
        .build()
        .map_err(|_| Attempt::Retry("the HTTP client could not be built".into()))?;
    let answer = client
        .post(parsed)
        .header("X-LakeSpace-Notification-Id", id)
        .json(body)
        .send()
        .await
        .map_err(|e| {
            Attempt::Retry(if e.is_timeout() {
                "timed out".into()
            } else {
                "the connection failed".into()
            })
        })?;
    let status = answer.status();
    if status.is_success() {
        return Ok(());
    }
    let why = format!("HTTP {}", status.as_u16());
    if status.is_server_error() || matches!(status.as_u16(), 408 | 429) {
        Err(Attempt::Retry(why))
    } else {
        Err(Attempt::Refused(why))
    }
}

fn info(s: crate::objects::notifications::StoredIntegration) -> IntegrationInfo {
    IntegrationInfo {
        id: s.id,
        name: s.name,
        integration_type: s.integration_type,
        host: s.host,
        allowed_roles: s.allowed_roles,
        owner_role: s.owner_role,
        comment: s.comment,
        created_at: s.created_at,
        pending: s.pending,
        failed: s.failed,
        last_sent_at: s.last_sent_at,
        last_error: s.last_error,
        email: s.from_address.map(|from_address| EmailSettings {
            from_address,
            allowed_recipients: s.allowed_recipients,
        }),
    }
}

#[async_trait]
impl NotificationCatalog for Notifications {
    async fn create_integration(&self, new: &NewIntegration, replace: bool) -> Result<()> {
        // A replace keeps the ID, which the URL is sealed for.
        let id = match self.objects.integrations(Some(&new.name)).await?.pop() {
            Some(existing) if replace => existing.id,
            _ => uuid::Uuid::now_v7().to_string(),
        };
        let sealed = self.sealed(&id, &new.url)?;
        self.objects
            .create_integration(
                &id,
                &new.name,
                &new.integration_type,
                &sealed,
                &new.allowed_roles,
                new.owner_role.as_deref(),
                new.comment.as_deref(),
                new.email.as_ref(),
                replace,
            )
            .await
    }

    async fn drop_integration(&self, name: &str) -> Result<()> {
        self.objects.drop_integration(name).await
    }

    async fn alter_integration(&self, name: &str, change: &IntegrationChange) -> Result<()> {
        let sealed = match &change.url {
            Some(url) => {
                let id = self
                    .objects
                    .integrations(Some(name))
                    .await?
                    .pop()
                    .ok_or_else(|| lakespace_sql::plan::notifications::not_found_error(name))?
                    .id;
                Some(self.sealed(&id, url)?)
            }
            None => None,
        };
        self.objects
            .alter_integration(
                name,
                sealed.as_ref(),
                change.allowed_roles.as_deref(),
                change.comment.as_ref().map(|c| c.as_deref()),
                change.from_address.as_deref(),
                change.allowed_recipients.as_deref(),
            )
            .await
    }

    async fn integrations(&self, name: Option<&str>) -> Result<Vec<IntegrationInfo>> {
        Ok(self
            .objects
            .integrations(name)
            .await?
            .into_iter()
            .map(info)
            .collect())
    }

    async fn deliveries(
        &self,
        limit: usize,
    ) -> Result<Vec<lakespace_sql::plan::notifications::DeliveryEvent>> {
        self.objects.deliveries(limit).await
    }

    async fn send(&self, message: &OutgoingMessage) -> Result<String> {
        let mut details = match &message.run_id {
            Some(run) => serde_json::json!({ "run_id": run }),
            None => serde_json::json!({}),
        };
        if let Some(subject) = &message.subject {
            details["subject"] = serde_json::json!(subject);
        }
        if let Some(recipients) = &message.recipients {
            details["recipients"] = serde_json::json!(recipients);
        }
        self.objects
            .queue_notification(
                &message.integration,
                &message.role,
                message.source,
                &message.source_id,
                &message.message,
                &details,
                message.dedup.as_deref(),
            )
            .await?
            .ok_or_else(|| {
                lakespace_sql::plan::notifications::not_found_error(&message.integration)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

    #[test]
    fn a_sealed_url_opens_only_for_its_integration_and_key() {
        let s = Sealer::from_hex(KEY).unwrap();
        assert_eq!(s.key_id().len(), 16);
        let url = "https://hooks.slack.com/services/T0/B0/token";
        let sealed = s.seal("id-1", url).unwrap();
        assert!(!sealed.windows(5).any(|w| w == b"token"));
        assert_eq!(s.open("id-1", s.key_id(), &sealed).unwrap().as_str(), url);
        assert!(s.open("id-2", s.key_id(), &sealed).is_none(), "moved");
        let other = Sealer::from_hex(&KEY.replace('0', "1")).unwrap();
        assert!(
            other.open("id-1", other.key_id(), &sealed).is_none(),
            "another key"
        );
        assert!(s.open("id-1", other.key_id(), &sealed).is_none());
        let mut damaged = sealed.clone();
        *damaged.last_mut().unwrap() ^= 1;
        assert!(s.open("id-1", s.key_id(), &damaged).is_none());
        // Two seals of one URL differ (a fresh nonce each).
        assert_ne!(s.seal("id-1", url).unwrap(), sealed);
        assert!(Sealer::from_hex("abc").is_err());
    }

    #[test]
    fn a_mail_goes_to_the_named_recipients_still_allowed() {
        let target = crate::objects::notifications::DeliveryTarget {
            name: "ops_mail".into(),
            integration_type: "EMAIL".into(),
            sealed: SealedUrl {
                host: "smtp.example.com".into(),
                sealed: vec![],
                key_id: String::new(),
            },
            from_address: Some("lakespace@example.com".into()),
            allowed_recipients: vec!["oncall@example.com".into(), "data@example.com".into()],
        };
        let mut c = ClaimedNotification {
            id: "n1".into(),
            integration_id: "i1".into(),
            source: "task".into(),
            source_id: "lake.ops.nightly".into(),
            message: "the run failed".into(),
            details: serde_json::json!({}),
            attempt: 1,
            created_at: UNIX_EPOCH,
        };
        let m = mail(&target, &c).unwrap();
        assert_eq!(m.to, ["oncall@example.com", "data@example.com"]);
        assert_eq!(m.subject, "LakeSpace task: lake.ops.nightly");
        c.details = serde_json::json!({
            "subject": "Nightly load",
            "recipients": ["DATA@example.com", "gone@example.com"]
        });
        let m = mail(&target, &c).unwrap();
        assert_eq!(
            (m.to, m.subject.as_str()),
            (vec!["data@example.com".to_owned()], "Nightly load")
        );
        // A recipient removed from the list since the message was queued
        // gets nothing.
        c.details = serde_json::json!({"recipients": ["gone@example.com"]});
        assert!(mail(&target, &c).is_err());
    }

    #[test]
    fn retries_double_up_to_an_hour() {
        assert_eq!(retry_delay(1), Duration::from_secs(30));
        assert_eq!(retry_delay(2), Duration::from_secs(60));
        assert_eq!(retry_delay(7), Duration::from_secs(1920));
        assert_eq!(retry_delay(8), LONGEST_RETRY);
        assert_eq!(retry_delay(40), LONGEST_RETRY);
    }

    struct Fixed(Vec<SocketAddr>);

    #[async_trait]
    impl Resolve for Fixed {
        async fn resolve(&self, _: &str, _: u16) -> std::io::Result<Vec<SocketAddr>> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn a_host_that_resolves_inside_is_never_reached() {
        let public: SocketAddr = "93.184.216.34:443".parse().unwrap();
        let inside: SocketAddr = "10.0.0.5:443".parse().unwrap();
        let metadata: SocketAddr = "169.254.169.254:443".parse().unwrap();
        assert_eq!(
            checked_address(&Fixed(vec![public]), "a.example.com", 443).await,
            Ok(public)
        );
        for addrs in [vec![inside], vec![public, metadata]] {
            assert!(matches!(
                checked_address(&Fixed(addrs), "a.example.com", 443).await,
                Err(Attempt::Refused(_))
            ));
        }
        assert!(matches!(
            checked_address(&Fixed(vec![]), "a.example.com", 443).await,
            Err(Attempt::Retry(_))
        ));
        // A URL whose host resolves inside is refused before connecting.
        let r = post(
            "https://internal.example.com/hook",
            "n1",
            &serde_json::json!({}),
            &Fixed(vec![inside]),
        )
        .await;
        assert!(matches!(r, Err(Attempt::Refused(_))), "{r:?}");
        let r = post(
            "http://a.example.com/x",
            "n1",
            &serde_json::json!({}),
            &Resolver,
        )
        .await;
        assert!(matches!(r, Err(Attempt::Refused(_))), "{r:?}");
    }

    #[test]
    fn the_body_suits_slack_discord_and_any_receiver() {
        let c = ClaimedNotification {
            id: "n1".into(),
            integration_id: "i1".into(),
            source: "task".into(),
            source_id: "lake.ops.nightly".into(),
            message: "hello".into(),
            details: serde_json::json!({"state": "failed"}),
            attempt: 1,
            created_at: UNIX_EPOCH,
        };
        let b = body("slack_ops", &c);
        assert_eq!(b["text"], "hello");
        assert_eq!(b["content"], "hello");
        assert_eq!(b["lakespace"]["integration"], "slack_ops");
        assert_eq!(b["lakespace"]["details"]["state"], "failed");
        assert_eq!(b["lakespace"]["created_at"], "1970-01-01T00:00:00+00:00");
    }
}

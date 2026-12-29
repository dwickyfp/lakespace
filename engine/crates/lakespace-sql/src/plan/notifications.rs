//! Notification integrations (grammar/ddl.md §5a): `CREATE | ALTER | DROP
//! NOTIFICATION INTEGRATION`, `SHOW NOTIFICATION INTEGRATIONS` and
//! `DESCRIBE NOTIFICATION INTEGRATION`.
//!
//! - **Account-level, ACCOUNTADMIN's.** An integration has a one-part name.
//!   Only the `ACCOUNTADMIN` role creates, changes, drops or describes one.
//!   `ALLOWED_ROLES` names the other roles that may use it (as a task's
//!   `ERROR_INTEGRATION`, or to send a message); `SHOW` lists the
//!   integrations the active role may use. A role not allowed to use an
//!   integration is told it does not exist.
//! - **The URL is a secret.** A webhook URL usually carries the service's
//!   token, so the session hands it to the [`NotificationCatalog`], which
//!   keeps it sealed; nothing returns it again. `SHOW` and `DESCRIBE` show
//!   its host only, and the statement is marked as carrying a secret, so its
//!   text is not kept in the query history.
//! - **HTTPS only, never to the gateway's own network.** The URL must be
//!   `https://host[:port]/path` without user information or a fragment. An
//!   address literal in a private, loopback or link-local range is refused
//!   here; the delivery worker checks every address the host resolves to
//!   again before it connects.
//! - The session's [`NotificationCatalog`] hook keeps integrations and
//!   queues messages. Without it every integration statement is
//!   `LAKESPACE_FEATURE_UNSUPPORTED`.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use sqlparser::ast::{ObjectName, ObjectNamePart};

use crate::ast::{
    Alter, AlterAction, Call, CallArgument, Create, CreateBody, Drop, PropertyValue, Show,
};
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::{LakeSpaceSession, engine_error, queries::ACCOUNTADMIN};

/// The longest webhook URL accepted.
const MAX_URL: usize = 2048;

/// An integration to create. `url` is the secret the catalog seals.
#[derive(Clone, PartialEq, Eq)]
pub struct NewIntegration {
    pub name: String,
    /// `WEBHOOK`.
    pub integration_type: String,
    pub url: WebhookUrl,
    pub allowed_roles: Vec<String>,
    pub owner_role: Option<String>,
    pub comment: Option<String>,
}

impl std::fmt::Debug for NewIntegration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewIntegration")
            .field("name", &self.name)
            .field("integration_type", &self.integration_type)
            .field("host", &self.url.host())
            .field("allowed_roles", &self.allowed_roles)
            .finish_non_exhaustive()
    }
}

/// A change to an integration: each `Some` replaces that property.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct IntegrationChange {
    pub url: Option<WebhookUrl>,
    pub allowed_roles: Option<Vec<String>>,
    pub comment: Option<Option<String>>,
}

impl std::fmt::Debug for IntegrationChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IntegrationChange")
            .field("url", &self.url.as_ref().map(|u| u.host().to_owned()))
            .field("allowed_roles", &self.allowed_roles)
            .field("comment", &self.comment)
            .finish()
    }
}

/// A stored integration, as `SHOW NOTIFICATION INTEGRATIONS` lists it. It
/// never holds the URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegrationInfo {
    pub id: String,
    pub name: String,
    pub integration_type: String,
    pub host: String,
    pub allowed_roles: Vec<String>,
    pub owner_role: Option<String>,
    pub comment: Option<String>,
    pub created_at: Option<SystemTime>,
    /// Messages waiting to be delivered, and failed for good.
    pub pending: i64,
    pub failed: i64,
    pub last_sent_at: Option<SystemTime>,
    /// The fixed reason of the newest failed delivery attempt.
    pub last_error: Option<String>,
}

impl IntegrationInfo {
    /// Whether `role` may use the integration.
    pub fn usable_by(&self, role: Option<&str>) -> bool {
        match role {
            Some(r) if r.eq_ignore_ascii_case(ACCOUNTADMIN) => true,
            Some(r) => self.allowed_roles.iter().any(|a| a.eq_ignore_ascii_case(r)),
            None => false,
        }
    }
}

/// Keeps the account's notification integrations.
#[async_trait]
pub trait NotificationCatalog: Send + Sync {
    /// Creates `new`, or replaces the integration of its name when
    /// `replace`. A live integration of that name without `replace` is
    /// `LAKESPACE_OBJECT_EXISTS`.
    async fn create_integration(&self, new: &NewIntegration, replace: bool) -> Result<()>;
    /// `LAKESPACE_OBJECT_NOT_FOUND` when there is no such integration.
    /// Its undelivered messages are dropped with it.
    async fn drop_integration(&self, name: &str) -> Result<()>;
    /// `LAKESPACE_OBJECT_NOT_FOUND` when there is no such integration.
    async fn alter_integration(&self, name: &str, change: &IntegrationChange) -> Result<()>;
    /// The integration `name`, or every integration, by name.
    async fn integrations(&self, name: Option<&str>) -> Result<Vec<IntegrationInfo>>;
    /// Queues `message` to the integration `name` when `role` may use it,
    /// and returns the message's ID. A message with the `dedup` key of one
    /// already queued is not queued again: its ID is returned.
    /// `LAKESPACE_OBJECT_NOT_FOUND` when there is no such integration the
    /// role may use.
    async fn send(&self, message: &OutgoingMessage) -> Result<String>;
    /// The newest `limit` messages of every integration, newest first.
    async fn deliveries(&self, limit: usize) -> Result<Vec<DeliveryEvent>> {
        let _ = limit;
        Ok(vec![])
    }
}

/// One queued message and where its delivery stands, for `SHOW PIPELINE
/// EVENTS`. Never the message's text or the URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryEvent {
    pub id: String,
    pub integration: String,
    /// `task`, `alert` or `call`.
    pub source: String,
    /// The task or alert by name, or the user who called.
    pub source_id: String,
    /// `pending`, `sending`, `sent` or `failed`.
    pub state: String,
    pub attempts: i64,
    pub created_at: SystemTime,
    pub sent_at: Option<SystemTime>,
    /// The fixed reason of the last failure, such as `HTTP 404`.
    pub last_error: Option<String>,
}

/// One message `SYSTEM$SEND_NOTIFICATION` queues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingMessage {
    pub integration: String,
    /// The active role, which may use the integration.
    pub role: String,
    /// `alert`, `task` or `call`.
    pub source: &'static str,
    /// The alert or task by name, or the user who called.
    pub source_id: String,
    pub message: String,
    /// Within a task or alert run: the run and the call's place in it, so
    /// an attempt that runs again queues the message once.
    pub dedup: Option<String>,
    /// The run, when there is one.
    pub run_id: Option<String>,
}

/// The longest message a notification carries, in characters.
pub const MESSAGE_LIMIT: usize = 4000;

/// A checked webhook URL. Its `Debug` shows the host only.
#[derive(Clone, PartialEq, Eq)]
pub struct WebhookUrl {
    url: String,
    host: String,
}

impl std::fmt::Debug for WebhookUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WebhookUrl(https://{}/...)", self.host)
    }
}

impl WebhookUrl {
    /// The whole URL: the secret.
    pub fn expose(&self) -> &str {
        &self.url
    }

    /// The host, lower case, the only part shown back.
    pub fn host(&self) -> &str {
        &self.host
    }
}

fn invalid_url(why: &str) -> LakeSpaceError {
    // The URL is never repeated: it may carry a token.
    LakeSpaceError::new(ErrorCode::InvalidProperty, format!("URL {why}"))
        .with_hint("give the HTTPS URL the service gave for its incoming webhook")
}

/// Whether `ip` is an address a webhook must never reach: loopback,
/// private, link-local, shared, documentation, multicast, unspecified or
/// otherwise not globally routed.
pub fn internal_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_broadcast()
                || v4.is_documentation()
                || v4.is_unspecified()
                || v4.is_multicast()
                || a == 0
                // 100.64.0.0/10, shared address space.
                || (a == 100 && (64..128).contains(&b))
                // 192.0.0.0/24, protocol assignments.
                || (a == 192 && b == 0 && c == 0)
                // 198.18.0.0/15, benchmarking.
                || (a == 198 && (b == 18 || b == 19))
                // 240.0.0.0/4, reserved.
                || a >= 240
        }
        IpAddr::V6(v6) => {
            let first = v6.segments()[0];
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                // fc00::/7, unique local.
                || (first & 0xfe00) == 0xfc00
                // fe80::/10, link local.
                || (first & 0xffc0) == 0xfe80
                // 2001:db8::/32, documentation.
                || (first == 0x2001 && v6.segments()[1] == 0x0db8)
                || v6
                    .to_ipv4_mapped()
                    .is_some_and(|v4| internal_address(IpAddr::V4(v4)))
        }
    }
}

/// Checks a webhook URL: `https://host[:port][/path]`, without user
/// information, a fragment or whitespace, and without an internal address
/// literal. A query string is allowed (some services sign their URLs).
pub fn webhook_url(value: &str) -> Result<WebhookUrl> {
    if value.len() > MAX_URL {
        return Err(invalid_url(&format!("is longer than {MAX_URL} characters")));
    }
    if value
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || !c.is_ascii())
    {
        return Err(invalid_url("must be plain ASCII without spaces"));
    }
    let Some(rest) = value
        .get(..8)
        .filter(|s| s.eq_ignore_ascii_case("https://"))
        .map(|_| &value[8..])
    else {
        return Err(invalid_url("must start with https://"));
    };
    if rest.contains('#') {
        return Err(invalid_url("must not have a fragment (#)"));
    }
    let authority = rest.split(['/', '?']).next().unwrap_or_default();
    if authority.contains('@') {
        return Err(invalid_url("must not carry a user name or password"));
    }
    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let (h, after) = bracketed
            .split_once(']')
            .ok_or_else(|| invalid_url("has an unclosed IPv6 address"))?;
        (h, after.strip_prefix(':'))
    } else {
        match authority.split_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (authority, None),
        }
    };
    if let Some(p) = port
        && p.parse::<u16>().ok().filter(|p| *p > 0).is_none()
    {
        return Err(invalid_url("has an invalid port"));
    }
    let host = host.to_ascii_lowercase();
    if host.is_empty() {
        return Err(invalid_url("has no host"));
    }
    match host.parse::<IpAddr>() {
        Ok(ip) if internal_address(ip) => {
            return Err(invalid_url("points to an internal network address"));
        }
        Ok(_) => {}
        Err(_) => {
            let plain = host.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && label
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-')
                    && !label.starts_with('-')
                    && !label.ends_with('-')
            });
            if !plain || !host.contains('.') || host == "localhost" || host.ends_with(".localhost")
            {
                return Err(invalid_url("must name a public host"));
            }
        }
    }
    Ok(WebhookUrl {
        url: value.to_owned(),
        host,
    })
}

fn unsupported() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::FeatureUnsupported,
        "NOTIFICATION INTEGRATION is not served on this gateway",
    )
    .with_hint("ask your administrator to set up the gateway's notification key")
}

/// `LAKESPACE_OBJECT_NOT_FOUND` for the integration `name`.
pub fn not_found_error(name: &str) -> LakeSpaceError {
    not_found(name)
}

pub(super) fn not_found(name: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ObjectNotFound,
        format!("notification integration {name} does not exist"),
    )
}

fn admin_only() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::PermissionDenied,
        "only the ACCOUNTADMIN role manages notification integrations",
    )
    .with_hint("USE ROLE ACCOUNTADMIN, or ask an account administrator")
}

/// The one-part name of an integration.
pub(super) fn integration_name(name: &ObjectName) -> Result<String> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(id)] => Ok(crate::ast::folded(id)),
        _ => Err(LakeSpaceError::new(
            ErrorCode::SyntaxError,
            format!("notification integration name {name} has more than one part"),
        )
        .with_hint("an integration belongs to the account: name it with one identifier")),
    }
}

fn roles(value: &PropertyValue) -> Result<Vec<String>> {
    let PropertyValue::List(items) = value else {
        return Err(LakeSpaceError::new(
            ErrorCode::InvalidProperty,
            "ALLOWED_ROLES is a list of role names: ALLOWED_ROLES = (analyst, ops)",
        ));
    };
    let mut out: Vec<String> = vec![];
    for item in items {
        let PropertyValue::Name(n) = item else {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                "ALLOWED_ROLES lists role names",
            ));
        };
        let [ObjectNamePart::Identifier(id)] = n.0.as_slice() else {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                format!("{n} is not a role name"),
            ));
        };
        let role = crate::ast::folded(id);
        if !out.contains(&role) {
            out.push(role);
        }
    }
    Ok(out)
}

/// `SHOW NOTIFICATION INTEGRATIONS` columns.
fn schema() -> Arc<Schema> {
    let text = |n: &str, nullable: bool| Field::new(n, DataType::Utf8, nullable);
    let time = |n: &str| {
        Field::new(
            n,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )
    };
    Arc::new(Schema::new(vec![
        text("name", false),
        text("type", false),
        text("host", false),
        text("allowed_roles", false),
        text("owner_role", true),
        time("created_at"),
        text("comment", true),
        Field::new("pending", DataType::Int64, false),
        Field::new("failed", DataType::Int64, false),
        time("last_sent_at"),
        text("last_error", true),
    ]))
}

const GIVEN: &[super::discovery::Given] = &[
    ("type", None),
    ("host", None),
    ("allowed_roles", Some("")),
    ("comment", None),
];

fn micros(t: Option<SystemTime>) -> Option<i64> {
    t.and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
        .map(|d| d.as_micros() as i64)
}

fn batch(rows: &[IntegrationInfo]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&IntegrationInfo) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let time = |f: &dyn Fn(&IntegrationInfo) -> Option<SystemTime>| -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from(rows.iter().map(|r| micros(f(r))).collect::<Vec<_>>())
                .with_timezone("UTC"),
        )
    };
    let columns: Vec<ArrayRef> = vec![
        text(&|r| Some(r.name.clone())),
        text(&|r| Some(r.integration_type.clone())),
        text(&|r| Some(r.host.clone())),
        text(&|r| Some(r.allowed_roles.join(", "))),
        text(&|r| r.owner_role.clone()),
        time(&|r| r.created_at),
        text(&|r| r.comment.clone()),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.pending).collect::<Vec<_>>(),
        )),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.failed).collect::<Vec<_>>(),
        )),
        time(&|r| r.last_sent_at),
        text(&|r| r.last_error.clone()),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| engine_error(e.into()))
}

impl LakeSpaceSession {
    /// `CALL SYSTEM$SEND_NOTIFICATION('<integration>', '<message>')`:
    /// queues one message to an integration the active role may use. In a
    /// task or alert run, the run and the call's place in it make the
    /// message's key, so an attempt that runs again sends it once.
    pub(crate) async fn send_notification(&self, c: &Call) -> Result<RecordBatch> {
        let [CallArgument::String(name), CallArgument::String(message)] = c.arguments.as_slice()
        else {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                "SYSTEM$SEND_NOTIFICATION takes the integration and the message, as strings",
            ));
        };
        let message = message.trim();
        if message.is_empty() {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                "a notification needs a message",
            ));
        }
        if message.chars().count() > MESSAGE_LIMIT {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                format!("a notification message is at most {MESSAGE_LIMIT} characters"),
            ));
        }
        let role = self.role.clone().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "SYSTEM$SEND_NOTIFICATION needs an active role",
            )
        })?;
        let integration = self.usable_integration(name, Some(&role)).await?;
        let run = self
            .task_run
            .lock()
            .map_err(|_| LakeSpaceError::new(ErrorCode::Internal, "the task run is unreadable"))?
            .clone();
        let (source, source_id, dedup, run_id) = match run {
            Some(run) => {
                let n = self
                    .notifications_sent
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                (
                    "task",
                    run.task_id.clone(),
                    Some(format!("{}:{n}", run.run_id)),
                    Some(run.run_id),
                )
            }
            None => (
                "call",
                self.user.clone().unwrap_or_else(|| role.clone()),
                None,
                None,
            ),
        };
        let id = self
            .notification_catalog()?
            .send(&OutgoingMessage {
                integration: integration.name.clone(),
                role,
                source,
                source_id,
                message: message.to_owned(),
                dedup,
                run_id,
            })
            .await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("integration", DataType::Utf8, false),
            Field::new("notification_id", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![integration.name])),
                Arc::new(StringArray::from(vec![id])),
            ],
        )
        .map_err(|e| engine_error(e.into()))
    }

    pub(super) fn notification_catalog(&self) -> Result<Arc<dyn NotificationCatalog>> {
        self.notifications.clone().ok_or_else(unsupported)
    }

    fn require_admin(&self) -> Result<()> {
        match self.role.as_deref() {
            Some(r) if r.eq_ignore_ascii_case(ACCOUNTADMIN) => Ok(()),
            _ => Err(admin_only()),
        }
    }

    /// The integration `name` when `role` may use it; any other is
    /// reported as missing.
    pub(crate) async fn usable_integration(
        &self,
        name: &str,
        role: Option<&str>,
    ) -> Result<IntegrationInfo> {
        let catalog = self.notification_catalog()?;
        catalog
            .integrations(Some(name))
            .await?
            .into_iter()
            .next()
            .filter(|i| i.usable_by(role))
            .ok_or_else(|| not_found(name))
    }

    /// `CREATE [OR REPLACE] NOTIFICATION INTEGRATION [IF NOT EXISTS] n
    /// TYPE = WEBHOOK URL = '...' [ALLOWED_ROLES = (...)] [COMMENT = '...']`.
    pub(crate) async fn create_notification_integration(&self, c: &Create) -> Result<()> {
        let CreateBody::NotificationIntegration { properties } = &c.body else {
            return Err(LakeSpaceError::new(
                ErrorCode::Internal,
                "not a notification integration",
            ));
        };
        if c.or_replace && c.if_not_exists {
            return Err(LakeSpaceError::new(
                ErrorCode::PropertyConflict,
                "OR REPLACE and IF NOT EXISTS cannot be combined",
            ));
        }
        let name = integration_name(&c.name)?;
        self.require_admin()?;
        let (mut kind, mut url, mut allowed, mut comment) = (None, None, vec![], None);
        for p in properties {
            match (p.key.as_str(), &p.value) {
                ("TYPE", PropertyValue::Name(n)) => kind = Some(n.to_string().to_uppercase()),
                ("URL", PropertyValue::String(s)) => url = Some(webhook_url(s)?),
                ("URL", _) => return Err(invalid_url("is a string")),
                ("ALLOWED_ROLES", v) => allowed = roles(v)?,
                ("COMMENT", PropertyValue::String(s)) => comment = Some(s.clone()),
                ("COMMENT", PropertyValue::Null) => comment = None,
                (key, _) => {
                    return Err(LakeSpaceError::new(
                        ErrorCode::InvalidProperty,
                        format!("{key} is not a notification integration property"),
                    ));
                }
            }
        }
        let (Some(integration_type), Some(url)) = (kind, url) else {
            return Err(LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                "CREATE NOTIFICATION INTEGRATION needs TYPE and URL",
            ));
        };
        let catalog = self.notification_catalog()?;
        let replace = c.or_replace && !catalog.integrations(Some(&name)).await?.is_empty();
        let new = NewIntegration {
            name: name.clone(),
            integration_type,
            url,
            allowed_roles: allowed,
            owner_role: self.role.clone(),
            comment,
        };
        match catalog.create_integration(&new, replace).await {
            Err(e) if e.code == ErrorCode::ObjectExists && c.if_not_exists => {
                self.leave_notice(format!(
                    "notification integration {name} already exists; nothing was created"
                ));
                Ok(())
            }
            other => other,
        }
    }

    /// `DROP NOTIFICATION INTEGRATION [IF EXISTS] n`.
    pub(crate) async fn drop_notification_integration(&self, d: &Drop) -> Result<()> {
        let name = integration_name(&d.name)?;
        self.require_admin()?;
        let catalog = self.notification_catalog()?;
        match catalog.drop_integration(&name).await {
            Err(e) if e.code == ErrorCode::ObjectNotFound && d.if_exists => {
                self.leave_notice(format!(
                    "notification integration {name} does not exist; nothing was dropped"
                ));
                Ok(())
            }
            other => other,
        }
    }

    /// `ALTER NOTIFICATION INTEGRATION [IF EXISTS] n SET URL | ALLOWED_ROLES
    /// | COMMENT` and `UNSET ALLOWED_ROLES | COMMENT`.
    pub(crate) async fn alter_notification_integration(&self, a: &Alter) -> Result<()> {
        let name = integration_name(&a.name)?;
        self.require_admin()?;
        let mut change = IntegrationChange::default();
        match &a.action {
            AlterAction::Set(props) => {
                for p in props {
                    match (p.key.as_str(), &p.value) {
                        ("URL", PropertyValue::String(s)) => change.url = Some(webhook_url(s)?),
                        ("URL", _) => return Err(invalid_url("is a string")),
                        ("ALLOWED_ROLES", v) => change.allowed_roles = Some(roles(v)?),
                        ("COMMENT", PropertyValue::String(s)) => {
                            change.comment = Some(Some(s.clone()))
                        }
                        ("COMMENT", PropertyValue::Null) => change.comment = Some(None),
                        ("TYPE", _) => {
                            return Err(LakeSpaceError::new(
                                ErrorCode::InvalidProperty,
                                "a notification integration's TYPE is fixed when it is created",
                            ));
                        }
                        (key, _) => {
                            return Err(LakeSpaceError::new(
                                ErrorCode::InvalidProperty,
                                format!("{key} is not a notification integration property"),
                            ));
                        }
                    }
                }
            }
            AlterAction::Unset(keys) => {
                for k in keys {
                    match k.as_str() {
                        "COMMENT" => change.comment = Some(None),
                        "ALLOWED_ROLES" => change.allowed_roles = Some(vec![]),
                        other => {
                            return Err(LakeSpaceError::new(
                                ErrorCode::InvalidProperty,
                                format!("{other} cannot be unset on a notification integration"),
                            ));
                        }
                    }
                }
            }
            _ => {
                return Err(LakeSpaceError::new(
                    ErrorCode::FeatureUnsupported,
                    "this ALTER NOTIFICATION INTEGRATION action is not served",
                ));
            }
        }
        let catalog = self.notification_catalog()?;
        match catalog.alter_integration(&name, &change).await {
            Err(e) if e.code == ErrorCode::ObjectNotFound && a.if_exists => {
                self.leave_notice(format!(
                    "notification integration {name} does not exist; nothing was altered"
                ));
                Ok(())
            }
            other => other,
        }
    }

    /// `SHOW NOTIFICATION INTEGRATIONS [LIKE '...']`: those the active role
    /// may use.
    pub(crate) async fn show_notification_integrations(&self, show: &Show) -> Result<RecordBatch> {
        if !matches!(show.scope, None | Some(crate::ast::Scope::Account)) {
            return Err(LakeSpaceError::new(
                ErrorCode::SyntaxError,
                "notification integrations belong to the account; SHOW takes no IN scope",
            ));
        }
        let catalog = self.notification_catalog()?;
        let mut rows: Vec<IntegrationInfo> = catalog
            .integrations(None)
            .await?
            .into_iter()
            .filter(|i| i.usable_by(self.role.as_deref()))
            .collect();
        if let Some(pattern) = &show.like {
            let names = StringArray::from(rows.iter().map(|r| r.name.clone()).collect::<Vec<_>>());
            let matched = arrow::compute::kernels::comparison::ilike(
                &names,
                &StringArray::new_scalar(pattern.as_str()),
            )
            .map_err(|e| engine_error(e.into()))?;
            let mut i = 0;
            rows.retain(|_| {
                let keep = arrow::array::Array::is_valid(&matched, i) && matched.value(i);
                i += 1;
                keep
            });
        }
        super::discovery::limited(batch(&rows)?, show.limit, self.show_limit)
    }

    /// `DESCRIBE NOTIFICATION INTEGRATION n`: one row per property, with
    /// its delivery state; never the URL.
    pub(crate) async fn describe_notification_integration(
        &self,
        name: &ObjectName,
    ) -> Result<RecordBatch> {
        let name = integration_name(name)?;
        let found = self.usable_integration(&name, self.role.as_deref()).await?;
        let id = found.id.clone();
        let mut properties = batch(&[found])?;
        let mut fields = properties.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("object_id", DataType::Utf8, false)));
        let mut columns = properties.columns().to_vec();
        columns.push(Arc::new(StringArray::from(vec![id])));
        properties = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| engine_error(e.into()))?;
        super::discovery::properties(&properties, GIVEN)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_urls() {
        let ok = webhook_url("https://hooks.slack.com/services/T0/B0/xyz").unwrap();
        assert_eq!(ok.host(), "hooks.slack.com");
        assert_eq!(
            format!("{ok:?}"),
            "WebhookUrl(https://hooks.slack.com/...)",
            "the token never shows"
        );
        assert_eq!(
            webhook_url("HTTPS://Example.COM:8443/x?sig=1")
                .unwrap()
                .host(),
            "example.com"
        );
        for (bad, why) in [
            ("http://hooks.slack.com/x", "https://"),
            ("https://user:pw@hooks.slack.com/x", "user name"),
            ("https://hooks.slack.com/x#frag", "fragment"),
            ("https://127.0.0.1/x", "internal"),
            ("https://10.1.2.3/x", "internal"),
            ("https://169.254.169.254/latest", "internal"),
            ("https://[::1]/x", "internal"),
            ("https://[fd00::1]/x", "internal"),
            ("https://[::ffff:192.168.0.1]/x", "internal"),
            ("https://localhost/x", "public host"),
            ("https://intranet/x", "public host"),
            ("https://a b.com/x", "spaces"),
            ("https://hooks.slack.com:0/x", "port"),
            ("https:///x", "no host"),
        ] {
            let e = webhook_url(bad).unwrap_err();
            assert!(e.message.contains(why), "{bad}: {}", e.message);
            assert!(!e.message.contains(bad), "the URL is never repeated");
        }
        assert!(webhook_url(&format!("https://a.com/{}", "x".repeat(MAX_URL))).is_err());
    }

    #[test]
    fn internal_addresses() {
        for ip in [
            "0.0.0.0",
            "100.64.0.1",
            "192.0.0.8",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "fe80::1",
            "2001:db8::1",
        ] {
            assert!(internal_address(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111", "100.128.0.1"] {
            assert!(!internal_address(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn who_may_use_an_integration() {
        let i = IntegrationInfo {
            id: "1".into(),
            name: "ops".into(),
            integration_type: "WEBHOOK".into(),
            host: "hooks.slack.com".into(),
            allowed_roles: vec!["analyst".into()],
            owner_role: Some("accountadmin".into()),
            comment: None,
            created_at: None,
            pending: 0,
            failed: 0,
            last_sent_at: None,
            last_error: None,
        };
        assert!(i.usable_by(Some("ACCOUNTADMIN")));
        assert!(i.usable_by(Some("analyst")));
        assert!(!i.usable_by(Some("intern")));
        assert!(!i.usable_by(None));
    }
}

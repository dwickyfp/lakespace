//! Notification integrations in the session (grammar/ddl.md §5a): only
//! ACCOUNTADMIN manages them, a role outside ALLOWED_ROLES is told they do
//! not exist, what reaches the hook is the checked URL, and nothing ever
//! shows or repeats the URL. The gateway's catalog-stack test checks the
//! sealed half and delivery.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use async_trait::async_trait;
use lakespace_sql::error::{LakeSpaceError, Result};
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::notifications::{
    IntegrationChange, IntegrationInfo, NewIntegration, NotificationCatalog, OutgoingMessage,
};
use lakespace_sql::{ErrorCode, LakeSpaceParser};

/// Keeps integrations in memory, with the URL each was last given.
#[derive(Debug, Default)]
struct Store {
    rows: Mutex<BTreeMap<String, (IntegrationInfo, String)>>,
    sent: Mutex<Vec<OutgoingMessage>>,
}

#[async_trait]
impl NotificationCatalog for Store {
    async fn create_integration(&self, new: &NewIntegration, replace: bool) -> Result<()> {
        let mut rows = self.rows.lock().unwrap();
        if rows.contains_key(&new.name) && !replace {
            return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
        }
        rows.insert(
            new.name.clone(),
            (
                IntegrationInfo {
                    id: "00000000-0000-0000-0000-000000000009".into(),
                    name: new.name.clone(),
                    integration_type: new.integration_type.clone(),
                    host: new.url.host().into(),
                    allowed_roles: new.allowed_roles.clone(),
                    owner_role: new.owner_role.clone(),
                    comment: new.comment.clone(),
                    created_at: None,
                    pending: 0,
                    failed: 0,
                    last_sent_at: None,
                    last_error: None,
                },
                new.url.expose().to_owned(),
            ),
        );
        Ok(())
    }

    async fn drop_integration(&self, name: &str) -> Result<()> {
        self.rows
            .lock()
            .unwrap()
            .remove(name)
            .map(|_| ())
            .ok_or_else(|| LakeSpaceError::new(ErrorCode::ObjectNotFound, "gone"))
    }

    async fn alter_integration(&self, name: &str, change: &IntegrationChange) -> Result<()> {
        let mut rows = self.rows.lock().unwrap();
        let (row, url) = rows
            .get_mut(name)
            .ok_or_else(|| LakeSpaceError::new(ErrorCode::ObjectNotFound, "gone"))?;
        if let Some(u) = &change.url {
            row.host = u.host().into();
            *url = u.expose().into();
        }
        if let Some(r) = &change.allowed_roles {
            row.allowed_roles = r.clone();
        }
        if let Some(c) = &change.comment {
            row.comment = c.clone();
        }
        Ok(())
    }

    async fn integrations(&self, name: Option<&str>) -> Result<Vec<IntegrationInfo>> {
        Ok(self
            .rows
            .lock()
            .unwrap()
            .values()
            .filter(|(r, _)| name.is_none_or(|n| r.name == n))
            .map(|(r, _)| r.clone())
            .collect())
    }

    async fn send(&self, message: &OutgoingMessage) -> Result<String> {
        let usable = self
            .rows
            .lock()
            .unwrap()
            .get(&message.integration)
            .is_some_and(|(r, _)| r.usable_by(Some(&message.role)));
        if !usable {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "gone"));
        }
        let mut sent = self.sent.lock().unwrap();
        if let Some(i) = message
            .dedup
            .as_ref()
            .and_then(|k| sent.iter().position(|m| m.dedup.as_ref() == Some(k)))
        {
            return Ok(format!("n{i}"));
        }
        sent.push(message.clone());
        Ok(format!("n{}", sent.len() - 1))
    }
}

fn session(role: &str, store: &Arc<Store>) -> LakeSpaceSession {
    let mut s = LakeSpaceSession::new();
    s.set_role(role);
    s.set_notifications(store.clone());
    s
}

fn text(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = vec![];
    for b in batches {
        let formatters: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..b.num_rows() {
            out.push(
                formatters
                    .iter()
                    .map(|f| f.value(row).to_string())
                    .collect(),
            );
        }
    }
    out
}

async fn rows(s: &mut LakeSpaceSession, sql: &str) -> Result<Vec<Vec<String>>> {
    Ok(text(&s.execute(sql).await?))
}

const TOKEN: &str = "T000/B000/s3cr3tT0ken";

#[tokio::test]
async fn accountadmin_manages_integrations_and_the_url_never_shows() {
    let store = Arc::new(Store::default());
    let mut admin = session("accountadmin", &store);
    let create = format!(
        "create notification integration slack_ops type = webhook \
         url = 'https://hooks.slack.com/services/{TOKEN}' \
         allowed_roles = (analyst, Ops) comment = 'alerts'"
    );
    rows(&mut admin, &create).await.unwrap();
    assert_eq!(
        store.rows.lock().unwrap()["slack_ops"].1,
        format!("https://hooks.slack.com/services/{TOKEN}"),
        "the hook receives the URL to seal"
    );
    let shown = rows(&mut admin, "show notification integrations")
        .await
        .unwrap();
    assert_eq!(
        shown[0][..5],
        [
            "slack_ops",
            "WEBHOOK",
            "hooks.slack.com",
            "analyst, ops",
            "accountadmin"
        ]
    );
    let described = rows(&mut admin, "describe notification integration slack_ops")
        .await
        .unwrap();
    let all = format!("{shown:?}{described:?}");
    assert!(!all.contains(TOKEN), "{all}");
    assert!(
        described
            .iter()
            .any(|r| r[0] == "host" && r[1] == "hooks.slack.com")
    );

    // The statement text carries a secret, so it is not kept.
    let analyzed = |sql: &str| {
        let parsed = LakeSpaceParser::new().parse_one(sql).unwrap();
        lakespace_sql::analyze::analyze(&parsed.statement, "lake", "public")
    };
    assert!(analyzed(&create).carries_secret);
    assert!(!format!("{:?}", analyzed(&create)).contains(TOKEN));
    assert!(
        analyzed("alter notification integration slack_ops set url = 'https://x.example.com/t'")
            .carries_secret
    );

    // An allowed role sees it; any other is told it does not exist.
    let mut analyst = session("analyst", &store);
    assert_eq!(
        rows(&mut analyst, "show notification integrations")
            .await
            .unwrap()
            .len(),
        1
    );
    let mut intern = session("intern", &store);
    assert!(
        rows(&mut intern, "show notification integrations")
            .await
            .unwrap()
            .is_empty()
    );
    let e = rows(&mut intern, "describe notification integration slack_ops")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound);

    // Only ACCOUNTADMIN changes or drops one, even an allowed role.
    for sql in [
        "alter notification integration slack_ops set comment = 'x'",
        "drop notification integration slack_ops",
        "create notification integration other type = webhook url = 'https://a.example.com/x'",
    ] {
        let e = rows(&mut analyst, sql).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::PermissionDenied, "{sql}");
    }

    // A bad URL is refused without being repeated.
    let e = rows(
        &mut admin,
        &format!(
            "alter notification integration slack_ops set url = 'http://hooks.slack.com/{TOKEN}'"
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidProperty);
    assert!(!e.message.contains(TOKEN) && !format!("{e:?}").contains(TOKEN));
    let e = rows(
        &mut admin,
        "create notification integration metadata type = webhook url = 'https://169.254.169.254/latest'",
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidProperty);

    // ALTER and UNSET reach the hook; the type is fixed.
    rows(
        &mut admin,
        "alter notification integration slack_ops set url = 'https://outlook.example.com/hook'",
    )
    .await
    .unwrap();
    rows(
        &mut admin,
        "alter notification integration slack_ops unset allowed_roles",
    )
    .await
    .unwrap();
    assert!(
        rows(&mut analyst, "show notification integrations")
            .await
            .unwrap()
            .is_empty()
    );
    let e = rows(
        &mut admin,
        "alter notification integration slack_ops set type = webhook",
    )
    .await
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidProperty);

    // CREATE without URL is a syntax error naming it.
    let e = rows(
        &mut admin,
        "create notification integration n type = webhook",
    )
    .await
    .unwrap_err();
    assert!(e.message.to_lowercase().contains("url"), "{e}");

    // IF NOT EXISTS and IF EXISTS leave a notice instead of an error.
    rows(
        &mut admin,
        "create notification integration if not exists slack_ops type = webhook url = 'https://a.example.com/x'",
    )
    .await
    .unwrap();
    rows(&mut admin, "drop notification integration slack_ops")
        .await
        .unwrap();
    rows(
        &mut admin,
        "drop notification integration if exists slack_ops",
    )
    .await
    .unwrap();
    let e = rows(&mut admin, "drop notification integration slack_ops")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound);
}

#[tokio::test]
async fn without_the_hook_integrations_are_not_served() {
    let mut s = LakeSpaceSession::new();
    s.set_role("accountadmin");
    let e = rows(&mut s, "show notification integrations")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported);
}

#[tokio::test]
async fn send_notification_queues_one_message_to_an_integration_the_role_may_use() {
    let store = Arc::new(Store::default());
    let mut admin = session("accountadmin", &store);
    rows(
        &mut admin,
        "create notification integration ops type = webhook \
         url = 'https://hooks.slack.com/services/T0/B0/x' allowed_roles = (analyst)",
    )
    .await
    .unwrap();

    // An allowed role sends; the row names the message.
    let mut analyst = session("analyst", &store);
    analyst.set_user("ana");
    let out = rows(
        &mut analyst,
        "call system$send_notification('ops', '  Orders are late  ')",
    )
    .await
    .unwrap();
    assert_eq!(out, vec![vec!["ops".to_owned(), "n0".to_owned()]]);
    {
        let sent = store.sent.lock().unwrap();
        assert_eq!(sent[0].message, "Orders are late");
        assert_eq!(sent[0].source, "call");
        assert_eq!(sent[0].source_id, "ana");
        assert_eq!(sent[0].dedup, None);
        assert_eq!(sent[0].role, "analyst");
    }

    // Any other role is told the integration does not exist.
    let mut intern = session("intern", &store);
    let e = rows(&mut intern, "call system$send_notification('ops', 'hi')")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound);
    let e = rows(&mut analyst, "call system$send_notification('nope', 'hi')")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound);

    // An empty or too long message, or the wrong arguments, are refused.
    for sql in [
        "call system$send_notification('ops', '   ')".to_owned(),
        format!(
            "call system$send_notification('ops', '{}')",
            "x".repeat(4001)
        ),
    ] {
        let e = rows(&mut analyst, &sql).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidProperty, "{sql}");
    }
    assert!(
        rows(&mut analyst, "call system$send_notification('ops')")
            .await
            .is_err()
    );
    assert!(
        rows(&mut analyst, "call system$send_notification('ops', true)")
            .await
            .is_err()
    );
    assert_eq!(store.sent.lock().unwrap().len(), 1);

    // In a run, each call's place in the run keys it: a session that runs
    // the same statements again (another attempt) queues nothing new.
    for _attempt in 0..2 {
        let mut run = session("analyst", &store);
        run.set_task_run(Some(lakespace_sql::plan::loads::LoadRun {
            task_id: "t1".into(),
            run_id: "r1".into(),
        }));
        rows(&mut run, "call system$send_notification('ops', 'first')")
            .await
            .unwrap();
        rows(&mut run, "call system$send_notification('ops', 'second')")
            .await
            .unwrap();
    }
    let sent = store.sent.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[1].dedup.as_deref(), Some("r1:0"));
    assert_eq!(sent[2].dedup.as_deref(), Some("r1:1"));
    assert_eq!(sent[1].source, "task");
    assert_eq!(sent[1].run_id.as_deref(), Some("r1"));
}

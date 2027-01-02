//! `SHOW PIPELINE EVENTS` (grammar/pipelines.md §8): one newest-first list
//! of task, pipe and alert runs, loads, refreshes and notification
//! deliveries, each source filtered by its own rule before the newest are
//! kept, within the statement's scope and `LIKE`.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow::array::{Array, RecordBatch, StringArray};
use async_trait::async_trait;
use datafusion::common::TableReference;
use lakespace_sql::error::Result;
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::ddl::{Created, NewTable, TableChange, TableDdl};
use lakespace_sql::plan::dynamic::{DynamicStatus, RefreshEvent};
use lakespace_sql::plan::loads::{LoadRecord, LoadScope};
use lakespace_sql::plan::notifications::{
    DeliveryEvent, IntegrationChange, IntegrationInfo, NewIntegration, NotificationCatalog,
    OutgoingMessage,
};
use lakespace_sql::plan::policy::{PolicyProvider, Privilege, Securable, TablePolicy};
use lakespace_sql::plan::tasks::{Overlap, TaskKind, TaskRun, TaskState, TaskStatus};

fn at(minute: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000 + minute * 60)
}

/// `watcher` may monitor the task `nightly`, the alert `late` and the
/// dynamic table `daily`, and use the integration `ops`; nothing else.
#[derive(Debug)]
struct Grants;

impl PolicyProvider for Grants {
    fn table_policy(&self, _: &TableReference, _: &str) -> Result<TablePolicy> {
        Ok(TablePolicy::default())
    }
    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }
    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }
    fn may(&self, role: &str, privilege: Privilege, object: &Securable) -> Result<bool> {
        if let Securable::Table(t) = object {
            return Ok(t.table() == "shipments"
                && matches!(
                    (role, privilege),
                    ("analyst", Privilege::Select) | ("builder", Privilege::Alter)
                ));
        }
        Ok(role == "watcher"
            && privilege == Privilege::Monitor
            && match object {
                Securable::Task(t) => t.table() == "nightly",
                Securable::Alert(a) => a.table() == "late",
                Securable::DynamicTable(d) => d.table() == "daily",
                _ => false,
            })
    }
}

fn status(name: &str, id: &str) -> TaskStatus {
    TaskStatus {
        id: id.into(),
        name: TableReference::full("lake", "sales", name),
        owner_role: Some("builder".into()),
        owner_principal: "alice".into(),
        run_role: "builder".into(),
        state: TaskState::Started,
        schedule: None,
        condition: None,
        after: None,
        finalizer_of: None,
        overlap: Overlap::Skip,
        retries: 0,
        timeout_seconds: None,
        definition: "SELECT 1".into(),
        comment: None,
        error_integration: None,
        created_at: None,
        next_run_at: None,
        last_run_state: None,
        last_run_at: None,
        last_scheduled_at: None,
    }
}

fn run(id: &str, task: &str, kind: TaskKind, minute: u64, state: &str) -> TaskRun {
    TaskRun {
        run_id: id.into(),
        name: TableReference::full("lake", "sales", task),
        kind,
        trigger: "schedule".into(),
        state: state.into(),
        run_as_user: "alice".into(),
        run_as_role: "builder".into(),
        requested_by: None,
        scheduled_at: at(minute),
        started_at: Some(at(minute)),
        finished_at: Some(at(minute)),
        attempt: 1,
        failed_statement: None,
        error_code: (state == "failed").then(|| "LAKESPACE_CONSTRAINT_VIOLATION".into()),
        reason: None,
    }
}

fn dynamic(name: &str, id: &str) -> DynamicStatus {
    DynamicStatus {
        id: id.into(),
        name: TableReference::full("lake", "sales", name),
        lifecycle: "active".into(),
        suspended: false,
        requested: "auto".into(),
        chosen: "full".into(),
        target_lag: None,
        visible: None,
        effective_lag: None,
        breaches: 0,
        last_state: None,
        last_reason: None,
        last_mode: None,
        pipeline: None,
    }
}

#[derive(Debug, Default)]
struct Store;

#[async_trait]
impl TableDdl for Store {
    async fn create_table(&self, _: &TableReference, _: &NewTable) -> Result<Created> {
        unreachable!()
    }
    async fn alter_table(&self, _: &TableReference, _: &TableChange) -> Result<()> {
        unreachable!()
    }
    async fn drop_table(&self, _: &TableReference, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn freshness(
        &self,
        database: &str,
    ) -> Result<Vec<lakespace_sql::plan::freshness::FreshnessStatus>> {
        Ok(["shipments", "private"]
            .into_iter()
            .map(|name| lakespace_sql::plan::freshness::FreshnessStatus {
                id: name.into(),
                name: TableReference::full(database.to_owned(), "sales", name.to_owned()),
                target_seconds: 60,
                integration: None,
                set_role: "builder".into(),
                set_at: at(1),
                last_commit_at: Some(at(7)),
                checked_at: Some(at(9)),
                late_since: Some(at(8)),
            })
            .collect())
    }
    async fn task_status(
        &self,
        _: &str,
        _: Option<&TableReference>,
        kind: TaskKind,
    ) -> Result<Vec<TaskStatus>> {
        Ok(match kind {
            TaskKind::Task => vec![status("nightly", "t1"), status("secret", "t2")],
            TaskKind::Alert => vec![status("late", "a1")],
            TaskKind::Pipe => vec![],
        })
    }
    async fn task_runs(
        &self,
        _: &str,
        ids: &[String],
        kind: TaskKind,
        _: usize,
    ) -> Result<Vec<TaskRun>> {
        let all = [
            ("t1", run("r1", "nightly", TaskKind::Task, 1, "succeeded")),
            ("t1", run("r2", "nightly", TaskKind::Task, 5, "failed")),
            ("t2", run("r3", "secret", TaskKind::Task, 9, "succeeded")),
            ("a1", run("r4", "late", TaskKind::Alert, 7, "skipped")),
        ];
        Ok(all
            .into_iter()
            .filter(|(id, r)| r.kind == kind && ids.contains(&id.to_string()))
            .map(|(_, r)| r)
            .collect())
    }
    async fn loads(&self, _: &str, scope: LoadScope<'_>, _: usize) -> Result<Vec<LoadRecord>> {
        let load = |id: &str, user: &str, minute: u64| LoadRecord {
            load_id: id.into(),
            table: TableReference::full("lake", "sales", "orders"),
            stage: TableReference::full("lake", "sales", "landing"),
            user: user.into(),
            role: "builder".into(),
            run: None,
            pipe: None,
            state: "loaded".into(),
            error_code: None,
            rows_loaded: 3,
            rows_rejected: 0,
            first_rejected: None,
            files: vec![],
            started_at: at(minute),
            finished_at: at(minute),
        };
        Ok([load("l1", "ana", 3), load("l2", "bob", 4)]
            .into_iter()
            .filter(|l| match scope {
                LoadScope::Everyone => true,
                LoadScope::Visible { user, .. } => l.user == user,
            })
            .collect())
    }
    async fn dynamic_status(
        &self,
        _: &str,
        _: Option<&TableReference>,
    ) -> Result<Vec<DynamicStatus>> {
        Ok(vec![dynamic("daily", "d1"), dynamic("hidden", "d2")])
    }
    async fn dynamic_refreshes(
        &self,
        _: &str,
        ids: &[String],
        _: usize,
    ) -> Result<Vec<RefreshEvent>> {
        let refresh = |id: &str, object: &str, name: &str, minute: u64| RefreshEvent {
            run_id: id.into(),
            id: object.into(),
            name: TableReference::full("lake", "sales", name),
            reason: "lag".into(),
            state: "succeeded".into(),
            mode: Some("incremental".into()),
            run_as_user: "alice".into(),
            run_as_role: "builder".into(),
            requested_by: None,
            created_at: at(minute),
            started_at: Some(at(minute)),
            finished_at: Some(at(minute) + std::time::Duration::from_millis(2500)),
            error_code: None,
            lag_ms: Some(4000),
            expectations: if id == "f1" {
                vec![
                    ("positive".into(), "drop".into(), 3),
                    ("named".into(), "keep".into(), 0),
                ]
            } else {
                vec![]
            },
        };
        Ok([
            refresh("f1", "d1", "daily", 6),
            refresh("f2", "d2", "hidden", 8),
        ]
        .into_iter()
        .filter(|r| ids.contains(&r.id))
        .collect())
    }
}

#[derive(Debug, Default)]
struct Notifications;

#[async_trait]
impl NotificationCatalog for Notifications {
    async fn create_integration(&self, _: &NewIntegration, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn drop_integration(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    async fn alter_integration(&self, _: &str, _: &IntegrationChange) -> Result<()> {
        unreachable!()
    }
    async fn integrations(&self, _: Option<&str>) -> Result<Vec<IntegrationInfo>> {
        let info = |name: &str, roles: &[&str]| IntegrationInfo {
            id: format!("i-{name}"),
            name: name.into(),
            integration_type: "WEBHOOK".into(),
            host: "hooks.slack.com".into(),
            allowed_roles: roles.iter().map(|r| r.to_string()).collect(),
            owner_role: Some("accountadmin".into()),
            comment: None,
            created_at: None,
            pending: 0,
            failed: 0,
            last_sent_at: None,
            last_error: None,
            email: None,
        };
        Ok(vec![info("ops", &["watcher"]), info("secret", &[])])
    }
    async fn send(&self, _: &OutgoingMessage) -> Result<String> {
        unreachable!()
    }
    async fn deliveries(&self, _: usize) -> Result<Vec<DeliveryEvent>> {
        let delivery =
            |id: &str, integration: &str, source: &str, source_id: &str, minute| DeliveryEvent {
                id: id.into(),
                integration: integration.into(),
                source: source.into(),
                source_id: source_id.into(),
                state: "sent".into(),
                attempts: 1,
                created_at: at(minute),
                sent_at: Some(at(minute)),
                last_error: None,
            };
        Ok(vec![
            delivery("n1", "ops", "task", "lake.sales.nightly", 10),
            delivery("n2", "secret", "task", "lake.sales.nightly", 11),
            delivery("n3", "ops", "call", "ana", 12),
            delivery("n4", "ops", "alert", "other.x.late", 13),
        ])
    }
}

fn session(role: &str) -> LakeSpaceSession {
    let mut s = LakeSpaceSession::new();
    s.set_policy_provider(Arc::new(Grants));
    s.set_user("ana");
    s.set_role(role);
    s.set_table_ddl(Arc::new(Store));
    s.set_notifications(Arc::new(Notifications));
    s
}

fn column(out: &[RecordBatch], name: &str) -> Vec<String> {
    out.iter()
        .flat_map(|b| {
            let c = b
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone();
            (0..c.len())
                .map(|i| {
                    if c.is_null(i) {
                        "NULL".to_owned()
                    } else {
                        c.value(i).to_owned()
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn pipeline_events_list_what_the_role_may_see_newest_first() {
    let out = session("watcher")
        .execute("show pipeline events in database lake")
        .await
        .unwrap();
    // Newest first: a message of `ops` placed in lake.sales, the visible
    // refresh with the rows it dropped for an expectation, the alert
    // check, a run, the user's own load, a run. Not the
    // task `secret`, the dynamic table `hidden`, bob's load, the integration
    // `secret`, a call outside a run, or a message of another database.
    assert_eq!(
        column(&out, "id"),
        ["n1", "r4", "f1", "f1", "r2", "l1", "r1"].map(String::from),
        "{:?}",
        column(&out, "kind")
    );
    assert_eq!(
        column(&out, "kind"),
        [
            "notification",
            "alert",
            "expectation",
            "dynamic_table",
            "task",
            "load",
            "task"
        ]
        .map(String::from)
    );
    assert_eq!(
        column(&out, "state"),
        [
            "sent",
            "skipped",
            "drop",
            "succeeded",
            "failed",
            "loaded",
            "succeeded"
        ]
        .map(String::from)
    );
    assert_eq!(
        column(&out, "error_code")[4],
        "LAKESPACE_CONSTRAINT_VIOLATION"
    );
    assert_eq!(column(&out, "name")[0], "ops");
    assert_eq!(column(&out, "event")[2], "positive");
    assert_eq!(column(&out, "event")[3], "lag");
    let counts = out[0]
        .column_by_name("row_count")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(counts.value(2), 3);
    assert!(counts.is_null(3), "only an expectation event has a count");
    let ints = |name: &str| {
        out[0]
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .clone()
    };
    // The refresh ran 2.5 seconds and published 4 seconds after the
    // oldest source change it applied; the expectation event carries
    // neither.
    let (duration, lag) = (ints("duration_ms"), ints("lag_ms"));
    assert_eq!((duration.value(3), lag.value(3)), (2500, 4000));
    assert!(duration.is_null(2) && lag.is_null(2));
    assert!(lag.is_null(4), "a task run has no source lag");

    // In the account, a call outside a run and another database's message
    // show too; LIKE matches the object's name; LIMIT keeps the newest.
    let out = session("watcher")
        .execute("show pipeline events in account")
        .await
        .unwrap();
    assert!(column(&out, "id").starts_with(&["n4".into(), "n3".into(), "n1".into()]));
    let out = session("watcher")
        .execute("show pipeline events like 'night%' in database lake")
        .await
        .unwrap();
    assert_eq!(column(&out, "id"), ["r2", "r1"].map(String::from));
    let out = session("watcher")
        .execute("show pipeline events in database lake limit 2")
        .await
        .unwrap();
    assert_eq!(column(&out, "id"), ["n1", "r4"].map(String::from));

    // A role that may see nothing sees only its user's own loads.
    let out = session("clerk")
        .execute("show pipeline events in database lake")
        .await
        .unwrap();
    assert_eq!(column(&out, "id"), ["l1"].map(String::from));

    // The same rows as information_schema.pipeline_events.
    let out = session("watcher")
        .execute(
            "select kind, name from lake.information_schema.pipeline_events order by event_at desc",
        )
        .await
        .unwrap();
    assert_eq!(column(&out, "kind")[0], "notification");
}

#[tokio::test]
async fn late_tables_use_table_grants_even_without_an_integration() {
    for role in ["analyst", "builder", "clerk"] {
        let mut s = session(role);
        for sql in [
            "show freshness in schema lake.sales",
            "select table_name from lake.information_schema.table_freshness",
        ] {
            let out = s.execute(sql).await.unwrap();
            let expected: Vec<String> = if role == "clerk" {
                vec![]
            } else {
                vec!["shipments".into()]
            };
            assert_eq!(column(&out, "table_name"), expected, "{role} {sql}");
        }
        for sql in [
            "show pipeline events like 'ship%' in schema lake.sales",
            "select kind, state from lake.information_schema.pipeline_events where kind = 'freshness'",
        ] {
            let out = s.execute(sql).await.unwrap();
            if role == "clerk" {
                assert!(column(&out, "kind").is_empty());
            } else {
                assert_eq!(column(&out, "kind"), ["freshness"]);
                assert_eq!(column(&out, "state"), ["late"]);
            }
        }
        let out = s
            .execute("show pipeline events like 'ship%' in schema lake.other")
            .await
            .unwrap();
        assert!(column(&out, "kind").is_empty());
    }
}

//! Alerts in the session (grammar/pipelines.md §5b): `CREATE ALERT` checks
//! its privilege and shape and records a task of kind alert whose body is
//! its condition query, then its action, bound to their objects by ID and
//! suspended; `ALTER`, `EXECUTE`, `SHOW`, `DESCRIBE` and `DROP ALERT` act on
//! alerts only. The gateway's runner runs the check as the alert's owner.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow::array::{Array, RecordBatch, StringArray};
use async_trait::async_trait;
use datafusion::common::TableReference;
use lakespace_sql::ErrorCode;
use lakespace_sql::error::{LakeSpaceError, Result};
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::ddl::{Created, NewTable, TableChange, TableDdl};
use lakespace_sql::plan::policy::{PolicyProvider, Privilege, Securable, TablePolicy};
use lakespace_sql::plan::schedule::Schedule;
use lakespace_sql::plan::tasks::{
    ManualRun, NewTask, Overlap, TaskChange, TaskKind, TaskSettings, TaskState, TaskStatus,
};

/// `alerter` may create alerts in `sales.public` and owns them; `watcher`
/// may only monitor them; `operator` may operate them; `clerk` nothing.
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
        Ok(match (privilege, object) {
            (Privilege::CreateAlert, Securable::Schema { schema, .. }) => {
                role == "alerter" && schema == "public"
            }
            (Privilege::Ownership | Privilege::Alter | Privilege::Drop, Securable::Alert(_)) => {
                role == "alerter"
            }
            (Privilege::Operate, Securable::Alert(_)) => matches!(role, "alerter" | "operator"),
            (Privilege::Monitor, Securable::Alert(_)) => role == "watcher",
            // A task privilege never reaches an alert.
            (_, Securable::Task(_)) => role == "tasker",
            _ => false,
        })
    }
}

/// The recorded alerts, by name, and what was asked of them.
#[derive(Debug, Default)]
struct Store {
    defined: Mutex<BTreeMap<String, (String, NewTask, TaskState)>>,
    calls: Mutex<Vec<String>>,
}

impl Store {
    fn alert(&self, name: &str) -> (String, NewTask, TaskState) {
        self.defined.lock().unwrap()[name].clone()
    }
}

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

    async fn object_ids(&self, objects: &[TableReference]) -> Result<Vec<String>> {
        objects
            .iter()
            .map(|o| match o.table() {
                "orders" => Ok("table-orders".to_owned()),
                "late_orders" => Ok("table-late".to_owned()),
                _ => Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing")),
            })
            .collect()
    }

    async fn create_task(
        &self,
        task: &TableReference,
        new: &NewTask,
        replace: Option<&str>,
    ) -> Result<()> {
        let mut defined = self.defined.lock().unwrap();
        let key = task.to_string();
        let id = match (defined.get(&key), replace) {
            (Some((id, ..)), Some(r)) if id == r => id.clone(),
            (Some(_), _) => {
                return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
            }
            (None, _) => format!("id-{}", defined.len() + 1),
        };
        defined.insert(key, (id, new.clone(), TaskState::Suspended));
        Ok(())
    }

    async fn task_status(
        &self,
        _: &str,
        task: Option<&TableReference>,
        kind: TaskKind,
    ) -> Result<Vec<TaskStatus>> {
        Ok(self
            .defined
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, (_, new, _))| {
                new.kind == kind && task.is_none_or(|t| t.to_string() == **name)
            })
            .map(|(name, (id, new, state))| {
                let mut parts = name.split('.');
                let (d, s, n) = (
                    parts.next().unwrap(),
                    parts.next().unwrap(),
                    parts.next().unwrap(),
                );
                TaskStatus {
                    id: id.clone(),
                    name: TableReference::full(d, s, n),
                    owner_role: Some(new.run_role.clone()),
                    owner_principal: new.owner_principal.clone(),
                    run_role: new.run_role.clone(),
                    state: *state,
                    schedule: new
                        .schedule
                        .as_ref()
                        .map(lakespace_sql::plan::tasks::schedule_text),
                    condition: Some(format!("EXISTS ({})", new.body[0])),
                    after: None,
                    finalizer_of: None,
                    overlap: new.overlap,
                    retries: new.retries,
                    timeout_seconds: new.timeout.map(|t| t.as_secs()),
                    definition: new.body[1].clone(),
                    comment: new.comment.clone(),
                    error_integration: new.error_integration.clone(),
                    created_at: None,
                    next_run_at: None,
                    last_run_state: None,
                    last_run_at: None,
                    last_scheduled_at: None,
                }
            })
            .collect())
    }

    async fn alter_task(&self, task: &TableReference, id: &str, change: &TaskChange) -> Result<()> {
        let mut defined = self.defined.lock().unwrap();
        let entry = defined
            .get_mut(&task.to_string())
            .filter(|(known, ..)| known == id)
            .ok_or_else(|| LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing"))?;
        match change {
            TaskChange::Resume => entry.2 = TaskState::Started,
            TaskChange::Suspend => entry.2 = TaskState::Suspended,
            TaskChange::Set(TaskSettings {
                schedule, comment, ..
            }) => {
                if let Some(s) = schedule {
                    entry.1.schedule = s.clone();
                }
                if let Some(c) = comment {
                    entry.1.comment = c.clone();
                }
            }
            other => unreachable!("{other:?}"),
        }
        self.calls
            .lock()
            .unwrap()
            .push(format!("{change:?} {task}"));
        Ok(())
    }

    async fn drop_task(&self, task: &TableReference, id: &str) -> Result<()> {
        let mut defined = self.defined.lock().unwrap();
        match defined.get(&task.to_string()) {
            Some((known, ..)) if known == id => {
                defined.remove(&task.to_string());
                Ok(())
            }
            _ => Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing")),
        }
    }

    async fn execute_task(
        &self,
        task: &TableReference,
        id: &str,
        request: &ManualRun,
    ) -> Result<String> {
        if self
            .defined
            .lock()
            .unwrap()
            .get(&task.to_string())
            .is_none_or(|(known, ..)| known != id)
        {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing"));
        }
        self.calls.lock().unwrap().push(format!(
            "execute {task} by {} as {}",
            request.user,
            if request.as_requester {
                "requester"
            } else {
                "run-as user"
            }
        ));
        Ok("run-1".into())
    }
}

fn session(role: &str, store: &Arc<Store>) -> LakeSpaceSession {
    let mut s = LakeSpaceSession::new();
    s.set_policy_provider(Arc::new(Grants));
    s.set_user("alice");
    s.set_role(role);
    s.set_table_ddl(store.clone());
    s
}

async fn run(role: &str, store: &Arc<Store>, sql: &str) -> Result<Vec<RecordBatch>> {
    session(role, store).execute(sql).await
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

const ALERT: &str = "create alert sales.public.late schedule = every 5 minutes \
                     timeout = 60 seconds comment = 'late orders' \
                     if (exists (select id from sales.public.orders where shipped is null)) \
                     then insert into sales.public.late_orders select id from sales.public.orders";

/// The alert is a task of kind alert owned by the creating user and role,
/// suspended, never piling up checks or retrying one, its body the
/// condition then the action, both bound to their tables by ID.
#[tokio::test]
async fn create_alert_records_its_check_and_action_for_the_owner() {
    let store = Arc::new(Store::default());
    run("alerter", &store, ALERT).await.unwrap();
    let (_, new, state) = store.alert("sales.public.late");
    assert_eq!(new.kind, TaskKind::Alert);
    assert_eq!(state, TaskState::Suspended);
    assert_eq!(
        (new.owner_principal.as_str(), new.run_role.as_str()),
        ("alice", "alerter")
    );
    assert_eq!(
        new.schedule,
        Some(Schedule::every(Duration::from_secs(300)).unwrap())
    );
    assert_eq!(new.overlap, Overlap::Skip);
    assert_eq!(new.retries, 0);
    assert_eq!(new.timeout, Some(Duration::from_secs(60)));
    assert_eq!(new.comment.as_deref(), Some("late orders"));
    assert_eq!(new.body.len(), 2);
    assert!(
        new.body[0]
            .to_lowercase()
            .starts_with("select id from sales.public.orders"),
        "{:?}",
        new.body
    );
    assert!(
        new.body[1]
            .to_lowercase()
            .starts_with("insert into sales.public.late_orders"),
        "{:?}",
        new.body
    );
    assert_eq!(
        new.bindings
            .values()
            .collect::<std::collections::BTreeSet<_>>(),
        ["table-late", "table-orders"]
            .iter()
            .map(|s| s.to_string())
            .collect::<std::collections::BTreeSet<_>>()
            .iter()
            .collect()
    );

    // IF NOT EXISTS leaves the first; OR REPLACE replaces it in place.
    run(
        "alerter",
        &store,
        &ALERT.replace("create alert", "create alert if not exists"),
    )
    .await
    .unwrap();
    let e = run("alerter", &store, ALERT).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectExists);
    run(
        "alerter",
        &store,
        &ALERT
            .replace("create alert", "create or replace alert")
            .replace("every 5 minutes", "every 1 hour"),
    )
    .await
    .unwrap();
    let (id, new, _) = store.alert("sales.public.late");
    assert_eq!(id, "id-1");
    assert_eq!(
        new.schedule,
        Some(Schedule::every(Duration::from_secs(3600)).unwrap())
    );
}

#[tokio::test]
async fn create_alert_refuses_what_it_cannot_run() {
    let store = Arc::new(Store::default());
    for (role, sql, code) in [
        // Only a holder of CREATE ALERT on the schema; CREATE TASK is not it.
        ("clerk", ALERT.to_owned(), ErrorCode::PermissionDenied),
        ("tasker", ALERT.to_owned(), ErrorCode::PermissionDenied),
        (
            "alerter",
            ALERT.replace("sales.public.late", "sales.other.late"),
            ErrorCode::PermissionDenied,
        ),
        // A schedule is required; OVERLAP and RETRIES are not alert
        // properties.
        (
            "alerter",
            ALERT.replace("schedule = every 5 minutes", ""),
            ErrorCode::InvalidProperty,
        ),
        (
            "alerter",
            ALERT.replace("timeout = 60 seconds", "overlap = allow"),
            ErrorCode::InvalidProperty,
        ),
        (
            "alerter",
            ALERT.replace("create alert", "create or replace alert if not exists"),
            ErrorCode::PropertyConflict,
        ),
        // The condition reads an object that does not exist.
        (
            "alerter",
            ALERT.replace(
                "from sales.public.orders where",
                "from sales.public.nope where",
            ),
            ErrorCode::ObjectNotFound,
        ),
    ] {
        let e = run(role, &store, &sql).await.unwrap_err();
        assert_eq!(e.code, code, "{role}: {sql}: {e}");
    }
    // The condition is one query, the action one statement.
    for sql in [
        "create alert sales.public.a schedule = every 1 minute \
         if (exists (insert into sales.public.orders values (1))) then select 1",
        "create alert sales.public.a schedule = every 1 minute \
         if (select 1) then select 1",
        "create alert sales.public.a schedule = every 1 minute \
         if (exists (select 1)) then begin select 1; end",
        "create alert sales.public.a schedule = every 1 minute \
         if (exists (select 1)) select 1",
    ] {
        assert!(run("alerter", &store, sql).await.is_err(), "{sql}");
    }
    assert!(store.defined.lock().unwrap().is_empty());
}

/// RESUME, SUSPEND and EXECUTE need OPERATE; SET and DROP ownership;
/// SHOW and DESCRIBE list an alert to who may monitor or operate it and
/// never as a task. EXECUTE ALERT checks as the alert's run-as user.
#[tokio::test]
async fn alert_lifecycle_follows_its_privileges() {
    let store = Arc::new(Store::default());
    run("alerter", &store, ALERT).await.unwrap();

    run("operator", &store, "alter alert sales.public.late resume")
        .await
        .unwrap();
    assert_eq!(store.alert("sales.public.late").2, TaskState::Started);
    let e = run("watcher", &store, "alter alert sales.public.late suspend")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied);
    run("alerter", &store, "alter alert sales.public.late suspend")
        .await
        .unwrap();
    assert_eq!(store.alert("sales.public.late").2, TaskState::Suspended);

    run(
        "alerter",
        &store,
        "alter alert sales.public.late set schedule = every 10 minutes comment = 'x'",
    )
    .await
    .unwrap();
    let (_, new, _) = store.alert("sales.public.late");
    assert_eq!(
        new.schedule,
        Some(Schedule::every(Duration::from_secs(600)).unwrap())
    );
    assert_eq!(new.comment.as_deref(), Some("x"));
    for (role, sql, code) in [
        (
            "operator",
            "alter alert sales.public.late set comment = 'y'",
            ErrorCode::PermissionDenied,
        ),
        (
            "alerter",
            "alter alert sales.public.late unset schedule",
            ErrorCode::InvalidProperty,
        ),
    ] {
        let e = run(role, &store, sql).await.unwrap_err();
        assert_eq!(e.code, code, "{sql}");
    }

    let out = run("operator", &store, "execute alert sales.public.late")
        .await
        .unwrap();
    assert_eq!(column(&out, "alert"), ["sales.public.late"]);
    assert_eq!(column(&out, "run_id"), ["run-1"]);
    assert!(
        store
            .calls
            .lock()
            .unwrap()
            .contains(&"execute sales.public.late by alice as run-as user".to_owned())
    );
    let e = run("watcher", &store, "execute alert sales.public.late")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied);

    let shown = run("watcher", &store, "show alerts in schema sales.public")
        .await
        .unwrap();
    assert_eq!(column(&shown, "name"), ["late"]);
    assert_eq!(column(&shown, "schedule"), ["EVERY 10 MINUTES"]);
    assert!(column(&shown, "condition")[0].starts_with("EXISTS ("));
    assert!(
        run("clerk", &store, "show alerts in schema sales.public")
            .await
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0)
    );
    assert!(
        run("alerter", &store, "show tasks in schema sales.public")
            .await
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0)
    );
    let described = run("watcher", &store, "describe alert sales.public.late")
        .await
        .unwrap();
    assert!(column(&described, "property").contains(&"definition".to_owned()));
    let e = run("clerk", &store, "describe alert sales.public.late")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound);

    let e = run("operator", &store, "drop alert sales.public.late")
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied);
    run("alerter", &store, "drop alert sales.public.late")
        .await
        .unwrap();
    run("alerter", &store, "drop alert if exists sales.public.late")
        .await
        .unwrap();
    assert!(store.defined.lock().unwrap().is_empty());
}

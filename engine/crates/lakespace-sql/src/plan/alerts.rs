//! `CREATE [OR REPLACE] ALERT [IF NOT EXISTS] a SCHEDULE = ... [TIMEOUT = d]
//! [ERROR_INTEGRATION = n] [COMMENT = s] IF (EXISTS (<query>)) THEN
//! <statement>` (grammar/pipelines.md §5b).
//!
//! - **A task that checks first.** An alert is recorded as a task of kind
//!   [`TaskKind::Alert`] whose body is its condition query and then its
//!   action. The gateway's task runner runs the query on the schedule as
//!   the alert's owner principal under the role that created it; when it
//!   returns no row the run ends `skipped`, and when it returns one the
//!   action runs in the same session. `SHOW TASK RUNS` lists each check.
//! - **Governed.** The condition and the action read and write with the
//!   run role's privileges and policies, checked again by every run, so an
//!   alert never sees a row its role may not.
//! - **Started on purpose.** A new alert is suspended until `ALTER ALERT
//!   ... RESUME`; `EXECUTE ALERT` checks once now, even while suspended.
//!   Overlapping checks are skipped and a failed check is not retried: the
//!   next scheduled check looks again.
//! - **Bound by ID.** The objects the condition and the action name are
//!   bound to their object IDs at `CREATE`, as a task's body is.
//! - **Privileges.** `CREATE ALERT` on the schema; `OPERATE` resumes,
//!   suspends and executes; `MONITOR` or `OPERATE` lists it; ownership
//!   alters and drops it.

use crate::ast::{Create, CreateBody};
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::tasks::{NewTask, Overlap, TaskKind, no_ddl};
use super::{LakeSpaceSession, policy};

impl LakeSpaceSession {
    pub(crate) async fn create_alert(&self, c: &Create) -> Result<()> {
        let CreateBody::Alert(a) = &c.body else {
            return Err(LakeSpaceError::new(ErrorCode::Internal, "not an alert"));
        };
        if c.or_replace && c.if_not_exists {
            return Err(LakeSpaceError::new(
                ErrorCode::PropertyConflict,
                "OR REPLACE and IF NOT EXISTS cannot be combined",
            ));
        }
        let reference = self.full_name(&c.name)?;
        self.authorize(
            policy::Privilege::CreateAlert,
            &policy::Securable::Schema {
                database: reference.catalog().unwrap_or_default().to_owned(),
                schema: reference.schema().unwrap_or_default().to_owned(),
            },
        )
        .await?;
        let s = self.settings(&reference, &a.properties).await?;
        let body = vec![a.condition.to_string(), a.action.to_string()];
        let (owner_principal, run_role) = self.task_identity()?;
        let hook = self
            .table_ddl
            .clone()
            .ok_or_else(|| no_ddl(TaskKind::Alert, &reference))?;
        let bindings = self.bind_body(&reference, &body, hook.as_ref()).await?;
        let new = NewTask {
            kind: TaskKind::Alert,
            service_purpose: self.service_purpose.clone(),
            after: vec![],
            finalizer_of: None,
            owner_principal,
            run_role,
            body,
            bindings,
            schedule: s.schedule.flatten(),
            when_streams: vec![],
            when_connectives: vec![],
            overlap: Overlap::Skip,
            retries: 0,
            timeout: s.timeout.flatten(),
            comment: s.comment.flatten(),
            error_integration: s.error_integration.flatten(),
        };
        let replace = if c.or_replace {
            self.task_id(&reference, TaskKind::Alert).await?
        } else {
            None
        };
        if replace.is_some() {
            self.authorize(
                policy::Privilege::Ownership,
                &policy::Securable::Alert(reference.clone()),
            )
            .await?;
        }
        match hook.create_task(&reference, &new, replace.as_deref()).await {
            Err(e) if e.code == ErrorCode::ObjectExists && c.if_not_exists => {
                self.leave_notice(format!(
                    "alert {reference} already exists; nothing was created"
                ));
                Ok(())
            }
            other => other,
        }
    }
}

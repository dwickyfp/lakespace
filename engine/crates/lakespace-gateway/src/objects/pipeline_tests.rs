//! Tests of a stream pipeline and their runs (migration
//! `0050_pipeline_tests.sql`, grammar/pipelines.md §7a).
use super::*;
use lakespace_sql::plan::pipeline_tests::{PipelineTestDefinition, PipelineTestRun, RUNS_KEPT};

fn pipeline_gone() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ObjectNotFound,
        "the stream pipeline no longer exists",
    )
}

impl ObjectCatalog {
    fn pipeline_tests_table(&self) -> String {
        format!("{}.engine_pipeline_tests", self.schema)
    }
    fn pipeline_test_runs_table(&self) -> String {
        format!("{}.engine_pipeline_test_runs", self.schema)
    }

    /// The tests of the pipeline `id`, by name.
    pub async fn pipeline_tests(&self, id: &str) -> Result<Vec<PipelineTestDefinition>> {
        let sql = format!(
            "SELECT test_name, query, created_by_role, created_at FROM {}
             WHERE pipeline_id=$1::text::uuid ORDER BY test_name",
            self.pipeline_tests_table()
        );
        let rows = self.reader().await?.query(&sql, &[&id]).await.map_err(pg)?;
        rows.iter()
            .map(|r| {
                Ok(PipelineTestDefinition {
                    name: r.try_get(0).map_err(|_| unreadable())?,
                    query: r.try_get(1).map_err(|_| unreadable())?,
                    created_by_role: r.try_get(2).map_err(|_| unreadable())?,
                    created_at: r.try_get(3).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }

    /// Records `test` on the live pipeline `id`, in one transaction that
    /// holds the pipeline's row: with `replace` a test of the name and its
    /// runs go first.
    pub async fn create_pipeline_test(
        &self,
        id: &str,
        test: &PipelineTestDefinition,
        replace: bool,
    ) -> Result<()> {
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        let live = format!(
            "SELECT 1 FROM {objects} o JOIN {definitions} d ON d.object_id=o.object_id
             WHERE o.object_id=$1::text::uuid AND o.dropped_at IS NULL AND d.pipeline IS NOT NULL
             FOR SHARE OF o",
            objects = self.objects(),
            definitions = self.dynamic_tables()
        );
        if tx.query_opt(&live, &[&id]).await.map_err(pg)?.is_none() {
            return Err(pipeline_gone());
        }
        if replace {
            let sql = format!(
                "DELETE FROM {} WHERE pipeline_id=$1::text::uuid AND test_name=$2",
                self.pipeline_tests_table()
            );
            tx.execute(&sql, &[&id, &test.name]).await.map_err(pg)?;
        }
        let sql = format!(
            "INSERT INTO {} (pipeline_id, test_name, query, created_by_role)
             VALUES ($1::text::uuid, $2, $3, $4) ON CONFLICT DO NOTHING",
            self.pipeline_tests_table()
        );
        if tx
            .execute(&sql, &[&id, &test.name, &test.query, &test.created_by_role])
            .await
            .map_err(pg)?
            != 1
        {
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectExists,
                format!("test {} of the stream pipeline already exists", test.name),
            ));
        }
        tx.commit().await.map_err(pg)
    }

    /// Drops the test `name` of the pipeline `id` and its runs; whether it
    /// existed.
    pub async fn drop_pipeline_test(&self, id: &str, name: &str) -> Result<bool> {
        let sql = format!(
            "DELETE FROM {} WHERE pipeline_id=$1::text::uuid AND test_name=$2",
            self.pipeline_tests_table()
        );
        let client = self.client().await?;
        Ok(client.execute(&sql, &[&id, &name]).await.map_err(pg)? == 1)
    }

    /// Records `runs` of the pipeline `id`'s tests and keeps the newest
    /// [`RUNS_KEPT`] of each. A run of a test dropped meanwhile is not
    /// recorded.
    pub async fn record_pipeline_test_runs(
        &self,
        id: &str,
        runs: &[PipelineTestRun],
    ) -> Result<()> {
        if runs.is_empty() {
            return Ok(());
        }
        let insert = format!(
            "INSERT INTO {runs} (run_id, pipeline_id, test_name, trigger, state, violations,
                                 error_code, run_role, started_at, duration_ms)
             SELECT $1::text::uuid, t.pipeline_id, t.test_name, $3, $4, $5, $6, $7, $8, $9
             FROM {tests} t WHERE t.pipeline_id=$2::text::uuid AND t.test_name=$10",
            runs = self.pipeline_test_runs_table(),
            tests = self.pipeline_tests_table()
        );
        let prune = format!(
            "DELETE FROM {runs} r WHERE r.pipeline_id=$1::text::uuid AND r.test_name=$2
               AND r.run_id NOT IN (SELECT k.run_id FROM {runs} k
                   WHERE k.pipeline_id=$1::text::uuid AND k.test_name=$2
                   ORDER BY k.started_at DESC, k.run_id DESC LIMIT $3)",
            runs = self.pipeline_test_runs_table()
        );
        let kept = i64::try_from(RUNS_KEPT).unwrap_or(i64::MAX);
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(pg)?;
        for run in runs {
            tx.execute(
                &insert,
                &[
                    &run.run_id,
                    &id,
                    &run.trigger,
                    &run.state,
                    &run.violations,
                    &run.error_code,
                    &run.run_as_role,
                    &run.started_at,
                    &run.duration_ms,
                    &run.test,
                ],
            )
            .await
            .map_err(pg)?;
            tx.execute(&prune, &[&id, &run.test, &kept])
                .await
                .map_err(pg)?;
        }
        tx.commit().await.map_err(pg)
    }

    /// The newest `limit` test runs of the live pipelines of `database`
    /// whose object IDs are `ids`, newest first.
    pub async fn pipeline_test_runs(
        &self,
        database: &str,
        ids: &[String],
        limit: usize,
    ) -> Result<Vec<PipelineTestRun>> {
        if ids.is_empty() || limit == 0 {
            return Ok(vec![]);
        }
        let sql = format!(
            "SELECT r.run_id::text, r.pipeline_id::text, r.test_name, r.trigger, r.state,
                    r.violations, r.error_code, r.run_role, r.started_at, r.duration_ms
             FROM {runs} r JOIN {objects} o ON o.object_id=r.pipeline_id
             WHERE o.database_name=$1 AND o.dropped_at IS NULL
               AND r.pipeline_id = ANY($2::text[]::uuid[])
             ORDER BY r.started_at DESC, r.run_id DESC
             LIMIT $3",
            runs = self.pipeline_test_runs_table(),
            objects = self.objects()
        );
        let ids = ids.to_vec();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = self
            .reader()
            .await?
            .query(&sql, &[&database, &ids, &limit])
            .await
            .map_err(pg)?;
        rows.iter()
            .map(|r| {
                let get = |i: usize| r.try_get::<_, String>(i).map_err(|_| unreadable());
                Ok(PipelineTestRun {
                    run_id: get(0)?,
                    pipeline_id: get(1)?,
                    test: get(2)?,
                    trigger: get(3)?,
                    state: get(4)?,
                    violations: r.try_get(5).map_err(|_| unreadable())?,
                    error_code: r.try_get(6).map_err(|_| unreadable())?,
                    run_as_role: get(7)?,
                    started_at: r.try_get(8).map_err(|_| unreadable())?,
                    duration_ms: r.try_get(9).map_err(|_| unreadable())?,
                })
            })
            .collect()
    }
}

//! Loads every table a query names at once, before planning it.
//!
//! DataFusion's planner resolves a statement's tables one after another,
//! and resolving a catalog table is a catalog call (several milliseconds
//! each), so a five-table query waits for five calls in a row. Here the
//! statement's tables are loaded together first, and the planner is given a
//! catalog list that answers with them. Each table is still loaded from its
//! catalog for this statement, so nothing is read from an earlier load.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, TableProvider};
use datafusion::common::{ResolvedTableReference, Result};
use datafusion::execution::SessionState;
use datafusion::sql::parser::Statement as DfStatement;

/// Tables found for this statement, by catalog, schema and table; `None`
/// where the table does not exist.
type Found = HashMap<(String, String), HashMap<String, Option<Arc<dyn TableProvider>>>>;

/// A catalog list answering with `statement`'s tables, loaded together;
/// `None` when the statement names fewer than two tables (nothing to gain).
/// A load that fails returns the error the planner would have, for the first
/// failing table in the statement's order.
pub(crate) async fn tables_loaded(
    state: &SessionState,
    statement: &DfStatement,
) -> Result<Option<Arc<dyn CatalogProviderList>>> {
    let options = &state.config_options().catalog;
    let mut wanted: Vec<ResolvedTableReference> = Vec::new();
    for reference in state.resolve_table_references(statement)? {
        let resolved = reference.resolve(&options.default_catalog, &options.default_schema);
        if !wanted.contains(&resolved) {
            wanted.push(resolved);
        }
    }
    let mut loads = Vec::with_capacity(wanted.len());
    for resolved in &wanted {
        // Schemas the planner reaches another way (information_schema, a
        // missing catalog) are left to it.
        let Some(schema) = state
            .catalog_list()
            .catalog(&resolved.catalog)
            .and_then(|c| c.schema(&resolved.schema))
        else {
            continue;
        };
        let resolved = resolved.clone();
        loads.push(async move {
            let table = schema.table(&resolved.table).await;
            (resolved, table)
        });
    }
    if loads.len() < 2 {
        return Ok(None);
    }
    let mut found: Found = HashMap::new();
    for (resolved, table) in futures::future::join_all(loads).await {
        found
            .entry((resolved.catalog.to_string(), resolved.schema.to_string()))
            .or_default()
            .insert(resolved.table.to_string(), table?);
    }
    Ok(Some(Arc::new(Loaded {
        inner: state.catalog_list().clone(),
        found: Arc::new(found),
    })))
}

#[derive(Debug)]
struct Loaded {
    inner: Arc<dyn CatalogProviderList>,
    found: Arc<Found>,
}

impl CatalogProviderList for Loaded {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.inner.register_catalog(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.inner.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        let inner = self.inner.catalog(name)?;
        if !self.found.keys().any(|(c, _)| c == name) {
            return Some(inner);
        }
        Some(Arc::new(LoadedCatalog {
            name: name.to_owned(),
            inner,
            found: self.found.clone(),
        }))
    }
}

#[derive(Debug)]
struct LoadedCatalog {
    name: String,
    inner: Arc<dyn CatalogProvider>,
    found: Arc<Found>,
}

impl CatalogProvider for LoadedCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.inner.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let inner = self.inner.schema(name)?;
        match self.found.get(&(self.name.clone(), name.to_owned())) {
            Some(tables) => Some(Arc::new(LoadedSchema {
                inner,
                tables: tables.clone(),
            })),
            None => Some(inner),
        }
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        self.inner.register_schema(name, schema)
    }
}

#[derive(Debug)]
struct LoadedSchema {
    inner: Arc<dyn SchemaProvider>,
    tables: HashMap<String, Option<Arc<dyn TableProvider>>>,
}

#[async_trait]
impl SchemaProvider for LoadedSchema {
    fn table_names(&self) -> Vec<String> {
        self.inner.table_names()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        match self.tables.get(name) {
            Some(found) => Ok(found.clone()),
            None => self.inner.table(name).await,
        }
    }

    fn table_exist(&self, name: &str) -> bool {
        match self.tables.get(name) {
            Some(found) => found.is_some(),
            None => self.inner.table_exist(name),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::{MemoryCatalogProvider, MemorySchemaProvider};
    use datafusion::datasource::empty::EmptyTable;
    use datafusion::prelude::SessionContext;
    use datafusion::sql::parser::DFParser;

    /// A schema whose every table load takes 50 ms, counting the loads in
    /// flight at once.
    #[derive(Debug, Default)]
    struct Slow {
        loads: AtomicUsize,
        in_flight: AtomicUsize,
        most: AtomicUsize,
    }

    #[async_trait]
    impl SchemaProvider for Slow {
        fn table_names(&self) -> Vec<String> {
            vec!["a".into(), "b".into(), "c".into()]
        }
        async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(self.table_names().contains(&name.to_owned()).then(|| {
                Arc::new(EmptyTable::new(Arc::new(Schema::new(vec![Field::new(
                    "id",
                    DataType::Int64,
                    true,
                )])))) as Arc<dyn TableProvider>
            }))
        }
        fn table_exist(&self, name: &str) -> bool {
            self.table_names().contains(&name.to_owned())
        }
    }

    fn context(slow: Arc<Slow>) -> SessionContext {
        let ctx = SessionContext::new();
        let catalog = MemoryCatalogProvider::new();
        catalog.register_schema("s", slow).unwrap();
        catalog
            .register_schema("other", Arc::new(MemorySchemaProvider::new()))
            .unwrap();
        ctx.register_catalog("d", Arc::new(catalog));
        ctx
    }

    fn statement(sql: &str) -> DfStatement {
        DFParser::parse_sql(sql).unwrap().pop_front().unwrap()
    }

    #[tokio::test]
    async fn a_statements_tables_load_together_once_each() {
        let slow = Arc::new(Slow::default());
        let ctx = context(slow.clone());
        let mut state = ctx.state();
        let sql = "SELECT * FROM d.s.a JOIN d.s.b ON a.id = b.id JOIN d.s.c ON b.id = c.id \
                   WHERE a.id IN (SELECT id FROM d.s.a)";
        let list = tables_loaded(&state, &statement(sql))
            .await
            .unwrap()
            .expect("three tables");
        assert_eq!(slow.loads.load(Ordering::SeqCst), 3, "each table once");
        assert_eq!(slow.most.load(Ordering::SeqCst), 3, "all three at once");
        state.register_catalog_list(list);
        state.statement_to_plan(statement(sql)).await.unwrap();
        assert_eq!(
            slow.loads.load(Ordering::SeqCst),
            3,
            "planning loads none again"
        );
    }

    #[tokio::test]
    async fn one_table_or_a_missing_one_is_left_to_the_planner() {
        let slow = Arc::new(Slow::default());
        let ctx = context(slow.clone());
        let state = ctx.state();
        let one = tables_loaded(&state, &statement("SELECT * FROM d.s.a"))
            .await
            .unwrap();
        assert!(one.is_none());

        // A table that does not exist plans as before: "not found".
        let sql = "SELECT * FROM d.s.a JOIN d.s.missing m ON a.id = m.id";
        let mut state = ctx.state();
        let list = tables_loaded(&state, &statement(sql))
            .await
            .unwrap()
            .unwrap();
        state.register_catalog_list(list);
        let error = state.statement_to_plan(statement(sql)).await.unwrap_err();
        assert!(error.to_string().contains("missing"), "{error}");
    }
}

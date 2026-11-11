use crate::arguments;
use crate::call::Executor;
use crate::tables::{Function, PreparedStatement};
use core::pin::Pin;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, TableProvider};
use datafusion::common::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{LogicalPlan, TableType};
use datafusion::sql::parser::Statement;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Installs prepared inputs just for this statement. The shared declarations remain available
/// to `information_schema` and where a statement needs only a table's declared fields.
pub(crate) async fn statement(
    state: &mut SessionState,
    statement: Statement,
    prepared: PreparedStatement,
    executor: Option<&Arc<Executor>>,
) -> Result<LogicalPlan> {
    let base = if prepared.relations.is_empty() {
        None
    } else {
        let relations = Arc::from(prepared.relations);
        let mut selected = BTreeMap::new();
        for (name, base) in prepared.catalogs {
            let catalog =
                Catalog { base, name: Arc::clone(&name), relations: Arc::clone(&relations) };
            let _ = selected.insert(name, Arc::new(catalog));
        }
        let base = Arc::clone(state.catalog_list());
        state.register_catalog_list(Arc::new(Catalogs { base: Arc::clone(&base), selected }));
        Some(base)
    };
    let mut registered = Vec::new();
    if !prepared.calls.is_empty() || state.config().information_schema() {
        for function in arguments::functions(executor) {
            let name = function.name();
            let original = state.deregister_udtf(name)?;
            state.register_udtf(
                name,
                Arc::new(Function { name, calls: Arc::clone(&prepared.calls) }),
            );
            registered.push((name, original));
        }
    }
    let plan = state.statement_to_plan(statement).await;
    for (name, original) in registered {
        if let Some(original) = original {
            state.register_udtf(name, original);
        } else {
            let _ = state.deregister_udtf(name)?;
        }
    }
    if let Some(base) = base {
        state.register_catalog_list(base);
    }
    plan
}

#[derive(Debug)]
struct Catalogs {
    base: Arc<dyn CatalogProviderList>,
    selected: BTreeMap<Arc<str>, Arc<Catalog>>,
}

impl CatalogProviderList for Catalogs {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.base.register_catalog(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.base.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        if let Some(catalog) = self.selected.get(name) {
            let catalog = Arc::clone(catalog);
            return Some(catalog);
        }
        self.base.catalog(name)
    }
}

type Relations = Arc<[(datafusion::common::ResolvedTableReference, Arc<dyn TableProvider>)]>;

#[derive(Debug)]
struct Catalog {
    base: Arc<dyn CatalogProvider>,
    name: Arc<str>,
    relations: Relations,
}

impl CatalogProvider for Catalog {
    fn schema_names(&self) -> Vec<String> {
        self.base.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let base = self.base.schema(name)?;
        let tables: Vec<_> = self
            .relations
            .iter()
            .filter(|(key, _)| key.catalog == self.name && key.schema.as_ref() == name)
            .map(|(key, table)| (Arc::clone(&key.table), Arc::clone(table)))
            .collect();
        if tables.is_empty() { Some(base) } else { Some(Arc::new(Schema { base, tables })) }
    }
}

#[derive(Debug)]
struct Schema {
    base: Arc<dyn SchemaProvider>,
    tables: Vec<(Arc<str>, Arc<dyn TableProvider>)>,
}

impl SchemaProvider for Schema {
    fn owner_name(&self) -> Option<&str> {
        self.base.owner_name()
    }

    fn table_names(&self) -> Vec<String> {
        self.base.table_names()
    }

    fn table<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Arc<dyn TableProvider>>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        if let Some((_, table)) = self.tables.iter().find(|(key, _)| key.as_ref() == name) {
            return Box::pin(core::future::ready(Ok(Some(Arc::clone(table)))));
        }
        self.base.table(name)
    }

    fn table_type<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<TableType>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        self.base.table_type(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.base.table_exist(name)
    }
}

// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};

use datafusion_expr::{LogicalPlan, ScalarUDF};
use sail_common_datafusion::extension::SessionExtension;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::tracker::{CatalogFunctionId, CatalogLogicalPlanId, CatalogObjectTracker};
use crate::provider::{CatalogProvider, Namespace};
use crate::temp_view::TemporaryViewManager;

pub mod catalog;
pub mod database;
pub mod function;
pub mod table;
pub mod tracker;
pub mod view;

pub(crate) struct ResolvedObjectWithProvider {
    pub(crate) provider: Arc<dyn CatalogProvider>,
    pub(crate) catalog: Arc<str>,
    pub(crate) database: Namespace,
    pub(crate) name: Arc<str>,
}

pub(crate) struct ResolvedDatabaseWithProvider {
    pub(crate) provider: Arc<dyn CatalogProvider>,
    pub(crate) catalog: Arc<str>,
    pub(crate) database: Namespace,
}

/// A manager for all catalogs registered with the session.
/// Each catalog has a name and a corresponding [`CatalogProvider`] instance.
pub struct CatalogManager {
    state: Arc<Mutex<CatalogManagerState>>,
    pub(super) temporary_views: TemporaryViewManager,
    pub(super) tracker: CatalogObjectTracker,
}

pub(super) struct CatalogManagerState {
    pub(super) catalogs: HashMap<Arc<str>, Arc<dyn CatalogProvider>>,
    pub(super) functions: HashMap<Arc<str>, datafusion_expr::ScalarUDF>,
    pub(super) default_catalog: Arc<str>,
    pub(super) default_database: Namespace,
    pub(super) global_temporary_database: Namespace,
}

pub struct CatalogManagerOptions {
    pub catalogs: HashMap<String, Arc<dyn CatalogProvider>>,
    pub default_catalog: String,
    pub default_database: Vec<String>,
    pub global_temporary_database: Vec<String>,
}

impl CatalogManager {
    pub fn try_new(options: CatalogManagerOptions) -> CatalogResult<Self> {
        let catalogs = options
            .catalogs
            .into_iter()
            .map(|(name, provider)| (name.into(), provider))
            .collect::<HashMap<_, _>>();
        if !catalogs.contains_key(options.default_catalog.as_str()) {
            return Err(CatalogError::NotFound(
                CatalogObject::Catalog,
                options.default_catalog.clone(),
            ));
        }
        // We do not validate the existence of the default database here,
        // since it requires an async method call to the catalog provider.
        // Even if the default database is valid now, it may be dropped externally later.
        let state = CatalogManagerState {
            catalogs,
            functions: HashMap::new(),
            default_catalog: options.default_catalog.into(),
            default_database: options.default_database.try_into()?,
            global_temporary_database: options.global_temporary_database.try_into()?,
        };
        Ok(CatalogManager {
            state: Arc::new(Mutex::new(state)),
            temporary_views: Default::default(),
            tracker: Default::default(),
        })
    }

    pub(super) fn state(&self) -> CatalogResult<MutexGuard<'_, CatalogManagerState>> {
        self.state
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    pub(super) fn resolve_default_database(
        &self,
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace)> {
        let state = self.state()?;
        let catalog = state.default_catalog.clone();
        let database = state.default_database.clone();
        Ok((state.get_catalog(&catalog)?, database))
    }

    pub(super) fn resolve_database<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace)> {
        let state = self.state()?;
        let (catalog, database) = state.resolve_database_reference(database)?;
        Ok((state.get_catalog(&catalog)?, database))
    }

    pub(super) fn resolve_database_by_qualifier<T: AsRef<str>>(
        &self,
        qualifier: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace)> {
        let state = self.state()?;
        if qualifier.is_empty() {
            let catalog = state.default_catalog.clone();
            let database = state.default_database.clone();
            Ok((state.get_catalog(&catalog)?, database))
        } else {
            let (catalog, database) = state.resolve_database_reference(qualifier)?;
            Ok((state.get_catalog(&catalog)?, database))
        }
    }

    pub(super) fn resolve_optional_database<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Option<Namespace>)> {
        let state = self.state()?;
        let (catalog, database) = state.resolve_optional_database_reference(database)?;
        Ok((state.get_catalog(&catalog)?, database))
    }

    pub(super) fn resolve_object<T: AsRef<str>>(
        &self,
        object: &[T],
    ) -> CatalogResult<(Arc<dyn CatalogProvider>, Namespace, Arc<str>)> {
        let state = self.state()?;
        let (catalog, database, table) = state.resolve_object_reference(object)?;
        Ok((state.get_catalog(&catalog)?, database, table))
    }

    pub fn resolve_fully_qualified_object_name<T: AsRef<str>>(
        &self,
        object: &[T],
    ) -> CatalogResult<Vec<String>> {
        self.resolve_fully_qualified_object_name_with_defaults(None, None, object)
    }

    pub fn resolve_fully_qualified_object_name_with_defaults<T: AsRef<str>>(
        &self,
        default_catalog: Option<&str>,
        default_namespace: Option<&[String]>,
        object: &[T],
    ) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        let (catalog, database, name) = state.resolve_object_reference_with_defaults(
            default_catalog,
            default_namespace,
            object,
        )?;
        let mut parts = vec![catalog.to_string()];
        parts.extend(Vec::<String>::from(database));
        parts.push(name.to_string());
        Ok(parts)
    }

    pub(crate) fn resolve_object_with_provider<T: AsRef<str>>(
        &self,
        object: &[T],
    ) -> CatalogResult<ResolvedObjectWithProvider> {
        let state = self.state()?;
        let (catalog, database, name) = state.resolve_object_reference(object)?;
        let provider = state.get_catalog(&catalog)?;
        Ok(ResolvedObjectWithProvider {
            provider,
            catalog,
            database,
            name,
        })
    }

    pub(crate) fn resolve_database_with_provider<T: AsRef<str>>(
        &self,
        database: &[T],
    ) -> CatalogResult<ResolvedDatabaseWithProvider> {
        let state = self.state()?;
        let (catalog, database) = state.resolve_database_reference(database)?;
        let provider = state.get_catalog(&catalog)?;
        Ok(ResolvedDatabaseWithProvider {
            provider,
            catalog,
            database,
        })
    }

    pub fn track_function(&self, udf: ScalarUDF) -> CatalogResult<CatalogFunctionId> {
        self.tracker.track_function(udf)
    }

    pub fn get_tracked_function(&self, id: CatalogFunctionId) -> CatalogResult<ScalarUDF> {
        self.tracker.get_tracked_function(id)
    }

    pub fn track_logical_plan(
        &self,
        plan: Arc<LogicalPlan>,
    ) -> CatalogResult<CatalogLogicalPlanId> {
        self.tracker.track_logical_plan(plan)
    }

    pub fn get_tracked_logical_plan(
        &self,
        id: CatalogLogicalPlanId,
    ) -> CatalogResult<Arc<LogicalPlan>> {
        self.tracker.get_tracked_logical_plan(id)
    }
}

impl CatalogManagerState {
    pub fn resolve_database_reference<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace)> {
        match reference {
            [] => Err(CatalogError::InvalidArgument(
                "empty database reference".to_string(),
            )),
            [head, tail @ ..] if self.catalogs.contains_key(head.as_ref()) => {
                let catalog = head.as_ref().into();
                let database = tail.try_into()?;
                Ok((catalog, database))
            }
            x => {
                let catalog = self.default_catalog.clone();
                let database = x.try_into()?;
                Ok((catalog, database))
            }
        }
    }

    pub fn resolve_optional_database_reference<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Option<Namespace>)> {
        match reference {
            [] => {
                let catalog = self.default_catalog.clone();
                Ok((catalog, None))
            }
            [name] if self.catalogs.contains_key(name.as_ref()) => {
                let catalog = name.as_ref().into();
                Ok((catalog, None))
            }
            x => {
                let catalog = self.default_catalog.clone();
                let database = x.try_into()?;
                Ok((catalog, Some(database)))
            }
        }
    }

    pub fn resolve_object_reference<T: AsRef<str>>(
        &self,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace, Arc<str>)> {
        self.resolve_object_reference_with_default_catalog(&self.default_catalog, reference)
    }

    pub fn resolve_object_reference_with_default_catalog<T: AsRef<str>>(
        &self,
        default_catalog: &str,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace, Arc<str>)> {
        self.resolve_object_reference_with_defaults(Some(default_catalog), None, reference)
    }

    pub fn resolve_object_reference_with_defaults<T: AsRef<str>>(
        &self,
        default_catalog: Option<&str>,
        default_namespace: Option<&[String]>,
        reference: &[T],
    ) -> CatalogResult<(Arc<str>, Namespace, Arc<str>)> {
        let default_catalog = default_catalog.unwrap_or(self.default_catalog.as_ref());
        let provider = self.get_catalog(default_catalog)?;
        match reference {
            [] => Err(CatalogError::InvalidArgument(
                "empty object reference".to_string(),
            )),
            [name] => {
                let table = name.as_ref().into();
                let catalog = Arc::from(default_catalog);
                let database = if let Some(ns) = default_namespace.filter(|ns| !ns.is_empty()) {
                    ns.try_into()?
                } else if default_catalog == self.default_catalog.as_ref() {
                    self.default_database.clone()
                } else {
                    provider.default_namespace()
                };
                Ok((catalog, database, table))
            }
            [x @ .., last] => {
                let table = last.as_ref().into();
                let (catalog, database) = match x {
                    [head, tail @ ..] if self.catalogs.contains_key(head.as_ref()) => {
                        (head.as_ref().into(), tail.try_into()?)
                    }
                    database => (Arc::from(default_catalog), database.try_into()?),
                };
                Ok((catalog, database, table))
            }
        }
    }

    pub fn is_global_temporary_view_database<T: AsRef<str>>(&self, reference: &[T]) -> bool {
        match reference {
            [] => false,
            x => self.global_temporary_database == x,
        }
    }

    pub fn get_catalog(&self, catalog: &str) -> CatalogResult<Arc<dyn CatalogProvider>> {
        let Some(provider) = self.catalogs.get(catalog) else {
            return Err(CatalogError::NotFound(
                CatalogObject::Catalog,
                catalog.to_string(),
            ));
        };
        Ok(Arc::clone(provider))
    }
}

impl SessionExtension for CatalogManager {
    fn name() -> &'static str {
        "catalog manager"
    }
}

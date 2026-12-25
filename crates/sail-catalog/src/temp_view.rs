// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use datafusion_expr::LogicalPlan;
use lazy_static::lazy_static;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{TableColumnStatus, TemporaryViewSource};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::provider::{CreateTemporaryViewColumnOptions, CreateTemporaryViewOptions};
use crate::utils::match_pattern;

lazy_static! {
    pub(crate) static ref GLOBAL_TEMPORARY_VIEW_MANAGER: TemporaryViewManager =
        TemporaryViewManager::default();
}

#[derive(Debug, Clone)]
pub struct TemporaryView {
    plan: Arc<LogicalPlan>,
    columns: Vec<TableColumnStatus>,
    comment: Option<String>,
    properties: Vec<(String, String)>,
    source: Option<TemporaryViewSource>,
}

#[derive(Debug, Clone)]
pub struct TemporaryViewColumn {
    pub comment: Option<String>,
}

impl TemporaryView {
    pub fn plan(&self) -> &Arc<LogicalPlan> {
        &self.plan
    }

    pub fn columns(&self) -> &[TableColumnStatus] {
        &self.columns
    }

    pub fn comment(&self) -> &Option<String> {
        &self.comment
    }

    pub fn properties(&self) -> &[(String, String)] {
        &self.properties
    }

    pub fn source(&self) -> &Option<TemporaryViewSource> {
        &self.source
    }
}

#[derive(Debug)]
pub struct TemporaryViewManager {
    views: RwLock<HashMap<String, Arc<TemporaryView>>>,
}

impl Default for TemporaryViewManager {
    fn default() -> Self {
        Self::new()
    }
}

impl TemporaryViewManager {
    pub fn new() -> Self {
        TemporaryViewManager {
            views: RwLock::new(HashMap::new()),
        }
    }

    fn read(&self) -> CatalogResult<RwLockReadGuard<'_, HashMap<String, Arc<TemporaryView>>>> {
        self.views
            .read()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    fn write(&self) -> CatalogResult<RwLockWriteGuard<'_, HashMap<String, Arc<TemporaryView>>>> {
        self.views
            .write()
            .map_err(|e| CatalogError::Internal(e.to_string()))
    }

    pub fn create_view(
        &self,
        name: String,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        self.create_view_with_case(name, options, true)
    }

    pub(crate) fn create_view_with_case(
        &self,
        name: String,
        options: CreateTemporaryViewOptions,
        case_sensitive: bool,
    ) -> CatalogResult<()> {
        let CreateTemporaryViewOptions {
            input,
            columns,
            if_not_exists,
            replace,
            comment,
            properties,
            source,
        } = options;
        let mut views = self.write()?;
        let existing_key = Self::matching_name(&views, &name, case_sensitive)?;
        if existing_key.is_some() {
            if if_not_exists {
                return Ok(());
            } else if !replace {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::TemporaryView,
                    name.clone(),
                ));
            }
        }
        let comments = if columns.is_empty() {
            vec![None; input.schema().fields().len()]
        } else if input.schema().fields().len() != columns.len() {
            return Err(CatalogError::InvalidArgument(
                "temporary view column count do not match input schema".to_string(),
            ));
        } else {
            columns
                .into_iter()
                .map(|column| {
                    let CreateTemporaryViewColumnOptions { comment } = column;
                    comment
                })
                .collect()
        };
        let columns = input
            .schema()
            .fields()
            .iter()
            .zip(comments)
            .map(|(field, comment)| {
                Ok(TableColumnStatus {
                    metadata: field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    name: field.name().clone(),
                    data_type: field.data_type().clone(),
                    nullable: field.is_nullable(),
                    comment,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                })
            })
            .collect::<CatalogResult<Vec<_>>>()?;
        let view = TemporaryView {
            plan: input,
            columns,
            comment,
            properties,
            source,
        };
        if let Some(old_key) = existing_key
            && old_key != name
        {
            views.remove(&old_key);
        }
        views.insert(name, Arc::new(view));
        Ok(())
    }

    fn matching_name(
        views: &HashMap<String, Arc<TemporaryView>>,
        name: &str,
        case_sensitive: bool,
    ) -> CatalogResult<Option<String>> {
        if views.contains_key(name) {
            return Ok(Some(name.to_string()));
        }
        if case_sensitive {
            return Ok(None);
        }
        let mut matches = views
            .keys()
            .filter(|key| spark_case_insensitive_name_eq(key, name));
        let matched = matches.next();
        if matches.next().is_some() {
            return Err(CatalogError::InvalidArgument(format!(
                "ambiguous temporary view name `{name}`"
            )));
        }
        Ok(matched.cloned())
    }

    pub(crate) fn resolve_name(
        &self,
        name: &str,
        case_sensitive: bool,
    ) -> CatalogResult<Option<String>> {
        let views = self.read()?;
        Self::matching_name(&views, name, case_sensitive)
    }

    /// Resolve and move a temporary view under one lock. A missing local view falls
    /// through to the catalog, where a qualified destination may be valid.
    pub(crate) fn try_rename_view(
        &self,
        name: &str,
        target: Option<&str>,
        case_sensitive: bool,
    ) -> CatalogResult<bool> {
        let mut views = self.write()?;
        let Some(key) = Self::matching_name(&views, name, case_sensitive)? else {
            return Ok(false);
        };
        let target = target.ok_or_else(|| {
            CatalogError::InvalidArgument("Cannot change the namespace of a temporary view".into())
        })?;
        if Self::matching_name(&views, target, case_sensitive)?.is_some() {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::TemporaryView,
                target.into(),
            ));
        }
        let view = views
            .remove(&key)
            .ok_or(CatalogError::NotFound(CatalogObject::TemporaryView, key))?;
        views.insert(target.into(), view);
        Ok(true)
    }

    pub fn drop_view(&self, name: &str, if_exists: bool) -> CatalogResult<()> {
        self.drop_view_with_case(name, if_exists, true)
    }

    pub(crate) fn drop_view_with_case(
        &self,
        name: &str,
        if_exists: bool,
        case_sensitive: bool,
    ) -> CatalogResult<()> {
        let mut views = self.write()?;
        if let Some(key) = Self::matching_name(&views, name, case_sensitive)? {
            views.remove(&key);
        } else if !if_exists {
            return Err(CatalogError::NotFound(
                CatalogObject::TemporaryView,
                name.to_string(),
            ));
        }
        Ok(())
    }

    pub fn get_view(&self, name: &str) -> CatalogResult<Arc<TemporaryView>> {
        let views = self.read()?;
        let view = views.get(name).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::TemporaryView, name.to_string())
        })?;
        Ok(Arc::clone(view))
    }

    pub(crate) fn get_view_with_case(
        &self,
        name: &str,
        case_sensitive: bool,
    ) -> CatalogResult<(String, Arc<TemporaryView>)> {
        let views = self.read()?;
        if let Some(view) = views.get(name) {
            return Ok((name.to_string(), Arc::clone(view)));
        }
        if !case_sensitive
            && let Some(key) = Self::matching_name(&views, name, false)?
            && let Some(view) = views.get(&key)
        {
            return Ok((key, Arc::clone(view)));
        }
        Err(CatalogError::NotFound(
            CatalogObject::TemporaryView,
            name.to_string(),
        ))
    }

    pub fn list_views(
        &self,
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<(String, Arc<TemporaryView>)>> {
        let views = self.read()?;
        Ok(views
            .iter()
            .filter(|(name, _)| match_pattern(name.as_str(), pattern))
            .map(|(name, plan)| (name.clone(), Arc::clone(plan)))
            .collect())
    }
}

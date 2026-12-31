// SPDX-License-Identifier: Apache-2.0

use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{TableKind, TableStatus, ViewResolutionContext};

use crate::error::{CatalogError, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::{
    CreateTemporaryViewOptions, CreateViewOptions, DropTemporaryViewOptions, DropViewOptions,
};
use crate::temp_view::GLOBAL_TEMPORARY_VIEW_MANAGER;
use crate::utils::match_pattern;

impl CatalogManager {
    pub async fn list_global_temporary_views(
        &self,
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let database = self.state()?.global_temporary_database.clone();
        let views = GLOBAL_TEMPORARY_VIEW_MANAGER
            .list_views(pattern)?
            .into_iter()
            .map(|(name, view)| TableStatus {
                catalog: None,
                database: database.clone().into(),
                name,
                kind: TableKind::GlobalTemporaryView {
                    plan: view.plan().clone(),
                    columns: view.columns().to_vec(),
                    comment: view.comment().clone(),
                    properties: view.properties().to_vec(),
                    source: view.source().clone(),
                },
                catalog_metadata: vec![],
            })
            .collect();
        Ok(views)
    }

    pub async fn list_temporary_views(
        &self,
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let views = self
            .temporary_views
            .list_views(pattern)?
            .into_iter()
            .map(|(name, view)| TableStatus {
                catalog: None,
                database: vec![],
                name,
                kind: TableKind::TemporaryView {
                    plan: view.plan().clone(),
                    columns: view.columns().to_vec(),
                    comment: view.comment().clone(),
                    properties: view.properties().to_vec(),
                    source: view.source().clone(),
                },
                catalog_metadata: vec![],
            })
            .collect();
        Ok(views)
    }

    pub async fn list_views<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        let (provider, database) = if database.is_empty() {
            self.resolve_default_database()?
        } else {
            self.resolve_database(database)?
        };
        Ok(provider
            .list_views(&database)
            .await?
            .into_iter()
            .filter(|x| match_pattern(&x.name, pattern))
            .collect())
    }

    pub async fn list_views_and_temporary_views<T: AsRef<str>>(
        &self,
        database: &[T],
        pattern: Option<&str>,
    ) -> CatalogResult<Vec<TableStatus>> {
        // See `list_tables_and_views()` for how the (global) temporary views are handled.
        let mut output = if self.state()?.is_global_temporary_view_database(database) {
            self.list_global_temporary_views(pattern).await?
        } else {
            // Some catalogs return NotSupported here;
            // treat that as "no views" so ListViews keeps working on those catalogs.
            match self.list_views(database, pattern).await {
                Ok(v) => v,
                Err(CatalogError::NotSupported(_)) => vec![],
                Err(e) => return Err(e),
            }
        };
        output.extend(self.list_temporary_views(pattern).await?);
        Ok(output)
    }

    pub async fn drop_global_temporary_view(
        &self,
        view: &str,
        options: DropTemporaryViewOptions,
    ) -> CatalogResult<()> {
        let DropTemporaryViewOptions { if_exists } = options;
        GLOBAL_TEMPORARY_VIEW_MANAGER.drop_view(view, if_exists)
    }

    pub async fn drop_temporary_view(
        &self,
        view: &str,
        options: DropTemporaryViewOptions,
    ) -> CatalogResult<()> {
        let DropTemporaryViewOptions { if_exists } = options;
        self.temporary_views.drop_view(view, if_exists)
    }

    pub async fn drop_maybe_temporary_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        if self.try_drop_temporary_view(view, options.if_exists, true)? {
            return Ok(());
        }
        self.drop_view(view, options).await
    }

    // Spark compares the reserved global temporary namespace independently
    // of the session's case-sensitivity setting for view names.
    fn is_global_temp_namespace<T: AsRef<str>>(&self, parts: &[T]) -> CatalogResult<bool> {
        let state = self.state()?;
        let namespace = &state.global_temporary_database;
        Ok(parts.len() == namespace.tail.len() + 1
            && std::iter::once(&namespace.head)
                .chain(&namespace.tail)
                .zip(parts)
                .all(|(expected, actual)| {
                    spark_case_insensitive_name_eq(expected, actual.as_ref())
                }))
    }

    /// Resolve temporary views for table DDL without changing provider lookups.
    pub async fn find_ddl_temporary_view<T: AsRef<str>>(
        &self,
        reference: &[T],
        case_sensitive: bool,
    ) -> CatalogResult<Option<TableStatus>> {
        if let [name] = reference {
            let Some(key) = self
                .temporary_views
                .resolve_name(name.as_ref(), case_sensitive)?
            else {
                return Ok(None);
            };
            return self.get_temporary_view(&key).await.map(Some);
        }
        if let [namespace @ .., name] = reference
            && self.is_global_temp_namespace(namespace)?
        {
            let key = GLOBAL_TEMPORARY_VIEW_MANAGER
                .resolve_name(name.as_ref(), case_sensitive)?
                .ok_or_else(|| {
                    CatalogError::NotFound(
                        crate::error::CatalogObject::TemporaryView,
                        name.as_ref().to_string(),
                    )
                })?;
            return self.get_global_temporary_view(&key).await.map(Some);
        }
        Ok(None)
    }

    /// DROP TABLE and DROP VIEW both resolve temporary views before catalog objects.
    /// Check and remove under the same lock, even for IF EXISTS, so a missing local
    /// view still falls through to the catalog.
    pub(crate) fn try_drop_temporary_view<T: AsRef<str>>(
        &self,
        view: &[T],
        if_exists: bool,
        case_sensitive: bool,
    ) -> CatalogResult<bool> {
        if let [name] = view {
            return match self.temporary_views.drop_view_with_case(
                name.as_ref(),
                false,
                case_sensitive,
            ) {
                Ok(()) => Ok(true),
                Err(CatalogError::NotFound(_, _)) => Ok(false),
                Err(e) => Err(e),
            };
        }
        if let [x @ .., name] = view
            && self.is_global_temp_namespace(x)?
        {
            GLOBAL_TEMPORARY_VIEW_MANAGER.drop_view_with_case(
                name.as_ref(),
                if_exists,
                case_sensitive,
            )?;
            return Ok(true);
        }
        Ok(false)
    }

    pub async fn drop_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider.drop_view(&database, &view, options).await
    }

    pub async fn create_global_temporary_view(
        &self,
        view: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        GLOBAL_TEMPORARY_VIEW_MANAGER.create_view(view.to_string(), options)
    }

    pub async fn create_temporary_view(
        &self,
        view: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        self.temporary_views.create_view(view.to_string(), options)
    }

    pub async fn get_global_temporary_view(&self, name: &str) -> CatalogResult<TableStatus> {
        let view = GLOBAL_TEMPORARY_VIEW_MANAGER.get_view(name)?;
        let database = self.state()?.global_temporary_database.clone();
        Ok(TableStatus {
            catalog: None,
            database: database.into(),
            name: name.to_string(),
            kind: TableKind::GlobalTemporaryView {
                plan: view.plan().clone(),
                columns: view.columns().to_vec(),
                comment: view.comment().clone(),
                properties: view.properties().to_vec(),
                source: view.source().clone(),
            },
            catalog_metadata: vec![],
        })
    }

    pub async fn get_temporary_view(&self, name: &str) -> CatalogResult<TableStatus> {
        let view = self.temporary_views.get_view(name)?;
        Ok(TableStatus {
            catalog: None,
            database: vec![],
            name: name.to_string(),
            kind: TableKind::TemporaryView {
                plan: view.plan().clone(),
                columns: view.columns().to_vec(),
                comment: view.comment().clone(),
                properties: view.properties().to_vec(),
                source: view.source().clone(),
            },
            catalog_metadata: vec![],
        })
    }

    pub async fn create_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider.create_view(&database, &view, options).await
    }

    pub async fn get_view<T: AsRef<str>>(&self, view: &[T]) -> CatalogResult<TableStatus> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider.get_view(&database, &view).await
    }

    pub fn view_resolution_context(&self) -> CatalogResult<ViewResolutionContext> {
        let state = self.state()?;
        Ok(ViewResolutionContext::new(
            state.default_catalog.to_string(),
            state.default_database.clone().into(),
        ))
    }

    /// Qualify a persistent view dependency using the defaults saved with its SQL.
    pub fn resolve_view_dependency(
        &self,
        context: &ViewResolutionContext,
        reference: &[String],
    ) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        let reference = match reference {
            [first, rest @ ..] if rest.len() >= 2 && first == &context.catalog => rest,
            [first, _, ..] if state.catalogs.contains_key(first.as_str()) => {
                return Ok(reference.to_vec());
            }
            _ => reference,
        };
        state.get_catalog(&context.catalog)?;
        let mut parts = vec![context.catalog.clone()];
        if reference.len() == 1 {
            parts.extend_from_slice(&context.namespace);
        } else if reference.len() == 2
            && let Some(catalog) = &context.schema_catalog
        {
            parts.push(catalog.clone());
        }
        parts.extend_from_slice(reference);
        Ok(parts)
    }

    /// Compare aliases of the same fully qualified view before replacing it.
    pub fn view_identity(&self, view: &[String]) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        let (catalog, database, name) = state.resolve_object_reference(view)?;
        let provider = state.get_catalog(&catalog)?;
        let mut parts: Vec<String> = provider.canonical_namespace(&database).into();
        parts.push(name.to_string());
        if provider.case_insensitive_identifiers() {
            for part in &mut parts {
                part.make_ascii_lowercase();
            }
        }
        parts.insert(0, catalog.to_string());
        Ok(parts)
    }

    pub async fn rename_view(
        &self,
        view: &[String],
        destination: &[String],
        case_sensitive: bool,
    ) -> CatalogResult<()> {
        if let [name] = view {
            let target = match destination {
                [target] => Some(target.as_str()),
                _ => None,
            };
            if self
                .temporary_views
                .try_rename_view(name, target, case_sensitive)?
            {
                return Ok(());
            }
        } else if let [namespace @ .., name] = view
            && self.is_global_temp_namespace(namespace)?
        {
            let target = match destination {
                [target] => Some(target.as_str()),
                [namespace @ .., target] if self.is_global_temp_namespace(namespace)? => {
                    Some(target.as_str())
                }
                _ => None,
            };
            if GLOBAL_TEMPORARY_VIEW_MANAGER.try_rename_view(name, target, case_sensitive)? {
                return Ok(());
            }
            return Err(CatalogError::NotFound(
                crate::error::CatalogObject::View,
                name.clone(),
            ));
        }
        let (provider, database, name, target_database, target_name) = {
            let state = self.state()?;
            let (catalog, database, name) = state.resolve_object_reference(view)?;
            let provider = state.get_catalog(&catalog)?;
            // Spark's session catalog keeps an unqualified target in the source
            // database. Iceberg V2 instead resolves the destination independently.
            let (target_catalog, target_database, target_name) = match destination {
                [target] if provider.is_session_local() => {
                    (catalog.clone(), database.clone(), target.as_str().into())
                }
                _ => state.resolve_object_reference(destination)?,
            };
            if catalog != target_catalog {
                return Err(CatalogError::NotSupported(
                    "Cannot rename a view across catalogs".into(),
                ));
            }
            (provider, database, name, target_database, target_name)
        };
        provider
            .rename_view(&database, &name, &target_database, &target_name)
            .await
    }

    pub async fn register_iceberg_view(
        &self,
        view: &[String],
        metadata_file: &str,
    ) -> CatalogResult<TableStatus> {
        let (provider, database, view) = self.resolve_object(view)?;
        provider
            .register_iceberg_view(&database, &view, metadata_file)
            .await
    }
}

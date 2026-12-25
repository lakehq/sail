// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{TableKind, TableStatus, ViewResolutionContext};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
use crate::manager::case::{
    ObjectLookupKind, find_case_insensitive_object_in_provider, is_not_found_or_remote_404,
    resolve_existing_database_namespace_in_provider,
};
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
        let views = match provider.list_views(&database).await {
            Ok(views) => views,
            Err(err)
                if is_not_found_or_remote_404(&err)
                    && self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(resolved) = self
                    .resolve_existing_database_namespace(&provider, &database)
                    .await?
                    && resolved != database
                {
                    provider.list_views(&resolved).await?
                } else {
                    return Err(err);
                }
            }
            Err(e) => return Err(e),
        };
        Ok(views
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
            // Catalogs like OneLake and open-source Unity return NotSupported here;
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
        GLOBAL_TEMPORARY_VIEW_MANAGER.drop_view_with_case(view, if_exists, self.case_sensitive())
    }

    pub async fn drop_temporary_view(
        &self,
        view: &str,
        options: DropTemporaryViewOptions,
    ) -> CatalogResult<()> {
        let DropTemporaryViewOptions { if_exists } = options;
        self.temporary_views
            .drop_view_with_case(view, if_exists, self.case_sensitive())
    }

    pub async fn drop_maybe_temporary_view<T: AsRef<str>>(
        &self,
        view: &[T],
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        if self.try_drop_temporary_view(view, options.if_exists, self.case_sensitive())? {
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
        if self.should_resolve_case_insensitively(provider.as_ref()) {
            let exact_options = DropViewOptions { if_exists: false };
            return match provider.drop_view(&database, &view, exact_options).await {
                Ok(()) => Ok(()),
                Err(err) if is_not_found_or_remote_404(&err) => {
                    match self
                        .find_case_insensitive_object(
                            &provider,
                            &database,
                            &view,
                            ObjectLookupKind::ViewOnly,
                        )
                        .await?
                    {
                        Some(found)
                            if found.database != database
                                || found.name.as_str() != view.as_ref() =>
                        {
                            provider
                                .drop_view(&found.database, &found.name, options)
                                .await
                        }
                        _ if options.if_exists => Ok(()),
                        _ => Err(err),
                    }
                }
                Err(e) => Err(e),
            };
        }
        provider.drop_view(&database, &view, options).await
    }

    pub async fn create_global_temporary_view(
        &self,
        view: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        GLOBAL_TEMPORARY_VIEW_MANAGER.create_view_with_case(
            view.to_string(),
            options,
            self.case_sensitive(),
        )
    }

    pub async fn create_temporary_view(
        &self,
        view: &str,
        options: CreateTemporaryViewOptions,
    ) -> CatalogResult<()> {
        self.temporary_views
            .create_view_with_case(view.to_string(), options, self.case_sensitive())
    }

    pub async fn get_global_temporary_view(&self, name: &str) -> CatalogResult<TableStatus> {
        let (resolved_name, view) =
            GLOBAL_TEMPORARY_VIEW_MANAGER.get_view_with_case(name, self.case_sensitive())?;
        let database = self.state()?.global_temporary_database.clone();
        Ok(TableStatus {
            catalog: None,
            database: database.into(),
            name: resolved_name,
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
        let (resolved_name, view) = self
            .temporary_views
            .get_view_with_case(name, self.case_sensitive())?;
        Ok(TableStatus {
            catalog: None,
            database: vec![],
            name: resolved_name,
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
        let (database, view, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &view)
            .await?;
        if existing_is_view == Some(false) {
            if options.if_not_exists {
                return provider.get_table(&database, &view).await;
            }
            return Err(CatalogError::AlreadyExists(CatalogObject::Table, view));
        }
        provider.create_view(&database, &view, options).await
    }

    pub async fn get_view<T: AsRef<str>>(&self, view: &[T]) -> CatalogResult<TableStatus> {
        let (provider, database, view) = self.resolve_object(view)?;
        match provider.get_view(&database, &view).await {
            Ok(status) => Ok(status),
            Err(err)
                if is_not_found_or_remote_404(&err)
                    && self.should_resolve_case_insensitively(provider.as_ref()) =>
            {
                if let Some(found) = self
                    .find_case_insensitive_object(
                        &provider,
                        &database,
                        &view,
                        ObjectLookupKind::ViewOnly,
                    )
                    .await?
                {
                    provider.get_view(&found.database, &found.name).await
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::View,
                        view.to_string(),
                    ))
                }
            }
            Err(e) => Err(e),
        }
    }

    pub fn view_resolution_context(&self) -> CatalogResult<ViewResolutionContext> {
        let state = self.state()?;
        Ok(ViewResolutionContext {
            catalog: state.default_catalog.to_string(),
            namespace: state.default_database.clone().into(),
            dependencies: vec![],
        })
    }

    /// Qualify a persistent view dependency using the defaults saved with its SQL.
    pub fn resolve_view_dependency(
        &self,
        context: &ViewResolutionContext,
        reference: &[String],
    ) -> CatalogResult<Vec<String>> {
        let state = self.state()?;
        if let [first, _, ..] = reference
            && state.catalogs.contains_key(first.as_str())
        {
            return Ok(reference.to_vec());
        }
        state.get_catalog(&context.catalog)?;
        let mut parts = vec![context.catalog.clone()];
        if reference.len() == 1 {
            parts.extend_from_slice(&context.namespace);
        }
        parts.extend_from_slice(reference);
        Ok(parts)
    }

    pub(crate) fn try_rename_temporary_view(
        &self,
        view: &[String],
        destination: &[String],
        case_sensitive: bool,
    ) -> CatalogResult<bool> {
        if let [name] = view {
            let target = match destination {
                [target] => Some(target.as_str()),
                _ => None,
            };
            return self
                .temporary_views
                .try_rename_view(name, target, case_sensitive);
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
                return Ok(true);
            }
            return Err(CatalogError::NotFound(
                crate::error::CatalogObject::View,
                name.clone(),
            ));
        }
        Ok(false)
    }

    pub async fn rename_view(
        &self,
        view: &[String],
        destination: &[String],
        case_sensitive: bool,
    ) -> CatalogResult<()> {
        if self.try_rename_temporary_view(view, destination, case_sensitive)? {
            return Ok(());
        }
        let (provider, mut database, mut name, mut target_database, target_name) = {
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
        provider.check_rename_view_supported().await?;
        if !case_sensitive && !provider.case_insensitive_identifiers() {
            let same_namespace = target_database == database;
            let found_source = find_case_insensitive_object_in_provider(
                &provider,
                &database,
                &name,
                ObjectLookupKind::ViewOnly,
            )
            .await?;
            let source_found = if let Some(found) = found_source {
                database = found.database;
                name = Arc::from(found.name);
                true
            } else {
                if let Some(resolved_src_db) =
                    resolve_existing_database_namespace_in_provider(&provider, &database, true)
                        .await?
                {
                    database = resolved_src_db;
                }
                false
            };
            if (destination.len() == 1 && provider.is_session_local()) || same_namespace {
                target_database = database.clone();
            } else if let Some(resolved_target_db) =
                resolve_existing_database_namespace_in_provider(&provider, &target_database, true)
                    .await?
            {
                target_database = resolved_target_db;
            }
            if source_found
                && let Some(existing) = find_case_insensitive_object_in_provider(
                    &provider,
                    &target_database,
                    &target_name,
                    ObjectLookupKind::TableOrView,
                )
                .await?
            {
                return Err(CatalogError::AlreadyExists(
                    if existing.is_view {
                        CatalogObject::View
                    } else {
                        CatalogObject::Table
                    },
                    existing.name,
                ));
            }
        }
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
        provider.check_register_iceberg_view_supported().await?;
        let (database, view, existing_is_view) = self
            .resolve_existing_object_for_create(&provider, &database, &view)
            .await?;
        if existing_is_view == Some(false) {
            return Err(CatalogError::AlreadyExists(CatalogObject::Table, view));
        }
        provider
            .register_iceberg_view(&database, &view, metadata_file)
            .await
    }
}

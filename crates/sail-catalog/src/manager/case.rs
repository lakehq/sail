// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::DatabaseStatus;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
use crate::provider::{CatalogProvider, Namespace};
use crate::utils::quote_namespace_if_needed;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum ObjectLookupKind {
    TableOnly,
    ViewOnly,
    TableOrView,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct ResolvedCaseInsensitiveObject {
    pub(crate) database: Namespace,
    pub(crate) name: String,
    pub(crate) is_view: bool,
}

pub(crate) fn is_not_found_or_remote_404(err: &CatalogError) -> bool {
    match err {
        CatalogError::NotFound(_, _) => true,
        CatalogError::External(msg) => {
            msg.contains("404 Not Found")
                || msg.contains("status code 404")
                || msg.contains("HTTP 404")
                || msg.contains("NoSuchNamespaceException")
                || msg.contains("NoSuchTableException")
                || msg.contains("NoSuchViewException")
                || msg.contains("SCHEMA_DOES_NOT_EXIST")
                || msg.contains("TABLE_DOES_NOT_EXIST")
        }
        _ => false,
    }
}

pub(crate) fn namespace_parts(namespace: &Namespace) -> Vec<&str> {
    let mut parts = Vec::with_capacity(1 + namespace.tail.len());
    parts.push(namespace.head.as_ref());
    parts.extend(namespace.tail.iter().map(Arc::as_ref));
    parts
}

pub(crate) async fn resolve_existing_database_status_in_provider(
    provider: &Arc<dyn CatalogProvider>,
    database: &Namespace,
    resolve_case_insensitively: bool,
) -> CatalogResult<DatabaseStatus> {
    match provider.get_database(database).await {
        Ok(status) => return Ok(status),
        Err(CatalogError::NotFound(_, _)) if resolve_case_insensitively => {}
        Err(e) => return Err(e),
    }

    let Some(matched) =
        find_case_insensitive_database_status_in_provider(provider, database).await?
    else {
        return Err(CatalogError::NotFound(
            CatalogObject::Database,
            quote_namespace_if_needed(database),
        ));
    };
    if let Ok(resolved_ns) = Namespace::try_from(matched.database.clone()) {
        match provider.get_database(&resolved_ns).await {
            Ok(status) => return Ok(status),
            Err(CatalogError::NotFound(_, _)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(matched)
}

pub(crate) async fn find_case_insensitive_database_status_in_provider(
    provider: &Arc<dyn CatalogProvider>,
    database: &Namespace,
) -> CatalogResult<Option<DatabaseStatus>> {
    let parts = namespace_parts(database);
    if let Some(mut matches) = provider
        .find_databases_for_case_insensitive_lookup(database)
        .await?
    {
        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() > 1 {
            let exact: Vec<DatabaseStatus> = matches
                .iter()
                .filter(|status| {
                    status.database.len() == parts.len()
                        && status
                            .database
                            .iter()
                            .zip(parts.iter())
                            .all(|(cand, expected)| cand.as_str() == *expected)
                })
                .cloned()
                .collect();
            if exact.len() == 1 {
                matches = exact;
            } else {
                return Err(CatalogError::InvalidArgument(format!(
                    "ambiguous database name `{}`",
                    quote_namespace_if_needed(database)
                )));
            }
        }
        return Ok(Some(matches.remove(0)));
    }

    let mut prefix: Option<Namespace> = None;
    let mut matched_status: Option<DatabaseStatus> = None;

    for (depth, segment) in parts.iter().enumerate() {
        let candidates = match provider.list_databases(prefix.as_ref()).await {
            Ok(list) => list,
            Err(
                CatalogError::NotSupported(_)
                | CatalogError::Forbidden(_)
                | CatalogError::Unauthorized(_),
            ) => {
                return Ok(None);
            }
            Err(e) if is_not_found_or_remote_404(&e) => {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let mut matches: Vec<DatabaseStatus> = candidates
            .into_iter()
            .filter(|status| {
                if status.database.len() == depth + 1 {
                    status
                        .database
                        .iter()
                        .zip(parts[..=depth].iter())
                        .all(|(cand, expected)| spark_case_insensitive_name_eq(cand, expected))
                } else if prefix.is_some() && status.database.len() == 1 {
                    // Some providers (such as OneLake Delta normalizing a catalog-qualified
                    // prefix) return 1-part child names when queried with a prefix.
                    spark_case_insensitive_name_eq(&status.database[0], segment)
                } else {
                    false
                }
            })
            .collect();

        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() > 1 {
            // Prefer an exact match at this level if one exists; otherwise report ambiguity.
            let exact: Vec<DatabaseStatus> = matches
                .iter()
                .filter(|status| {
                    status
                        .database
                        .last()
                        .is_some_and(|last| last.as_str() == *segment)
                })
                .cloned()
                .collect();
            if exact.len() == 1 {
                matches = exact;
            } else {
                return Err(CatalogError::InvalidArgument(format!(
                    "ambiguous database name `{}`",
                    quote_namespace_if_needed(database)
                )));
            }
        }

        let mut chosen = matches.remove(0);
        if let Some(prev) = &prefix
            && chosen.database.len() == 1
        {
            let mut full = Vec::<String>::from(prev.clone());
            full.push(chosen.database[0].clone());
            chosen.database = full;
        }
        let next_ns = Namespace::try_from(chosen.database.clone())?;
        prefix = Some(next_ns);
        matched_status = Some(chosen);
    }

    Ok(matched_status)
}

pub(crate) async fn resolve_existing_database_namespace_in_provider(
    provider: &Arc<dyn CatalogProvider>,
    database: &Namespace,
    resolve_case_insensitively: bool,
) -> CatalogResult<Option<Namespace>> {
    match resolve_existing_database_status_in_provider(
        provider,
        database,
        resolve_case_insensitively,
    )
    .await
    {
        Ok(status) => {
            if status.database.is_empty() {
                Ok(Some(database.clone()))
            } else {
                Ok(Some(Namespace::try_from(status.database)?))
            }
        }
        Err(
            CatalogError::NotFound(_, _)
            | CatalogError::NotSupported(_)
            | CatalogError::Forbidden(_)
            | CatalogError::Unauthorized(_),
        ) => Ok(None),
        Err(e) => Err(e),
    }
}

pub(crate) async fn find_case_insensitive_object_in_provider(
    provider: &Arc<dyn CatalogProvider>,
    database: &Namespace,
    name: &str,
    kind: ObjectLookupKind,
) -> CatalogResult<Option<ResolvedCaseInsensitiveObject>> {
    // Fast path: query the exact database directly before resolving the database name
    // case-insensitively so table-only case mismatches inside an exact-cased schema
    // (e.g. `dbo.MY_TABLE`) avoid an extra `get_database` RPC.
    let mut resolved_db = database.clone();
    let mut db_resolved_via_fallback = false;
    let mut matches: Vec<(String, bool)> = Vec::new();

    if matches!(
        kind,
        ObjectLookupKind::TableOnly | ObjectLookupKind::TableOrView
    ) {
        let tables = match provider
            .list_tables_for_case_insensitive_lookup(&resolved_db, name)
            .await
        {
            Ok(tables) => Some(tables),
            Err(
                CatalogError::NotSupported(_)
                | CatalogError::Forbidden(_)
                | CatalogError::Unauthorized(_),
            ) => None,
            Err(e) if is_not_found_or_remote_404(&e) => {
                match resolve_existing_database_namespace_in_provider(provider, database, true)
                    .await?
                {
                    Some(found_db) if found_db != resolved_db => {
                        db_resolved_via_fallback = true;
                        resolved_db = found_db;
                        match provider
                            .list_tables_for_case_insensitive_lookup(&resolved_db, name)
                            .await
                        {
                            Ok(tables) => Some(tables),
                            Err(
                                CatalogError::NotSupported(_)
                                | CatalogError::Forbidden(_)
                                | CatalogError::Unauthorized(_),
                            ) => None,
                            Err(e) if is_not_found_or_remote_404(&e) => None,
                            Err(e) => return Err(e),
                        }
                    }
                    _ => {
                        db_resolved_via_fallback = true;
                        None
                    }
                }
            }
            Err(e) => return Err(e),
        };
        if let Some(tables) = tables {
            for status in tables {
                if spark_case_insensitive_name_eq(&status.name, name) {
                    matches.push((status.name, false));
                }
            }
        }
    }

    if matches!(
        kind,
        ObjectLookupKind::ViewOnly | ObjectLookupKind::TableOrView
    ) {
        let views = match provider.list_views(&resolved_db).await {
            Ok(views) => Some(views),
            Err(
                CatalogError::NotSupported(_)
                | CatalogError::Forbidden(_)
                | CatalogError::Unauthorized(_),
            ) => None,
            Err(e) if is_not_found_or_remote_404(&e) && !db_resolved_via_fallback => {
                match resolve_existing_database_namespace_in_provider(provider, database, true)
                    .await
                {
                    Ok(Some(found_db)) if found_db != resolved_db => {
                        resolved_db = found_db;
                        match provider.list_views(&resolved_db).await {
                            Ok(views) => Some(views),
                            Err(
                                CatalogError::NotSupported(_)
                                | CatalogError::Forbidden(_)
                                | CatalogError::Unauthorized(_),
                            ) => None,
                            Err(e) if is_not_found_or_remote_404(&e) => None,
                            Err(e) => return Err(e),
                        }
                    }
                    Ok(_) | Err(CatalogError::Forbidden(_) | CatalogError::Unauthorized(_)) => None,
                    Err(err) => return Err(err),
                }
            }
            Err(e) if is_not_found_or_remote_404(&e) => None,
            Err(e) => return Err(e),
        };
        if let Some(views) = views {
            for status in views {
                if spark_case_insensitive_name_eq(&status.name, name) {
                    matches.push((status.name, true));
                }
            }
        }
    }

    if matches.is_empty() {
        return Ok(None);
    }
    if matches.len() > 1 {
        // If an exact spelling exists (and is unique), prefer it; otherwise error as ambiguous.
        let exact: Vec<(String, bool)> = matches
            .iter()
            .filter(|(candidate, _)| candidate == name)
            .cloned()
            .collect();
        if exact.len() == 1 {
            matches = exact;
        } else {
            let kind_label = match kind {
                ObjectLookupKind::TableOnly => "table",
                ObjectLookupKind::ViewOnly => "view",
                ObjectLookupKind::TableOrView => "table or view",
            };
            return Err(CatalogError::InvalidArgument(format!(
                "ambiguous {kind_label} name `{name}`"
            )));
        }
    }

    let (matched_name, is_view) = matches.remove(0);
    Ok(Some(ResolvedCaseInsensitiveObject {
        database: resolved_db,
        name: matched_name,
        is_view,
    }))
}

impl CatalogManager {
    pub(crate) fn should_resolve_case_insensitively(&self, provider: &dyn CatalogProvider) -> bool {
        !self.case_sensitive() && !provider.case_insensitive_identifiers()
    }

    /// Resolves `database` in `provider` using exact matching first, falling back to
    /// Spark case-insensitive namespace matching when `spark.sql.caseSensitive = false`
    /// and the provider itself is case-sensitive.
    pub(crate) async fn resolve_existing_database_status(
        &self,
        provider: &Arc<dyn CatalogProvider>,
        database: &Namespace,
    ) -> CatalogResult<DatabaseStatus> {
        resolve_existing_database_status_in_provider(
            provider,
            database,
            self.should_resolve_case_insensitively(provider.as_ref()),
        )
        .await
    }

    /// Resolves `database` to its canonical existing [`Namespace`] if a case-insensitive
    /// match exists; returns `Ok(None)` if the database does not exist.
    pub(crate) async fn resolve_existing_database_namespace(
        &self,
        provider: &Arc<dyn CatalogProvider>,
        database: &Namespace,
    ) -> CatalogResult<Option<Namespace>> {
        resolve_existing_database_namespace_in_provider(
            provider,
            database,
            self.should_resolve_case_insensitively(provider.as_ref()),
        )
        .await
    }

    /// Finds a unique case-insensitive match for `(database, name)` in `provider`.
    /// Assumes the caller has already tried exact lookup or explicitly needs case-insensitive
    /// conflict detection (such as `CREATE TABLE` / `CREATE VIEW`).
    pub(crate) async fn find_case_insensitive_object(
        &self,
        provider: &Arc<dyn CatalogProvider>,
        database: &Namespace,
        name: &str,
        kind: ObjectLookupKind,
    ) -> CatalogResult<Option<ResolvedCaseInsensitiveObject>> {
        find_case_insensitive_object_in_provider(provider, database, name, kind).await
    }

    /// Resolves `prefix` case-insensitively against unmaterialized ancestor prefixes of
    /// existing descendant databases (when supported by `provider`).
    pub(crate) async fn resolve_case_insensitive_database_prefix(
        &self,
        provider: &Arc<dyn CatalogProvider>,
        prefix: &Namespace,
    ) -> CatalogResult<Option<Namespace>> {
        if !self.should_resolve_case_insensitively(provider.as_ref()) {
            return Ok(None);
        }
        let Some(mut matches) = (match provider
            .find_database_prefixes_for_case_insensitive_lookup(prefix)
            .await
        {
            Ok(matches) => matches,
            Err(
                CatalogError::NotSupported(_)
                | CatalogError::Forbidden(_)
                | CatalogError::Unauthorized(_),
            ) => return Ok(None),
            Err(e) => return Err(e),
        }) else {
            return Ok(None);
        };
        if matches.is_empty() {
            return Ok(None);
        }
        if matches.len() > 1 {
            let exact: Vec<Namespace> = matches
                .iter()
                .filter(|candidate| *candidate == prefix)
                .cloned()
                .collect();
            if exact.len() == 1 {
                matches = exact;
            } else {
                return Err(CatalogError::InvalidArgument(format!(
                    "ambiguous database name `{}`",
                    quote_namespace_if_needed(prefix)
                )));
            }
        }
        Ok(Some(matches.remove(0)))
    }

    /// Resolves `(database, name)` for an existing table or view in `provider`, returning
    /// `Ok(None)` if neither exact nor case-insensitive match exists.
    pub(crate) async fn resolve_existing_object_for_create(
        &self,
        provider: &Arc<dyn CatalogProvider>,
        database: &Namespace,
        name: &str,
    ) -> CatalogResult<(Namespace, String, Option<bool>)> {
        if !self.should_resolve_case_insensitively(provider.as_ref()) {
            return Ok((database.clone(), name.to_string(), None));
        }
        let resolved_db =
            match resolve_existing_database_status_in_provider(provider, database, true).await {
                Ok(status) => {
                    if status.database.is_empty() {
                        database.clone()
                    } else {
                        Namespace::try_from(status.database)?
                    }
                }
                Err(CatalogError::NotFound(_, _) | CatalogError::NotSupported(_)) => {
                    return Ok((database.clone(), name.to_string(), None));
                }
                Err(CatalogError::Forbidden(_) | CatalogError::Unauthorized(_)) => database.clone(),
                Err(e) => return Err(e),
            };
        match self
            .find_case_insensitive_object(
                provider,
                &resolved_db,
                name,
                ObjectLookupKind::TableOrView,
            )
            .await
        {
            Ok(Some(found)) => Ok((found.database, found.name, Some(found.is_view))),
            Ok(None) | Err(CatalogError::Forbidden(_) | CatalogError::Unauthorized(_)) => {
                Ok((resolved_db, name.to_string(), None))
            }
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};

    use super::*;
    use crate::provider::{
        AlterTableOptions, CreateDatabaseOptions, CreateTableOptions, CreateViewOptions,
        DropDatabaseOptions, DropTableOptions, DropViewOptions,
    };

    struct RelativeChildNamespaceProvider;

    #[async_trait::async_trait]
    impl CatalogProvider for RelativeChildNamespaceProvider {
        fn get_name(&self) -> &str {
            "rel"
        }

        async fn create_database(
            &self,
            _database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unreachable!()
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            let parts: Vec<String> = database.clone().into();
            if parts == vec!["Parent", "Child"] {
                Ok(DatabaseStatus {
                    catalog: "rel".to_string(),
                    database: parts,
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            } else {
                Err(CatalogError::NotFound(
                    CatalogObject::Database,
                    quote_namespace_if_needed(database),
                ))
            }
        }

        async fn list_databases(
            &self,
            prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            match prefix {
                None => Ok(vec![DatabaseStatus {
                    catalog: "rel".to_string(),
                    database: vec!["Parent".to_string()],
                    comment: None,
                    location: None,
                    properties: vec![],
                }]),
                Some(ns) if ns.head.as_ref() == "Parent" && ns.tail.is_empty() => {
                    // Simulate a provider returning 1-part relative child names for a prefix.
                    Ok(vec![DatabaseStatus {
                        catalog: "rel".to_string(),
                        database: vec!["Child".to_string()],
                        comment: None,
                        location: None,
                        properties: vec![],
                    }])
                }
                Some(_) => Ok(vec![]),
            }
        }

        async fn drop_database(
            &self,
            _database: &Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn create_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_table(
            &self,
            _database: &Namespace,
            _table: &str,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unreachable!()
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn create_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            unreachable!()
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn relative_one_part_child_namespace_preserves_parent_prefix() -> CatalogResult<()> {
        let provider: Arc<dyn CatalogProvider> = Arc::new(RelativeChildNamespaceProvider);
        let requested = Namespace::try_from(vec!["parent".to_string(), "child".to_string()])?;
        let status =
            resolve_existing_database_status_in_provider(&provider, &requested, true).await?;
        assert_eq!(status.database, vec!["Parent", "Child"]);
        Ok(())
    }

    type RenameRecord = (Vec<String>, String, Vec<String>, String);

    struct ForbiddenGetDatabaseProvider {
        renamed: std::sync::Mutex<Vec<RenameRecord>>,
    }

    #[async_trait::async_trait]
    impl CatalogProvider for ForbiddenGetDatabaseProvider {
        fn get_name(&self) -> &str {
            "restricted"
        }

        async fn create_database(
            &self,
            _database: &Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<DatabaseStatus> {
            unreachable!()
        }

        async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
            Err(CatalogError::Forbidden(format!(
                "Failed to load namespace {}",
                quote_namespace_if_needed(database)
            )))
        }

        async fn list_databases(
            &self,
            _prefix: Option<&Namespace>,
        ) -> CatalogResult<Vec<DatabaseStatus>> {
            Err(CatalogError::Forbidden("list_databases denied".to_string()))
        }

        async fn drop_database(
            &self,
            database: &Namespace,
            options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            if options.if_exists {
                Ok(())
            } else {
                Err(CatalogError::NotFound(
                    CatalogObject::Database,
                    quote_namespace_if_needed(database),
                ))
            }
        }

        async fn create_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_table(
            &self,
            _database: &Namespace,
            _table: &str,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            if database.head.as_ref() == "missing_ns" {
                Err(CatalogError::NotFound(
                    CatalogObject::Database,
                    quote_namespace_if_needed(database),
                ))
            } else {
                Err(CatalogError::Forbidden("list_tables denied".to_string()))
            }
        }

        async fn drop_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn check_rename_table_supported(&self) -> CatalogResult<()> {
            Ok(())
        }

        async fn rename_table(
            &self,
            database: &Namespace,
            table: &str,
            destination_database: &Namespace,
            destination_table: &str,
        ) -> CatalogResult<()> {
            self.renamed
                .lock()
                .map_err(|e| CatalogError::Internal(e.to_string()))?
                .push((
                    database.clone().into(),
                    table.to_string(),
                    destination_database.clone().into(),
                    destination_table.to_string(),
                ));
            Ok(())
        }

        async fn alter_table(
            &self,
            _database: &Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn create_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_view(&self, _database: &Namespace, _view: &str) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
            if database.head.as_ref() == "missing_ns" {
                Err(CatalogError::NotFound(
                    CatalogObject::Database,
                    quote_namespace_if_needed(database),
                ))
            } else {
                Err(CatalogError::Forbidden("list_views denied".to_string()))
            }
        }

        async fn drop_view(
            &self,
            _database: &Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn forbidden_get_database_does_not_break_exact_rename_drop_or_mask_not_found()
    -> CatalogResult<()> {
        let provider = Arc::new(ForbiddenGetDatabaseProvider {
            renamed: std::sync::Mutex::new(Vec::new()),
        });
        let manager = CatalogManager::try_new(crate::manager::CatalogManagerOptions {
            catalogs: std::collections::HashMap::from([(
                "restricted".to_string(),
                Arc::clone(&provider) as Arc<dyn CatalogProvider>,
            )]),
            default_catalog: "restricted".to_string(),
            default_database: vec!["ns".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;

        // Exact-case rename succeeds even when get_database / list_tables / list_views are 403.
        manager
            .rename_table(
                &["ns".to_string(), "t1".to_string()],
                &["ns".to_string(), "t2".to_string()],
            )
            .await?;
        let renamed = provider
            .renamed
            .lock()
            .map_err(|e| CatalogError::Internal(e.to_string()))?
            .clone();
        assert_eq!(
            renamed,
            vec![(
                vec!["ns".to_string()],
                "t1".to_string(),
                vec!["ns".to_string()],
                "t2".to_string(),
            )]
        );

        // DROP DATABASE IF EXISTS on a missing namespace succeeds instead of failing with 403.
        manager
            .drop_database(
                &["missing_ns"],
                DropDatabaseOptions {
                    if_exists: true,
                    cascade: false,
                },
            )
            .await?;

        // DROP DATABASE (without IF EXISTS) and list_tables/list_views preserve primary NotFound.
        let drop_res = manager
            .drop_database(
                &["missing_ns"],
                DropDatabaseOptions {
                    if_exists: false,
                    cascade: false,
                },
            )
            .await;
        assert!(matches!(
            drop_res,
            Err(CatalogError::NotFound(CatalogObject::Database, _))
        ));

        let list_tables_res = manager.list_tables(&["missing_ns"], None).await;
        assert!(matches!(
            list_tables_res,
            Err(CatalogError::NotFound(CatalogObject::Database, _))
        ));

        let list_views_res = manager.list_views(&["missing_ns"], None).await;
        assert!(matches!(
            list_views_res,
            Err(CatalogError::NotFound(CatalogObject::Database, _))
        ));
        Ok(())
    }
}

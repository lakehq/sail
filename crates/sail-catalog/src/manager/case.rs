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
    let mut prefix: Option<Namespace> = None;
    let mut matched_status: Option<DatabaseStatus> = None;

    for (depth, segment) in parts.iter().enumerate() {
        let candidates = match provider.list_databases(prefix.as_ref()).await {
            Ok(list) => list,
            Err(CatalogError::NotSupported(_)) => {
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

        let chosen = matches.remove(0);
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
        Err(CatalogError::NotFound(_, _)) | Err(CatalogError::NotSupported(_)) => Ok(None),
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
            Err(CatalogError::NotSupported(_)) => None,
            Err(e) if is_not_found_or_remote_404(&e) => {
                let Some(found_db) =
                    resolve_existing_database_namespace_in_provider(provider, database, true)
                        .await?
                else {
                    return Ok(None);
                };
                db_resolved_via_fallback = true;
                if found_db == resolved_db {
                    return Ok(None);
                }
                resolved_db = found_db;
                match provider
                    .list_tables_for_case_insensitive_lookup(&resolved_db, name)
                    .await
                {
                    Ok(tables) => Some(tables),
                    Err(CatalogError::NotSupported(_)) => None,
                    Err(e) if is_not_found_or_remote_404(&e) => return Ok(None),
                    Err(e) => return Err(e),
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
            Err(CatalogError::NotSupported(_)) => None,
            Err(e) if is_not_found_or_remote_404(&e) && !db_resolved_via_fallback => {
                if let Some(found_db) =
                    resolve_existing_database_namespace_in_provider(provider, database, true)
                        .await?
                    && found_db != resolved_db
                {
                    resolved_db = found_db;
                    match provider.list_views(&resolved_db).await {
                        Ok(views) => Some(views),
                        Err(CatalogError::NotSupported(_)) => None,
                        Err(e) if is_not_found_or_remote_404(&e) => None,
                        Err(e) => return Err(e),
                    }
                } else {
                    None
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
        let resolved_db = match self
            .resolve_existing_database_namespace(provider, database)
            .await?
        {
            Some(ns) => ns,
            None => return Ok((database.clone(), name.to_string(), None)),
        };
        if let Some(found) = self
            .find_case_insensitive_object(
                provider,
                &resolved_db,
                name,
                ObjectLookupKind::TableOrView,
            )
            .await?
        {
            return Ok((found.database, found.name, Some(found.is_view)));
        }
        Ok((resolved_db, name.to_string(), None))
    }
}

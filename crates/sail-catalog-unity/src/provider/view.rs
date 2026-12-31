// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::provider::{CatalogProvider, CreateViewOptions, Namespace};
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::{TableColumnStatus, TableStatus, ViewResolutionContext};

use super::{UnityCatalogProvider, is_already_exists_error, legacy_error_code};
use crate::data_type::field_to_unity_column_type;
use crate::r#gen;

// Spark persists the creation namespace in the UC properties map.
const COUNT: &str = "view.catalogAndNamespace.numParts";
const PART: &str = "view.catalogAndNamespace.part.";
const QUERY_COUNT: &str = "view.query.out.numCols";
const QUERY_COLUMN: &str = "view.query.out.col.";
// A remote UC catalog and a different Sail provider may have the same name.
const LOCAL_CONTEXT: &str = "sail.view.unityCatalog";
const SCHEMA_CATALOG: &str = "sail.view.defaultCatalog";
const SCHEMA_MODE: &str = "view.schemaMode";
const SQL_CONFIG: &str = "view.sqlConfig.";

fn namespace_property(key: &str) -> bool {
    matches!(key, COUNT | LOCAL_CONTEXT | SCHEMA_CATALOG) || key.starts_with(PART)
}

fn context_property(key: &str) -> bool {
    namespace_property(key)
        || matches!(key, QUERY_COUNT | SCHEMA_MODE)
        || key.starts_with(SQL_CONFIG)
        || key.starts_with(QUERY_COLUMN)
}

fn creation_context(
    provider: &str,
    database: &[String],
    properties: &HashMap<String, String>,
) -> CatalogResult<ViewResolutionContext> {
    let invalid =
        || CatalogError::InvalidArgument("Invalid Unity Catalog view creation namespace".into());
    let mut context = ViewResolutionContext::new(provider.to_owned(), database.to_vec());
    context.schema_catalog = database.first().cloned();
    if let Some(count) = properties.get(COUNT) {
        let count = count.parse::<usize>().map_err(|_| invalid())?;
        if count > properties.len() {
            return Err(invalid());
        }
        if count > 0 {
            context.schema_catalog = None;
            context.catalog = properties
                .get(&format!("{PART}0"))
                .cloned()
                .ok_or_else(invalid)?;
            context.namespace = (1..count)
                .map(|i| {
                    properties
                        .get(&format!("{PART}{i}"))
                        .cloned()
                        .ok_or_else(invalid)
                })
                .collect::<CatalogResult<_>>()?;
            // A UC Spark connector's catalog name can differ from Sail's provider name.
            let local = match properties.get(LOCAL_CONTEXT).map(String::as_str) {
                Some("true") => true,
                Some("false") => false,
                None => database
                    .first()
                    .is_some_and(|name| name.eq_ignore_ascii_case(&context.catalog)),
                _ => return Err(invalid()),
            };
            if local && context.namespace.len() == 1 {
                context.schema_catalog = Some(
                    properties
                        .get(SCHEMA_CATALOG)
                        .unwrap_or(&context.catalog)
                        .clone(),
                );
                context.namespace.insert(0, context.catalog);
                context.catalog = provider.to_owned();
            }
        }
    }
    Ok(context)
}

pub(super) fn extract_creation_context(
    provider: &str,
    database: &[String],
    properties: &mut HashMap<String, String>,
    columns: &[TableColumnStatus],
    loading: bool,
) -> CatalogResult<Option<ViewResolutionContext>> {
    // A broken view should fail on load without hiding unrelated listings.
    let mut context = match creation_context(provider, database, properties) {
        Ok(context) => Some(context),
        Err(e) if loading => return Err(e),
        Err(_) => None,
    };
    if let Some(context) = &mut context {
        context.schema_mode = properties.get(SCHEMA_MODE).cloned();
        context.sql_configs = properties
            .iter()
            .filter_map(|(key, value)| {
                key.strip_prefix(SQL_CONFIG)
                    .map(|key| (key.to_owned(), value.clone()))
            })
            .collect();
    }
    if loading && let Some(context) = &mut context {
        let invalid =
            || CatalogError::RemoteProtocol("Invalid Unity Catalog view query column names".into());
        let count = properties
            .get(QUERY_COUNT)
            .map(|count| count.parse::<usize>())
            .transpose()
            .map_err(|_| invalid())?
            .unwrap_or_default();
        context.query_column_names = if count == 0 {
            // UC's Spark connector falls back to the stored schema for older views.
            columns.iter().map(|column| column.name.clone()).collect()
        } else if count == columns.len() {
            (0..count)
                .map(|i| {
                    properties
                        .get(&format!("{QUERY_COLUMN}{i}"))
                        .cloned()
                        .ok_or_else(invalid)
                })
                .collect::<CatalogResult<_>>()?
        } else {
            return Err(invalid());
        };
    }
    properties.retain(|key, _| !context_property(key));
    Ok(context)
}

fn same_columns(left: &[r#gen::ColumnInfo], right: &[r#gen::ColumnInfo]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(l, r)| {
            l.name == r.name
                && l.nullable == r.nullable
                && l.type_text == r.type_text
                && l.type_json == r.type_json
                && l.comment == r.comment
        })
}

// A lost response may follow a committed mutation. The cache invalidates both
// successful mutations and those with unknown commit state.
pub(super) fn view_mutation_error(
    status: Option<reqwest::StatusCode>,
    error_type: Option<&str>,
    message: String,
) -> CatalogError {
    if status.is_none_or(|s| {
        s.is_success()
            || s == reqwest::StatusCode::REQUEST_TIMEOUT
            || (s.is_server_error() && s != reqwest::StatusCode::NOT_IMPLEMENTED)
    }) {
        CatalogError::CommitStateUnknown(message.into())
    } else {
        super::request_error(status, error_type, message)
    }
}

impl UnityCatalogProvider {
    fn updated_view_status(
        &self,
        info: r#gen::TableInfo,
        catalog: &str,
        schema: &str,
    ) -> CatalogResult<TableStatus> {
        if !matches!(info.table_type.as_deref(), Some(r#gen::TableType::View)) {
            return Err(CatalogError::CommitStateUnknown(
                "Unity Catalog did not return a SQL view after mutation"
                    .to_string()
                    .into(),
            ));
        }
        self.table_info_to_table_status(info, catalog, schema, true)
            .map_err(|err| CatalogError::CommitStateUnknown(err.to_string().into()))
    }

    async fn patch_view(
        &self,
        catalog: &str,
        schema: &str,
        view: &str,
        request: r#gen::UpdateTable,
    ) -> CatalogResult<r#gen::TableInfo> {
        let full_name = Self::full_name(&[catalog, schema, view]);
        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let request = request.clone();
                let full_name = full_name.clone();
                async move { client.update_table(full_name, request).await }
            })
            .await?;
        let name = || quote_names_if_needed(&[catalog, schema, view]);
        match result {
            Ok(response) => Ok(response.inner),
            Err(e) if super::delta_api::is_table_patch_unavailable(&e) => {
                Err(CatalogError::NotSupported(
                    "This Unity Catalog server does not support updating views".into(),
                ))
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(CatalogObject::View, name()))
            }
            Err(e) if is_already_exists_error(&e, "TABLE_ALREADY_EXISTS") => {
                Err(CatalogError::AlreadyExists(
                    CatalogObject::View,
                    quote_names_if_needed(&[
                        catalog,
                        schema,
                        request.new_name.as_deref().unwrap_or(view),
                    ]),
                ))
            }
            Err(e) => Err(view_mutation_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to update view {}: {e}", name()),
            )),
        }
    }

    pub(super) async fn rename_view_impl(
        &self,
        database: &Namespace,
        view: &str,
        destination_database: &Namespace,
        destination_view: &str,
    ) -> CatalogResult<()> {
        let source = self.get_catalog_and_schema_name(database)?;
        if source != self.get_catalog_and_schema_name(destination_database)? {
            return Err(CatalogError::NotSupported(
                "Unity Catalog can only rename views within the same schema".into(),
            ));
        }
        let (catalog, schema) = source;
        self.get_relation_info(&catalog, &schema, view, CatalogObject::View)
            .await?;
        let request = r#gen::UpdateTable {
            columns: None,
            comment: None,
            properties: None,
            view_definition: None,
            new_name: Some(destination_view.to_string()),
            owner: None,
            view_dependencies: None,
        };
        self.patch_view(&catalog, &schema, view, request).await?;
        Ok(())
    }

    pub(super) async fn create_view_impl(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let (catalog, schema) = self.get_catalog_and_schema_name(database)?;
        let name = || quote_names_if_needed(&[&catalog, &schema, view]);
        let CreateViewOptions {
            definition,
            columns,
            comment,
            properties,
            if_not_exists,
            replace,
            resolution_context,
        } = options;
        // PATCH treats an empty column list as omitted and would keep the old
        // schema alongside a new definition. Validate both before any mutation.
        if columns.is_empty() {
            return Err(CatalogError::InvalidArgument(
                "Unity Catalog views require at least one column".into(),
            ));
        }
        if resolution_context.is_none() {
            let mut names = HashSet::new();
            if let Some(column) = columns.iter().find(|column| !names.insert(&column.name)) {
                return Err(CatalogError::InvalidArgument(format!(
                    "Duplicate Unity Catalog view column: {}",
                    column.name
                )));
            }
        }
        if definition.trim().is_empty() {
            return Err(CatalogError::InvalidArgument(
                "Unity Catalog views require a nonempty SQL definition".into(),
            ));
        }
        let mut properties: HashMap<_, _> = properties.into_iter().collect();
        properties.retain(|key, _| !context_property(key));
        if !columns.is_empty() && columns.iter().all(|c| c.query_name.is_some()) {
            properties.insert(QUERY_COUNT.into(), columns.len().to_string());
            for (i, name) in columns
                .iter()
                .filter_map(|c| c.query_name.as_ref())
                .enumerate()
            {
                properties.insert(format!("{QUERY_COLUMN}{i}"), name.clone());
            }
        }
        let columns = columns
            .into_iter()
            .enumerate()
            .map(|(index, col)| {
                let ty = field_to_unity_column_type(
                    &col.name,
                    &col.data_type,
                    col.nullable,
                    &col.type_metadata,
                    true,
                )?;
                super::column_info(col.name, col.comment, col.nullable, index, None, ty)
            })
            .collect::<CatalogResult<Vec<_>>>()?;
        if let Some(mut context) = resolution_context {
            for (key, value) in context.sql_configs {
                properties.insert(format!("{SQL_CONFIG}{key}"), value);
            }
            // Spark expects the physical catalog and schema. Bind the default UC
            // catalog at creation, even if the session used a one-part namespace.
            let local = context.catalog == self.name;
            if local {
                let (remote, schema) =
                    self.get_catalog_and_schema_name(&Namespace::try_from(context.namespace)?)?;
                // A schema-qualified dependency uses the configured default UC
                // catalog even when USE selected another catalog's schema.
                if remote != self.options.default_catalog {
                    properties.insert(SCHEMA_CATALOG.into(), self.options.default_catalog.clone());
                }
                context.catalog = remote;
                context.namespace = vec![schema];
            }
            if local != context.catalog.eq_ignore_ascii_case(&catalog) {
                properties.insert(LOCAL_CONTEXT.into(), local.to_string());
            }
            properties.insert(COUNT.into(), (context.namespace.len() + 1).to_string());
            for (i, part) in std::iter::once(context.catalog)
                .chain(context.namespace)
                .enumerate()
            {
                properties.insert(format!("{PART}{i}"), part);
            }
        }

        // UC shares the identifier namespace. Never replace a table or delete a
        // view to emulate replacement on a server that does not support PATCH.
        if replace {
            match self
                .get_relation_info(&catalog, &schema, view, CatalogObject::View)
                .await
            {
                Ok(existing) => {
                    // UC clears stored dependencies whenever a definition is supplied.
                    // Preserve them for metadata-only changes in the same namespace.
                    let db = [catalog.clone(), schema.clone()];
                    let old_props = existing.properties.map(|p| p.0).unwrap_or_default();
                    let sql_changed = existing.view_definition.as_deref().map(str::trim)
                        != Some(definition.trim());
                    // A native caller editing an existing definition cannot see or
                    // supply its creation namespace, which may differ from its owner.
                    if !sql_changed && !properties.contains_key(COUNT) {
                        properties.extend(
                            old_props
                                .iter()
                                .filter(|(key, _)| namespace_property(key))
                                .map(|(key, value)| (key.clone(), value.clone())),
                        );
                    }
                    let changed = sql_changed
                        || creation_context(&self.name, &db, &old_props).ok()
                            != Some(creation_context(&self.name, &db, &properties)?);
                    // A newly analyzed SQL view supplies its own output names
                    // and settings, even when the definition text is unchanged.
                    let previous = existing.columns.as_deref().unwrap_or_default();
                    if !changed && !properties.contains_key(QUERY_COUNT) {
                        // Native callers only provide the declared schema. A SELECT *
                        // can acquire new columns without changing the SQL text.
                        let same_names = previous
                            .iter()
                            .map(|c| &c.name)
                            .eq(columns.iter().map(|c| &c.name));
                        for (key, value) in old_props {
                            if key == SCHEMA_MODE
                                || key.starts_with(SQL_CONFIG)
                                || (same_names
                                    && (key == QUERY_COUNT || key.starts_with(QUERY_COLUMN)))
                            {
                                properties.entry(key).or_insert(value);
                            }
                        }
                    }
                    // UC ignores an empty PATCH map. Explicitly request the stored
                    // schema fallback so native replacements can clear all old properties.
                    if properties.is_empty() {
                        properties.insert(QUERY_COUNT.into(), "0".into());
                    }
                    let update_columns = changed || !same_columns(&columns, previous);
                    let request = r#gen::UpdateTable {
                        columns: update_columns.then_some(columns),
                        comment: comment.or_else(|| existing.comment.map(|_| String::new())),
                        properties: Some(properties),
                        view_definition: changed.then_some(definition),
                        new_name: None,
                        owner: None,
                        view_dependencies: None,
                    };
                    let info = self.patch_view(&catalog, &schema, view, request).await?;
                    return self.updated_view_status(info, &catalog, &schema);
                }
                Err(CatalogError::NotFound(_, _)) => {}
                Err(e) => return Err(e),
            }
        }

        let request = r#gen::CreateTable {
            name: view.to_string(),
            catalog_name: catalog.clone(),
            schema_name: schema.clone(),
            table_type: Box::new(r#gen::TableType::View),
            columns,
            comment,
            properties: Some(Box::new(r#gen::SecurablePropertiesMap(properties))),
            view_definition: Some(definition),
            view_dependencies: None,
            data_source_format: None,
            storage_location: None,
        };
        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let request = request.clone();
                async move { client.create_table(request).await }
            })
            .await?;
        match result {
            Ok(response) => self.updated_view_status(response.inner, &catalog, &schema),
            Err(e) if is_already_exists_error(&e, "TABLE_ALREADY_EXISTS") => {
                if if_not_exists {
                    match self.get_view(database, view).await {
                        Err(CatalogError::NotFound(_, _)) => {}
                        result => return result,
                    }
                }
                Err(CatalogError::AlreadyExists(CatalogObject::View, name()))
            }
            Err(e) => Err(view_mutation_error(
                e.status(),
                legacy_error_code(&e).as_deref(),
                format!("Failed to create view {}: {e}", name()),
            )),
        }
    }
}

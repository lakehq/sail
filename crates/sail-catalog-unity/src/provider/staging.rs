// SPDX-License-Identifier: Apache-2.0

//! Unity Catalog Delta table staging, creation registration, and atomic in-place
//! table replacement (`stage_table_replacement`).

use std::collections::{BTreeMap, HashMap};

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    LakehouseCreateMaterialization, LakehouseCreatePlan, LakehouseCreateRequest,
    ResolveLakehouseTableRequest, StagedTableReplacement, plan_lakehouse_create_from_requirement,
};
use sail_catalog::provider::{
    CatalogProvider, CreateTableColumnOptions, LakeSourceCreateMetadataMode, Namespace,
    StageTableOptions, StagedTableCreate,
};
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::delta::{
    DELTA_UNITY_TABLE_ID_KEY, DELTA_UNITY_TABLE_ID_LEGACY_KEY, DeltaCatalogManaged,
    DeltaCreatedVersion, DeltaProtocolInfo, is_unity_table_id_key, unity_table_id_value,
};
use sail_common_datafusion::catalog::{
    CommitAuthority, ExistingCatalogSchema, LakehouseFormat, LakehouseOperation,
    ReplacementAuthority, StorageAccess, TableColumnStatus, TableKind, TableReplacement,
    TableStatus, TableStorageCredentials, canonical_storage_location, identity_partition_fields,
};
use sail_common_datafusion::column_features::ColumnFeaturesBuilder;

use super::commit::is_delta_derived_property;
use super::credentials::select_storage_credentials;
use super::delta_api::{
    ResolvedDeltaCommitApi, delta_error_message, delta_protocol, delta_schema,
    delta_schema_to_wire_type, get_with_resends, is_delta_already_exists_error,
};
use super::{UnityCatalogProvider, ensure_table_access, is_already_exists_error, request_error};
use crate::r#gen::ApiClient;
use crate::{delta_gen, r#gen};

/// Shared context for converting a `DeltaLoadTableMetadata` response into a `TableStatus`
/// after registering a staged Delta table.
struct StagedCreateTableContext<'a> {
    catalog_name: &'a str,
    schema_name: &'a str,
    table: &'a str,
    fallback_location: String,
    fallback_comment: Option<String>,
    options_columns: Vec<CreateTableColumnOptions>,
    create_commit: &'a DeltaCreatedVersion,
}

/// The staged table metadata returned by `POST /delta/v1/.../staging-tables`.
struct DeltaStagedTable {
    pub table_id: String,
    pub location: String,
    pub properties: Vec<(String, String)>,
    pub required_properties: BTreeMap<String, String>,
    pub required_protocol: DeltaProtocolInfo,
    pub initial_credentials: Option<TableStorageCredentials>,
}

impl UnityCatalogProvider {
    async fn finalize_existing_create_plan(
        &self,
        database: &Namespace,
        table: &str,
        mut plan: LakehouseCreatePlan,
        is_write_precondition: bool,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let status = self.get_table(database, table).await?;
        if is_write_precondition {
            plan.table = self
                .resolve_lakehouse_table(
                    database,
                    table,
                    &status,
                    ResolveLakehouseTableRequest {
                        catalog_table: plan.table.execution.catalog_table.clone(),
                        operation: LakehouseOperation::Write,
                        requested_format: None,
                        options: vec![],
                    },
                )
                .await?;
        } else if let TableKind::Table {
            location,
            properties,
            ..
        } = &status.kind
        {
            if let Some(location) = location.clone() {
                plan.table.status.location = Some(location.clone());
                plan.table.execution.table_identity.table_uri = Some(location);
            }
            if let Some(table_id) =
                unity_table_id_value(properties.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            {
                plan.table.execution.table_identity.table_id = Some(table_id.to_string());
            }
        }
        plan.materialization = LakehouseCreateMaterialization::None;
        Ok(plan)
    }

    pub(super) async fn plan_lakehouse_create_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        if request.options.mode.replace_requires_existing() {
            return Err(CatalogError::NotFound(
                CatalogObject::Table,
                quote_names_if_needed(&[&catalog_name, &schema_name, table]),
            ));
        }
        let mut plan = plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        );
        if request.options.format.eq_ignore_ascii_case("delta") && !request.options.is_external {
            if let ResolvedDeltaCommitApi::V1 {
                client: delta_client,
                ..
            } = self
                .resolve_delta_commit_api(&catalog_name, &schema_name, table)
                .await?
            {
                let ignore_if_exists = request.options.mode.ignore_if_exists();
                let is_write_precondition = request.options.is_write_precondition;
                let Some(DeltaStagedTable {
                    table_id,
                    location,
                    properties,
                    required_properties,
                    required_protocol,
                    initial_credentials,
                }) = self
                    .create_delta_staging_table(
                        &delta_client,
                        &catalog_name,
                        &schema_name,
                        table,
                        request.options.properties,
                    )
                    .await?
                else {
                    if !ignore_if_exists {
                        return Err(CatalogError::AlreadyExists(
                            CatalogObject::Table,
                            quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                        ));
                    }
                    // The table was created concurrently, so the existing table is used.
                    return self
                        .finalize_existing_create_plan(database, table, plan, is_write_precondition)
                        .await;
                };
                plan.table.status.location = Some(location.clone());
                plan.table.status.display_properties = properties.clone();
                plan.table.execution.table_identity.table_uri = Some(location);
                plan.staged = Some(Box::new(StagedTableCreate {
                    staging_table_id: Some(table_id),
                    properties,
                    required_properties,
                    required_protocol: Some(required_protocol),
                    created_metadata: None,
                    initial_credentials,
                }));
                // Version 0 of the table is written before the table is registered.
                plan.materialization = LakehouseCreateMaterialization::BeforeCatalogLakeSource {
                    mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                    context: Some(Box::new(plan.table.execution.clone())),
                };
                return Ok(plan);
            }
            plan.materialization = LakehouseCreateMaterialization::AfterCatalogLakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
            };
            if request.options.is_write_precondition {
                let client = self.get_client().await?;
                match self
                    .create_managed_staging_location(&client, &catalog_name, &schema_name, table)
                    .await
                {
                    Ok(location) => {
                        plan.table.status.location = Some(location.clone());
                        plan.table.execution.table_identity.table_uri = Some(location);
                    }
                    Err(CatalogError::AlreadyExists(_, _))
                        if request.options.mode.ignore_if_exists() =>
                    {
                        // The table was created concurrently, so the existing table is used.
                        return self
                            .finalize_existing_create_plan(database, table, plan, true)
                            .await;
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(plan)
    }

    pub(super) async fn stage_table_replacement_impl(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        let (definition, existing, resolved, replace_metadata) = match options {
            StageTableOptions::Definition(definition) => {
                if !definition.format.eq_ignore_ascii_case("delta") || !definition.mode.is_replace()
                {
                    return Err(CatalogError::UnsupportedCapability(
                        "Unity Catalog supports atomic replacement for Delta tables only"
                            .to_string(),
                    ));
                }
                self.create_table_metadata_requirement(&definition)?;
                let existing = match self.get_table(database, table).await {
                    Ok(status) => status,
                    Err(CatalogError::NotFound(_, _))
                        if !definition.mode.replace_requires_existing() =>
                    {
                        return Err(CatalogError::UnsupportedCapability(
                            "table does not exist for CREATE OR REPLACE".to_string(),
                        ));
                    }
                    Err(e) => return Err(e),
                };
                ensure_table_access(&existing)?;
                let mut catalog_table = vec![self.name.clone()];
                catalog_table.extend(Vec::<String>::from(database.clone()));
                catalog_table.push(table.to_string());
                let resolved = self
                    .resolve_lakehouse_table(
                        database,
                        table,
                        &existing,
                        ResolveLakehouseTableRequest {
                            catalog_table,
                            operation: LakehouseOperation::Write,
                            requested_format: Some(LakehouseFormat::Delta),
                            options: vec![],
                        },
                    )
                    .await?;
                (definition, existing, resolved, true)
            }
            StageTableOptions::ResolvedReplace {
                definition,
                existing,
                resolved,
                replace_metadata,
            } => {
                if !definition.format.eq_ignore_ascii_case("delta") {
                    return Err(CatalogError::NotSupported(
                        "Unity Catalog supports REPLACE for Delta tables only".to_string(),
                    ));
                }
                self.create_table_metadata_requirement(&definition)?;
                ensure_table_access(&existing)?;
                (definition, *existing, *resolved, replace_metadata)
            }
            StageTableOptions::IcebergMigration { .. } | StageTableOptions::ShallowClone { .. } => {
                return Err(CatalogError::UnsupportedCapability(
                    "Unity Catalog supports atomic replacement for Delta tables only".to_string(),
                ));
            }
        };

        let TableKind::Table {
            columns: existing_columns,
            format,
            location,
            partition_by: existing_partition_by,
            properties: existing_properties,
            is_external: existing_is_external,
            ..
        } = &existing.kind
        else {
            return Err(CatalogError::NotSupported(
                "Unity Catalog supports REPLACE for Delta tables only".to_string(),
            ));
        };
        if !format.eq_ignore_ascii_case("delta") {
            return Err(CatalogError::NotSupported(
                "Unity Catalog supports REPLACE for Delta tables only".to_string(),
            ));
        }

        let existing_location = location.clone().ok_or_else(|| {
            CatalogError::External(
                "Unity Catalog Delta table is missing a storage location".to_string(),
            )
        })?;
        if !existing_is_external && definition.is_external {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog does not support REPLACE with LOCATION on a managed Delta table: \
                 the table is at {existing_location}"
            )));
        }
        if *existing_is_external
            && definition.is_external
            && let Some(requested) = &definition.location
            && !is_same_location(requested, &existing_location)
        {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog does not support REPLACE with a different table location: \
                 the table is at {existing_location}"
            )));
        }

        // A table is treated as catalog-managed unless the catalog does not coordinate its
        // commits or explicitly reported `DeltaCatalogManaged::No` (non-catalog-managed
        // managed UC Delta tables on V1 servers). Schema and partition preservation for
        // non-catalog-managed replacements is enforced authoritatively by `sail-delta-lake`
        // against `_delta_log` (with `existing_catalog_schema` as a fallback only when no
        // `_delta_log` exists yet).
        let is_catalog_managed = resolved.execution.commit == CommitAuthority::DeltaRatifiedCommit
            && resolved
                .execution
                .delta
                .as_ref()
                .is_none_or(|state| state.catalog_managed != DeltaCatalogManaged::No);

        let existing_table_id = unity_table_id_value(
            existing_properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        if is_catalog_managed
            && let Some(expected_id) = existing_table_id
            && let Some((key, _)) = definition
                .properties
                .iter()
                .find(|(k, v)| is_unity_table_id_key(k) && !v.eq_ignore_ascii_case(expected_id))
        {
            return Err(CatalogError::InvalidArgument(format!(
                "Unity Catalog cannot change table property {key} during REPLACE"
            )));
        }

        let columns = definition
            .columns
            .into_iter()
            .map(|mut column| {
                if let Some(comment) = column.comment {
                    column
                        .metadata
                        .entry("comment".to_string())
                        .or_insert(comment);
                }
                let mut features = ColumnFeaturesBuilder::new();
                if let Some(default) = column.default {
                    features = features.with_current_default(default);
                }
                if let Some(expr) = column.generated_always_as {
                    features = features.with_generation_expression(expr);
                }
                if let Some(identity) = &column.identity {
                    features = features.with_identity(identity);
                }
                for (key, value) in features.build() {
                    column.metadata.entry(key).or_insert(value);
                }
                (
                    column.name,
                    column.data_type,
                    column.nullable,
                    column.metadata,
                )
            })
            .collect();

        let mut property_updates = definition.properties;
        if let Some(comment) = definition.comment {
            property_updates.push(("comment".to_string(), comment));
        }

        let existing_catalog_schema = (!existing_columns.is_empty()
            || !existing_partition_by.is_empty())
        .then(|| ExistingCatalogSchema {
            columns: existing_columns
                .iter()
                .map(|col| {
                    (
                        col.name.clone(),
                        col.data_type.clone(),
                        col.nullable,
                        col.metadata.clone(),
                    )
                })
                .collect(),
            partition_by: existing_partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect(),
        });

        let catalog_table = resolved.execution.catalog_table.clone();
        let initial_credentials = resolved.initial_credentials;
        let execution = resolved.execution.for_operation(LakehouseOperation::Write);

        Ok(Some(StagedTableReplacement::new(
            TableReplacement {
                migration_backup: None,
                catalog_table,
                authority: ReplacementAuthority::DeltaInPlaceReplace {
                    replace_metadata,
                    execution,
                    existing_catalog_schema,
                },
                require_existing: definition.mode.replace_requires_existing(),
                existing: true,
                columns,
                location: existing_location,
                format: "delta".to_string(),
                partition_by: definition.partition_by,
                sort_by: definition.sort_by,
                properties: existing_properties.clone(),
                property_updates,
                is_external: *existing_is_external,
            },
            initial_credentials,
        )))
    }

    pub(super) async fn create_managed_staging_location(
        &self,
        client: &ApiClient,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
    ) -> CatalogResult<String> {
        let request = r#gen::CreateStagingTable {
            name: table.to_string(),
            catalog_name: catalog_name.to_string(),
            schema_name: schema_name.to_string(),
        };
        let response = match client.create_staging_table(request).await {
            Ok(response) => response,
            Err(e) if is_already_exists_error(&e, "TABLE_ALREADY_EXISTS") => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Table,
                    quote_names_if_needed(&[catalog_name, schema_name, table]),
                ));
            }
            Err(e) => {
                return Err(request_error(
                    e.status(),
                    format!("Failed to create staging table: {e}"),
                ));
            }
        };
        response.inner.staging_location.ok_or_else(|| {
            CatalogError::External(
                "Unity Catalog staging table response is missing a staging location".to_string(),
            )
        })
    }

    /// Creates a staging table for a managed Delta table with the Delta REST API.
    ///
    /// Returns the staging table ID, location, caller properties with the table ID,
    /// server-required properties (enforced by `sail-delta-lake` after property
    /// canonicalization), required protocol, and initial storage credentials.
    /// Returns `Ok(None)` if the table already exists.
    async fn create_delta_staging_table(
        &self,
        client: &delta_gen::ApiClient,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        properties: Vec<(String, String)>,
    ) -> CatalogResult<Option<DeltaStagedTable>> {
        let request = delta_gen::DeltaCreateStagingTableRequest {
            name: table.to_string(),
        };
        let response = match client
            .create_staging_table(catalog_name.to_string(), schema_name.to_string(), request)
            .await
        {
            Ok(response) => response.inner,
            Err(e) if is_delta_already_exists_error(&e) => return Ok(None),
            Err(e) => {
                // Do not format the raw response or serde_json error, since a staging-table
                // response that is not understood can contain storage credentials.
                let status = e.status();
                let message = delta_error_message(&e)
                    .map(|message| format!(": {message}"))
                    .unwrap_or_default();
                let summary = match status {
                    Some(status) => {
                        format!("Failed to create staging table: HTTP {status}{message}")
                    }
                    None => "Failed to create staging table".to_string(),
                };
                return Err(request_error(status, summary));
            }
        };
        let delta_gen::DeltaStagingTableResponse {
            table_id,
            location,
            required_protocol,
            required_properties,
            credentials,
        } = response;
        let mut properties = properties
            .into_iter()
            .filter(|(key, _)| !is_unity_table_id_key(key))
            .collect::<Vec<_>>();
        // Collect non-null server-required properties (excluding Unity table ID keys)
        // verbatim for `sail-delta-lake`, which canonicalizes Delta property aliases and
        // enforces `TBLPROPERTIES` vs `OPTIONS` precedence before writing version 0.
        // Entries with `None` are writer-generated when the protocol needs the property.
        let required_properties: BTreeMap<String, String> = required_properties
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(key, required)| {
                (!is_unity_table_id_key(&key))
                    .then_some(required)
                    .flatten()
                    .map(|value| (key, value))
            })
            .collect();
        let initial_credentials =
            match select_storage_credentials(credentials, &location, StorageAccess::ReadWrite) {
                Ok(credentials) => credentials,
                Err(CatalogError::CredentialUnavailable(reason)) => {
                    log::warn!(
                        "Unity Catalog staging-tables returned unusable inline storage credentials \
                         for {location}: {reason}; falling back to ambient credentials"
                    );
                    None
                }
                Err(err) => return Err(err),
            };
        properties.push((DELTA_UNITY_TABLE_ID_KEY.to_string(), table_id.clone()));
        let required_protocol = required_protocol.map_or_else(
            || DeltaProtocolInfo {
                min_reader_version: 1,
                min_writer_version: 2,
                reader_features: None,
                writer_features: None,
            },
            |protocol| DeltaProtocolInfo {
                min_reader_version: protocol.min_reader_version,
                min_writer_version: protocol.min_writer_version,
                reader_features: protocol.reader_features,
                writer_features: protocol.writer_features,
            },
        );
        Ok(Some(DeltaStagedTable {
            table_id,
            location,
            properties,
            required_properties,
            required_protocol,
            initial_credentials,
        }))
    }

    /// Registers a staged managed Delta table with the Delta REST API,
    /// after version 0 of the table is written at the staging location.
    pub(super) async fn create_staged_delta_table(
        &self,
        database: &Namespace,
        table: &str,
        location: Option<String>,
        comment: Option<String>,
        columns: Vec<CreateTableColumnOptions>,
        staging_table_id: Option<&str>,
        create_commit: &DeltaCreatedVersion,
    ) -> CatalogResult<TableStatus> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let location = location.ok_or_else(|| {
            CatalogError::External(
                "Unity Catalog managed table is missing a planned staging location".to_string(),
            )
        })?;
        let request =
            delta_create_table_request(table, location.clone(), comment.clone(), create_commit)?;
        let table_id = staging_table_id
            .map(str::to_string)
            .or_else(|| request.properties.get(DELTA_UNITY_TABLE_ID_KEY).cloned());
        let client = self.get_delta_client().await?;
        let context = StagedCreateTableContext {
            catalog_name: &catalog_name,
            schema_name: &schema_name,
            table,
            fallback_location: location,
            fallback_comment: comment,
            options_columns: columns,
            create_commit,
        };
        let result = client
            .create_table(catalog_name.clone(), schema_name.clone(), request)
            .await;
        let error = match result {
            Ok(response) => {
                return Ok(self.delta_load_table_to_table_status(context, response.inner.metadata));
            }
            // The table is created if the status code indicates success,
            // even if the response body cannot be deserialized.
            Err(e) if e.status().is_some_and(|status| status.is_success()) => {
                return self.get_table(database, table).await;
            }
            Err(e) => e,
        };
        let status = error.status();
        // The outcome is unknown when the request fails without a client error.
        // The table is created if it is loaded with the ID of the staging table,
        // since only the creator of the staging table can finalize it.
        if status.is_none_or(|status| status.is_server_error())
            && let Some(table_id) = &table_id
            && let Ok(response) = get_with_resends(|| {
                client.load_table(catalog_name.clone(), schema_name.clone(), table.to_string())
            })
            .await
            && response
                .inner
                .metadata
                .table_uuid
                .eq_ignore_ascii_case(table_id)
        {
            return Ok(self.delta_load_table_to_table_status(context, response.inner.metadata));
        }
        if is_delta_already_exists_error(&error) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                quote_names_if_needed(&[&catalog_name, &schema_name, table]),
            ));
        }
        Err(request_error(
            status,
            format!("Failed to create table: {error}"),
        ))
    }

    fn delta_load_table_to_table_status(
        &self,
        context: StagedCreateTableContext<'_>,
        metadata: delta_gen::DeltaLoadTableMetadata,
    ) -> TableStatus {
        let StagedCreateTableContext {
            catalog_name,
            schema_name,
            table,
            fallback_location,
            fallback_comment,
            options_columns,
            create_commit,
        } = context;
        let delta_gen::DeltaLoadTableMetadata {
            table_uuid,
            location,
            table_type,
            partition_columns,
            comment,
            created_time,
            updated_time,
            properties: response_properties,
        } = metadata;
        let partition_columns =
            partition_columns.unwrap_or_else(|| create_commit.metadata.partition_columns.clone());
        let columns = options_columns
            .into_iter()
            .map(|col| {
                let is_partition = partition_columns
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(&col.name));
                TableColumnStatus {
                    metadata: col.metadata,
                    name: col.name,
                    data_type: col.data_type,
                    nullable: col.nullable,
                    comment: col.comment,
                    default: col.default,
                    generated_always_as: col.generated_always_as,
                    identity: col.identity,
                    is_partition,
                    is_bucket: false,
                    is_cluster: false,
                }
            })
            .collect();
        let mut properties: HashMap<String, String> = create_commit
            .metadata
            .configuration
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if let Some(response_properties) = response_properties {
            for (k, v) in response_properties {
                if let Some(s) = v.as_str() {
                    properties.insert(k, s.to_string());
                }
            }
        }
        properties.insert(
            DELTA_UNITY_TABLE_ID_LEGACY_KEY.to_string(),
            table_uuid.clone(),
        );
        properties.insert(DELTA_UNITY_TABLE_ID_KEY.to_string(), table_uuid);
        properties.insert(
            "table_type".to_string(),
            table_type.unwrap_or_else(|| "MANAGED".to_string()),
        );
        if let Some(created_time) = created_time {
            properties.insert("created_at".to_string(), created_time.to_string());
        }
        if let Some(updated_time) = updated_time {
            properties.insert("updated_at".to_string(), updated_time.to_string());
        }
        let comment = comment
            .or_else(|| create_commit.metadata.description.clone())
            .or(fallback_comment);
        TableStatus {
            catalog: Some(self.name.clone()),
            database: vec![catalog_name.to_string(), schema_name.to_string()],
            name: table.to_string(),
            kind: TableKind::Table {
                columns,
                comment,
                constraints: vec![],
                location: Some(location.unwrap_or(fallback_location)),
                format: "delta".to_string(),
                partition_by: identity_partition_fields(&partition_columns),
                sort_by: vec![],
                bucket_by: None,
                properties: properties.into_iter().collect(),
                is_external: false,
            },
            catalog_metadata: vec![],
        }
    }
}

/// Builds the create table request of the Delta REST API for a staged managed Delta table
/// from version 0 of the table.
fn delta_create_table_request(
    table: &str,
    location: String,
    comment: Option<String>,
    create_commit: &DeltaCreatedVersion,
) -> CatalogResult<delta_gen::DeltaCreateTableRequest> {
    let DeltaCreatedVersion {
        protocol,
        metadata,
        in_commit_timestamp,
        row_id_high_water_mark,
        clustering_columns,
    } = create_commit;
    let invalid = |e: String| {
        CatalogError::Internal(format!(
            "Invalid Delta table version 0 for Unity Catalog: {e}"
        ))
    };
    let schema = delta_schema(metadata).map_err(invalid)?;
    Ok(delta_gen::DeltaCreateTableRequest {
        columns: Box::new(delta_schema_to_wire_type(&schema).map_err(invalid)?),
        comment: metadata.description.clone().or(comment),
        // The catalog keeps the row tracking domain of the table, which version 0 has when
        // it adds data to a table with row tracking, and the clustering domain, which
        // version 0 of a clustered table has.
        domain_metadata: (row_id_high_water_mark.is_some() || clustering_columns.is_some()).then(
            || {
                Box::new(delta_gen::DeltaDomainMetadataUpdates {
                    delta_clustering: clustering_columns.clone().map(|clustering_columns| {
                        Box::new(delta_gen::DeltaClusteringDomainMetadata { clustering_columns })
                    }),
                    delta_row_tracking: row_id_high_water_mark.map(|row_id_high_water_mark| {
                        Box::new(delta_gen::DeltaRowTrackingDomainMetadata {
                            row_id_high_water_mark,
                        })
                    }),
                })
            },
        ),
        last_commit_timestamp_ms: *in_commit_timestamp,
        location,
        name: table.to_string(),
        partition_columns: Some(metadata.partition_columns.clone())
            .filter(|columns| !columns.is_empty()),
        properties: metadata
            .configuration
            .iter()
            .filter(|(key, _)| !is_delta_derived_property(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        protocol: Box::new(delta_protocol(protocol.clone())),
        table_type: Box::new(delta_gen::DeltaTableType::Managed),
        uniform: None,
    })
}

/// Whether the two locations refer to the same storage directory, normalizing equivalent
/// cloud schemes (`s3a`/`s3`, `gcs`/`gs`, `abfss`/`abfs`, `wasbs`/`wasb`), trailing slashes,
/// and local paths with or without the `file` scheme.
fn is_same_location(left: &str, right: &str) -> bool {
    let normalize = |location: &str| {
        let trimmed = location.trim();
        if trimmed.starts_with('/') {
            canonical_storage_location(&format!("file://{trimmed}"))
        } else {
            canonical_storage_location(trimmed)
        }
    };
    normalize(left) == normalize(right)
}

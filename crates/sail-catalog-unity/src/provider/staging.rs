// SPDX-License-Identifier: Apache-2.0

//! Unity Catalog Delta table staging, creation registration, and in-place Delta
//! table replacement (`prepare_delta_in_place_replace`).

use std::collections::{BTreeMap, HashMap};

use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::{
    DeltaInPlaceReplacePlan, DeltaInPlaceReplaceRequest, ExistingDeltaReplaceTarget,
    LakehouseCreateMaterialization, LakehouseCreatePlan, LakehouseCreateRequest,
    RegisterStagedDeltaTableRequest, ResolveLakehouseTableRequest, TableStorageCredentialsUpdate,
    plan_lakehouse_create_from_requirement, resolve_lakehouse_table_status,
};
use sail_catalog::provider::{
    CatalogProvider, LakeSourceCreateMetadataMode, Namespace, StagedTableCreate,
};
use sail_catalog::utils::quote_names_if_needed;
use sail_common_datafusion::catalog::delta::{
    DELTA_UNITY_TABLE_ID_KEY, DeltaCatalogManaged, DeltaCreatedVersion, DeltaProtocolInfo,
    is_unity_table_id_key,
};
use sail_common_datafusion::catalog::{
    CommitAuthority, ExistingCatalogSchema, LakehouseFormat, LakehouseOperation,
    ScopedTableStorageCredentials, StorageAccess, TableColumnStatus, TableKind, TableStatus,
    identity_partition_fields, same_storage_location,
};
use sail_common_datafusion::column_features::ColumnFeatures;

use super::commit::is_delta_derived_property;
use super::credentials::select_storage_credentials;
use super::delta_api::{
    DeltaCommitApi, ResolvedDeltaCommitApi, delta_not_found_error, delta_protocol,
    delta_schema_wire_json, is_delta_already_exists_error,
};
use super::{
    UnityCatalogProvider, ensure_table_access, is_already_exists_error, legacy_error_code,
    request_error,
};
use crate::data_type::{
    unity_type_to_data_type_with_metadata, validate_unity_column_type, validate_unity_delta_schema,
};
use crate::legacy_commit::{DeltaStructSchema, preview_table_columns};
use crate::{delta_gen, r#gen};

const UC_MANAGED_DELTA_REQUIRED_PROPERTIES: [(&str, &str); 5] = [
    ("delta.enableInCommitTimestamps", "true"),
    ("delta.enableDeletionVectors", "true"),
    ("delta.checkpointPolicy", "v2"),
    ("delta.checkpoint.writeStatsAsStruct", "true"),
    ("delta.checkpoint.writeStatsAsJson", "true"),
];

fn is_ict_enablement_system_key(bare: &str) -> bool {
    matches!(
        bare.trim().to_ascii_lowercase().as_str(),
        "delta.incommittimestampenablementversion"
            | "in_commit_timestamp_enablement_version"
            | "incommittimestampenablementversion"
            | "delta.incommittimestampenablementtimestamp"
            | "in_commit_timestamp_enablement_timestamp"
            | "incommittimestampenablementtimestamp"
    )
}

fn canonicalize_uc_contract_property_key(bare: &str) -> Option<&'static str> {
    match bare.trim().to_ascii_lowercase().as_str() {
        "delta.enableincommittimestamps"
        | "enable_in_commit_timestamps"
        | "enableincommittimestamps" => Some("delta.enableInCommitTimestamps"),
        "delta.enabledeletionvectors" | "enable_deletion_vectors" | "enabledeletionvectors" => {
            Some("delta.enableDeletionVectors")
        }
        "delta.checkpointpolicy" | "checkpoint_policy" | "checkpointpolicy" => {
            Some("delta.checkpointPolicy")
        }
        "delta.checkpoint.writestatsasstruct"
        | "checkpoint_write_stats_as_struct"
        | "checkpointwritestatsasstruct"
        | "write_stats_as_struct"
        | "writestatsasstruct" => Some("delta.checkpoint.writeStatsAsStruct"),
        "delta.checkpoint.writestatsasjson"
        | "checkpoint_write_stats_as_json"
        | "checkpointwritestatsasjson"
        | "write_stats_as_json"
        | "writestatsasjson" => Some("delta.checkpoint.writeStatsAsJson"),
        "delta.enableicebergcompatv2" | "enable_iceberg_compat_v2" | "enableicebergcompatv2" => {
            Some("delta.enableIcebergCompatV2")
        }
        _ => None,
    }
}

/// Validates user-supplied properties on Unity Catalog Delta `CREATE` / `REPLACE` before any
/// staging table is allocated or storage files are written (`CB-33`, `COLD2-11`).
pub(super) fn validate_user_supplied_unity_delta_properties(
    properties: &[(String, String)],
    is_managed_or_catalog_managed: bool,
) -> CatalogResult<()> {
    for (key, value) in properties {
        let bare = key.strip_prefix("option.").unwrap_or(key.as_str()).trim();
        if bare.eq_ignore_ascii_case("is_managed_location") || is_unity_table_id_key(bare) {
            return Err(CatalogError::InvalidArgument(format!(
                "Table property `{key}` is reserved by Unity Catalog and cannot be specified"
            )));
        }
        if is_ict_enablement_system_key(bare) {
            return Err(CatalogError::InvalidArgument(format!(
                "Table property `{key}` is reserved by Delta in-commit timestamps and cannot be specified"
            )));
        }
        if is_managed_or_catalog_managed {
            let lower = bare.to_ascii_lowercase();
            if matches!(
                lower.as_str(),
                "delta.feature.catalogmanaged"
                    | "delta.feature.catalogowned"
                    | "delta.feature.catalogowned-preview"
            ) && !value.trim().eq_ignore_ascii_case("supported")
            {
                return Err(CatalogError::InvalidArgument(format!(
                    "Cannot set managed Delta coordination property `{key}` to `{value}`: \
                     expected `supported`"
                )));
            }
        }
    }
    Ok(())
}

/// Resolves effective `UcManagedDeltaContract` properties across `OPTIONS` (`option.*` aliases)
/// and `TBLPROPERTIES` (`TBLPROPERTIES > OPTIONS`, last-wins within each layer), validates all
/// 5 contract keys before `POST .../staging-tables`, and returns canonicalized properties plus
/// `iceberg_compat_v2` status (`CB-33`, `F1`, `COLD2-01`).
fn validate_and_canonicalize_uc_v1_managed_properties(
    properties: Vec<(String, String)>,
    existing_properties: Option<&[(String, String)]>,
) -> CatalogResult<(Vec<(String, String)>, bool)> {
    let mut effective: HashMap<&'static str, String> = HashMap::new();
    for (key, value) in &properties {
        if let Some(opt_key) = key.strip_prefix("option.")
            && let Some(canonical) = canonicalize_uc_contract_property_key(opt_key)
        {
            effective.insert(canonical, value.clone());
        }
    }
    for (key, value) in &properties {
        if !key.starts_with("option.")
            && let Some(canonical) = canonicalize_uc_contract_property_key(key)
        {
            effective.insert(canonical, value.clone());
        }
    }

    let iceberg_compat_v2 = match effective.get("delta.enableIcebergCompatV2") {
        Some(val) => val.trim().eq_ignore_ascii_case("true"),
        None => existing_properties.is_some_and(|existing| {
            existing.iter().any(|(k, v)| {
                canonicalize_uc_contract_property_key(k) == Some("delta.enableIcebergCompatV2")
                    && v.trim().eq_ignore_ascii_case("true")
            })
        }),
    };

    for (canonical_key, required) in UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
        if canonical_key == "delta.enableDeletionVectors" && iceberg_compat_v2 {
            continue;
        }
        if let Some(actual) = effective.get(canonical_key)
            && !actual.trim().eq_ignore_ascii_case(required)
        {
            return Err(CatalogError::InvalidArgument(format!(
                "The catalog requires the table property {canonical_key}={required} \
                 for catalog-managed Delta tables, but it is set to {actual}"
            )));
        }
    }

    // Rewrite any user-supplied contract keys (and drop overridden `option.*` aliases for
    // contract keys) so downstream `sail-delta-lake` sees exact lowercase `"true"` / `"v2"`.
    let mut out = Vec::with_capacity(properties.len());
    for (key, value) in properties {
        let bare = key.strip_prefix("option.").unwrap_or(key.as_str());
        if let Some(canonical) = canonicalize_uc_contract_property_key(bare) {
            if canonical == "delta.enableIcebergCompatV2" {
                let lower_val = value.trim().to_ascii_lowercase();
                let next_val = if matches!(lower_val.as_str(), "true" | "false") {
                    lower_val
                } else {
                    value
                };
                if key.starts_with("option.") {
                    out.push((format!("option.{canonical}"), next_val));
                } else {
                    out.push((canonical.to_string(), next_val));
                }
                continue;
            }
            if canonical == "delta.enableDeletionVectors" && iceberg_compat_v2 {
                let lower_val = value.trim().to_ascii_lowercase();
                let next_val = if matches!(lower_val.as_str(), "true" | "false") {
                    lower_val
                } else {
                    value
                };
                if key.starts_with("option.") {
                    out.push((format!("option.{canonical}"), next_val));
                } else {
                    out.push((canonical.to_string(), next_val));
                }
                continue;
            }
            // Active contract key: drop `option.*` / duplicate aliases; we emit the single
            // canonical lowercase pair below if it was present in `effective`.
            continue;
        }
        out.push((key, value));
    }
    for (canonical_key, required) in UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
        if canonical_key == "delta.enableDeletionVectors" && iceberg_compat_v2 {
            continue;
        }
        if effective.contains_key(canonical_key) {
            out.push((canonical_key.to_string(), required.to_string()));
        }
    }

    Ok((out, iceberg_compat_v2))
}

/// Enforces the Preview existing-key lock on coordinated Unity Catalog Delta tables (`CB-33`):
/// any `UcManagedDeltaContract` key that is already present on `existing_properties` with its
/// required value cannot be overridden to a conflicting value during `REPLACE` (rejecting upfront
/// before RTAS writes Parquet files), and canonicalizes matching locked contract values so
/// downstream `sail-delta-lake` sees exact lowercase `"true"` / `"v2"`.
fn validate_existing_locked_uc_contract_properties(
    properties: Vec<(String, String)>,
    existing_properties: &[(String, String)],
) -> CatalogResult<Vec<(String, String)>> {
    let mut effective: HashMap<&'static str, String> = HashMap::new();
    for (key, value) in &properties {
        if let Some(opt_key) = key.strip_prefix("option.")
            && let Some(canonical) = canonicalize_uc_contract_property_key(opt_key)
        {
            effective.insert(canonical, value.clone());
        }
    }
    for (key, value) in &properties {
        if !key.starts_with("option.")
            && let Some(canonical) = canonicalize_uc_contract_property_key(key)
        {
            effective.insert(canonical, value.clone());
        }
    }
    let iceberg_compat_v2 = match effective.get("delta.enableIcebergCompatV2") {
        Some(val) => val.trim().eq_ignore_ascii_case("true"),
        None => existing_properties.iter().any(|(k, v)| {
            canonicalize_uc_contract_property_key(k) == Some("delta.enableIcebergCompatV2")
                && v.trim().eq_ignore_ascii_case("true")
        }),
    };
    let mut locked_keys: HashMap<&'static str, &'static str> = HashMap::new();
    for (canonical_key, required) in UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
        if canonical_key == "delta.enableDeletionVectors" && iceberg_compat_v2 {
            continue;
        }
        let locked_on_existing = existing_properties.iter().any(|(k, v)| {
            canonicalize_uc_contract_property_key(k) == Some(canonical_key)
                && v.trim().eq_ignore_ascii_case(required)
        });
        if locked_on_existing {
            if let Some(actual) = effective.get(canonical_key)
                && !actual.trim().eq_ignore_ascii_case(required)
            {
                return Err(CatalogError::InvalidArgument(format!(
                    "The catalog requires the table property {canonical_key}={required} \
                     for catalog-managed Delta tables, but it is set to {actual}"
                )));
            }
            locked_keys.insert(canonical_key, required);
        }
    }
    if locked_keys.is_empty() {
        return Ok(properties);
    }
    let mut out = Vec::with_capacity(properties.len());
    for (key, value) in properties {
        let bare = key.strip_prefix("option.").unwrap_or(key.as_str());
        if let Some(canonical) = canonicalize_uc_contract_property_key(bare)
            && locked_keys.contains_key(canonical)
        {
            continue;
        }
        out.push((key, value));
    }
    for (canonical_key, required) in UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
        if locked_keys.contains_key(canonical_key) && effective.contains_key(canonical_key) {
            out.push((canonical_key.to_string(), required.to_string()));
        }
    }
    Ok(out)
}

/// Target table metadata passed when converting a Delta REST API create/load response
/// into a [`TableStatus`].
struct StagedTableTarget<'a> {
    catalog_name: &'a str,
    schema_name: &'a str,
    table: &'a str,
    fallback_location: String,
    fallback_comment: Option<String>,
}

/// The staged table metadata returned by `POST /delta/v1/.../staging-tables`.
struct DeltaStagedTable {
    table_id: String,
    location: String,
    properties: Vec<(String, String)>,
    required_properties: BTreeMap<String, String>,
    required_protocol: Option<DeltaProtocolInfo>,
    initial_credentials: TableStorageCredentialsUpdate,
}

impl UnityCatalogProvider {
    async fn finalize_existing_create_plan(
        &self,
        database: &Namespace,
        table: &str,
        mut plan: LakehouseCreatePlan,
    ) -> CatalogResult<LakehouseCreatePlan> {
        let status = self.get_table(database, table).await?;
        let mut resolved = resolve_lakehouse_table_status(
            self.get_name(),
            plan.table.execution.catalog_table.clone(),
            &status,
            plan.table.execution.operation,
            &self.lakehouse_capabilities(),
        );
        // Existing non-precondition `IF NOT EXISTS` create plans materialize nothing and must
        // not trigger credential fetches.
        resolved.initial_credentials = TableStorageCredentialsUpdate::NotLoaded;
        plan.table = resolved;
        plan.staged = None;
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
        // Validate column types and user-supplied properties upfront before allocating any
        // staging table or writing storage files so unsupported Arrow types or contract
        // violations are rejected identically across V1, Preview staged creates, and
        // non-staged creates without leaving orphaned staging directories or registrations.
        let is_delta = request.options.format.eq_ignore_ascii_case("delta");
        if is_delta {
            validate_user_supplied_unity_delta_properties(
                &request.options.properties,
                !request.options.is_external,
            )?;
            validate_unity_delta_schema(
                &request.options.columns,
                &request.options.partition_by,
                request.options.is_write_precondition,
            )?;
        } else {
            for column in &request.options.columns {
                validate_unity_column_type(
                    &column.data_type,
                    column
                        .metadata
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str())),
                )?;
            }
        }
        let mut plan = plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        );
        if is_delta && !request.options.is_external {
            let ignore_if_exists = request.options.mode.ignore_if_exists();
            let is_write_precondition = request.options.is_write_precondition;
            if let ResolvedDeltaCommitApi::V1 { .. } =
                self.resolve_delta_commit_api(&catalog_name, None).await?
            {
                let (validated_properties, iceberg_compat_v2) =
                    validate_and_canonicalize_uc_v1_managed_properties(
                        request.options.properties,
                        None,
                    )?;
                let Some(DeltaStagedTable {
                    table_id,
                    location,
                    properties,
                    required_properties,
                    required_protocol,
                    initial_credentials,
                }) = self
                    .create_delta_staging_table(
                        &catalog_name,
                        &schema_name,
                        table,
                        validated_properties,
                        iceberg_compat_v2,
                    )
                    .await?
                else {
                    // For write preconditions (`CTAS` / `saveAsTable`), always surface
                    // `AlreadyExists` so the write planner re-enters its shared existing-table
                    // handling (respecting format, schema, constraints, and `IgnoreIfExists`).
                    if !ignore_if_exists || is_write_precondition {
                        return Err(CatalogError::AlreadyExists(
                            CatalogObject::Table,
                            quote_names_if_needed(&[&catalog_name, &schema_name, table]),
                        ));
                    }
                    return self
                        .finalize_existing_create_plan(database, table, plan)
                        .await;
                };
                plan.table.status.location = Some(location.clone());
                plan.table.status.display_properties = properties.clone();
                plan.table.execution.table_identity.table_id = Some(table_id.clone());
                plan.table.execution.table_identity.table_uri = Some(location);
                plan.table.initial_credentials = initial_credentials;
                plan.staged = Some(Box::new(StagedTableCreate {
                    staging_table_id: Some(table_id),
                    staging_context: Some(DeltaCommitApi::V1.staging_context().to_string()),
                    properties,
                    required_properties,
                    required_protocol,
                }));
                // Version 0 of the table is written before the table is registered.
                plan.materialization = LakehouseCreateMaterialization::BeforeCatalogLakeSource {
                    mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                    context: Some(Box::new(plan.table.execution.clone())),
                };
                return Ok(plan);
            }

            // Unify both Preview DDL `CREATE TABLE` and Preview CTAS managed Delta creates
            // onto `BeforeCatalogLakeSource` (`COLD2-10`, `PR2-XCRATE-07`) so version 0 is
            // committed with normalized Delta types and column-mapping metadata before
            // `POST /tables` registers the table.
            if ignore_if_exists && !is_write_precondition {
                match self.get_table(database, table).await {
                    Ok(_) => {
                        return self
                            .finalize_existing_create_plan(database, table, plan)
                            .await;
                    }
                    Err(CatalogError::NotFound(_, _)) => {}
                    Err(err) => return Err(err),
                }
            }
            let (table_id, location) = match self
                .create_managed_staging_table(&catalog_name, &schema_name, table)
                .await
            {
                Ok(pair) => pair,
                Err(CatalogError::AlreadyExists(obj, name)) => {
                    if !ignore_if_exists || is_write_precondition {
                        return Err(CatalogError::AlreadyExists(obj, name));
                    }
                    return self
                        .finalize_existing_create_plan(database, table, plan)
                        .await;
                }
                Err(err) => return Err(err),
            };
            let mut properties = request
                .options
                .properties
                .into_iter()
                .filter(|(key, _)| !is_unity_table_id_key(key))
                .collect::<Vec<_>>();
            properties.push((DELTA_UNITY_TABLE_ID_KEY.to_string(), table_id.clone()));
            plan.table.status.location = Some(location.clone());
            plan.table.status.display_properties = properties.clone();
            plan.table.execution.table_identity.table_id = Some(table_id.clone());
            plan.table.execution.table_identity.table_uri = Some(location);
            plan.staged = Some(Box::new(StagedTableCreate {
                staging_table_id: Some(table_id),
                staging_context: Some(DeltaCommitApi::Preview.staging_context().to_string()),
                properties,
                required_properties: BTreeMap::new(),
                required_protocol: None,
            }));
            plan.materialization = LakehouseCreateMaterialization::BeforeCatalogLakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
                context: Some(Box::new(plan.table.execution.clone())),
            };
            return Ok(plan);
        }
        Ok(plan)
    }

    pub(super) async fn prepare_delta_in_place_replace_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: DeltaInPlaceReplaceRequest,
    ) -> CatalogResult<Option<DeltaInPlaceReplacePlan>> {
        let DeltaInPlaceReplaceRequest {
            catalog_table,
            options: definition,
            existing,
        } = request;

        if !definition.mode.is_replace() {
            return Ok(None);
        }
        if !definition.format.eq_ignore_ascii_case("delta") {
            return Err(CatalogError::NotSupported(
                "Unity Catalog supports REPLACE for Delta tables only".to_string(),
            ));
        }
        self.create_table_metadata_requirement(&definition)?;
        validate_unity_delta_schema(
            &definition.columns,
            &definition.partition_by,
            definition.is_write_precondition,
        )?;

        let (existing_status, existing_execution, initial_credentials) = match existing {
            Some(ExistingDeltaReplaceTarget { status, execution }) => {
                ensure_table_access(&status)?;
                (
                    *status,
                    *execution,
                    TableStorageCredentialsUpdate::NotLoaded,
                )
            }
            None => {
                let status = match self.get_table(database, table).await {
                    Ok(status) => status,
                    Err(CatalogError::NotFound(_, _))
                        if !definition.mode.replace_requires_existing() =>
                    {
                        return Ok(None);
                    }
                    Err(e) => return Err(e),
                };
                ensure_table_access(&status)?;
                let resolved = self
                    .resolve_lakehouse_table(
                        database,
                        table,
                        &status,
                        ResolveLakehouseTableRequest {
                            catalog_table,
                            operation: LakehouseOperation::Write,
                            requested_format: Some(LakehouseFormat::Delta),
                            options: vec![],
                        },
                    )
                    .await?;
                (status, resolved.execution, resolved.initial_credentials)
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
        } = &existing_status.kind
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
        let existing_location = self.normalize_location(existing_location);

        if !*existing_is_external && definition.is_external {
            return Err(CatalogError::NotSupported(format!(
                "Unity Catalog does not support REPLACE with LOCATION on a managed Delta table: \
                 the table is at {existing_location}"
            )));
        }
        if *existing_is_external
            && definition.is_external
            && let Some(requested) = &definition.location
        {
            let normalized_requested = self.normalize_location(requested.clone());
            if !same_storage_location(&normalized_requested, &existing_location) {
                return Err(CatalogError::NotSupported(format!(
                    "Unity Catalog does not support REPLACE with a different table location: \
                     the table is at {existing_location}"
                )));
            }
        }

        // Only treat the table as catalog-managed here when the catalog confirmed
        // `DeltaCatalogManaged::Yes` (never treat `Undetermined` as catalog-managed;
        // `sail-delta-lake` still validates coordination properties against `_delta_log`).
        let is_catalog_managed = existing_execution.commit == CommitAuthority::DeltaRatifiedCommit
            && existing_execution
                .delta
                .as_ref()
                .is_some_and(|state| state.catalog_managed == DeltaCatalogManaged::Yes);

        let has_coordinated_table_id = existing_execution.commit
            == CommitAuthority::DeltaRatifiedCommit
            && (is_catalog_managed
                || existing_properties
                    .iter()
                    .any(|(k, _)| is_unity_table_id_key(k)));
        validate_user_supplied_unity_delta_properties(
            &definition.properties,
            has_coordinated_table_id,
        )?;
        let validated_properties = if has_coordinated_table_id {
            let (catalog_name, _) = self.get_catalog_and_schema_name(database)?;
            match self.resolve_delta_commit_api(&catalog_name, None).await? {
                ResolvedDeltaCommitApi::V1 { .. } if is_catalog_managed => {
                    let (props, _) = validate_and_canonicalize_uc_v1_managed_properties(
                        definition.properties,
                        Some(existing_properties),
                    )?;
                    props
                }
                _ => validate_existing_locked_uc_contract_properties(
                    definition.properties,
                    existing_properties,
                )?,
            }
        } else {
            definition.properties
        };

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

        let mut execution = existing_execution.for_operation(LakehouseOperation::Write);
        execution.table_identity.table_uri = Some(existing_location.clone());

        Ok(Some(DeltaInPlaceReplacePlan {
            location: existing_location,
            execution,
            properties: validated_properties,
            existing_catalog_schema,
            initial_credentials,
        }))
    }

    pub(super) async fn create_managed_staging_table(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
    ) -> CatalogResult<(String, String)> {
        let request = r#gen::CreateStagingTable {
            name: table.to_string(),
            catalog_name: catalog_name.to_string(),
            schema_name: schema_name.to_string(),
        };
        let response = match self
            .send_legacy_with_auth_refresh(|client| {
                let request = request.clone();
                async move { client.create_staging_table(request).await }
            })
            .await?
        {
            Ok(response) => response.inner,
            Err(e) if is_already_exists_error(&e, "TABLE_ALREADY_EXISTS") => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Table,
                    quote_names_if_needed(&[catalog_name, schema_name, table]),
                ));
            }
            Err(e) => {
                return Err(request_error(
                    e.status(),
                    legacy_error_code(&e).as_deref(),
                    format!("Failed to create staging table: {e}"),
                ));
            }
        };
        let table_id = response.id.filter(|id| !id.is_empty()).ok_or_else(|| {
            CatalogError::External(
                "Unity Catalog staging table response is missing a table ID".to_string(),
            )
        })?;
        let location = response
            .staging_location
            .filter(|loc| !loc.is_empty())
            .ok_or_else(|| {
                CatalogError::External(
                    "Unity Catalog staging table response is missing a staging location"
                        .to_string(),
                )
            })?;
        Ok((table_id, self.normalize_location(location)))
    }

    /// Creates a staging table for a managed Delta table with the Delta REST API.
    ///
    /// Returns the staging table ID, location, caller properties with the table ID,
    /// server-required properties (enforced by `sail-delta-lake` after property
    /// canonicalization), required protocol, and initial storage credentials update.
    /// Returns `Ok(None)` if the table already exists.
    async fn create_delta_staging_table(
        &self,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        properties: Vec<(String, String)>,
        iceberg_compat_v2: bool,
    ) -> CatalogResult<Option<DeltaStagedTable>> {
        let request = delta_gen::DeltaCreateStagingTableRequest {
            name: table.to_string(),
        };
        let response = match self
            .send_delta_with_auth_refresh(|client| {
                let catalog_name = catalog_name.to_string();
                let schema_name = schema_name.to_string();
                let request = request.clone();
                async move {
                    client
                        .create_staging_table(catalog_name, schema_name, request)
                        .await
                }
            })
            .await?
        {
            Ok(response) => response.inner,
            Err(e) if is_delta_already_exists_error(&e) => return Ok(None),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                return Err(delta_not_found_error(&e, catalog_name, schema_name, None));
            }
            Err(e) => {
                return Err(request_error(
                    e.status(),
                    e.error_type(),
                    format!("Failed to create staging table: {e}"),
                ));
            }
        };
        let delta_gen::DeltaStagingTableResponse {
            table_id,
            location,
            required_protocol,
            required_properties,
            storage_credentials,
        } = response;
        if table_id.is_empty() {
            return Err(CatalogError::External(
                "Unity Catalog staging table response is missing a table ID".to_string(),
            ));
        }
        let location = self.normalize_location(location);
        let mut properties = properties
            .into_iter()
            .filter(|(key, _)| !is_unity_table_id_key(key))
            .collect::<Vec<_>>();
        // Collect non-null server-required properties (excluding Unity table ID keys)
        // verbatim for `sail-delta-lake`, which canonicalizes Delta property aliases and
        // enforces `TBLPROPERTIES` vs `OPTIONS` precedence before writing version 0.
        // Entries with `None` are writer-generated when the protocol needs the property.
        let mut required_properties: BTreeMap<String, String> = required_properties
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(key, required)| {
                (!is_unity_table_id_key(&key))
                    .then_some(required)
                    .flatten()
                    .map(|value| (key, value))
            })
            .collect();
        for (canonical_key, required) in UC_MANAGED_DELTA_REQUIRED_PROPERTIES {
            if canonical_key == "delta.enableDeletionVectors" && iceberg_compat_v2 {
                required_properties.retain(|k, _| !k.eq_ignore_ascii_case(canonical_key));
                continue;
            }
            required_properties.retain(|k, _| !k.eq_ignore_ascii_case(canonical_key));
            required_properties.insert(canonical_key.to_string(), required.to_string());
        }
        let initial_credentials = if !self.options.vended_credentials {
            TableStorageCredentialsUpdate::NotLoaded
        } else {
            match storage_credentials {
                None => TableStorageCredentialsUpdate::FetchOnDemand,
                Some(entries) if entries.is_empty() => TableStorageCredentialsUpdate::NoneIssued,
                Some(entries) => {
                    let creds_response = delta_gen::DeltaCredentialsResponse {
                        storage_credentials: Some(entries),
                    };
                    match select_storage_credentials(
                        creds_response,
                        &location,
                        StorageAccess::ReadWrite,
                    ) {
                        Ok(Some(credentials)) => TableStorageCredentialsUpdate::Provided(vec![
                            ScopedTableStorageCredentials::vended(location.clone(), credentials),
                        ]),
                        Ok(None) => TableStorageCredentialsUpdate::NoneIssued,
                        Err(CatalogError::CredentialUnavailable(reason)) => {
                            log::warn!(
                                "Unity Catalog staging-tables returned unusable inline storage \
                                 credentials for {location}: {reason}; falling back to ambient \
                                 credentials"
                            );
                            TableStorageCredentialsUpdate::NoneIssued
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        };
        properties.push((DELTA_UNITY_TABLE_ID_KEY.to_string(), table_id.clone()));
        let required_protocol = required_protocol.map(|protocol| DeltaProtocolInfo {
            min_reader_version: protocol.min_reader_version,
            min_writer_version: protocol.min_writer_version,
            reader_features: protocol.reader_features,
            writer_features: protocol.writer_features,
        });
        Ok(Some(DeltaStagedTable {
            table_id,
            location,
            properties,
            required_properties,
            required_protocol,
            initial_credentials,
        }))
    }

    /// Registers a catalog-staged managed Delta table after version 0 has been committed
    /// at its staging location (via Delta REST API `v1` or Preview `POST /tables`).
    pub(super) async fn register_staged_delta_table_impl(
        &self,
        database: &Namespace,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let (catalog_name, schema_name) = self.get_catalog_and_schema_name(database)?;
        let Some(staging_context) = request.staging_context.as_deref() else {
            return Err(CatalogError::Internal(
                "staged Delta table registration is missing Unity Catalog staging context"
                    .to_string(),
            ));
        };
        match DeltaCommitApi::from_staging_context(staging_context)? {
            DeltaCommitApi::V1 => {
                self.register_staged_delta_table_v1(
                    database,
                    &catalog_name,
                    &schema_name,
                    table,
                    request,
                )
                .await
            }
            DeltaCommitApi::Preview => {
                self.register_staged_delta_table_preview(
                    database,
                    &catalog_name,
                    &schema_name,
                    table,
                    request,
                )
                .await
            }
        }
    }

    async fn register_staged_delta_table_v1(
        &self,
        database: &Namespace,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let RegisterStagedDeltaTableRequest {
            catalog_table: _,
            location,
            staging_table_id,
            staging_context: _,
            create_commit,
            comment,
            if_not_exists,
        } = request;
        let wire_request =
            delta_create_table_request(table, location.clone(), comment.clone(), &create_commit)?;
        let result = self
            .send_delta_with_auth_refresh(|client| {
                let catalog_name = catalog_name.to_string();
                let schema_name = schema_name.to_string();
                let wire_request = wire_request.clone();
                async move {
                    client
                        .create_table(catalog_name, schema_name, wire_request)
                        .await
                }
            })
            .await?;
        let error = match result {
            Ok(response) => {
                return self.delta_load_table_to_table_status(
                    StagedTableTarget {
                        catalog_name,
                        schema_name,
                        table,
                        fallback_location: location,
                        fallback_comment: comment,
                    },
                    &create_commit,
                    response.inner.metadata,
                );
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
        if status.is_none_or(|s| s.is_server_error() || s == reqwest::StatusCode::REQUEST_TIMEOUT)
            && !staging_table_id.is_empty()
            && let Ok(Ok(response)) = self
                .send_delta_with_resends(|client| {
                    let catalog_name = catalog_name.to_string();
                    let schema_name = schema_name.to_string();
                    let table = table.to_string();
                    async move { client.load_table(catalog_name, schema_name, table).await }
                })
                .await
            && response
                .inner
                .metadata
                .table_uuid
                .eq_ignore_ascii_case(&staging_table_id)
        {
            return self.delta_load_table_to_table_status(
                StagedTableTarget {
                    catalog_name,
                    schema_name,
                    table,
                    fallback_location: location,
                    fallback_comment: comment,
                },
                &create_commit,
                response.inner.metadata,
            );
        }
        if is_delta_already_exists_error(&error) {
            if if_not_exists {
                return self.get_table(database, table).await;
            }
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                quote_names_if_needed(&[catalog_name, schema_name, table]),
            ));
        }
        if status == Some(reqwest::StatusCode::NOT_FOUND) {
            return Err(delta_not_found_error(
                &error,
                catalog_name,
                schema_name,
                Some(table),
            ));
        }
        Err(request_error(
            status,
            error.error_type(),
            format!("Failed to create table: {error}"),
        ))
    }

    async fn register_staged_delta_table_preview(
        &self,
        database: &Namespace,
        catalog_name: &str,
        schema_name: &str,
        table: &str,
        request: RegisterStagedDeltaTableRequest,
    ) -> CatalogResult<TableStatus> {
        let RegisterStagedDeltaTableRequest {
            catalog_table: _,
            location,
            staging_table_id,
            staging_context: _,
            create_commit,
            comment,
            if_not_exists,
        } = request;
        let columns = preview_table_columns(&create_commit.metadata)?;
        let mut props: BTreeMap<String, String> = create_commit
            .metadata
            .configuration
            .iter()
            .filter(|(key, _)| !is_delta_derived_property(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        // Legacy `POST /tables` has no dedicated `protocol` or `domain-metadata` wire
        // fields, so project the v0 protocol versions, table features, and domain metadata
        // into table properties so subsequent `/delta/v1` commits see the table's full
        // protocol if `/delta/v1` latches later.
        props.insert(
            "delta.minReaderVersion".to_string(),
            create_commit.protocol.min_reader_version.to_string(),
        );
        props.insert(
            "delta.minWriterVersion".to_string(),
            create_commit.protocol.min_writer_version.to_string(),
        );
        for feature in create_commit
            .protocol
            .reader_features
            .iter()
            .flatten()
            .chain(create_commit.protocol.writer_features.iter().flatten())
        {
            props.insert(format!("delta.feature.{feature}"), "supported".to_string());
        }
        if let Some(row_id_high_water_mark) = create_commit.row_id_high_water_mark {
            props.insert(
                "delta.rowTracking.rowIdHighWaterMark".to_string(),
                row_id_high_water_mark.to_string(),
            );
        }
        if let Some(clustering_columns) = &create_commit.clustering_columns {
            props.insert(
                "clusteringColumns".to_string(),
                serde_json::to_string(clustering_columns).map_err(|e| {
                    CatalogError::Internal(format!(
                        "Failed to serialize Delta clustering columns: {e}"
                    ))
                })?,
            );
        }
        let comment = create_commit.metadata.description.clone().or(comment);
        let wire_request = r#gen::CreateTable {
            name: table.to_string(),
            catalog_name: catalog_name.to_string(),
            schema_name: schema_name.to_string(),
            table_type: Box::new(r#gen::TableType::Managed),
            data_source_format: Some(Box::new(r#gen::DataSourceFormat::Delta)),
            columns,
            storage_location: Some(location),
            comment,
            properties: (!props.is_empty())
                .then(|| Box::new(r#gen::SecurablePropertiesMap(props.into_iter().collect()))),
            view_definition: None,
            view_dependencies: None,
        };

        let result = self
            .send_legacy_with_auth_refresh(|client| {
                let wire_request = wire_request.clone();
                async move { client.create_table(wire_request).await }
            })
            .await?;
        let error = match result {
            Ok(response) => {
                return self.table_info_to_table_status(
                    response.inner,
                    catalog_name,
                    schema_name,
                    true,
                );
            }
            // The table is created if the status code indicates success,
            // even if the response body cannot be deserialized.
            Err(e) if e.status().is_some_and(|status| status.is_success()) => {
                return self.get_table(database, table).await;
            }
            Err(e) => e,
        };
        let status = error.status();
        // Mirror V1: on network/timeout/5xx, verify whether the table was finalized with our
        // staging table ID before surfacing the error.
        if status.is_none_or(|s| s.is_server_error() || s == reqwest::StatusCode::REQUEST_TIMEOUT)
            && !staging_table_id.is_empty()
            && let Ok(table_status) = self.get_table(database, table).await
            && table_status
                .catalog_metadata_value("table_id")
                .is_some_and(|id| id.eq_ignore_ascii_case(&staging_table_id))
        {
            return Ok(table_status);
        }
        if is_already_exists_error(&error, "TABLE_ALREADY_EXISTS") {
            if if_not_exists {
                return self.get_table(database, table).await;
            }
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                quote_names_if_needed(&[catalog_name, schema_name, table]),
            ));
        }
        Err(request_error(
            status,
            legacy_error_code(&error).as_deref(),
            format!("Failed to create table: {error}"),
        ))
    }

    fn delta_load_table_to_table_status(
        &self,
        target: StagedTableTarget<'_>,
        create_commit: &DeltaCreatedVersion,
        metadata: delta_gen::DeltaLoadTableMetadata,
    ) -> CatalogResult<TableStatus> {
        let StagedTableTarget {
            catalog_name,
            schema_name,
            table,
            fallback_location,
            fallback_comment,
        } = target;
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
        let schema = DeltaStructSchema::parse(&create_commit.metadata.schema_string)?;
        let column_infos = schema.to_column_infos(&partition_columns, true)?;
        let columns = column_infos
            .into_iter()
            .map(|col| {
                let resolved = unity_type_to_data_type_with_metadata(
                    col.type_name.map(|t| *t),
                    col.type_json,
                    col.type_text,
                    col.type_precision,
                    col.type_scale,
                    col.type_interval_type,
                )?;
                let metadata: BTreeMap<String, String> = resolved.metadata.into_iter().collect();
                let features = ColumnFeatures::from_metadata_map(&metadata);
                let comment = col.comment.or_else(|| features.comment());
                let default = features.current_default();
                let generated_always_as = features.generation_expression();
                let identity = features.identity();
                Ok(TableColumnStatus {
                    metadata,
                    name: col.name.unwrap_or_default(),
                    data_type: resolved.data_type,
                    nullable: col.nullable.unwrap_or(true),
                    comment,
                    default,
                    generated_always_as,
                    identity,
                    is_partition: col.partition_index.is_some(),
                    is_bucket: false,
                    is_cluster: false,
                })
            })
            .collect::<CatalogResult<Vec<_>>>()?;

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

        let mut catalog_metadata = vec![
            ("table_id".to_string(), table_uuid),
            (
                "table_type".to_string(),
                table_type.unwrap_or_else(|| "MANAGED".to_string()),
            ),
        ];
        if let Some(created_time) = created_time {
            catalog_metadata.push(("created_at".to_string(), created_time.to_string()));
        }
        if let Some(updated_time) = updated_time {
            catalog_metadata.push(("updated_at".to_string(), updated_time.to_string()));
        }

        let comment = comment
            .filter(|c| !c.is_empty())
            .or_else(|| {
                create_commit
                    .metadata
                    .description
                    .clone()
                    .filter(|c| !c.is_empty())
            })
            .or_else(|| fallback_comment.filter(|c| !c.is_empty()));
        let location = self.normalize_location(location.unwrap_or(fallback_location));
        Ok(TableStatus {
            catalog: Some(self.name.clone()),
            database: vec![catalog_name.to_string(), schema_name.to_string()],
            name: table.to_string(),
            kind: TableKind::Table {
                columns,
                comment,
                constraints: vec![],
                location: Some(location),
                format: "delta".to_string(),
                partition_by: identity_partition_fields(&partition_columns),
                sort_by: vec![],
                bucket_by: None,
                properties: properties.into_iter().collect(),
                is_external: false,
            },
            catalog_metadata,
        })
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
    Ok(delta_gen::DeltaCreateTableRequest {
        columns: Box::new(delta_schema_wire_json(metadata)?),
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

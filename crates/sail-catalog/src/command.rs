// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use sail_cache::scope::{ListingCacheInvalidation, ListingCacheScope};
use sail_common_datafusion::array::serde::ArrowSerializer;
use sail_common_datafusion::catalog::delta::DeltaCreatedVersion;
use sail_common_datafusion::catalog::display::{
    PropertyRedaction, PropertyRedactor, TableListing, is_user_table_property,
};
use sail_common_datafusion::catalog::managed::{
    PREVIOUS_METADATA_LOCATION_KEY, is_metadata_location_key,
};
use sail_common_datafusion::catalog::{
    FunctionStatus, LakehouseExecutionContext, LakehouseOperation, PartitionTransform,
    TableAccessCleanupGuard, TableKind,
};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, OptionLayer, SourceInfo, is_lakehouse_format,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    CloneMetrics, DeltaCreateOptions, LakeSourceCreateTableColumn, LakeSourceCreateTableInfo,
    LakeSourceCreateTableResult, LakeSourceMetadata, LakeSourcePostCommit, TableMetadataRequest,
};
use sail_common_datafusion::session::plan::PlanService;
use sail_object_store::VendedObjectStores;
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    DeltaInPlaceReplaceRequest, LakehouseCapability, LakehouseCreateMaterialization,
    LakehouseCreatePlan, LakehouseCreateRequest, PublishIcebergTableMode,
    PublishIcebergTableRequest, RegisterStagedDeltaTableRequest, TableStorageCredentialsUpdate,
};
use crate::manager::CatalogManager;
use crate::manager::case::{
    ObjectLookupKind, find_case_insensitive_object_in_provider, is_not_found_or_remote_404,
    resolve_existing_database_namespace_in_provider,
};
use crate::manager::tracker::{CatalogFunctionId, CatalogLogicalPlanId};
use crate::provider::{
    AlterDatabaseOptions, AlterTableOptions, CreateDatabaseOptions, CreateTableColumnOptions,
    CreateTableMode, CreateTableOptions, CreateTemporaryViewOptions, CreateViewOptions,
    DropDatabaseOptions, DropTableOptions, DropTemporaryViewOptions, DropViewOptions,
    StagedTableCreate,
};
use crate::storage_credentials::{
    begin_table_access_and_install_credentials, evict_database_storage_credentials_from_stores,
    evict_table_storage_credentials_from_stores, install_create_plan_storage_credentials,
    install_execution_storage_credentials, install_replacement_storage_credentials,
    install_table_storage_credentials, prepare_database_storage_credentials_eviction,
    prepare_resolved_table_storage_credentials_eviction,
    prepare_table_storage_credentials_eviction,
};
use crate::utils::{quote_name_if_needed, quote_names_if_needed, quote_namespace_if_needed};

fn clone_result_schema() -> CatalogResult<SchemaRef> {
    // Declare every metric nullable even when all six values are populated.
    let metrics = ArrowSerializer::default().schema::<CloneMetrics>()?;
    let fields = metrics
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect::<Vec<_>>();
    Ok(Schema::new(fields).into())
}

#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Hash, Serialize, Deserialize)]
pub enum CloneTarget {
    Path(String),
    Table {
        name: Vec<String>,
        default_location: String,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Hash, Serialize, Deserialize)]
pub enum ConvertTarget {
    Path(String),
    Table(Vec<String>),
}

#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Hash, Serialize, Deserialize)]
pub enum CatalogCommand {
    CurrentCatalog,
    SetCurrentCatalog {
        catalog: String,
    },
    ListCatalogs {
        pattern: Option<String>,
    },
    CurrentDatabase,
    SetCurrentDatabase {
        database: Vec<String>,
    },
    SetCurrentNamespace {
        name: Vec<String>,
    },
    CreateDatabase {
        database: Vec<String>,
        options: CreateDatabaseOptions,
    },
    DatabaseExists {
        database: Vec<String>,
    },
    GetDatabase {
        database: Vec<String>,
    },
    ListDatabases {
        qualifier: Vec<String>,
        pattern: Option<String>,
    },
    DropDatabase {
        database: Vec<String>,
        options: DropDatabaseOptions,
    },
    AlterDatabase {
        database: Vec<String>,
        options: AlterDatabaseOptions,
    },
    CreateTable {
        table: Vec<String>,
        options: CreateTableOptions,
    },
    CloneTable {
        target: CloneTarget,
        source: Vec<String>,
        version_as_of: Option<i64>,
        timestamp_as_of: Option<String>,
        properties: Vec<(String, String)>,
        location: Option<String>,
        mode: sail_common::spec::CreateTableMode,
        is_external: bool,
    },
    ConvertToDelta {
        target: ConvertTarget,
        collect_stats: bool,
        partition_by: Vec<CreateTableColumnOptions>,
    },
    TableExists {
        table: Vec<String>,
    },
    GetTable {
        table: Vec<String>,
    },
    ShowTables {
        database: Vec<String>,
        pattern: Option<String>,
    },
    ShowTableExtended {
        database: Vec<String>,
        pattern: String,
        #[serde(default)]
        redaction: PropertyRedaction,
    },
    ShowFunctions {
        database: Vec<String>,
        pattern: Option<String>,
        system_functions: Vec<FunctionStatus>,
        show_user_functions: bool,
        show_system_functions: bool,
    },
    ListTables {
        database: Vec<String>,
        pattern: Option<String>,
    },
    ListViews {
        database: Vec<String>,
        pattern: Option<String>,
    },
    DropTable {
        table: Vec<String>,
        options: DropTableOptions,
        #[serde(default)]
        case_sensitive: bool,
    },
    RenameTable {
        table: Vec<String>,
        destination: Vec<String>,
        if_exists: bool,
    },
    AlterTable {
        table: Vec<String>,
        if_exists: bool,
        options: AlterTableOptions,
    },
    ListColumns {
        table: Vec<String>,
    },
    FunctionExists {
        function: Vec<String>,
        system_functions: Vec<FunctionStatus>,
    },
    GetFunction {
        function: Vec<String>,
        system_functions: Vec<FunctionStatus>,
    },
    ListFunctions {
        database: Vec<String>,
        pattern: Option<String>,
        system_functions: Vec<FunctionStatus>,
    },
    DescribeFunction {
        function: Vec<String>,
        extended: bool,
        system_functions: Vec<FunctionStatus>,
    },
    DropFunction {
        function: Vec<String>,
        if_exists: bool,
        is_temporary: bool,
    },
    RegisterFunction {
        udf: CatalogFunctionId,
    },
    RegisterTableFunction {
        name: String,
        // We have to be explicit about the UDTF types we support.
        // We cannot use `Arc<dyn TableFunctionImpl>` because it does not implement `Eq` and `Hash`.
        udtf: CatalogTableFunction,
    },
    DropTemporaryView {
        view: String,
        is_global: bool,
        options: DropTemporaryViewOptions,
    },
    DropView {
        view: Vec<String>,
        options: DropViewOptions,
    },
    RenameView {
        view: Vec<String>,
        destination: Vec<String>,
        if_exists: bool,
        case_sensitive: bool,
    },
    CreateTemporaryView {
        view: String,
        is_global: bool,
        options: CreateTemporaryViewOptions<CatalogLogicalPlanId>,
    },
    CreateView {
        view: Vec<String>,
        options: CreateViewOptions,
    },
    DescribeTable {
        table: Vec<String>,
        extended: bool,
        #[serde(default)]
        redaction: PropertyRedaction,
    },
    ShowCreateTable {
        table: Vec<String>,
        as_serde: bool,
        #[serde(default)]
        case_sensitive: bool,
        #[serde(default)]
        redaction: PropertyRedaction,
    },
    TruncateTable {
        table: Vec<String>,
        partition: Vec<(String, Option<String>)>,
        #[serde(default)]
        case_sensitive: bool,
    },
    DescribeDatabase {
        database: Vec<String>,
        extended: bool,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CatalogTableFunction {
    // We do not support any kind of table functions yet.
    // PySpark UDTF is registered as a scalar UDF.
}

impl CatalogCommand {
    pub fn name(&self) -> &str {
        match self {
            CatalogCommand::CurrentCatalog => "CurrentCatalog",
            CatalogCommand::SetCurrentCatalog { .. } => "SetCurrentCatalog",
            CatalogCommand::ListCatalogs { .. } => "ListCatalogs",
            CatalogCommand::CurrentDatabase => "CurrentDatabase",
            CatalogCommand::SetCurrentDatabase { .. } => "SetCurrentDatabase",
            CatalogCommand::SetCurrentNamespace { .. } => "SetCurrentNamespace",
            CatalogCommand::CreateDatabase { .. } => "CreateDatabase",
            CatalogCommand::DatabaseExists { .. } => "DatabaseExists",
            CatalogCommand::GetDatabase { .. } => "GetDatabase",
            CatalogCommand::ListDatabases { .. } => "ListDatabases",
            CatalogCommand::DropDatabase { .. } => "DropDatabase",
            CatalogCommand::AlterDatabase { .. } => "AlterDatabase",
            CatalogCommand::CreateTable { .. } => "CreateTable",
            CatalogCommand::CloneTable { .. } => "CloneTable",
            CatalogCommand::ConvertToDelta { .. } => "ConvertToDelta",
            CatalogCommand::TableExists { .. } => "TableExists",
            CatalogCommand::GetTable { .. } => "GetTable",
            CatalogCommand::ShowTables { .. } => "ShowTables",
            CatalogCommand::ShowTableExtended { .. } => "ShowTableExtended",
            CatalogCommand::ShowFunctions { .. } => "ShowFunctions",
            CatalogCommand::ListTables { .. } => "ListTables",
            CatalogCommand::ListViews { .. } => "ListViews",
            CatalogCommand::DropTable { .. } => "DropTable",
            CatalogCommand::AlterTable { .. } => "AlterTable",
            CatalogCommand::RenameTable { .. } => "RenameTable",
            CatalogCommand::ListColumns { .. } => "ListColumns",
            CatalogCommand::FunctionExists { .. } => "FunctionExists",
            CatalogCommand::GetFunction { .. } => "GetFunction",
            CatalogCommand::ListFunctions { .. } => "ListFunctions",
            CatalogCommand::DescribeFunction { .. } => "DescribeFunction",
            CatalogCommand::RegisterFunction { .. } => "RegisterFunction",
            CatalogCommand::RegisterTableFunction { .. } => "RegisterTableFunction",
            CatalogCommand::DropFunction { .. } => "DropFunction",
            CatalogCommand::DropTemporaryView { .. } => "DropTemporaryView",
            CatalogCommand::DropView { .. } => "DropView",
            CatalogCommand::RenameView { .. } => "RenameView",
            CatalogCommand::CreateTemporaryView { .. } => "CreateTemporaryView",
            CatalogCommand::CreateView { .. } => "CreateView",
            CatalogCommand::DescribeTable { .. } => "DescribeTable",
            CatalogCommand::ShowCreateTable { .. } => "ShowCreateTable",
            CatalogCommand::TruncateTable { .. } => "TruncateTable",
            CatalogCommand::DescribeDatabase { .. } => "DescribeDatabase",
        }
    }

    pub fn schema<C: SessionExtensionAccessor>(&self, ctx: &C) -> CatalogResult<SchemaRef> {
        let service = ctx.extension::<PlanService>()?;
        let display = service.catalog_display();
        let schema = match self {
            CatalogCommand::ListCatalogs { .. } => display.catalogs().schema()?,
            CatalogCommand::GetDatabase { .. } | CatalogCommand::ListDatabases { .. } => {
                display.databases().schema()?
            }
            CatalogCommand::GetTable { .. }
            | CatalogCommand::ListTables { .. }
            | CatalogCommand::ListViews { .. } => display.tables().schema()?,
            CatalogCommand::ShowTables { .. } => {
                ArrowSerializer::default().schema::<ShowTablesRow>()?
            }
            CatalogCommand::ShowTableExtended { .. } => {
                ArrowSerializer::default().schema::<ShowTableExtendedRow>()?
            }
            CatalogCommand::ShowFunctions { .. } => {
                ArrowSerializer::default().schema::<ShowFunctionsRow>()?
            }
            CatalogCommand::ListColumns { .. } => display.table_columns().schema()?,
            CatalogCommand::GetFunction { .. } | CatalogCommand::ListFunctions { .. } => {
                display.functions().schema()?
            }
            CatalogCommand::DescribeFunction { .. } => {
                ArrowSerializer::default().schema::<DescribeFunctionRow>()?
            }
            CatalogCommand::SetCurrentCatalog { .. }
            | CatalogCommand::SetCurrentDatabase { .. }
            | CatalogCommand::SetCurrentNamespace { .. }
            | CatalogCommand::RegisterFunction { .. }
            | CatalogCommand::RegisterTableFunction { .. }
            | CatalogCommand::ConvertToDelta { .. } => display.empty().schema()?,
            CatalogCommand::CurrentCatalog | CatalogCommand::CurrentDatabase => {
                display.strings().schema()?
            }
            CatalogCommand::DescribeTable { .. } => {
                ArrowSerializer::default().schema::<DescribeTableRow>()?
            }
            CatalogCommand::ShowCreateTable { .. } => {
                ArrowSerializer::default().schema::<ShowCreateTableRow>()?
            }
            CatalogCommand::DescribeDatabase { .. } => {
                ArrowSerializer::default().schema::<DescribeDatabaseRow>()?
            }
            CatalogCommand::CloneTable { .. } => clone_result_schema()?,
            CatalogCommand::DatabaseExists { .. }
            | CatalogCommand::TableExists { .. }
            | CatalogCommand::FunctionExists { .. }
            | CatalogCommand::CreateDatabase { .. }
            | CatalogCommand::CreateTable { .. }
            | CatalogCommand::CreateTemporaryView { .. }
            | CatalogCommand::CreateView { .. }
            | CatalogCommand::DropDatabase { .. }
            | CatalogCommand::AlterDatabase { .. }
            | CatalogCommand::DropTable { .. }
            | CatalogCommand::AlterTable { .. }
            | CatalogCommand::RenameTable { .. }
            | CatalogCommand::DropFunction { .. }
            | CatalogCommand::DropTemporaryView { .. }
            | CatalogCommand::DropView { .. }
            | CatalogCommand::RenameView { .. }
            | CatalogCommand::TruncateTable { .. } => display.bools().schema()?,
        };
        Ok(schema)
    }

    pub async fn execute(
        self,
        ctx: &TaskContext,
        manager: &CatalogManager,
    ) -> CatalogResult<RecordBatch> {
        // TODO: make sure we return the same schema as Spark for each command
        let service = ctx.extension::<PlanService>()?;
        let display = service.catalog_display();
        let batch = match self {
            CatalogCommand::CurrentCatalog => {
                let value = manager.default_catalog()?;
                display.strings().to_record_batch(vec![value.to_string()])?
            }
            CatalogCommand::SetCurrentCatalog { catalog } => {
                manager.set_default_catalog(catalog)?;
                display.empty().to_record_batch(vec![])?
            }
            CatalogCommand::ListCatalogs { pattern } => {
                let rows = manager
                    .list_catalogs(pattern.as_deref())?
                    .into_iter()
                    .map(|x| x.to_string())
                    .collect::<Vec<_>>();
                display.catalogs().to_record_batch(rows)?
            }
            CatalogCommand::CurrentDatabase => {
                let value = manager.default_database()?;
                let value = quote_namespace_if_needed(&value);
                display.strings().to_record_batch(vec![value])?
            }
            CatalogCommand::SetCurrentDatabase { database } => {
                manager.set_default_database(database).await?;
                display.empty().to_record_batch(vec![])?
            }
            CatalogCommand::SetCurrentNamespace { name } => {
                manager.set_current_namespace(name).await?;
                display.empty().to_record_batch(vec![])?
            }
            CatalogCommand::CreateDatabase { database, options } => {
                manager.create_database(&database, options).await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::DatabaseExists { database } => {
                let value = match manager.get_database(&database).await {
                    Ok(_) => true,
                    Err(CatalogError::NotFound(_, _)) => false,
                    Err(e) => return Err(e),
                };
                display.bools().to_record_batch(vec![value])?
            }
            CatalogCommand::GetDatabase { database } => {
                let rows = match manager.get_database(&database).await {
                    Ok(x) => vec![x],
                    Err(CatalogError::NotFound(_, _)) => vec![],
                    Err(e) => return Err(e),
                };
                display.databases().to_record_batch(rows)?
            }
            CatalogCommand::ListDatabases { qualifier, pattern } => {
                let rows = match manager.list_databases(&qualifier, pattern.as_deref()).await {
                    Ok(rows) => rows,
                    Err(CatalogError::NotFound(_, _)) => vec![],
                    Err(e) => return Err(e),
                };
                display.databases().to_record_batch(rows)?
            }
            CatalogCommand::DropDatabase { database, options } => {
                // Gate pre-drop lookups on both `cascade` and an active listing cache so default
                // (`file_listing_cache = none`) sessions and non-cascade drops make zero extra
                // catalog RPCs. Run the drop, listing-cache guard, and vended-credential eviction
                // together in a completion-preserving task whenever either is active so caller
                // cancellation cannot drop the guard or skip eviction before a detached remote
                // deletion finishes.
                let resolved = manager.resolve_database_with_provider(&database)?;
                let catalog = resolved.catalog;
                let provider = resolved.provider;
                let ns = resolved.database;
                let resolve_ci = manager.should_resolve_case_insensitively(provider.as_ref());
                let cache_scope = options
                    .cascade
                    .then(|| ListingCacheScope::resolve(ctx))
                    .flatten();
                let cred_eviction =
                    prepare_database_storage_credentials_eviction(ctx, manager, &database);
                let vended_stores = cred_eviction
                    .as_ref()
                    .and_then(|_| ctx.extension::<VendedObjectStores>().ok());
                let spawn_task = cache_scope.is_some() || vended_stores.is_some();
                let drop_db = async move {
                    let exact_options = DropDatabaseOptions {
                        if_exists: if resolve_ci { false } else { options.if_exists },
                        cascade: options.cascade,
                    };
                    let _cache_guard = if let Some(cache_scope) = &cache_scope {
                        let (db_result, tables_result) =
                            tokio::join!(provider.get_database(&ns), provider.list_tables(&ns));
                        let mut locations = Vec::new();
                        if let Ok(db) = db_result
                            && let Some(loc) = db.location
                        {
                            locations.push(loc);
                        }
                        if let Ok(tables) = tables_result {
                            for status in tables {
                                if let TableKind::Table {
                                    location: Some(loc),
                                    ..
                                } = status.kind
                                {
                                    locations.push(loc);
                                }
                            }
                        }
                        Some(cache_scope.guard_locations(&locations))
                    } else {
                        None
                    };
                    let mut dropped_ns = ns.clone();
                    let result = match provider.drop_database(&ns, exact_options).await {
                        Ok(()) => Ok(()),
                        Err(err) if resolve_ci && is_not_found_or_remote_404(&err) => {
                            match resolve_existing_database_namespace_in_provider(
                                &provider, &ns, true,
                            )
                            .await?
                            {
                                Some(resolved_ns) if resolved_ns != ns => {
                                    dropped_ns = resolved_ns.clone();
                                    let _resolved_guard = if let Some(cache_scope) = &cache_scope {
                                        let (db_result, tables_result) = tokio::join!(
                                            provider.get_database(&resolved_ns),
                                            provider.list_tables(&resolved_ns)
                                        );
                                        let mut locations = Vec::new();
                                        if let Ok(db) = db_result
                                            && let Some(loc) = db.location
                                        {
                                            locations.push(loc);
                                        }
                                        if let Ok(tables) = tables_result {
                                            for status in tables {
                                                if let TableKind::Table {
                                                    location: Some(loc),
                                                    ..
                                                } = status.kind
                                                {
                                                    locations.push(loc);
                                                }
                                            }
                                        }
                                        Some(cache_scope.guard_locations(&locations))
                                    } else {
                                        None
                                    };
                                    provider.drop_database(&resolved_ns, options).await
                                }
                                _ if options.if_exists => Ok(()),
                                _ => Err(err),
                            }
                        }
                        Err(e) => Err(e),
                    };
                    if matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_))) {
                        if let Some(evict) = cred_eviction {
                            evict.evict();
                        }
                        if dropped_ns != ns
                            && let Some(stores) = &vended_stores
                        {
                            evict_database_storage_credentials_from_stores(
                                stores.as_ref(),
                                &catalog,
                                &dropped_ns,
                                provider.as_ref(),
                            );
                        }
                    }
                    result
                };
                if spawn_task {
                    tokio::spawn(drop_db).await.map_err(|e| {
                        CatalogError::External(format!("DROP DATABASE task failed: {e}"))
                    })??;
                } else {
                    drop_db.await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::AlterDatabase { database, options } => {
                manager.alter_database(&database, options).await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::CreateTable { table, mut options } => {
                let delta_create_or_replace = is_delta_ddl_create_or_replace(&options);
                if delta_create_or_replace && manager.delta_table_path(&table).await?.is_some() {
                    // A path has no catalog entry to replace. Create or verify the log only.
                    let info = lake_source_create_table_info(&options, false, None, None)?;
                    let metadata =
                        materialize_lake_source_create_metadata(ctx, "delta", info).await?;
                    if let Some(post_commit) = metadata.post_commit {
                        post_commit.await;
                    }
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }
                if options.format.eq_ignore_ascii_case("delta")
                    && options.mode.is_replace()
                    && manager.has_lakehouse_capability(
                        &table,
                        crate::lakehouse::LakehouseCapability::DeltaRatifiedCommits,
                    )?
                    && let Some(plan) = manager
                        .prepare_delta_in_place_replace(
                            &table,
                            DeltaInPlaceReplaceRequest {
                                catalog_table: table.clone(),
                                options: options.clone(),
                                existing: None,
                            },
                        )
                        .await?
                {
                    install_execution_storage_credentials(
                        ctx,
                        &table,
                        Some(&plan.location),
                        &plan.execution,
                        None,
                        plan.initial_credentials,
                    )
                    .await?;
                    let info = LakeSourceCreateTableInfo {
                        path: plan.location,
                        columns: options
                            .columns
                            .iter()
                            .map(LakeSourceCreateTableColumn::from)
                            .collect(),
                        comment: options.comment,
                        partition_by: options.partition_by,
                        cluster_by: options.cluster_by,
                        properties: options.properties,
                        replace: true,
                        lakehouse_table: Some(plan.execution),
                        delta_create: Some(DeltaCreateOptions {
                            existing_catalog_schema: plan.existing_catalog_schema,
                            ..Default::default()
                        }),
                    };
                    materialize_lake_source_create_metadata(ctx, "delta", info).await?;
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }
                if options.format.eq_ignore_ascii_case("delta")
                    && options.mode.is_replace()
                    && !manager.has_lakehouse_capability(
                        &table,
                        crate::lakehouse::LakehouseCapability::DeltaRatifiedCommits,
                    )?
                {
                    let mut stage_options = options.clone();
                    if !stage_options.is_external
                        && let Ok(existing_table) = manager.get_catalog_table_or_view(&table).await
                        && let TableKind::Table {
                            location: Some(existing_location),
                            ..
                        } = &existing_table.kind
                    {
                        stage_options.location = Some(existing_location.clone());
                    }
                    let Some(mut staged) = manager
                        .stage_table_replacement(&table, stage_options)
                        .await?
                    else {
                        return Err(CatalogError::UnsupportedCapability(
                            "atomic Delta table replacement".to_string(),
                        ));
                    };
                    let cleanup =
                        install_replacement_storage_credentials(ctx, &table, &mut staged).await?;
                    let mut cleanup_guard = TableAccessCleanupGuard::new(cleanup);
                    if !options.is_external
                        && !staged.replacement.existing
                        && manager.has_lakehouse_capability(
                            &table,
                            LakehouseCapability::RequireEmptyManagedLocation,
                        )?
                        && managed_location_is_occupied(ctx, &staged.replacement.location).await?
                    {
                        cleanup_guard.run_now();
                        let table_name = table.last().map(String::as_str).unwrap_or_default();
                        return Err(CatalogError::InvalidArgument(format!(
                            "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{table_name}` at non-empty location '{}'.",
                            staged.replacement.location
                        )));
                    }
                    let replace_result =
                        execute_empty_table_replacement(ctx, "delta", staged.replacement).await;
                    cleanup_guard.run_now();
                    replace_result?;
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }
                if options.format.eq_ignore_ascii_case("iceberg") && options.mode.is_replace() {
                    if options
                        .columns
                        .iter()
                        .any(|column| column.generated_always_as.is_some())
                    {
                        return Err(CatalogError::NotSupported(
                            "generated columns in Iceberg CREATE OR REPLACE TABLE".into(),
                        ));
                    }
                    if options
                        .columns
                        .iter()
                        .any(|column| column.identity.is_some())
                    {
                        return Err(CatalogError::NotSupported(
                            "identity columns in Iceberg CREATE OR REPLACE TABLE".into(),
                        ));
                    }
                    let mut stage_options = options.clone();
                    let mut managed_existing_location = None;
                    if !stage_options.is_external {
                        let existing_table = manager.get_catalog_table_or_view(&table).await.ok();
                        if let Some(status) = existing_table.as_ref()
                            && matches!(status.kind, TableKind::View { .. })
                        {
                            return Err(CatalogError::AlreadyExists(
                                CatalogObject::View,
                                status.name.clone(),
                            ));
                        }
                        let is_rest = manager
                            .plan_lakehouse_create(
                                &table,
                                LakehouseCreateRequest {
                                    catalog_table: table.clone(),
                                    options: CreateTableOptions {
                                        is_write_precondition: true,
                                        ..stage_options.clone()
                                    },
                                },
                            )
                            .await
                            .is_ok_and(|plan| {
                                matches!(
                                    plan.table.execution.commit,
                                    sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                                )
                            });
                        if is_rest {
                            stage_options.location = None;
                        } else if let Some(TableKind::Table {
                            location: Some(existing_location),
                            is_external,
                            ..
                        }) = existing_table.as_ref().map(|status| &status.kind)
                        {
                            stage_options.location = Some(existing_location.clone());
                            if !is_external {
                                managed_existing_location = Some(existing_location.clone());
                            }
                        }
                    }
                    if let Some(mut staged) = manager
                        .stage_table_replacement(&table, stage_options)
                        .await?
                        && !matches!(
                            staged.replacement.authority,
                            sail_common_datafusion::catalog::ReplacementAuthority::Path { .. }
                        )
                    {
                        let cleanup =
                            install_replacement_storage_credentials(ctx, &table, &mut staged)
                                .await?;
                        let mut cleanup_guard = TableAccessCleanupGuard::new(cleanup);
                        if !options.is_external
                            && !staged.replacement.existing
                            && manager.has_lakehouse_capability(
                                &table,
                                LakehouseCapability::RequireEmptyManagedLocation,
                            )?
                            && managed_location_is_occupied(ctx, &staged.replacement.location)
                                .await?
                        {
                            cleanup_guard.run_now();
                            let table_name = table.last().map(String::as_str).unwrap_or_default();
                            return Err(CatalogError::InvalidArgument(format!(
                                "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{table_name}` at non-empty location '{}'.",
                                staged.replacement.location
                            )));
                        }
                        let replace_result =
                            execute_empty_table_replacement(ctx, "iceberg", staged.replacement)
                                .await;
                        cleanup_guard.run_now();
                        replace_result?;
                        return Ok(display.bools().to_record_batch(vec![true])?);
                    }
                    if let Some(existing_location) = managed_existing_location {
                        options.location = Some(existing_location);
                    }
                }
                let existed_before = if options.mode.ignore_if_exists() || options.mode.is_replace()
                {
                    match manager.get_catalog_table_or_view(&table).await {
                        Ok(status) => {
                            if matches!(status.kind, TableKind::View { .. })
                                && !options.mode.ignore_if_exists()
                            {
                                return Err(CatalogError::AlreadyExists(
                                    CatalogObject::View,
                                    status.name,
                                ));
                            }
                            true
                        }
                        Err(CatalogError::NotFound(_, _)) => false,
                        Err(e) => return Err(e),
                    }
                } else {
                    false
                };
                let Some(PreparedTableCreate {
                    options,
                    create_plan,
                    created_metadata,
                    iceberg_publication,
                    post_commit,
                    mut cleanup_guard,
                }) = prepare_create_table_storage_metadata(
                    ctx,
                    manager,
                    &table,
                    options,
                    existed_before,
                )
                .await?
                else {
                    return Ok(display.bools().to_record_batch(vec![true])?);
                };
                if let Some((metadata_location, table_display)) = iceberg_publication
                    && manager.has_lakehouse_capability(
                        &table,
                        LakehouseCapability::IcebergTableDisplay,
                    )?
                {
                    manager
                        .publish_iceberg_table(
                            &table,
                            PublishIcebergTableRequest {
                                mode: PublishIcebergTableMode::Create {
                                    if_not_exists: options.mode.ignore_if_exists(),
                                },
                                metadata_location,
                                display: *table_display,
                            },
                        )
                        .await?;
                    if let Some(post_commit) = post_commit {
                        post_commit.await;
                    }
                    cleanup_guard.run_now();
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }
                let (status, initial_credentials) = if let Some(create_commit) = created_metadata {
                    let staging_table_id = create_plan
                        .staged
                        .as_ref()
                        .and_then(|staged| staged.staging_table_id.clone())
                        .ok_or_else(|| {
                            CatalogError::Internal(
                                "staged Delta table creation is missing a staging table ID"
                                    .to_string(),
                            )
                        })?;
                    let staging_context = create_plan
                        .staged
                        .as_ref()
                        .and_then(|staged| staged.staging_context.clone());
                    let location = options
                        .location
                        .clone()
                        .or_else(|| create_plan.table.status.location.clone())
                        .ok_or_else(|| {
                            CatalogError::External(
                                "staged Delta table creation is missing a staging location"
                                    .to_string(),
                            )
                        })?;
                    let registered = manager
                        .register_staged_delta_table(
                            &table,
                            RegisterStagedDeltaTableRequest {
                                catalog_table: table.clone(),
                                location,
                                staging_table_id,
                                staging_context,
                                create_commit,
                                comment: options.comment,
                                if_not_exists: options.mode.ignore_if_exists(),
                            },
                        )
                        .await;
                    (registered?, TableStorageCredentialsUpdate::NotLoaded)
                } else {
                    manager
                        .create_table_with_credentials(&table, options)
                        .await?
                };
                if let Some(post_commit) = post_commit {
                    post_commit.await;
                }
                cleanup_guard.run_now();
                let location = match &status.kind {
                    TableKind::Table { location, .. } => location.as_deref(),
                    _ => None,
                }
                .or(create_plan.table.status.location.as_deref());
                install_execution_storage_credentials(
                    ctx,
                    &table,
                    location,
                    &create_plan.table.execution,
                    None,
                    initial_credentials,
                )
                .await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::CloneTable {
                target,
                source,
                version_as_of,
                timestamp_as_of,
                properties,
                location,
                mode,
                is_external,
            } => {
                let metrics = super::clone::clone_table(
                    ctx,
                    manager,
                    target,
                    source,
                    sail_common_datafusion::lakesource::LakeSourceCloneOptions {
                        version_as_of,
                        timestamp_as_of,
                        properties,
                    },
                    location,
                    mode,
                    is_external,
                )
                .await?;
                ArrowSerializer::build_record_batch_with_schema(
                    metrics.as_slice(),
                    clone_result_schema()?,
                )?
            }
            CatalogCommand::ConvertToDelta {
                target,
                collect_stats,
                partition_by,
            } => {
                super::convert::convert_to_delta(ctx, manager, target, collect_stats, partition_by)
                    .await?;
                display.empty().to_record_batch(vec![])?
            }
            CatalogCommand::TableExists { table } => {
                let value = match manager.get_table_or_view(&table).await {
                    Ok(_) => true,
                    Err(CatalogError::NotFound(_, _)) => false,
                    Err(e) => return Err(e),
                };
                display.bools().to_record_batch(vec![value])?
            }
            CatalogCommand::GetTable { table } => {
                // We are supposed to return an error if the table or view does not exist.
                let mut row = manager.get_table_or_view(&table).await?;
                hydrate_lakehouse_table_metadata(
                    ctx,
                    manager,
                    &mut row,
                    TableMetadataRequest::Properties,
                    false,
                )
                .await?;
                display
                    .tables()
                    .to_record_batch(vec![TableListing::from_status(row, true)])?
            }
            CatalogCommand::ShowTables { database, pattern } => {
                let rows = manager
                    .list_tables_and_views(&database, pattern.as_deref())
                    .await?;
                let rows = rows
                    .into_iter()
                    .map(|row| ShowTablesRow {
                        database: quote_names_if_needed(&row.database),
                        table_name: row.name,
                        is_temporary: row.kind.is_temporary(),
                    })
                    .collect::<Vec<_>>();
                ArrowSerializer::default().build_record_batch(&rows)?
            }
            CatalogCommand::ShowTableExtended {
                database,
                pattern,
                redaction,
            } => {
                let redactor = redaction.compile()?;
                let rows = manager
                    .list_tables_and_views(&database, Some(pattern.as_str()))
                    .await?;
                let formatter = service.plan_formatter();
                let mut out = Vec::with_capacity(rows.len());
                for mut row in rows {
                    hydrate_lakehouse_table_metadata(
                        ctx,
                        manager,
                        &mut row,
                        TableMetadataRequest::Schema { extended: true },
                        true,
                    )
                    .await?;
                    out.push(ShowTableExtendedRow {
                        database: quote_names_if_needed(&row.database),
                        table_name: row.name.clone(),
                        is_temporary: row.kind.is_temporary(),
                        information: row.show_table_extended_information(formatter, &redactor)?,
                    });
                }
                ArrowSerializer::default().build_record_batch(&out)?
            }
            CatalogCommand::ShowFunctions {
                database,
                pattern,
                system_functions,
                show_user_functions,
                show_system_functions,
            } => {
                let rows = manager
                    .list_functions(
                        &database,
                        pattern.as_deref(),
                        &system_functions,
                        show_user_functions,
                        show_system_functions,
                    )
                    .await?
                    .into_iter()
                    .map(|status| ShowFunctionsRow {
                        function: status.name,
                    })
                    .collect::<Vec<_>>();
                ArrowSerializer::default().build_record_batch(&rows)?
            }
            CatalogCommand::ListTables { database, pattern } => {
                let rows = manager
                    .list_tables_and_views(&database, pattern.as_deref())
                    .await?;
                let mut tables = Vec::with_capacity(rows.len());
                for mut row in rows {
                    let resolved = match hydrate_lakehouse_table_metadata(
                        ctx,
                        manager,
                        &mut row,
                        TableMetadataRequest::Properties,
                        false,
                    )
                    .await
                    {
                        Ok(()) => true,
                        Err(CatalogError::NotFound(
                            CatalogObject::Table | CatalogObject::View,
                            _,
                        )) => continue,
                        Err(error) => {
                            log::warn!(
                                "Unable to resolve table {}. Returning partial listing: {error}",
                                row.name
                            );
                            false
                        }
                    };
                    tables.push(TableListing::from_status(row, resolved));
                }
                display.tables().to_record_batch(tables)?
            }
            CatalogCommand::ListViews { database, pattern } => {
                let rows = manager
                    .list_views_and_temporary_views(&database, pattern.as_deref())
                    .await?;
                display.tables().to_record_batch(
                    rows.into_iter()
                        .map(|row| TableListing::from_status(row, true))
                        .collect(),
                )?
            }
            CatalogCommand::DropTable {
                table,
                options,
                case_sensitive,
            } => {
                if manager.try_drop_temporary_view(&table, options.if_exists, case_sensitive)? {
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }
                let resolved = manager.resolve_object_with_provider(&table)?;
                let catalog = resolved.catalog;
                let provider = resolved.provider;
                let ns = resolved.database;
                let name = resolved.name;
                let resolve_ci =
                    !case_sensitive && manager.should_resolve_case_insensitively(provider.as_ref());
                // Gate remote pre-drop lookups on an active listing cache so default
                // (`file_listing_cache = none`) sessions make zero extra catalog RPCs.
                // Run the drop, listing-cache guard, and vended-credential eviction in a
                // completion-preserving task whenever either is active so caller cancellation
                // cannot release the guard prematurely or skip credential eviction.
                let cache_scope = ListingCacheScope::resolve(ctx);
                let cred_eviction =
                    prepare_table_storage_credentials_eviction(ctx, manager, &table);
                let vended_stores = cred_eviction
                    .as_ref()
                    .and_then(|_| ctx.extension::<VendedObjectStores>().ok());
                let spawn_task = cache_scope.is_some() || vended_stores.is_some();
                let drop_table = async move {
                    let exact_options = DropTableOptions {
                        if_exists: if resolve_ci { false } else { options.if_exists },
                        purge: options.purge,
                    };
                    let _cache_guard = if let Some(cache_scope) = &cache_scope {
                        match provider.get_table(&ns, &name).await {
                            Ok(status) => match status.kind {
                                TableKind::Table {
                                    location: Some(loc),
                                    ..
                                } => cache_scope.guard_location(&loc),
                                _ => None,
                            },
                            Err(_) => None,
                        }
                    } else {
                        None
                    };
                    let mut dropped_ns = ns.clone();
                    let mut dropped_name = name.clone();
                    let result = match provider.drop_table(&ns, &name, exact_options).await {
                        Ok(()) => Ok(()),
                        Err(err) if resolve_ci && is_not_found_or_remote_404(&err) => {
                            match find_case_insensitive_object_in_provider(
                                &provider,
                                &ns,
                                &name,
                                ObjectLookupKind::TableOnly,
                            )
                            .await?
                            {
                                Some(found)
                                    if found.database != ns
                                        || found.name.as_str() != name.as_ref() =>
                                {
                                    dropped_ns = found.database.clone();
                                    dropped_name = found.name.clone().into();
                                    let _resolved_guard = if let Some(cache_scope) = &cache_scope {
                                        match provider.get_table(&found.database, &found.name).await
                                        {
                                            Ok(status) => match status.kind {
                                                TableKind::Table {
                                                    location: Some(loc),
                                                    ..
                                                } => cache_scope.guard_location(&loc),
                                                _ => None,
                                            },
                                            Err(_) => None,
                                        }
                                    } else {
                                        None
                                    };
                                    provider
                                        .drop_table(&found.database, &found.name, options)
                                        .await
                                }
                                _ if options.if_exists => Ok(()),
                                _ => Err(err),
                            }
                        }
                        Err(e) => Err(e),
                    };
                    if matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_))) {
                        if let Some(evict) = cred_eviction {
                            evict.evict();
                        }
                        if (dropped_ns != ns || dropped_name != name)
                            && let Some(stores) = &vended_stores
                        {
                            evict_table_storage_credentials_from_stores(
                                stores.as_ref(),
                                &catalog,
                                &dropped_ns,
                                &dropped_name,
                                provider.as_ref(),
                            );
                        }
                    }
                    result
                };
                if spawn_task {
                    tokio::spawn(drop_table).await.map_err(|e| {
                        CatalogError::External(format!("DROP TABLE task failed: {e}"))
                    })??;
                } else {
                    drop_table.await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::RenameTable {
                table,
                destination,
                if_exists,
            } => {
                // Spark allows ALTER TABLE RENAME on temporary views as well as ALTER VIEW.
                match manager.try_rename_temporary_view(
                    &table,
                    &destination,
                    manager.case_sensitive(),
                ) {
                    Ok(true) => return Ok(display.bools().to_record_batch(vec![true])?),
                    Ok(false) => {}
                    Err(CatalogError::NotFound(_, _)) if if_exists => {
                        return Ok(display.bools().to_record_batch(vec![true])?);
                    }
                    Err(e) => return Err(e),
                }
                // Gate pre/post-rename lookups on an active listing cache so default
                // (`file_listing_cache = none`) sessions make zero extra catalog RPCs.
                // Some catalogs (e.g. HMS for managed tables) physically move the table directory
                // on rename and run remote renames in a detached task; run the rename, destination
                // readback, listing-cache invalidation, and vended-credential eviction together in
                // a completion-preserving task so cancellation or uncertain errors (like
                // `CommitStateUnknown`) cannot leave old/destination listings or vended routes
                // stale.
                let (provider, source, target) =
                    manager.resolve_rename_target(&table, &destination)?;
                provider.check_rename_table_supported().await?;
                let resolve_ci = manager.should_resolve_case_insensitively(provider.as_ref());
                let destination_is_unqualified = destination.len() == 1;
                let cache_scope = ListingCacheScope::resolve(ctx);
                let source_evict = prepare_resolved_table_storage_credentials_eviction(
                    ctx,
                    source.catalog(),
                    source.database(),
                    source.table(),
                    provider.as_ref(),
                );
                let target_evict = prepare_resolved_table_storage_credentials_eviction(
                    ctx,
                    target.catalog(),
                    target.database(),
                    target.table(),
                    provider.as_ref(),
                );
                let vended_stores = (source_evict.is_some() || target_evict.is_some())
                    .then(|| ctx.extension::<VendedObjectStores>().ok())
                    .flatten();
                let lake_cache_invalidators: Vec<_> = ctx
                    .extension::<DataSourceRegistry>()
                    .ok()
                    .and_then(|registry| registry.lake_sources().ok())
                    .into_iter()
                    .flatten()
                    .filter_map(|(_, source)| source.prepare_table_cache_invalidation(ctx))
                    .collect();
                let mut invalidation_tables = Vec::new();
                for resolved_ref in [&source, &target] {
                    let canonical_db =
                        Vec::<String>::from(provider.canonical_namespace(resolved_ref.database()));
                    let mut canonical_parts = Vec::with_capacity(canonical_db.len() + 2);
                    canonical_parts.push(resolved_ref.catalog().to_string());
                    canonical_parts.extend(canonical_db);
                    canonical_parts.push(resolved_ref.table().to_string());
                    invalidation_tables.push(canonical_parts);
                    let raw_parts = resolved_ref.clone().into_parts();
                    if !invalidation_tables.contains(&raw_parts) {
                        invalidation_tables.push(raw_parts);
                    }
                }
                let spawn_task = cache_scope.is_some()
                    || vended_stores.is_some()
                    || !lake_cache_invalidators.is_empty();
                let rename_task = async move {
                    let (effective_source, effective_target) = if resolve_ci {
                        CatalogManager::resolve_rename_in_provider(
                            &provider,
                            source.clone(),
                            target.clone(),
                            destination_is_unqualified,
                        )
                        .await?
                    } else {
                        (source.clone(), target.clone())
                    };
                    for resolved_ref in [&effective_source, &effective_target] {
                        let canonical_db = Vec::<String>::from(
                            provider.canonical_namespace(resolved_ref.database()),
                        );
                        let mut canonical_parts = Vec::with_capacity(canonical_db.len() + 2);
                        canonical_parts.push(resolved_ref.catalog().to_string());
                        canonical_parts.extend(canonical_db);
                        canonical_parts.push(resolved_ref.table().to_string());
                        if !invalidation_tables.contains(&canonical_parts) {
                            invalidation_tables.push(canonical_parts);
                        }
                        let raw_parts = resolved_ref.clone().into_parts();
                        if !invalidation_tables.contains(&raw_parts) {
                            invalidation_tables.push(raw_parts);
                        }
                    }
                    let effective_source_db = effective_source.database().clone();
                    let effective_source_table = effective_source.table().to_string();
                    let effective_target_db = effective_target.database().clone();
                    let effective_target_table = effective_target.table().to_string();
                    let old_location = if cache_scope.is_some() {
                        match provider
                            .get_table(&effective_source_db, &effective_source_table)
                            .await
                        {
                            Ok(status) => match status.kind {
                                TableKind::Table {
                                    location: Some(loc),
                                    ..
                                } => Some(loc),
                                _ => None,
                            },
                            Err(_) => None,
                        }
                    } else {
                        None
                    };
                    let _old_cache_guard = match (&cache_scope, old_location.as_deref()) {
                        (Some(cs), Some(loc)) => cs.guard_location(loc),
                        _ => None,
                    };
                    let result = provider
                        .rename_table(
                            &effective_source_db,
                            &effective_source_table,
                            &effective_target_db,
                            &effective_target_table,
                        )
                        .await;
                    let is_missing_if_exists = if_exists
                        && matches!(
                            &result,
                            Err(CatalogError::NotFound(CatalogObject::Table, _))
                        );
                    let mutated_or_unknown =
                        matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)));
                    if mutated_or_unknown || is_missing_if_exists {
                        if let Some(evict) = source_evict {
                            evict.evict();
                        }
                        if (effective_source_db != *source.database()
                            || effective_source_table != source.table())
                            && let Some(stores) = &vended_stores
                        {
                            evict_table_storage_credentials_from_stores(
                                stores.as_ref(),
                                source.catalog(),
                                &effective_source_db,
                                &effective_source_table,
                                provider.as_ref(),
                            );
                        }
                    }
                    if mutated_or_unknown {
                        if let Some(evict) = target_evict {
                            evict.evict();
                        }
                        if effective_target_db != *target.database()
                            && let Some(stores) = &vended_stores
                        {
                            evict_table_storage_credentials_from_stores(
                                stores.as_ref(),
                                target.catalog(),
                                &effective_target_db,
                                &effective_target_table,
                                provider.as_ref(),
                            );
                        }
                    }
                    // Attempt destination readback and invalidation whenever the source was
                    // not definitively missing, covering both `Ok(())` and indeterminate
                    // errors (e.g. `CommitStateUnknown` after the server already moved the
                    // directory).
                    let new_location = if let Some(cache_scope) = &cache_scope
                        && !is_missing_if_exists
                        && let Ok(status) = provider
                            .get_table(&effective_target_db, &effective_target_table)
                            .await
                        && let TableKind::Table {
                            location: Some(new_loc),
                            ..
                        } = status.kind
                    {
                        if old_location.as_deref() != Some(new_loc.as_str()) {
                            cache_scope.invalidate_location(&new_loc);
                        }
                        Some(new_loc)
                    } else {
                        None
                    };
                    if mutated_or_unknown && !lake_cache_invalidators.is_empty() {
                        let mut locations: Vec<&str> = Vec::new();
                        if let Some(loc) = old_location.as_deref() {
                            locations.push(loc);
                        }
                        if let Some(loc) = new_location.as_deref()
                            && !locations.contains(&loc)
                        {
                            locations.push(loc);
                        }
                        let provider_id = provider.get_name();
                        for invalidator in &lake_cache_invalidators {
                            invalidator(provider_id, &invalidation_tables, &locations);
                        }
                    }
                    if is_missing_if_exists { Ok(()) } else { result }
                };
                if spawn_task {
                    tokio::spawn(rename_task).await.map_err(|e| {
                        CatalogError::External(format!("RENAME TABLE task failed: {e}"))
                    })??;
                } else {
                    rename_task.await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::AlterTable {
                table,
                if_exists,
                options,
            } => {
                if matches!(
                    options,
                    AlterTableOptions::SetTableProperties { .. }
                        | AlterTableOptions::UnsetTableProperties { .. }
                        | AlterTableOptions::SyncIdentity { .. }
                ) && let Some(path) = manager.delta_table_path(&table).await?
                {
                    ctx.extension::<DataSourceRegistry>()?
                        .get_lake_source("delta")?
                        .alter_table(ctx, path, (&options).into(), None)
                        .await?;
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }

                // Only snapshot-reference alterations require lakehouse access/credentials
                // from the catalog; other ALTER TABLE operations on catalog-managed formats
                // delegate directly to `manager.alter_table` without triggering a vending fetch.
                let is_snapshot_ref =
                    matches!(options, AlterTableOptions::AlterSnapshotReference { .. });
                let (table_status, resolved_table) = if is_snapshot_ref {
                    match manager.find_temporary_view(&table).await {
                        Ok(Some(view)) => (view, None),
                        Ok(None) => match manager
                            .get_catalog_lakehouse_table_or_view(
                                &table,
                                crate::lakehouse::ResolveLakehouseTableRequest {
                                    catalog_table: table.clone(),
                                    operation: LakehouseOperation::Alter,
                                    requested_format: None,
                                    options: vec![],
                                },
                            )
                            .await
                        {
                            Ok(result) => result,
                            Err(CatalogError::NotFound(_, _)) if if_exists => {
                                return Ok(display.bools().to_record_batch(vec![true])?);
                            }
                            Err(e) => return Err(e),
                        },
                        Err(CatalogError::NotFound(_, _)) if if_exists => {
                            return Ok(display.bools().to_record_batch(vec![true])?);
                        }
                        Err(e) => return Err(e),
                    }
                } else {
                    match manager.get_table_or_view(&table).await {
                        Ok(status) => (status, None),
                        Err(CatalogError::NotFound(_, _)) if if_exists => {
                            return Ok(display.bools().to_record_batch(vec![true])?);
                        }
                        Err(e) => return Err(e),
                    }
                };

                if matches!(
                    options,
                    AlterTableOptions::SetTableProperties { .. }
                        | AlterTableOptions::UnsetTableProperties { .. }
                ) && !matches!(table_status.kind, TableKind::Table { .. })
                {
                    return Err(CatalogError::InvalidArgument(format!(
                        "ALTER TABLE SET/UNSET TBLPROPERTIES requires a table, but '{}' is a view",
                        table.join(".")
                    )));
                }

                if table_status.kind.is_temporary() {
                    return Err(CatalogError::InvalidArgument(format!(
                        "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'ALTER TABLE' expects a table but `{}` is a view.",
                        table.join(".")
                    )));
                }
                manager.validate_alter_table(&table, table_status.kind.format(), &options)?;
                let (location, format) = match &table_status.kind {
                    sail_common_datafusion::catalog::TableKind::Table {
                        location: Some(loc),
                        format,
                        ..
                    } => (Some(loc.clone()), Some(format.clone())),
                    sail_common_datafusion::catalog::TableKind::Table { format, .. } => {
                        (None, Some(format.clone()))
                    }
                    _ => (None, None),
                };
                if matches!(options, AlterTableOptions::AlterSnapshotReference { .. })
                    && (location.is_none()
                        || !format
                            .as_deref()
                            .is_some_and(|format| format.eq_ignore_ascii_case("iceberg")))
                {
                    return Err(CatalogError::NotSupported(
                        "Snapshot references require an Iceberg table with a location".into(),
                    ));
                }
                if let AlterTableOptions::AlterColumnType { name, .. } = &options
                    && name.len() > 1
                    && (location.is_none() || !format.as_deref().is_some_and(is_lakehouse_format))
                {
                    // Only a lake source validates that existing files remain readable.
                    return Err(CatalogError::NotSupported(
                        "Nested ALTER COLUMN TYPE requires a Delta or Iceberg table with a location".into(),
                    ));
                }
                if matches!(options, AlterTableOptions::SyncIdentity { .. }) {
                    if !matches!(table_status.kind, TableKind::Table { .. }) {
                        return Err(CatalogError::InvalidArgument(format!(
                            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'ALTER TABLE ... ALTER COLUMN' expects a table but `{}` is a view.",
                            table.join(".")
                        )));
                    }
                    if location.is_none()
                        || !format
                            .as_deref()
                            .is_some_and(|format| format.eq_ignore_ascii_case("delta"))
                    {
                        return Err(CatalogError::NotSupported(
                            "[DELTA_IDENTITY_COLUMNS_ALTER_NON_DELTA_FORMAT] ALTER TABLE ALTER COLUMN SYNC IDENTITY is only supported by Delta."
                                .into(),
                        ));
                    }
                }
                if format
                    .as_deref()
                    .is_some_and(|format| !is_lakehouse_format(format))
                    && let AlterTableOptions::AlterColumns { changes, .. } = &options
                    && changes.iter().any(|change| {
                        matches!(change, sail_common::spec::ColumnChange::Rename { .. })
                    })
                {
                    return Err(CatalogError::NotSupported(
                        "RENAME COLUMN requires a format that preserves column identities".into(),
                    ));
                }
                if format
                    .as_deref()
                    .is_some_and(|format| format.eq_ignore_ascii_case("csv"))
                    && match &options {
                        AlterTableOptions::ReplaceColumns { .. } => true,
                        AlterTableOptions::AlterColumns { changes, .. } => {
                            changes.iter().any(|change| {
                                matches!(
                                    change,
                                    sail_common::spec::ColumnChange::Add { .. }
                                        | sail_common::spec::ColumnChange::Drop { .. }
                                        | sail_common::spec::ColumnChange::Position { .. }
                                )
                            })
                        }
                        _ => false,
                    }
                {
                    return Err(CatalogError::NotSupported(
                        "CSV column additions, drops, reordering and replacement require rewriting existing files".into(),
                    ));
                }

                // Lake sources commit authoritative format metadata, including catalog
                // metadata when the provider supports an atomic update.
                if let (Some(location), Some(format)) = (location, format) {
                    // Non-lakehouse formats (e.g., plain Parquet/Hive tables) have no
                    // storage-layer metadata — the catalog is the sole source of truth.
                    // Skip straight to catalog-only update.
                    // This mirrors Spark+Delta where DeltaCatalog intercepts ALTER TABLE
                    // for Delta tables but plain tables fall through to SessionCatalog.
                    if matches!(
                        options,
                        AlterTableOptions::AlterIdentifierFields { .. }
                            | AlterTableOptions::SetWriteOrder { .. }
                            | AlterTableOptions::AlterPartitionSpec { .. }
                            | AlterTableOptions::SetPartitioning { .. }
                    ) && !format.eq_ignore_ascii_case("iceberg")
                    {
                        return Err(CatalogError::NotSupported(
                            "Identifier, partition and write order evolution require an Iceberg table".into(),
                        ));
                    }
                    if matches!(options, AlterTableOptions::ClusterBy { .. })
                        && !format.eq_ignore_ascii_case("delta")
                    {
                        return Err(CatalogError::NotSupported(
                            "ALTER TABLE CLUSTER BY requires a Delta table".into(),
                        ));
                    }
                    if !is_lakehouse_format(&format) {
                        manager.alter_table(&table, options).await?;
                        // TODO: Evict credentials for the previous path after SET LOCATION
                        // so direct path reads cannot keep using them until the next table lookup.
                        return Ok(display.bools().to_record_batch(vec![true])?);
                    }
                    let registry = ctx.extension::<DataSourceRegistry>().map_err(|e| {
                        CatalogError::External(format!(
                            "missing DataSourceRegistry for storage-backed ALTER TABLE on format '{format}': {e}"
                        ))
                    })?;
                    let lake_source = registry.get_lake_source(&format).map_err(|e| {
                        CatalogError::External(format!(
                            "unknown lake source '{format}' for storage-backed ALTER TABLE: {e}"
                        ))
                    })?;
                    let storage_operation = (&options).into();
                    let resolved = match resolved_table {
                        Some(resolved) => resolved,
                        None => {
                            manager
                                .resolve_lakehouse_table_status(
                                    &table,
                                    &table_status,
                                    LakehouseOperation::Alter,
                                )
                                .await?
                        }
                    };
                    if !is_snapshot_ref
                        && matches!(
                            resolved.execution.commit,
                            sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                                | sail_common_datafusion::catalog::CommitAuthority::VersionedCatalogCommit
                        )
                    {
                        manager.alter_table(&table, options).await?;
                        return Ok(display.bools().to_record_batch(vec![true])?);
                    }
                    let lakehouse_table = if is_snapshot_ref {
                        begin_table_access_and_install_credentials(
                            ctx,
                            &table,
                            None,
                            resolved.execution,
                            crate::lakehouse::TableAccessPurpose::Commit,
                            resolved.initial_credentials,
                        )
                        .await?
                    } else {
                        install_table_storage_credentials(
                            ctx,
                            &table,
                            &resolved,
                            resolved.initial_credentials.clone(),
                        )
                        .await?;
                        resolved.execution
                    };
                    let result = lake_source
                        .alter_table(ctx, &location, storage_operation, Some(lakehouse_table))
                        .await?;

                    // Storage is the source of truth for lakehouse ALTER TABLE
                    // operations, but metadata reads still flow through the
                    // catalog. Surface catalog sync failures so callers do not
                    // observe successful storage mutation followed by stale
                    // DESCRIBE/SHOW metadata.
                    if !result.catalog_updated {
                        let mut catalog_options = catalog_sync_alter_options(&format, &options)?;
                        if let Some(path) = result.resolved_column_path
                            && let AlterTableOptions::AlterColumnType { name, .. } =
                                &mut catalog_options
                        {
                            *name = path;
                        }
                        if let Some(schema) = result.schema {
                            if let AlterTableOptions::ReplaceColumns { fields, .. } =
                                &mut catalog_options
                            {
                                *fields = schema.fields().clone();
                            }
                            manager
                                .alter_table_with_schema(&table, catalog_options, schema)
                                .await?;
                        } else {
                            manager.alter_table(&table, catalog_options).await?;
                        }
                        if let Some(partition_by) = result.partition_by {
                            manager
                                .alter_table(
                                    &table,
                                    AlterTableOptions::SetPartitioning { partition_by },
                                )
                                .await?;
                        }
                        if !result.properties.is_empty() {
                            manager
                                .alter_table(
                                    &table,
                                    AlterTableOptions::SetTableProperties {
                                        properties: result.properties,
                                    },
                                )
                                .await?;
                        }
                        if !result.removed_properties.is_empty() {
                            manager
                                .alter_table(
                                    &table,
                                    AlterTableOptions::UnsetTableProperties {
                                        keys: result.removed_properties,
                                        if_exists: true,
                                    },
                                )
                                .await?;
                        }
                    }
                    return Ok(display.bools().to_record_batch(vec![true])?);
                }

                manager.alter_table(&table, options).await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::ListColumns { table } => {
                let mut table_status = manager.get_table_or_view(&table).await?;
                hydrate_lakehouse_table_metadata(
                    ctx,
                    manager,
                    &mut table_status,
                    TableMetadataRequest::ListColumns,
                    false,
                )
                .await?;
                let rows = table_status.kind.columns();
                display.table_columns().to_record_batch(rows)?
            }
            CatalogCommand::DescribeTable {
                table,
                extended,
                redaction,
            } => {
                let mut table_status = manager.get_table_or_view(&table).await?;
                hydrate_lakehouse_table_metadata(
                    ctx,
                    manager,
                    &mut table_status,
                    TableMetadataRequest::Schema { extended },
                    false,
                )
                .await?;
                let formatter = service.plan_formatter();
                let serializer = ArrowSerializer::default();

                let mut rows: Vec<DescribeTableRow> = Vec::new();

                for col in &table_status.kind.columns() {
                    rows.push(DescribeTableRow {
                        col_name: col.name.clone(),
                        data_type: formatter
                            .data_type_to_simple_string(&col.data_type)
                            .unwrap_or_else(|_| "invalid".to_string()),
                        comment: col.comment.clone(),
                    });
                }

                if extended {
                    let partition_cols = table_status.kind.partition_columns();
                    if !partition_cols.is_empty() {
                        rows.push(DescribeTableRow {
                            col_name: "# Partition Information".to_string(),
                            data_type: String::new(),
                            comment: None,
                        });
                        rows.push(DescribeTableRow {
                            col_name: "# col_name".to_string(),
                            data_type: "data_type".to_string(),
                            comment: Some("comment".to_string()),
                        });
                        for col in &partition_cols {
                            rows.push(DescribeTableRow {
                                col_name: col.name.clone(),
                                data_type: formatter
                                    .data_type_to_simple_string(&col.data_type)
                                    .unwrap_or_else(|_| "invalid".to_string()),
                                comment: col.comment.clone(),
                            });
                        }
                    }

                    rows.push(DescribeTableRow {
                        col_name: String::new(),
                        data_type: String::new(),
                        comment: None,
                    });
                    rows.push(DescribeTableRow {
                        col_name: "# Detailed Table Information".to_string(),
                        data_type: String::new(),
                        comment: None,
                    });

                    for (key, value) in
                        table_status.describe_extended_metadata(&redaction.compile()?)?
                    {
                        rows.push(DescribeTableRow {
                            col_name: key,
                            data_type: value,
                            comment: None,
                        });
                    }
                }

                serializer.build_record_batch(&rows)?
            }
            CatalogCommand::ShowCreateTable {
                table,
                as_serde,
                case_sensitive,
                redaction,
            } => {
                let mut table_status = match manager
                    .find_ddl_temporary_view(&table, case_sensitive)
                    .await?
                {
                    Some(view) => view,
                    None => manager.get_catalog_table_or_view(&table).await?,
                };
                let cluster_by =
                    hydrate_show_create_definition(ctx, manager, &mut table_status, case_sensitive)
                        .await?;
                let ddl = format_show_create_table(
                    &table_status,
                    cluster_by.as_deref(),
                    as_serde,
                    &redaction.compile()?,
                )?;
                let serializer = ArrowSerializer::default();
                serializer.build_record_batch(&[ShowCreateTableRow {
                    createtab_stmt: ddl,
                }])?
            }
            CatalogCommand::FunctionExists {
                function,
                system_functions,
            } => {
                let value = match manager
                    .get_function_status(&function, &system_functions)
                    .await
                {
                    Ok(_) => true,
                    Err(CatalogError::NotFound(_, _)) => false,
                    Err(e) => return Err(e),
                };
                display.bools().to_record_batch(vec![value])?
            }
            CatalogCommand::GetFunction {
                function,
                system_functions,
            } => {
                // We are supposed to return an error if the function does not exist.
                let status = manager
                    .get_function_status(&function, &system_functions)
                    .await?;
                display.functions().to_record_batch(vec![status])?
            }
            CatalogCommand::ListFunctions {
                database,
                pattern,
                system_functions,
            } => {
                let rows = manager
                    .list_functions(&database, pattern.as_deref(), &system_functions, true, true)
                    .await?;
                display.functions().to_record_batch(rows)?
            }
            CatalogCommand::DescribeFunction {
                function,
                extended,
                system_functions,
            } => {
                let status = manager
                    .get_function_status(&function, &system_functions)
                    .await?;
                let mut rows = vec![DescribeFunctionRow {
                    function_desc: format!("Function: {}", status.name),
                }];
                if !status.class_name.is_empty() {
                    rows.push(DescribeFunctionRow {
                        function_desc: format!("Class: {}", status.class_name),
                    });
                }
                rows.push(DescribeFunctionRow {
                    function_desc: format!("Usage: {}", status.usage()),
                });
                if extended {
                    rows.push(DescribeFunctionRow {
                        function_desc: format!("Extended Usage:{}", status.extended_usage()),
                    });
                }
                ArrowSerializer::default().build_record_batch(&rows)?
            }
            CatalogCommand::DropFunction {
                function,
                if_exists,
                is_temporary,
            } => {
                manager
                    .deregister_function(&function, if_exists, is_temporary)
                    .await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::RegisterFunction { udf } => {
                let udf = manager.get_tracked_function(udf)?;
                manager.register_function(udf)?;
                display.empty().to_record_batch(vec![])?
            }
            CatalogCommand::RegisterTableFunction { name, udtf } => {
                manager.register_table_function(name, udtf)?;
                display.empty().to_record_batch(vec![])?
            }
            CatalogCommand::DropTemporaryView {
                view,
                is_global,
                options,
            } => {
                if is_global {
                    manager.drop_global_temporary_view(&view, options).await?;
                } else {
                    manager.drop_temporary_view(&view, options).await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::DropView { view, options } => {
                manager.drop_maybe_temporary_view(&view, options).await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::RenameView {
                view,
                destination,
                if_exists,
                case_sensitive,
            } => {
                match manager
                    .rename_view(&view, &destination, case_sensitive)
                    .await
                {
                    Ok(()) => {}
                    Err(CatalogError::NotFound(CatalogObject::View, _)) if if_exists => {}
                    Err(e) => return Err(e),
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::CreateTemporaryView {
                view,
                is_global,
                options,
            } => {
                let input = manager.get_tracked_logical_plan(options.input)?;
                let options = CreateTemporaryViewOptions {
                    input,
                    columns: options.columns,
                    if_not_exists: options.if_not_exists,
                    replace: options.replace,
                    comment: options.comment,
                    properties: options.properties,
                    source: options.source,
                };
                if is_global {
                    manager.create_global_temporary_view(&view, options).await?;
                } else {
                    manager.create_temporary_view(&view, options).await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::CreateView { view, options } => {
                manager.create_view(&view, options).await?;
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::TruncateTable {
                table,
                partition,
                case_sensitive,
            } => {
                // Resolve views first, as Spark does, so that a temporary view cannot
                // redirect the command to a table of the same name.
                let status = manager.get_table_or_view(&table).await?;
                let TableKind::Table {
                    columns,
                    location,
                    format,
                    partition_by,
                    properties,
                    is_external,
                    ..
                } = status.kind
                else {
                    return Err(CatalogError::NotSupported(format!(
                        "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'TRUNCATE TABLE' expects a table but `{}` is a view.",
                        status.name
                    )));
                };
                // Like Spark's `TruncateTableCommand` (`CANNOT_TRUNCATE_EXTERNAL_TABLE`), the data
                // of an external table, which includes every table with a `LOCATION`, is never
                // deleted.
                if is_external {
                    return Err(CatalogError::NotSupported(format!(
                        "[CANNOT_TRUNCATE_EXTERNAL_TABLE] Operation not allowed: TRUNCATE TABLE on external tables: `{}`.",
                        status.name
                    )));
                }
                if is_lakehouse_format(&format) {
                    return Err(CatalogError::NotSupported(
                        "TRUNCATE TABLE is not supported for tables with \
                         transaction logs (Delta Lake, Iceberg). \
                         Use format-specific overwrite operations instead."
                            .to_string(),
                    ));
                }
                let partition_columns = partition_by
                    .iter()
                    .map(|field| field.column.clone())
                    .collect::<Vec<_>>();
                if !partition.is_empty() {
                    if partition_columns.is_empty() {
                        return Err(CatalogError::InvalidArgument(format!(
                            "Operation not allowed: TRUNCATE TABLE on a non-partitioned table `{}` with a partition spec.",
                            status.name
                        )));
                    }
                    for (col, _) in &partition {
                        // The planner has already resolved the exact catalog spelling.
                        if !partition_columns.contains(col) {
                            return Err(CatalogError::InvalidArgument(format!(
                                "`{col}` is not a valid partition column in table `{}`.",
                                status.name
                            )));
                        }
                    }
                }
                if let Some(ref loc) = location {
                    let Some(dir) = local_table_dir(loc)? else {
                        return Err(CatalogError::NotSupported(format!(
                            "TRUNCATE TABLE for non-local table location: {loc}"
                        )));
                    };
                    if dir.parent().is_none() {
                        return Err(CatalogError::External(format!(
                            "TRUNCATE TABLE on filesystem root is not allowed: {}",
                            dir.display()
                        )));
                    }
                    let cache_invalidation = ListingCacheInvalidation::from_local_path(ctx, &dir);
                    let partition_time_zone = properties
                        .iter()
                        .rev()
                        .find_map(|(k, v)| {
                            k.eq_ignore_ascii_case("option.timeZone")
                                .then_some(v.clone())
                        })
                        .or_else(|| {
                            sail_common_datafusion::session::time_zone::session_time_zone(
                                ctx.session_config().options(),
                            )
                            .map(str::to_owned)
                        });
                    let data_source = ctx
                        .extension::<DataSourceRegistry>()
                        .ok()
                        .and_then(|registry| registry.get_data_source(&format).ok());
                    let partition_specs = partition_columns
                        .iter()
                        .map(|col_name| {
                            let field = columns
                                .iter()
                                .find(|c| {
                                    if case_sensitive {
                                        c.name == *col_name
                                    } else {
                                        c.name.eq_ignore_ascii_case(col_name)
                                    }
                                })
                                .map(|c| c.field());
                            let filter = partition
                                .iter()
                                .find(|(filter_col, _)| filter_col == col_name)
                                .map(|(_, val)| match val {
                                    None => TruncatePartitionFilter::Null,
                                    Some(expected) => {
                                        let typed_expected =
                                            field.as_ref().zip(data_source.as_deref()).and_then(
                                                |(field, source)| {
                                                    let parse_input = if field
                                                        .data_type()
                                                        .is_numeric()
                                                        || matches!(
                                                            field.data_type(),
                                                            datafusion::arrow::datatypes::DataType::Boolean
                                                                | datafusion::arrow::datatypes::DataType::Date32
                                                                | datafusion::arrow::datatypes::DataType::Date64
                                                        )
                                                    {
                                                        std::borrow::Cow::Borrowed(expected.as_str())
                                                    } else {
                                                        sail_common::utils::hive_partition::escape_path_name(
                                                            expected,
                                                        )
                                                    };
                                                    source
                                                        .parse_partition_value(
                                                            parse_input.as_ref(),
                                                            field,
                                                            partition_time_zone.as_deref(),
                                                        )
                                                        .ok()
                                                        .flatten()
                                                },
                                            );
                                        TruncatePartitionFilter::Value {
                                            raw_expected: expected.clone(),
                                            typed_expected,
                                        }
                                    }
                                });
                            TruncatePartitionColumn {
                                name: col_name.clone(),
                                field,
                                filter,
                            }
                        })
                        .collect::<Vec<_>>();
                    let has_partition_filter = !partition.is_empty();
                    tokio::task::spawn_blocking(move || -> CatalogResult<()> {
                        let full_spec =
                            has_partition_filter && partition.len() == partition_specs.len();
                        let missing_partition = || CatalogError::InvalidArgument(format!(
                            "[PARTITIONS_NOT_FOUND] The specified partition cannot be found in table `{}`.",
                            status.name
                        ));
                        // Like Spark, recreate the directory if it is gone.
                        if !dir.exists() {
                            if full_spec {
                                return Err(missing_partition());
                            }
                            // Arm the guard right before filesystem mutation so invalidation runs
                            // on every exit path (including error, panic, or async cancellation).
                            let _cache_guard =
                                cache_invalidation.map(ListingCacheInvalidation::guard);
                            return std::fs::create_dir_all(&dir).map_err(|e| {
                                CatalogError::External(format!(
                                    "failed to create table directory at {}: {e}",
                                    dir.display()
                                ))
                            });
                        }
                        let has_delta = dir.join("_delta_log").exists();
                        // Iceberg tables have a `metadata/version-hint.text` file
                        // (or `.iceberg` marker). A plain `metadata/` subdirectory
                        // is not sufficient — it could be user data.
                        let has_iceberg_meta =
                            dir.join("metadata").join("version-hint.text").exists();
                        let has_iceberg_dot = dir.join(".iceberg").exists();
                        if has_delta || has_iceberg_meta || has_iceberg_dot {
                            return Err(CatalogError::NotSupported(
                                "TRUNCATE TABLE is not supported for tables with \
                                 transaction logs (Delta Lake, Iceberg). \
                                 Use format-specific overwrite operations instead."
                                    .to_string(),
                            ));
                        }
                        // Arm the guard right before filesystem mutation (after all rejection
                        // checks) so rejected lakehouse dirs do not evict cached listings, while
                        // any actual mutation invalidates on every exit path.
                        let _cache_guard = cache_invalidation.map(ListingCacheInvalidation::guard);
                        // Like Spark's `TruncateTableCommand`, a partitioned table only
                        // loses its partition directories; otherwise the table
                        // directory is replaced by an empty one with the same
                        // permissions.
                        let matched = if partition_specs.is_empty() {
                            replace_with_empty_dir(&dir).map(|()| true)
                        } else {
                            clear_partition_dirs(
                                &dir,
                                &partition_specs,
                                has_partition_filter,
                                data_source.as_deref(),
                                partition_time_zone.as_deref(),
                                case_sensitive,
                            )
                        }
                        .map_err(|e| {
                            CatalogError::External(format!(
                                "failed to truncate table directory at {}: {e}",
                                dir.display()
                            ))
                        })?;
                        if full_spec && !matched {
                            return Err(missing_partition());
                        }
                        Ok(())
                    })
                    .await
                    .map_err(|e| {
                        CatalogError::External(format!("TRUNCATE TABLE task failed: {e}"))
                    })??;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::DescribeDatabase { database, extended } => {
                let status = manager.get_database(&database).await?;
                let serializer = ArrowSerializer::default();

                let mut rows: Vec<DescribeDatabaseRow> = vec![
                    DescribeDatabaseRow {
                        info_name: "Namespace Name".to_string(),
                        info_value: quote_names_if_needed(&status.database),
                    },
                    DescribeDatabaseRow {
                        info_name: "Comment".to_string(),
                        info_value: status.comment.unwrap_or_default(),
                    },
                    DescribeDatabaseRow {
                        info_name: "Location".to_string(),
                        info_value: status.location.unwrap_or_default(),
                    },
                ];

                if extended {
                    let props = if status.properties.is_empty() {
                        String::new()
                    } else {
                        let mut sorted_props = status.properties.clone();
                        sorted_props.sort_by(|(a, _), (b, _)| a.cmp(b));
                        let entries: Vec<String> = sorted_props
                            .iter()
                            .map(|(k, v)| format!("({k},{v})"))
                            .collect();
                        format!("({})", entries.join(","))
                    };
                    rows.push(DescribeDatabaseRow {
                        info_name: "Properties".to_string(),
                        info_value: props,
                    });
                }

                serializer.build_record_batch(&rows)?
            }
        };
        Ok(batch)
    }
}

struct PreparedTableCreate {
    options: CreateTableOptions,
    create_plan: LakehouseCreatePlan,
    created_metadata: Option<DeltaCreatedVersion>,
    post_commit: Option<LakeSourcePostCommit>,
    iceberg_publication: Option<(
        String,
        Box<sail_common_datafusion::catalog::iceberg::IcebergTableDisplay>,
    )>,
    cleanup_guard: TableAccessCleanupGuard,
}

async fn execute_empty_table_replacement(
    ctx: &TaskContext,
    format: &str,
    replacement: sail_common_datafusion::catalog::TableReplacement,
) -> CatalogResult<()> {
    let registry = ctx.extension::<DataSourceRegistry>().map_err(|e| {
        CatalogError::External(format!(
            "missing DataSourceRegistry for empty {format} table replacement: {e}"
        ))
    })?;
    let lake_source = registry
        .get_lake_source(format)
        .map_err(|e| CatalogError::External(format!("unknown lake source '{format}': {e}")))?;
    lake_source.replace_empty_table(ctx, replacement).await?;
    Ok(())
}

fn is_delta_ddl_create_or_replace(options: &CreateTableOptions) -> bool {
    options.format.eq_ignore_ascii_case("delta")
        && options.mode == CreateTableMode::CreateOrReplace
        && !options.is_write_precondition
}

async fn managed_location_is_occupied(ctx: &TaskContext, location: &str) -> CatalogResult<bool> {
    if let Some(dir) = crate::utils::resolve_local_table_dir(location, "CREATE TABLE")? {
        let dir = crate::utils::normalize_local_table_dir(dir);
        return match tokio::fs::symlink_metadata(&dir).await {
            Ok(meta) => Ok(!meta.is_dir()
                || tokio::fs::read_dir(&dir)
                    .await
                    .map_err(|e| CatalogError::External(e.to_string()))?
                    .next_entry()
                    .await
                    .map_err(|e| CatalogError::External(e.to_string()))?
                    .is_some()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(CatalogError::External(err.to_string())),
        };
    }
    let mut url = url::Url::parse(location.trim()).map_err(|e| {
        CatalogError::InvalidArgument(format!("Invalid table location '{location}': {e}"))
    })?;
    if !url.path().ends_with('/') {
        let with_slash = format!("{}/", url.path());
        url.set_path(&with_slash);
    }
    let listing_url = datafusion::datasource::listing::ListingTableUrl::try_new(url, None)
        .map_err(|e| CatalogError::External(e.to_string()))?;
    let store = ctx
        .runtime_env()
        .object_store(&listing_url)
        .map_err(|e| CatalogError::External(e.to_string()))?;
    match store.list_with_delimiter(Some(listing_url.prefix())).await {
        Ok(result) => Ok(!result.objects.is_empty() || !result.common_prefixes.is_empty()),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(err) => Err(CatalogError::External(err.to_string())),
    }
}

async fn prepare_create_table_storage_metadata(
    ctx: &TaskContext,
    manager: &CatalogManager,
    table: &[String],
    mut options: CreateTableOptions,
    existed_before: bool,
) -> CatalogResult<Option<PreparedTableCreate>> {
    if options.mode.ignore_if_exists() && existed_before {
        return Ok(None);
    }
    if matches!(
        options.mode,
        CreateTableMode::Create | CreateTableMode::Replace
    ) {
        match manager.get_catalog_table_or_view(table).await {
            Ok(status) if matches!(status.kind, TableKind::View { .. }) => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::View,
                    status.name,
                ));
            }
            Ok(_) if !options.mode.is_replace() => {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::Table,
                    table.join("."),
                ));
            }
            Ok(_) => {}
            Err(CatalogError::NotFound(_, _)) if options.mode.replace_requires_existing() => {
                return Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.join("."),
                ));
            }
            Err(CatalogError::NotFound(_, _)) => {}
            Err(err) => return Err(err),
        }
    }

    let mut create_plan = manager
        .plan_lakehouse_create(
            table,
            LakehouseCreateRequest {
                catalog_table: table.to_vec(),
                options: options.clone(),
            },
        )
        .await?;

    let cleanup = install_create_plan_storage_credentials(ctx, table, &mut create_plan).await?;
    let cleanup_guard = TableAccessCleanupGuard::new(cleanup);

    // Revalidate that an implicit managed location is still empty at execution time before
    // materializing storage metadata or registering the table (e.g., if `CREATE TABLE IF NOT EXISTS`
    // or `CREATE OR REPLACE TABLE` was planned while the old name existed and a concurrent rename
    // freed the name). Replacing an existing catalog entry (`existed_before == true`) is exempt.
    if !options.is_external
        && !existed_before
        && manager
            .has_lakehouse_capability(table, LakehouseCapability::RequireEmptyManagedLocation)?
        && let Some(location) = create_plan
            .table
            .status
            .location
            .as_deref()
            .or(options.location.as_deref())
        && managed_location_is_occupied(ctx, location).await?
    {
        let table_name = table.last().map(String::as_str).unwrap_or_default();
        return Err(CatalogError::InvalidArgument(format!(
            "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{table_name}` at non-empty location '{location}'."
        )));
    }

    let LakehouseCreateMaterialization::BeforeCatalogLakeSource { context, .. } =
        &create_plan.materialization
    else {
        return Ok(Some(PreparedTableCreate {
            options,
            create_plan,
            created_metadata: None,
            iceberg_publication: None,
            post_commit: None,
            cleanup_guard,
        }));
    };
    // The catalog may plan the storage metadata at a location it allocated and, for a
    // staged table, with properties it requires.
    if let Some(location) = &create_plan.table.status.location {
        options.location = Some(location.clone());
    }
    let delta_create = create_plan.staged.as_deref().map(|staged| {
        options.properties = staged.properties.clone();
        DeltaCreateOptions {
            staging_table_id: staged.staging_table_id.clone(),
            staging_context: staged.staging_context.clone(),
            required_properties: staged.required_properties.clone(),
            required_protocol: staged.required_protocol.clone(),
            existing_catalog_schema: None,
        }
    });
    // Delta verifies an existing location when the name is being registered for
    // the first time. Only a replacement of a catalog entry can truncate it.
    let verify_location = is_delta_ddl_create_or_replace(&options) && !existed_before;
    let info = lake_source_create_table_info(
        &options,
        options.mode.is_replace() && !verify_location,
        context.as_deref().cloned(),
        delta_create,
    )?;
    let metadata = materialize_lake_source_create_metadata(ctx, &options.format, info).await?;
    let materialized_pointer = sail_common_datafusion::catalog::managed::metadata_location_value(
        metadata
            .properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map(str::to_owned);
    if materialized_pointer.is_some() {
        // Publish the pointer issued by the lake source, including when registering an existing location.
        options.properties.retain(|(key, _)| {
            !sail_common_datafusion::catalog::managed::is_metadata_location_key(key.trim())
        });
    }
    let iceberg_publication = materialized_pointer.zip(metadata.iceberg_display);
    let created_metadata = metadata.created_metadata;
    if let Some(schema) = metadata.schema {
        options.columns = schema
            .fields()
            .iter()
            .map(|field| CreateTableColumnOptions::from(field.as_ref()))
            .collect();
    }
    if let Some(partition_by) = metadata.partition_by {
        options.partition_by = partition_by;
    }
    if !metadata.properties.is_empty() {
        let authoritative_lower: std::collections::HashSet<String> = metadata
            .properties
            .iter()
            .map(|(k, _)| k.to_lowercase())
            .collect();
        let mut retained = Vec::new();
        let mut seen_retained_lower = std::collections::HashSet::new();
        for (k, v) in std::mem::take(&mut options.properties).into_iter().rev() {
            let lower = k.to_lowercase();
            if !authoritative_lower.contains(&lower) && seen_retained_lower.insert(lower) {
                retained.push((k, v));
            }
        }
        retained.reverse();
        retained.extend(metadata.properties);
        options.properties = retained;
    }
    Ok(Some(PreparedTableCreate {
        options,
        create_plan,
        created_metadata,
        iceberg_publication,
        post_commit: metadata.post_commit,
        cleanup_guard,
    }))
}

type ClusteringColumns = Vec<Vec<String>>;

/// SHOW CREATE only renders explicitly declared protocol properties. CREATE TABLE
/// LIKE also needs the effective protocol of a source registered by location.
async fn hydrate_show_create_definition(
    ctx: &TaskContext,
    manager: &CatalogManager,
    status: &mut sail_common_datafusion::catalog::TableStatus,
    case_sensitive: bool,
) -> CatalogResult<Option<ClusteringColumns>> {
    let TableKind::Table {
        format, properties, ..
    } = &status.kind
    else {
        return Ok(None);
    };
    let is_delta = format.eq_ignore_ascii_case("delta");
    let is_iceberg = format.eq_ignore_ascii_case("iceberg");
    let is_synthetic = |key: &str| {
        (is_delta
            && (key.eq_ignore_ascii_case("delta.minReaderVersion")
                || key.eq_ignore_ascii_case("delta.minWriterVersion")
                || key.to_ascii_lowercase().starts_with("delta.feature.")))
            || (is_iceberg && key == "format-version")
    };
    let declared: Vec<_> = properties
        .iter()
        .filter(|(key, _)| is_synthetic(key))
        .map(|(key, _)| key.clone())
        .collect();
    let cluster_by = hydrate_table_metadata(
        ctx,
        manager,
        status,
        TableMetadataRequest::ShowCreate,
        false,
        case_sensitive,
    )
    .await?;
    if let TableKind::Table { properties, .. } = &mut status.kind {
        properties.retain(|(key, _)| {
            !is_synthetic(key) || declared.iter().any(|k| k.eq_ignore_ascii_case(key))
        });
    }
    Ok(cluster_by)
}

/// Resolve named sources through the catalog and path sources directly from the Delta log.
pub async fn resolve_table_like_source(
    ctx: &TaskContext,
    manager: &CatalogManager,
    source: &[String],
    case_sensitive: bool,
) -> CatalogResult<TableKind> {
    let Some(path) = manager.delta_table_path(source).await? else {
        // LIKE resolves the source namespace exactly in case-sensitive mode.
        let mut status = if case_sensitive {
            manager.get_table_or_view(source).await?
        } else if let Some(view) = manager
            .find_ddl_temporary_view(source, case_sensitive)
            .await?
        {
            view
        } else {
            manager.get_catalog_table_or_view(source).await?
        };
        hydrate_table_metadata(
            ctx,
            manager,
            &mut status,
            TableMetadataRequest::Definition,
            false,
            case_sensitive,
        )
        .await?;
        return Ok(status.kind);
    };
    let metadata = ctx
        .extension::<DataSourceRegistry>()?
        .get_lake_source("delta")?
        .infer_table_metadata(ctx, path, None, None, TableMetadataRequest::Definition)
        .await?
        .ok_or_else(|| CatalogError::NotFound(CatalogObject::Table, path.to_string()))?;
    // Apply the same field and property filtering as a registered table, without
    // registering the source or granting the target ownership of its location.
    let mut status = sail_common_datafusion::catalog::TableStatus {
        catalog: None,
        database: vec![],
        name: path.to_string(),
        catalog_metadata: vec![],
        kind: TableKind::Table {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some(path.to_string()),
            format: "delta".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            properties: vec![],
            is_external: true,
        },
    };
    apply_table_definition_metadata(&mut status, metadata, case_sensitive);
    Ok(status.kind)
}

fn apply_table_definition_metadata(
    status: &mut sail_common_datafusion::catalog::TableStatus,
    mut metadata: LakeSourceMetadata,
    case_sensitive: bool,
) {
    if let TableKind::Table {
        columns, comment, ..
    } = &mut status.kind
    {
        // A column dropped and recreated under the same name must not inherit
        // its predecessor's comment from the catalog.
        for column in columns {
            column.comment = None;
        }
        // Keep catalog-only options. Other properties may have been removed
        // in storage since catalog registration.
        metadata
            .properties
            .retain(|(key, _)| !key.starts_with("option.") && !key.starts_with("__sail."));
        *comment = metadata
            .properties
            .iter()
            .position(|(key, _)| key == "comment")
            .map(|index| metadata.properties.swap_remove(index).1);
    }
    sail_common_datafusion::lakesource::apply_lake_source_metadata_to_table_status(
        status,
        metadata,
        true,
        case_sensitive,
    );
}

async fn hydrate_lakehouse_table_metadata(
    ctx: &TaskContext,
    manager: &CatalogManager,
    table_status: &mut sail_common_datafusion::catalog::TableStatus,
    request: TableMetadataRequest,
    only_if_columns_empty: bool,
) -> CatalogResult<()> {
    hydrate_table_metadata(
        ctx,
        manager,
        table_status,
        request,
        only_if_columns_empty,
        false,
    )
    .await?;
    Ok(())
}

async fn hydrate_table_metadata(
    ctx: &TaskContext,
    manager: &CatalogManager,
    table_status: &mut sail_common_datafusion::catalog::TableStatus,
    request: TableMetadataRequest,
    only_if_columns_empty: bool,
    case_sensitive: bool,
) -> CatalogResult<Option<ClusteringColumns>> {
    let include_columns = request != TableMetadataRequest::Properties;
    let TableKind::Table {
        columns,
        location: Some(location),
        format,
        properties,
        partition_by,
        ..
    } = &table_status.kind
    else {
        return Ok(None);
    };
    let has_declared_columns = !columns.is_empty();
    let infer_file_metadata = request.is_definition()
        && !is_lakehouse_format(format)
        && (!has_declared_columns || partition_by.is_empty());
    if !is_lakehouse_format(format) && !infer_file_metadata {
        return Ok(None);
    }
    let table: Vec<_> = table_status
        .catalog
        .iter()
        .chain(&table_status.database)
        .chain(std::iter::once(&table_status.name))
        .cloned()
        .collect();
    let use_iceberg_metadata = format.eq_ignore_ascii_case("iceberg")
        && (request.is_definition()
            || manager.has_lakehouse_capability(
                &table,
                crate::lakehouse::LakehouseCapability::IcebergTableDisplay,
            )?);
    if !use_iceberg_metadata && (!include_columns || (only_if_columns_empty && !columns.is_empty()))
    {
        return Ok(None);
    }
    let Ok(registry) = ctx.extension::<DataSourceRegistry>() else {
        return Ok(None);
    };
    let lake_source = registry
        .get_lake_source_if_supported(format)
        .map_err(|e| CatalogError::External(e.to_string()))?;
    if lake_source.is_none() && !infer_file_metadata {
        return Ok(None);
    }
    let resolved = manager
        .resolve_lakehouse_table_status(&table, table_status, LakehouseOperation::Read)
        .await?;
    if !use_iceberg_metadata
        && !matches!(
            resolved.execution.pointer,
            sail_common_datafusion::catalog::MetadataPointerAuthority::StorageDiscovery
                | sail_common_datafusion::catalog::MetadataPointerAuthority::DeltaRatifiedCommits
        )
    {
        return Ok(None);
    }
    install_table_storage_credentials(ctx, &table, &resolved, resolved.initial_credentials.clone())
        .await?;
    let location = resolved.status.location.as_deref().unwrap_or(location);
    let Some(lake_source) = lake_source else {
        // A file registration can defer schema inference or directory partition
        // discovery until the first read. Use its reader and options so SHOW
        // CREATE and LIKE see the same columns and partitioning.
        let source = match registry.get_data_source(format) {
            Ok(source) => source,
            Err(_) if has_declared_columns => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let session = SessionStateBuilder::new()
            .with_default_features()
            .with_session_id(ctx.session_id())
            .with_config(ctx.session_config().clone())
            .with_runtime_env(ctx.runtime_env())
            .build();
        let declared_schema = has_declared_columns.then(|| {
            datafusion::arrow::datatypes::Schema::new(
                columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
            )
        });
        let info = SourceInfo {
            paths: vec![location.to_string()],
            lakehouse_table: Some(resolved.execution),
            schema: declared_schema,
            constraints: Default::default(),
            partition_by: partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect(),
            bucket_by: None,
            sort_order: vec![],
            options: vec![OptionLayer::TablePropertyList {
                items: properties.clone(),
            }],
            read_case_sensitive: case_sensitive,
            snapshot_pins: None,
        };
        let inferred = match source.infer_file_table_schema(&session, info).await {
            Ok(Some(inferred)) => inferred,
            Ok(None) => return Ok(None),
            Err(_) if has_declared_columns => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        let (schema, partitions) = inferred;
        if has_declared_columns {
            if let TableKind::Table {
                columns,
                partition_by,
                ..
            } = &mut table_status.kind
            {
                let mut discovered = Vec::new();
                for part_name in &partitions {
                    if let Some(col) = columns.iter_mut().find(|col| {
                        if case_sensitive {
                            col.name == *part_name
                        } else {
                            col.name.eq_ignore_ascii_case(part_name)
                        }
                    }) {
                        col.is_partition = true;
                        discovered.push(col.name.clone());
                    } else if let Some(field) = schema.fields().iter().find(|field| {
                        if case_sensitive {
                            field.name() == part_name
                        } else {
                            field.name().eq_ignore_ascii_case(part_name)
                        }
                    }) {
                        let col_name = field.name().clone();
                        columns.push(sail_common_datafusion::catalog::TableColumnStatus {
                            name: col_name.clone(),
                            data_type: field.data_type().clone(),
                            nullable: field.is_nullable(),
                            comment: None,
                            default: None,
                            generated_always_as: None,
                            identity: None,
                            is_partition: true,
                            is_bucket: false,
                            is_cluster: false,
                            metadata: field
                                .metadata()
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                        });
                        discovered.push(col_name);
                    }
                }
                if !discovered.is_empty() {
                    *partition_by =
                        sail_common_datafusion::catalog::identity_partition_fields(&discovered);
                }
            }
            return Ok(None);
        }
        let metadata = LakeSourceMetadata {
            cluster_by: None,
            schema,
            properties: vec![],
            partition_by: Some(sail_common_datafusion::catalog::identity_partition_fields(
                &partitions,
            )),
        };
        sail_common_datafusion::lakesource::apply_lake_source_metadata_to_table_status(
            table_status,
            metadata,
            false,
            case_sensitive,
        );
        return Ok(None);
    };
    let pointer = sail_common_datafusion::catalog::managed::metadata_location_value(
        resolved
            .status
            .display_properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map(str::to_owned);
    let Some(mut metadata) = lake_source
        .infer_table_metadata(ctx, location, Some(resolved.execution), pointer, request)
        .await
        .map_err(|e| CatalogError::External(e.to_string()))?
    else {
        return Ok(None);
    };
    if request.is_definition() {
        let cluster_by = metadata.cluster_by.take();
        apply_table_definition_metadata(table_status, metadata, case_sensitive);
        return Ok(cluster_by);
    }
    if !use_iceberg_metadata {
        let refresh_properties = matches!(request, TableMetadataRequest::Schema { extended: true })
            && format.eq_ignore_ascii_case("delta");
        sail_common_datafusion::lakesource::apply_lake_source_metadata_to_table_status(
            table_status,
            metadata,
            refresh_properties,
            false,
        );
        return Ok(None);
    }
    let TableKind::Table {
        columns,
        partition_by,
        comment,
        properties,
        ..
    } = &mut table_status.kind
    else {
        return Ok(None);
    };
    *comment = metadata
        .properties
        .iter()
        .find(|(key, _)| key == "comment")
        .map(|(_, value)| value.clone());
    *properties = metadata.properties;
    properties
        .retain(|(key, _)| sail_common_datafusion::catalog::display::is_user_table_property(key));
    properties.sort();
    if !include_columns {
        return Ok(None);
    }
    if let Some(inferred) = metadata.partition_by {
        *partition_by = inferred;
    }
    let mut partition_names = std::collections::HashSet::new();
    let mut bucket_names = std::collections::HashSet::new();
    for field in partition_by.iter() {
        if matches!(field.transform, None | Some(PartitionTransform::Identity)) {
            partition_names.insert(field.column.as_str());
        } else if matches!(field.transform, Some(PartitionTransform::Bucket(_))) {
            bucket_names.insert(field.column.as_str());
        }
    }
    *columns = metadata
        .schema
        .fields()
        .iter()
        .map(|field| sail_common_datafusion::catalog::TableColumnStatus {
            metadata: field.metadata().clone().into(),
            name: field.name().clone(),
            data_type: field.data_type().clone(),
            nullable: field.is_nullable(),
            comment: field
                .metadata()
                .get("comment")
                .or_else(|| field.metadata().get("doc"))
                .cloned(),
            default: None,
            generated_always_as: None,
            identity: None,
            is_partition: partition_names.contains(field.name().as_str()),
            is_bucket: bucket_names.contains(field.name().as_str()),
            is_cluster: false,
        })
        .collect();
    Ok(None)
}

async fn materialize_lake_source_create_metadata(
    ctx: &TaskContext,
    format: &str,
    info: LakeSourceCreateTableInfo,
) -> CatalogResult<LakeSourceCreateTableResult> {
    let registry = ctx.extension::<DataSourceRegistry>().map_err(|e| {
        CatalogError::External(format!(
            "missing DataSourceRegistry for CREATE TABLE on format '{format}': {e}"
        ))
    })?;
    let lake_source = registry.get_lake_source(format).map_err(|e| {
        CatalogError::External(format!(
            "unknown lake source '{format}' for CREATE TABLE: {e}"
        ))
    })?;
    lake_source
        .create_table_metadata(ctx, info)
        .await
        .map_err(CatalogError::DataFusionError)
}

/// The definition of a table that the catalog staged, which the first commit of a write
/// creates at the staged location before the table is registered in the catalog.
pub fn staged_lake_source_create_table_info(
    options: &CreateTableOptions,
    replace: bool,
    lakehouse_table: LakehouseExecutionContext,
    staged: &StagedTableCreate,
) -> CatalogResult<LakeSourceCreateTableInfo> {
    lake_source_create_table_info(
        options,
        replace,
        Some(lakehouse_table),
        Some(DeltaCreateOptions {
            staging_table_id: staged.staging_table_id.clone(),
            staging_context: staged.staging_context.clone(),
            required_properties: staged.required_properties.clone(),
            required_protocol: staged.required_protocol.clone(),
            existing_catalog_schema: None,
        }),
    )
}

/// The definition of the table of a CREATE TABLE statement for the lake source that
/// creates its storage metadata.
fn lake_source_create_table_info(
    options: &CreateTableOptions,
    replace: bool,
    lakehouse_table: Option<LakehouseExecutionContext>,
    delta_create: Option<DeltaCreateOptions>,
) -> CatalogResult<LakeSourceCreateTableInfo> {
    let location = options.location.clone().ok_or_else(|| {
        CatalogError::InvalidArgument(format!(
            "Location is required to create storage metadata for {} tables",
            options.format
        ))
    })?;
    Ok(LakeSourceCreateTableInfo {
        path: location,
        columns: options
            .columns
            .iter()
            .map(LakeSourceCreateTableColumn::from)
            .collect(),
        comment: options.comment.clone(),
        partition_by: options.partition_by.clone(),
        cluster_by: options.cluster_by.clone(),
        properties: options.properties.clone(),
        replace,
        lakehouse_table,
        delta_create,
    })
}

/// Resolves a table location to the local directory that Sail's own table I/O reads and writes:
/// a `file:` URI is converted to a path (percent-decoded, `localhost` authority accepted), a bare
/// path preserves percent signs, and a relative path is resolved against the current directory.
/// Collapse parent segments before touching the filesystem, as file source reads and writes do.
fn local_table_dir(location: &str) -> CatalogResult<Option<std::path::PathBuf>> {
    let dir = crate::utils::resolve_local_table_dir(location, "TRUNCATE TABLE")?;
    Ok(dir.map(crate::utils::normalize_local_table_dir))
}

struct TruncatePartitionColumn {
    name: String,
    field: Option<datafusion::arrow::datatypes::Field>,
    filter: Option<TruncatePartitionFilter>,
}

enum TruncatePartitionFilter {
    Null,
    Value {
        raw_expected: String,
        typed_expected: Option<datafusion_common::ScalarValue>,
    },
}

/// Empties the partition directories of a Hive-partitioned table (`col=value/...`, one level per
/// partition column) and leaves everything else under `dir` in place, as Spark's
/// `TruncateTableCommand` does with the partition locations it gets from the catalog. Each
/// leaf directory is replaced by an empty one, leaving any leaf symlink target alone.
fn clear_partition_dirs(
    dir: &std::path::Path,
    columns: &[TruncatePartitionColumn],
    has_partition_filter: bool,
    data_source: Option<&dyn sail_common_datafusion::datasource::DataSource>,
    partition_time_zone: Option<&str>,
    case_sensitive: bool,
) -> std::io::Result<bool> {
    // Validate all matching branches before modifying any filtered partition.
    // Keep whole-table truncation streaming, including its existing symlink behavior.
    let mut pending = Vec::new();
    let matched = visit_partition_dirs(
        dir,
        columns,
        has_partition_filter,
        data_source,
        partition_time_zone,
        case_sensitive,
        &mut pending,
    )?;
    for leaf in pending {
        replace_with_empty_dir(&leaf)?;
    }
    Ok(matched)
}

fn visit_partition_dirs(
    dir: &std::path::Path,
    columns: &[TruncatePartitionColumn],
    has_partition_filter: bool,
    data_source: Option<&dyn sail_common_datafusion::datasource::DataSource>,
    partition_time_zone: Option<&str>,
    case_sensitive: bool,
    pending: &mut Vec<std::path::PathBuf>,
) -> std::io::Result<bool> {
    let Some((column, rest)) = columns.split_first() else {
        if !has_partition_filter {
            replace_with_empty_dir(dir)?;
        } else {
            pending.push(dir.to_owned());
        }
        return Ok(true);
    };
    if has_partition_filter && std::fs::symlink_metadata(dir)?.is_symlink() {
        return Err(std::io::Error::other(format!(
            "TRUNCATE TABLE PARTITION cannot follow a symlink at {}",
            dir.display()
        )));
    }
    let mut matched = false;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        // `Path::is_dir` follows symlinks, as the table reads do.
        let name = entry.file_name();
        let Some(raw_value) = name.to_str().and_then(|name| {
            sail_common::utils::hive_partition::partition_value_for_column(
                name,
                &column.name,
                case_sensitive,
            )
        }) else {
            continue;
        };
        if !path.is_dir() {
            continue;
        }
        // As in listing scans, recognize the NULL marker before unescaping literals.
        let is_null = raw_value == sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME;
        let matches = match &column.filter {
            None => true,
            Some(TruncatePartitionFilter::Null) => is_null,
            Some(TruncatePartitionFilter::Value {
                raw_expected,
                typed_expected,
            }) => {
                if is_null {
                    false
                } else if let (Some(expected_scalar), Some(field), Some(source)) =
                    (typed_expected.as_ref(), column.field.as_ref(), data_source)
                {
                    source
                        .parse_partition_value(raw_value, field, partition_time_zone)
                        .ok()
                        .flatten()
                        .is_some_and(|actual| actual == *expected_scalar)
                } else {
                    sail_common::utils::hive_partition::unescape_path_name(raw_value)
                        == raw_expected.as_str()
                }
            }
        };
        if matches {
            matched |= visit_partition_dirs(
                &path,
                rest,
                has_partition_filter,
                data_source,
                partition_time_zone,
                case_sensitive,
                pending,
            )?;
        }
    }
    Ok(matched)
}

/// Replaces `dir` with an empty directory that has the same permissions. The old contents are
/// only deleted once the new directory is in place, so a failure leaves the data where it was.
fn replace_with_empty_dir(dir: &std::path::Path) -> std::io::Result<()> {
    let permissions = std::fs::metadata(dir)?.permissions();
    let backup = {
        let name = dir.file_name().unwrap_or_default().to_string_lossy();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        dir.with_file_name(format!(".{name}.truncate-{}-{nanos}", std::process::id()))
    };
    std::fs::rename(dir, &backup)?;
    let created =
        std::fs::create_dir(dir).and_then(|()| std::fs::set_permissions(dir, permissions));
    if let Err(e) = created {
        let _ = std::fs::remove_dir(dir);
        std::fs::rename(&backup, dir)?;
        return Err(e);
    }
    std::fs::remove_dir_all(&backup)
}

fn catalog_sync_alter_options(
    format: &str,
    options: &AlterTableOptions,
) -> CatalogResult<AlterTableOptions> {
    match options {
        AlterTableOptions::UnsetTableProperties { keys, .. } => {
            // Existence was checked against the format metadata before committing.
            Ok(AlterTableOptions::UnsetTableProperties {
                keys: keys.clone(),
                if_exists: true,
            })
        }
        AlterTableOptions::DropCheckConstraint { name, .. } => {
            Ok(AlterTableOptions::UnsetTableProperties {
                keys: vec![format!("delta.constraints.{}", name.to_lowercase())],
                if_exists: true,
            })
        }
        AlterTableOptions::AddCheckConstraint {
            name, expression, ..
        } => {
            if !format.eq_ignore_ascii_case("delta") {
                return Err(CatalogError::NotSupported(format!(
                    "CHECK constraints are not supported for {format} tables"
                )));
            }
            Ok(AlterTableOptions::SetTableProperties {
                properties: vec![(format!("delta.constraints.{name}"), expression.clone())],
            })
        }
        _ => Ok(options.clone()),
    }
}

#[derive(Serialize, Deserialize)]
struct DescribeTableRow {
    col_name: String,
    data_type: String,
    comment: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct ShowCreateTableRow {
    createtab_stmt: String,
}

fn quote_sql_ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn escape_sql_string(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\'', "\\'")
}

fn format_qualified_sql_name(status: &sail_common_datafusion::catalog::TableStatus) -> String {
    status
        .catalog
        .iter()
        .chain(status.database.iter())
        .chain(std::iter::once(&status.name))
        .map(|part| quote_sql_ident(part))
        .collect::<Vec<_>>()
        .join(".")
}

fn format_sql_field_type(field: &datafusion::arrow::datatypes::Field) -> CatalogResult<String> {
    use sail_common::geoarrow::extension::GeoArrowWkbType;
    use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;

    if sail_common_datafusion::uuid::is_uuid_field(field) {
        Ok("UUID".to_string())
    } else if sail_common_datafusion::variant::is_variant_storage_field(field) {
        Ok("VARIANT".to_string())
    } else if field.extension_type_name() == Some(GeoArrowWkbType::NAME) {
        let geo = field
            .try_extension_type::<GeoArrowWkbType>()
            .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?
            .metadata;
        let kind = if geo.edges.is_some() {
            "GEOGRAPHY"
        } else {
            "GEOMETRY"
        };
        let srid = match geo.crs.map(|crs| crs.authority_code()).as_deref() {
            None => "ANY",
            Some("OGC:CRS84") => "4326",
            Some("EPSG:3857") if geo.edges.is_none() => "3857",
            Some("SRID:0") if geo.edges.is_none() => "0",
            Some(crs) => {
                return Err(CatalogError::NotSupported(format!(
                    "unsupported {kind} coordinate reference system: {crs}"
                )));
            }
        };
        Ok(format!("{kind}({srid})"))
    } else if let Some(raw) = field.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY) {
        format_sql_interval_type(field.data_type(), raw)
    } else {
        format_sql_data_type(field.data_type())
    }
}

fn format_sql_interval_type(
    data_type: &datafusion::arrow::datatypes::DataType,
    raw: &str,
) -> CatalogResult<String> {
    use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
    use sail_common::spec::{IntervalFieldType, SparkIntervalMetadata};

    let interval = SparkIntervalMetadata::from_json(raw)
        .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
    if !matches!(
        (interval, data_type),
        (
            SparkIntervalMetadata::YearMonth { .. },
            DataType::Interval(IntervalUnit::YearMonth)
        ) | (
            SparkIntervalMetadata::DayTime { .. },
            DataType::Duration(TimeUnit::Microsecond)
        )
    ) {
        return Err(CatalogError::InvalidArgument(format!(
            "Spark interval metadata does not match Arrow type {data_type}"
        )));
    }
    let unit = |field| match field {
        IntervalFieldType::Year => "YEAR",
        IntervalFieldType::Month => "MONTH",
        IntervalFieldType::Day => "DAY",
        IntervalFieldType::Hour => "HOUR",
        IntervalFieldType::Minute => "MINUTE",
        IntervalFieldType::Second => "SECOND",
    };
    let start = unit(interval.start_field());
    let end = unit(interval.end_field());
    if start == end {
        Ok(format!("INTERVAL {start}"))
    } else {
        Ok(format!("INTERVAL {start} TO {end}"))
    }
}

fn format_sql_data_type(
    data_type: &datafusion::arrow::datatypes::DataType,
) -> CatalogResult<String> {
    use datafusion::arrow::datatypes::{DataType, IntervalUnit, TimeUnit};

    match data_type {
        DataType::Null => Ok("VOID".to_string()),
        DataType::Boolean => Ok("BOOLEAN".to_string()),
        DataType::Int8 => Ok("TINYINT".to_string()),
        DataType::Int16 => Ok("SMALLINT".to_string()),
        DataType::Int32 => Ok("INT".to_string()),
        DataType::Int64 => Ok("BIGINT".to_string()),
        DataType::UInt8 => Ok("SMALLINT".to_string()),
        DataType::UInt16 => Ok("INT".to_string()),
        DataType::UInt32 => Ok("BIGINT".to_string()),
        DataType::UInt64 => Ok("DECIMAL(20, 0)".to_string()),
        DataType::Float16 | DataType::Float32 => Ok("FLOAT".to_string()),
        DataType::Float64 => Ok("DOUBLE".to_string()),
        DataType::Decimal32(p, s)
        | DataType::Decimal64(p, s)
        | DataType::Decimal128(p, s)
        | DataType::Decimal256(p, s) => Ok(format!("DECIMAL({p}, {s})")),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok("STRING".to_string()),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::BinaryView => Ok("BINARY".to_string()),
        DataType::Date32 | DataType::Date64 => Ok("DATE".to_string()),
        DataType::Time32(TimeUnit::Second) => Ok("TIME(0)".to_string()),
        DataType::Time32(TimeUnit::Millisecond) => Ok("TIME(3)".to_string()),
        DataType::Time64(TimeUnit::Microsecond) => Ok("TIME(6)".to_string()),
        DataType::Time64(TimeUnit::Nanosecond) => Ok("TIME(9)".to_string()),
        DataType::Timestamp(TimeUnit::Second, Some(_)) => Ok("TIMESTAMP_LTZ(0)".to_string()),
        DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => Ok("TIMESTAMP_LTZ(3)".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Ok("TIMESTAMP_LTZ".to_string()),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => Ok("TIMESTAMP_LTZ(9)".to_string()),
        DataType::Timestamp(TimeUnit::Second, None) => Ok("TIMESTAMP_NTZ(0)".to_string()),
        DataType::Timestamp(TimeUnit::Millisecond, None) => Ok("TIMESTAMP_NTZ(3)".to_string()),
        DataType::Timestamp(TimeUnit::Microsecond, None) => Ok("TIMESTAMP_NTZ".to_string()),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => Ok("TIMESTAMP_NTZ(9)".to_string()),
        DataType::Interval(IntervalUnit::YearMonth) => Ok("INTERVAL YEAR TO MONTH".to_string()),
        DataType::Interval(IntervalUnit::DayTime) | DataType::Duration(TimeUnit::Microsecond) => {
            Ok("INTERVAL DAY TO SECOND".to_string())
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => Ok("INTERVAL".to_string()),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field) => Ok(format!("ARRAY<{}>", format_sql_field_type(field)?)),
        DataType::Struct(fields) => {
            let formatted = fields
                .iter()
                .map(|field| {
                    let mut entry = format!(
                        "{}: {}",
                        quote_sql_ident(field.name()),
                        format_sql_field_type(field)?
                    );
                    if !field.is_nullable() {
                        entry.push_str(" NOT NULL");
                    }
                    let metadata = field.metadata();
                    if let Some(comment) = metadata.get("comment").or_else(|| metadata.get("doc")) {
                        entry.push_str(&format!(" COMMENT '{}'", escape_sql_string(comment)));
                    }
                    Ok(entry)
                })
                .collect::<CatalogResult<Vec<_>>>()?;
            Ok(format!("STRUCT<{}>", formatted.join(", ")))
        }
        DataType::Map(field, _) => {
            let DataType::Struct(fields) = field.data_type() else {
                return Err(CatalogError::InvalidArgument(
                    "expected a struct field for map data type".to_string(),
                ));
            };
            if fields.len() != 2 {
                return Err(CatalogError::InvalidArgument(
                    "expected a struct field with two fields for map data type".to_string(),
                ));
            }
            Ok(format!(
                "MAP<{}, {}>",
                format_sql_field_type(&fields[0])?,
                format_sql_field_type(&fields[1])?
            ))
        }
        other => Err(CatalogError::NotSupported(format!(
            "unsupported data type in SHOW CREATE TABLE: {other:?}"
        ))),
    }
}

fn format_partition_field_sql(
    field: &sail_common_datafusion::catalog::CatalogPartitionField,
) -> String {
    use sail_common_datafusion::catalog::PartitionTransform;

    let col = quote_sql_ident(&field.column);
    match field.transform.unwrap_or_default() {
        PartitionTransform::Identity => col,
        PartitionTransform::Year => format!("years({col})"),
        PartitionTransform::Month => format!("months({col})"),
        PartitionTransform::Day => format!("days({col})"),
        PartitionTransform::Hour => format!("hours({col})"),
        PartitionTransform::Bucket(n) => format!("bucket({n}, {col})"),
        PartitionTransform::Truncate(w) => format!("truncate({w}, {col})"),
    }
}

fn format_table_column_ddl(
    col: &sail_common_datafusion::catalog::TableColumnStatus,
) -> CatalogResult<String> {
    let field = col.field();
    let sql_type = format_sql_field_type(&field)?;
    let mut def = format!("  {} {sql_type}", quote_sql_ident(&col.name));
    if !col.nullable {
        def.push_str(" NOT NULL");
    }
    if let Some(default) = &col.default {
        def.push_str(&format!(" DEFAULT {default}"));
    }
    if let Some(gen_expr) = &col.generated_always_as {
        def.push_str(&format!(" GENERATED ALWAYS AS ({gen_expr})"));
    }
    if let Some(identity) = &col.identity {
        let mode = if identity.allow_explicit_insert {
            "BY DEFAULT"
        } else {
            "ALWAYS"
        };
        def.push_str(&format!(
            " GENERATED {mode} AS IDENTITY (START WITH {} INCREMENT BY {})",
            identity.start, identity.step
        ));
    }
    if let Some(comment) = &col.comment {
        def.push_str(&format!(" COMMENT '{}'", escape_sql_string(comment)));
    }
    Ok(def)
}

fn is_internal_show_create_property(key: &str) -> bool {
    !is_user_table_property(key) || key == "EXTERNAL"
}

fn format_sql_property_list(
    props: &std::collections::BTreeMap<String, String>,
    redactor: &PropertyRedactor,
) -> CatalogResult<String> {
    let entries = props
        .iter()
        .map(|(key, value)| {
            let value = redactor.value(key, value)?;
            Ok(format!(
                "  '{}' = '{}'",
                escape_sql_string(key),
                escape_sql_string(value)
            ))
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    Ok(entries.join(",\n"))
}

fn format_show_create_table(
    status: &sail_common_datafusion::catalog::TableStatus,
    cluster_by: Option<&[Vec<String>]>,
    as_serde: bool,
    redactor: &PropertyRedactor,
) -> CatalogResult<String> {
    let qualified_name = format_qualified_sql_name(status);
    match &status.kind {
        TableKind::TemporaryView { .. } | TableKind::GlobalTemporaryView { .. } => {
            Err(CatalogError::NotSupported(format!(
                "SHOW CREATE TABLE is not supported on a temporary view: `{}`.",
                status.name
            )))
        }
        TableKind::View {
            definition,
            columns,
            comment,
            properties,
            ..
        } => {
            if as_serde {
                return Err(CatalogError::NotSupported(format!(
                    "SHOW CREATE TABLE AS SERDE is not supported on views: `{}`.",
                    status.name
                )));
            }
            let mut ddl = format!("CREATE VIEW {qualified_name}");
            if !columns.is_empty() {
                ddl.push_str(" (\n");
                let cols = columns
                    .iter()
                    .map(|col| {
                        let mut entry = format!("  {}", quote_sql_ident(&col.name));
                        if let Some(comment) = &col.comment {
                            entry.push_str(&format!(" COMMENT '{}'", escape_sql_string(comment)));
                        }
                        entry
                    })
                    .collect::<Vec<_>>()
                    .join(",\n");
                ddl.push_str(&cols);
                ddl.push(')');
            }
            ddl.push('\n');
            if let Some(comment) = comment {
                ddl.push_str(&format!("COMMENT '{}'\n", escape_sql_string(comment)));
            }
            let user_props: std::collections::BTreeMap<String, String> = properties
                .iter()
                .filter(|(k, _)| !is_internal_show_create_property(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if !user_props.is_empty() {
                ddl.push_str("TBLPROPERTIES (\n");
                ddl.push_str(&format_sql_property_list(&user_props, redactor)?);
                ddl.push_str(")\n");
            }
            ddl.push_str(&format!("AS {definition}\n"));
            Ok(ddl)
        }
        TableKind::Table {
            columns,
            comment,
            constraints: _,
            location,
            format,
            partition_by,
            sort_by,
            bucket_by,
            properties,
            is_external,
        } => {
            if as_serde {
                return Err(CatalogError::NotSupported(format!(
                    "[UNSUPPORTED_SHOW_CREATE_TABLE.ON_DATA_SOURCE_TABLE_WITH_AS_SERDE] SHOW CREATE TABLE AS SERDE is not supported for {format} table `{}`.",
                    status.name
                )));
            }
            let mut ddl = format!("CREATE TABLE {qualified_name}");
            if !columns.is_empty() {
                ddl.push_str(" (\n");
                let entries = columns
                    .iter()
                    .map(format_table_column_ddl)
                    .collect::<CatalogResult<Vec<_>>>()?;
                ddl.push_str(&entries.join(",\n"));
                ddl.push(')');
            }
            ddl.push('\n');
            let external_location = location.as_deref().filter(|_| *is_external);
            let mut options = std::collections::BTreeMap::new();
            let mut user_props = std::collections::BTreeMap::new();
            for (k, v) in properties {
                if let Some(opt_key) = k.strip_prefix("option.") {
                    // Spark rejects duplicate paths when replaying OPTIONS with LOCATION.
                    if external_location.is_some() && opt_key.eq_ignore_ascii_case("path") {
                        continue;
                    }
                    options.insert(opt_key.to_string(), v.clone());
                } else if !is_internal_show_create_property(k) {
                    if format.eq_ignore_ascii_case("iceberg")
                        && (is_metadata_location_key(k.trim())
                            || k.trim()
                                .eq_ignore_ascii_case(PREVIOUS_METADATA_LOCATION_KEY))
                    {
                        continue;
                    }
                    user_props.insert(k.clone(), v.clone());
                }
            }
            ddl.push_str(&format!("USING {}\n", quote_name_if_needed(format)));
            if !options.is_empty() {
                ddl.push_str("OPTIONS (\n");
                ddl.push_str(&format_sql_property_list(&options, redactor)?);
                ddl.push_str(")\n");
            }
            if !partition_by.is_empty() {
                let parts = partition_by
                    .iter()
                    .map(format_partition_field_sql)
                    .collect::<Vec<_>>()
                    .join(", ");
                ddl.push_str(&format!("PARTITIONED BY ({parts})\n"));
            }
            if let Some(cluster_by) = cluster_by {
                if cluster_by.is_empty() {
                    ddl.push_str("CLUSTER BY NONE\n");
                } else {
                    let paths = cluster_by
                        .iter()
                        .map(|path| {
                            path.iter()
                                .map(|part| quote_sql_ident(part))
                                .collect::<Vec<_>>()
                                .join(".")
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    ddl.push_str(&format!("CLUSTER BY ({paths})\n"));
                }
            }
            if let Some(bucket_by) = bucket_by {
                let cols = bucket_by
                    .columns
                    .iter()
                    .map(|c| quote_sql_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                ddl.push_str(&format!("CLUSTERED BY ({cols})\n"));
                if !sort_by.is_empty() {
                    let sorts = sort_by
                        .iter()
                        .map(|s| {
                            format!(
                                "{} {}",
                                quote_sql_ident(&s.column),
                                if s.ascending { "ASC" } else { "DESC" }
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    ddl.push_str(&format!("SORTED BY ({sorts})\n"));
                }
                ddl.push_str(&format!("INTO {} BUCKETS\n", bucket_by.num_buckets));
            }
            if let Some(comment) = comment {
                ddl.push_str(&format!("COMMENT '{}'\n", escape_sql_string(comment)));
            }
            if let Some(location) = external_location {
                ddl.push_str(&format!("LOCATION '{}'\n", escape_sql_string(location)));
            }
            if !user_props.is_empty() {
                ddl.push_str("TBLPROPERTIES (\n");
                ddl.push_str(&format_sql_property_list(&user_props, redactor)?);
                ddl.push_str(")\n");
            }
            Ok(ddl)
        }
    }
}

#[derive(Serialize, Deserialize)]
struct DescribeDatabaseRow {
    info_name: String,
    info_value: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShowTablesRow {
    database: String,
    #[serde(rename = "tableName")]
    table_name: String,
    is_temporary: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShowTableExtendedRow {
    database: String,
    #[serde(rename = "tableName")]
    table_name: String,
    is_temporary: bool,
    information: String,
}

#[derive(Serialize, Deserialize)]
struct ShowFunctionsRow {
    function: String,
}

#[derive(Serialize, Deserialize)]
struct DescribeFunctionRow {
    function_desc: String,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use datafusion::catalog::Session;
    use datafusion::datasource::listing::ListingTableUrl;
    use datafusion::execution::cache::cache_manager::{
        CacheManagerConfig, CachedFileList, ListFilesCache,
    };
    use datafusion::execution::cache::{Cache, TableScopedPath};
    use datafusion::execution::context::SessionConfig;
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::SessionContext;
    use datafusion_common::not_impl_err;
    use datafusion_expr::{LogicalPlan, TableSource};
    use sail_cache::file_listing_cache::MokaFileListingCache;
    use sail_cache::scope::try_listing_table_ref_for_prefix;
    use sail_common_datafusion::catalog::display::{CatalogObjectDisplay, DefaultCatalogDisplay};
    use sail_common_datafusion::catalog::{
        DatabaseStatus, FunctionStatus, TableColumnStatus, TableKind, TableStatus,
    };
    use sail_common_datafusion::datasource::{DataSource, SinkInfo, SourceInfo};
    use sail_common_datafusion::lakesource::{LakeSource, LakeSourceAlterTableOperation};
    use sail_common_datafusion::session::plan::{PlanFormatter, PlanService};
    use serde::{Deserialize, Serialize};

    use super::*;
    use crate::provider::CatalogProvider;

    #[derive(Serialize, Deserialize)]
    struct TestCatalogOutput {
        value: String,
    }

    #[derive(Default)]
    struct TestCatalogObjectDisplay;

    impl CatalogObjectDisplay for TestCatalogObjectDisplay {
        type Catalog = TestCatalogOutput;
        type Database = TestCatalogOutput;
        type Table = TestCatalogOutput;
        type TableColumn = TestCatalogOutput;
        type Function = TestCatalogOutput;

        fn catalog(name: String) -> Self::Catalog {
            TestCatalogOutput { value: name }
        }

        fn database(status: DatabaseStatus) -> Self::Database {
            TestCatalogOutput {
                value: status.database.join("."),
            }
        }

        fn table(status: TableListing) -> Self::Table {
            TestCatalogOutput { value: status.name }
        }

        fn table_column(status: TableColumnStatus) -> Self::TableColumn {
            TestCatalogOutput { value: status.name }
        }

        fn function(status: FunctionStatus) -> Self::Function {
            TestCatalogOutput { value: status.name }
        }
    }

    #[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
    struct TestPlanFormatter;

    impl PlanFormatter for TestPlanFormatter {
        fn data_type_to_simple_string(
            &self,
            _data_type: &datafusion::arrow::datatypes::DataType,
        ) -> datafusion_common::Result<String> {
            Ok("int".to_string())
        }

        fn literal_to_string(
            &self,
            _literal: &datafusion_common::ScalarValue,
            _display_timezone: &str,
        ) -> datafusion_common::Result<String> {
            not_impl_err!("unused in test")
        }

        fn function_to_string(
            &self,
            _name: &str,
            _arguments: Vec<&str>,
            _is_distinct: bool,
        ) -> datafusion_common::Result<String> {
            not_impl_err!("unused in test")
        }
    }

    struct TestProvider {
        table_status: TableStatus,
        alter_error: Option<String>,
        table_exists: bool,
        view_lookup_supported: bool,
    }

    #[async_trait]
    impl CatalogProvider for TestProvider {
        fn get_name(&self) -> &str {
            "test"
        }

        async fn create_database(
            &self,
            _database: &crate::provider::Namespace,
            _options: CreateDatabaseOptions,
        ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
            unreachable!()
        }

        async fn get_database(
            &self,
            database: &crate::provider::Namespace,
        ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
            Err(CatalogError::NotFound(
                CatalogObject::Database,
                Vec::<String>::from(database.clone()).join("."),
            ))
        }

        async fn list_databases(
            &self,
            _prefix: Option<&crate::provider::Namespace>,
        ) -> CatalogResult<Vec<sail_common_datafusion::catalog::DatabaseStatus>> {
            unreachable!()
        }

        async fn drop_database(
            &self,
            _database: &crate::provider::Namespace,
            _options: DropDatabaseOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn create_table(
            &self,
            _database: &crate::provider::Namespace,
            _table: &str,
            _options: CreateTableOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_table(
            &self,
            _database: &crate::provider::Namespace,
            table: &str,
        ) -> CatalogResult<TableStatus> {
            if self.table_exists {
                Ok(self.table_status.clone())
            } else {
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.to_string(),
                ))
            }
        }

        async fn list_tables(
            &self,
            _database: &crate::provider::Namespace,
        ) -> CatalogResult<Vec<TableStatus>> {
            if self.table_exists {
                Ok(vec![self.table_status.clone()])
            } else {
                Ok(vec![])
            }
        }

        async fn drop_table(
            &self,
            _database: &crate::provider::Namespace,
            _table: &str,
            _options: DropTableOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }

        async fn alter_table(
            &self,
            _database: &crate::provider::Namespace,
            _table: &str,
            _options: AlterTableOptions,
        ) -> CatalogResult<()> {
            match &self.alter_error {
                Some(message) => Err(CatalogError::External(message.clone())),
                None => Ok(()),
            }
        }

        async fn create_view(
            &self,
            _database: &crate::provider::Namespace,
            _view: &str,
            _options: CreateViewOptions,
        ) -> CatalogResult<TableStatus> {
            unreachable!()
        }

        async fn get_view(
            &self,
            _database: &crate::provider::Namespace,
            view: &str,
        ) -> CatalogResult<TableStatus> {
            if self.view_lookup_supported {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    view.to_string(),
                ))
            } else {
                Err(CatalogError::NotSupported(
                    "persistent views are not supported".to_string(),
                ))
            }
        }

        async fn list_views(
            &self,
            _database: &crate::provider::Namespace,
        ) -> CatalogResult<Vec<TableStatus>> {
            unreachable!()
        }

        async fn drop_view(
            &self,
            _database: &crate::provider::Namespace,
            _view: &str,
            _options: DropViewOptions,
        ) -> CatalogResult<()> {
            unreachable!()
        }
    }

    struct TestLakeSource;

    #[async_trait]
    impl DataSource for TestLakeSource {
        fn name(&self) -> &str {
            "delta"
        }

        fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
            Some(self)
        }

        async fn create_source(
            &self,
            _ctx: &dyn Session,
            _info: SourceInfo,
        ) -> datafusion_common::Result<Arc<dyn TableSource>> {
            not_impl_err!("unused in test")
        }

        async fn create_writer(
            &self,
            _ctx: &dyn Session,
            _info: SinkInfo,
        ) -> datafusion_common::Result<LogicalPlan> {
            not_impl_err!("unused in test")
        }
    }

    #[async_trait]
    impl LakeSource for TestLakeSource {
        async fn alter_table(
            &self,
            _ctx: &datafusion::execution::TaskContext,
            _path: &str,
            _operation: LakeSourceAlterTableOperation,
            _lakehouse_table: Option<sail_common_datafusion::catalog::LakehouseExecutionContext>,
        ) -> datafusion_common::Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult>
        {
            Ok(Default::default())
        }
    }

    fn test_session_context() -> SessionContext {
        let registry = Arc::new(DataSourceRegistry::new());
        let register_result = registry.register_data_source(Arc::new(TestLakeSource));
        assert!(
            register_result.is_ok(),
            "failed to register test lake source: {register_result:?}"
        );
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let config = SessionConfig::new()
            .with_extension(registry)
            .with_extension(plan_service);
        SessionContext::new_with_config(config)
    }

    fn test_manager(alter_error: Option<&str>) -> CatalogManager {
        test_manager_with_catalog_behavior(alter_error, true, false)
    }

    fn test_manager_with_catalog_behavior(
        alter_error: Option<&str>,
        table_exists: bool,
        view_lookup_supported: bool,
    ) -> CatalogManager {
        let table_status = TableStatus {
            catalog: Some("test".to_string()),
            database: vec!["default".to_string()],
            name: "items".to_string(),
            kind: TableKind::Table {
                columns: vec![TableColumnStatus {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: datafusion::arrow::datatypes::DataType::Int32,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                }],
                comment: None,
                constraints: vec![],
                location: Some("s3://bucket/items".to_string()),
                format: "delta".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: true,
            },
            catalog_metadata: vec![],
        };
        let manager = CatalogManager::try_new(crate::manager::CatalogManagerOptions {
            catalogs: std::iter::once((
                "test".to_string(),
                Arc::new(TestProvider {
                    table_status,
                    alter_error: alter_error.map(ToString::to_string),
                    table_exists,
                    view_lookup_supported,
                }) as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "test".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        });
        assert!(
            manager.is_ok(),
            "failed to construct test catalog manager: {}",
            manager
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default()
        );
        let Ok(manager) = manager else {
            unreachable!();
        };
        manager
    }

    #[tokio::test]
    async fn table_or_view_lookup_treats_unsupported_persistent_views_as_missing() {
        let manager = test_manager_with_catalog_behavior(None, false, false);

        let result = manager.get_table_or_view(&["missing"]).await;
        assert!(
            result.is_err(),
            "expected table-or-view lookup to report missing relation, got success: {result:?}"
        );
        let Err(error) = result else {
            unreachable!();
        };

        assert!(
            matches!(
                error,
                CatalogError::NotFound(CatalogObject::Table, ref message)
                    if message.contains("[TABLE_OR_VIEW_NOT_FOUND]")
                        && message.contains("missing")
            ),
            "unexpected table-or-view error: {error:?}"
        );

        let result = manager.get_view(&["missing"]).await;
        assert!(
            result.is_err(),
            "expected explicit view lookup to stay unsupported, got success: {result:?}"
        );
        let Err(error) = result else {
            unreachable!();
        };
        assert!(
            matches!(error, CatalogError::NotSupported(ref message) if message.contains("persistent views")),
            "unexpected explicit view error: {error:?}"
        );
    }

    #[tokio::test]
    async fn alter_table_returns_error_when_catalog_sync_fails() {
        let ctx = test_session_context();
        let manager = test_manager(Some("catalog sync failed"));
        let command = CatalogCommand::AlterTable {
            table: vec!["items".to_string()],
            if_exists: false,
            options: AlterTableOptions::SetTableProperties {
                properties: vec![("owner".to_string(), "alice".to_string())],
            },
        };

        let result = command.execute(ctx.task_ctx().as_ref(), &manager).await;
        assert!(
            result.is_err(),
            "expected catalog sync failure, got success: {result:?}"
        );
        let Err(error) = result else {
            unreachable!();
        };

        assert!(
            matches!(error, CatalogError::External(message) if message.contains("catalog sync failed"))
        );
    }

    #[test]
    fn test_local_table_dir_converts_file_uris_only() {
        let dir = |location: &str| local_table_dir(location).ok().flatten();
        let spaced = Some(std::path::PathBuf::from("/tmp/a b"));
        assert_eq!(dir("file:///tmp/a%20b"), spaced);
        assert_eq!(dir("FILE:///tmp/a%20b"), spaced);
        assert_eq!(dir("file:/tmp/a%20b"), spaced);
        // `localhost` is an empty authority, as in the table I/O
        assert_eq!(dir("file://localhost/tmp/a%20b"), spaced);
        // a bare path is taken literally, so a real `%` is preserved
        assert_eq!(
            dir("/tmp/a%20b"),
            Some(std::path::PathBuf::from("/tmp/a%20b"))
        );
    }

    #[test]
    fn test_local_table_dir_resolves_relative_paths_against_cwd() {
        let cwd = std::env::current_dir().ok();
        assert!(cwd.is_some());
        let expected = cwd.map(|cwd| cwd.join("spark-warehouse/t"));
        assert_eq!(
            local_table_dir("spark-warehouse/t").ok().flatten(),
            expected
        );
    }

    #[test]
    fn test_local_table_dir_rejects_other_schemes_and_bad_locations() {
        for location in ["s3://bucket/key", "memory:///t", "hdfs://nn/path"] {
            assert!(matches!(local_table_dir(location), Ok(None)), "{location}");
        }
        for location in ["", "file://otherhost/tmp/t"] {
            assert!(local_table_dir(location).is_err(), "{location}");
        }
    }

    #[test]
    fn purge_references_keep_ambiguous_locations_protected()
    -> Result<(), Box<dyn std::error::Error>> {
        let cwd = std::env::current_dir()?;
        assert_eq!(crate::utils::resolve_purge_reference("")?, Some(cwd));
        #[cfg(unix)]
        assert_eq!(
            crate::utils::resolve_purge_reference("file://otherhost/tmp/a%20b")?,
            Some(std::path::PathBuf::from("/tmp/a b"))
        );
        assert!(crate::utils::resolve_purge_reference("file://[invalid/path").is_err());
        Ok(())
    }

    #[test]
    fn test_clear_partition_dirs_handles_escaped_column_names() -> std::io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let part_dir = tmp.path().join("a%3Db=1").join("k%272=x");
        std::fs::create_dir_all(&part_dir)?;
        std::fs::write(part_dir.join("part-0.parquet"), b"data")?;

        let other_column = tmp.path().join("a=b=2").join("k'2=y");
        std::fs::create_dir_all(&other_column)?;
        std::fs::write(other_column.join("part-1.json"), b"data")?;

        let unrelated = tmp.path().join("other=1");
        std::fs::create_dir_all(&unrelated)?;
        std::fs::write(unrelated.join("keep.parquet"), b"keep")?;

        let cols = [
            TruncatePartitionColumn {
                name: "a=b".to_string(),
                field: None,
                filter: None,
            },
            TruncatePartitionColumn {
                name: "k'2".to_string(),
                field: None,
                filter: None,
            },
        ];
        clear_partition_dirs(tmp.path(), &cols, false, None, None, false)?;

        assert!(part_dir.is_dir());
        assert_eq!(std::fs::read_dir(&part_dir)?.count(), 0);
        assert!(other_column.join("part-1.json").is_file());
        assert!(unrelated.join("keep.parquet").is_file());
        Ok(())
    }

    #[tokio::test]
    async fn rejected_ddl_preserves_listing_cache_entries() -> Result<(), Box<dyn std::error::Error>>
    {
        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(
                CacheManagerConfig::default()
                    .with_list_files_cache(Some(Arc::clone(&cache) as Arc<ListFilesCache>)),
            )
            .build_arc()?;
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let config = SessionConfig::new()
            .with_extension(Arc::new(DataSourceRegistry::new()))
            .with_extension(plan_service)
            .with_extension(Arc::clone(&cache));
        let ctx = SessionContext::new_with_config_rt(config, runtime_env);

        let temp = tempfile::tempdir()?;
        let delta_dir = temp.path().join("delta_dir");
        std::fs::create_dir_all(delta_dir.join("_delta_log"))?;

        let table_status = TableStatus {
            catalog: Some("test".to_string()),
            database: vec!["default".to_string()],
            name: "items".to_string(),
            kind: TableKind::Table {
                columns: vec![TableColumnStatus {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: datafusion::arrow::datatypes::DataType::Int32,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                }],
                comment: None,
                constraints: vec![],
                location: Some(delta_dir.to_string_lossy().into_owned()),
                format: "parquet".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: false,
            },
            catalog_metadata: vec![],
        };
        let manager = CatalogManager::try_new(crate::manager::CatalogManagerOptions {
            catalogs: std::iter::once((
                "test".to_string(),
                Arc::new(TestProvider {
                    table_status,
                    alter_error: None,
                    table_exists: true,
                    view_lookup_supported: false,
                }) as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "test".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;

        let file_url = url::Url::from_file_path(&delta_dir)
            .map_err(|()| format!("invalid local path: {}", delta_dir.display()))?;
        let listing_url = ListingTableUrl::try_new(file_url, None)?;
        let task_ctx = ctx.task_ctx();
        let cached_key = TableScopedPath {
            table: try_listing_table_ref_for_prefix(
                &listing_url.object_store(),
                listing_url.prefix(),
                task_ctx.as_ref(),
            ),
            path: listing_url.prefix().clone(),
        };
        cache.put(&cached_key, CachedFileList::new(vec![]));

        // `DropDatabase` with an empty database slice and `cascade: true` must fail without
        // falling back to listing and invalidating default-database tables.
        let empty_db = CatalogCommand::DropDatabase {
            database: vec![],
            options: DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(empty_db.is_err());
        assert!(cache.contains_key(&cached_key));

        // Rejected `TruncateTable` on a `_delta_log` directory must leave cached listings intact.
        let delta_truncate = CatalogCommand::TruncateTable {
            table: vec!["items".to_string()],
            partition: vec![],
            case_sensitive: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(delta_truncate, Err(CatalogError::NotSupported(_))));
        assert!(cache.contains_key(&cached_key));
        Ok(())
    }

    #[tokio::test]
    async fn rename_table_invalidates_old_and_new_locations()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Mutex;

        use tokio::sync::Notify;

        struct RenameGate {
            started: Arc<Notify>,
            release: Arc<Notify>,
            finished: Arc<Notify>,
        }

        struct RenamingProvider {
            tables: Mutex<std::collections::HashMap<(Vec<String>, String), TableStatus>>,
            fail_after_move: Mutex<bool>,
            gate: Mutex<Option<RenameGate>>,
        }

        #[async_trait]
        impl CatalogProvider for RenamingProvider {
            fn get_name(&self) -> &str {
                "hms"
            }

            async fn create_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unreachable!()
            }

            async fn get_database(
                &self,
                database: &crate::provider::Namespace,
            ) -> CatalogResult<DatabaseStatus> {
                Ok(DatabaseStatus {
                    catalog: "hms".to_string(),
                    database: database.clone().into(),
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            }

            async fn list_databases(
                &self,
                _prefix: Option<&crate::provider::Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                Ok(vec![])
            }

            async fn drop_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_table(
                &self,
                database: &crate::provider::Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let key = (Vec::<String>::from(database.clone()), table.to_string());
                self.tables
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| CatalogError::NotFound(CatalogObject::Table, table.to_string()))
            }

            async fn list_tables(
                &self,
                database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                let db = Vec::<String>::from(database.clone());
                let tables = self
                    .tables
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?;
                Ok(tables
                    .iter()
                    .filter(|((table_db, _), _)| table_db == &db)
                    .map(|(_, status)| status.clone())
                    .collect())
            }

            async fn drop_table(
                &self,
                _database: &crate::provider::Namespace,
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
                database: &crate::provider::Namespace,
                table: &str,
                destination_database: &crate::provider::Namespace,
                destination_table: &str,
            ) -> CatalogResult<()> {
                let gate = self
                    .gate
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?
                    .take();
                if let Some(RenameGate {
                    started,
                    release,
                    finished,
                }) = gate
                {
                    started.notify_one();
                    release.notified().await;
                    let res =
                        self.apply_rename(database, table, destination_database, destination_table);
                    finished.notify_one();
                    return res;
                }
                self.apply_rename(database, table, destination_database, destination_table)
            }

            async fn alter_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_view(
                &self,
                _database: &crate::provider::Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    view.to_string(),
                ))
            }

            async fn list_views(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }

            async fn drop_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }
        }

        impl RenamingProvider {
            fn apply_rename(
                &self,
                database: &crate::provider::Namespace,
                table: &str,
                destination_database: &crate::provider::Namespace,
                destination_table: &str,
            ) -> CatalogResult<()> {
                let mut tables = self
                    .tables
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?;
                let old_key = (Vec::<String>::from(database.clone()), table.to_string());
                let mut status = tables.remove(&old_key).ok_or_else(|| {
                    CatalogError::NotFound(CatalogObject::Table, table.to_string())
                })?;
                let new_db = Vec::<String>::from(destination_database.clone());
                status.database = new_db.clone();
                status.name = destination_table.to_string();
                // Simulate HMS moving a managed table's directory on rename.
                if let TableKind::Table { location, .. } = &mut status.kind {
                    *location = Some(format!(
                        "s3://warehouse/{}/{destination_table}",
                        new_db.join("/")
                    ));
                }
                tables.insert((new_db, destination_table.to_string()), status);
                let fail = *self
                    .fail_after_move
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?;
                if fail {
                    return Err(CatalogError::CommitStateUnknown(
                        "simulated lost HMS ack after rename".to_string().into(),
                    ));
                }
                Ok(())
            }
        }

        let cache = Arc::new(MokaFileListingCache::new(None, None));
        let runtime_env = RuntimeEnvBuilder::new()
            .with_cache_manager(
                CacheManagerConfig::default()
                    .with_list_files_cache(Some(Arc::clone(&cache) as Arc<ListFilesCache>)),
            )
            .build_arc()?;
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let config = SessionConfig::new()
            .with_extension(Arc::new(DataSourceRegistry::new()))
            .with_extension(plan_service)
            .with_extension(Arc::clone(&cache));
        let ctx = SessionContext::new_with_config_rt(config, runtime_env);

        let initial_status = TableStatus {
            catalog: Some("hms".to_string()),
            database: vec!["db1".to_string()],
            name: "old_t".to_string(),
            kind: TableKind::Table {
                columns: vec![TableColumnStatus {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: datafusion::arrow::datatypes::DataType::Int32,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                }],
                comment: None,
                constraints: vec![],
                location: Some("s3://warehouse/db1/old_t".to_string()),
                format: "parquet".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: false,
            },
            catalog_metadata: vec![],
        };
        let mut initial_tables = std::collections::HashMap::new();
        initial_tables.insert(
            (vec!["db1".to_string()], "old_t".to_string()),
            initial_status,
        );
        let provider = Arc::new(RenamingProvider {
            tables: Mutex::new(initial_tables),
            fail_after_move: Mutex::new(false),
            gate: Mutex::new(None),
        });
        let manager = CatalogManager::try_new(crate::manager::CatalogManagerOptions {
            catalogs: std::iter::once((
                "hms".to_string(),
                Arc::clone(&provider) as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "hms".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;

        let put = |url_str: &str| -> Result<TableScopedPath, Box<dyn std::error::Error>> {
            let listing_url = ListingTableUrl::parse(url_str)?;
            let task_ctx = ctx.task_ctx();
            let key = TableScopedPath {
                table: try_listing_table_ref_for_prefix(
                    &listing_url.object_store(),
                    listing_url.prefix(),
                    task_ctx.as_ref(),
                ),
                path: listing_url.prefix().clone(),
            };
            cache.put(&key, CachedFileList::new(vec![]));
            Ok(key)
        };
        let old_key = put("s3://warehouse/db1/old_t/")?;
        let new_key = put("s3://warehouse/db1/new_t/")?;
        let sibling_key = put("s3://warehouse/db1/other_t/")?;

        // Rename using unqualified destination (`new_t`), which resolves in `db1` (not `default`).
        CatalogCommand::RenameTable {
            table: vec!["db1".to_string(), "old_t".to_string()],
            destination: vec!["new_t".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;

        assert!(
            !cache.contains_key(&old_key),
            "old table location must be invalidated on rename"
        );
        assert!(
            !cache.contains_key(&new_key),
            "new table location must be invalidated when rename moves the directory"
        );
        assert!(
            cache.contains_key(&sibling_key),
            "unrelated sibling location must remain cached"
        );

        // `CommitStateUnknown` after the server already moved the table must still invalidate
        // both old and destination locations.
        let moved_old_key = put("s3://warehouse/db1/new_t/")?;
        let moved_new_key = put("s3://warehouse/db1/err_t/")?;
        *provider.fail_after_move.lock().map_err(|e| e.to_string())? = true;
        let err = CatalogCommand::RenameTable {
            table: vec!["db1".to_string(), "new_t".to_string()],
            destination: vec!["err_t".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(err, Err(CatalogError::CommitStateUnknown(_))));
        assert!(!cache.contains_key(&moved_old_key));
        assert!(!cache.contains_key(&moved_new_key));
        assert!(cache.contains_key(&sibling_key));
        *provider.fail_after_move.lock().map_err(|e| e.to_string())? = false;

        // Cancelling the command future while rename is in flight must not drop the guard
        // prematurely; the spawned task finishes the rename and invalidates both locations.
        let cancel_old_key = put("s3://warehouse/db1/err_t/")?;
        let cancel_new_key = put("s3://warehouse/db1/final_t/")?;
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        *provider.gate.lock().map_err(|e| e.to_string())? = Some(RenameGate {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            finished: Arc::clone(&finished),
        });
        {
            let task_ctx = ctx.task_ctx();
            let fut = CatalogCommand::RenameTable {
                table: vec!["db1".to_string(), "err_t".to_string()],
                destination: vec!["final_t".to_string()],
                if_exists: false,
            }
            .execute(task_ctx.as_ref(), &manager);
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => return Err("rename should be paused on gate".into()),
                () = started.notified() => {}
            }
        }
        assert!(cache.contains_key(&cancel_old_key));
        assert!(cache.contains_key(&cancel_new_key));

        release.notify_one();
        finished.notified().await;
        for _ in 0..50 {
            if !cache.contains_key(&cancel_old_key) && !cache.contains_key(&cancel_new_key) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!cache.contains_key(&cancel_old_key));
        assert!(!cache.contains_key(&cancel_new_key));
        assert!(cache.contains_key(&sibling_key));

        // `ALTER TABLE IF EXISTS missing RENAME TO ...` must succeed without evicting unrelated keys.
        CatalogCommand::RenameTable {
            table: vec!["db1".to_string(), "missing".to_string()],
            destination: vec!["other_t".to_string()],
            if_exists: true,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(cache.contains_key(&sibling_key));
        Ok(())
    }

    #[tokio::test]
    async fn rename_table_invokes_lake_source_cache_invalidation_only_on_ok_or_unknown()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Mutex;

        use datafusion::prelude::{SessionConfig, SessionContext};
        use sail_common_datafusion::lakesource::TableCacheInvalidator;

        type RecordedInvalidation = (String, Vec<Vec<String>>, Vec<String>);

        struct RecordingLakeSource {
            recorded: Arc<Mutex<Vec<RecordedInvalidation>>>,
        }

        #[async_trait]
        impl DataSource for RecordingLakeSource {
            fn name(&self) -> &str {
                "delta"
            }

            fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
                Some(self)
            }

            async fn create_source(
                &self,
                _ctx: &dyn Session,
                _info: SourceInfo,
            ) -> datafusion::common::Result<Arc<dyn TableSource>> {
                unreachable!()
            }

            async fn create_writer(
                &self,
                _ctx: &dyn Session,
                _info: SinkInfo,
            ) -> datafusion::common::Result<LogicalPlan> {
                unreachable!()
            }
        }

        #[async_trait]
        impl LakeSource for RecordingLakeSource {
            fn prepare_table_cache_invalidation(
                &self,
                _ctx: &TaskContext,
            ) -> Option<TableCacheInvalidator> {
                let recorded = Arc::clone(&self.recorded);
                Some(Box::new(move |provider_id, tables, locations| {
                    if let Ok(mut guard) = recorded.lock() {
                        guard.push((
                            provider_id.to_string(),
                            tables.to_vec(),
                            locations.iter().map(|s| (*s).to_string()).collect(),
                        ));
                    }
                }))
            }
        }

        struct OutcomeProvider {
            next_outcome: Mutex<CatalogResult<()>>,
        }

        #[async_trait]
        impl CatalogProvider for OutcomeProvider {
            fn get_name(&self) -> &str {
                "unity"
            }

            fn canonical_namespace(
                &self,
                database: &crate::provider::Namespace,
            ) -> crate::provider::Namespace {
                if database.tail.is_empty() {
                    crate::provider::Namespace {
                        head: Arc::from("main"),
                        tail: vec![Arc::clone(&database.head)],
                    }
                } else {
                    database.clone()
                }
            }

            fn case_insensitive_identifiers(&self) -> bool {
                true
            }

            async fn create_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unreachable!()
            }

            async fn get_database(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<DatabaseStatus> {
                unreachable!()
            }

            async fn list_databases(
                &self,
                _prefix: Option<&crate::provider::Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unreachable!()
            }

            async fn drop_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
            ) -> CatalogResult<TableStatus> {
                unreachable!("must not call get_table when listing cache is disabled")
            }

            async fn list_tables(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                unreachable!()
            }

            async fn drop_table(
                &self,
                _database: &crate::provider::Namespace,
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
                _database: &crate::provider::Namespace,
                _table: &str,
                _destination_database: &crate::provider::Namespace,
                _destination_table: &str,
            ) -> CatalogResult<()> {
                let mut guard = self
                    .next_outcome
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?;
                std::mem::replace(&mut *guard, Ok(()))
            }

            async fn alter_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn list_views(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                unreachable!()
            }

            async fn drop_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }
        }

        let recorded = Arc::new(Mutex::new(Vec::new()));
        let registry = Arc::new(DataSourceRegistry::new());
        registry.register_data_source(Arc::new(RecordingLakeSource {
            recorded: Arc::clone(&recorded),
        }))?;
        let runtime = Arc::new(
            datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                .with_cache_manager(CacheManagerConfig::default().with_list_files_cache_limit(0))
                .build()?,
        );
        let config = SessionConfig::new()
            .with_extension(Arc::new(PlanService::new(
                Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
                Box::new(TestPlanFormatter),
            )))
            .with_extension(registry);
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        let provider = Arc::new(OutcomeProvider {
            next_outcome: Mutex::new(Ok(())),
        });
        let manager = CatalogManager::try_new(crate::manager::CatalogManagerOptions {
            catalogs: std::iter::once((
                "unity".to_string(),
                Arc::clone(&provider) as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "unity".to_string(),
            default_database: vec!["db1".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;

        // 1. Definitive rejection must NOT invoke snapshot invalidation.
        *provider.next_outcome.lock().map_err(|e| e.to_string())? = Err(
            CatalogError::AlreadyExists(CatalogObject::Table, "dst".into()),
        );
        let err = CatalogCommand::RenameTable {
            table: vec!["db1".into(), "src".into()],
            destination: vec!["dst".into()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(err, Err(CatalogError::AlreadyExists(_, _))));
        assert!(recorded.lock().map_err(|e| e.to_string())?.is_empty());

        // 2. Success invokes invalidation with both canonical and raw source/target names and zero get_table RPCs.
        *provider.next_outcome.lock().map_err(|e| e.to_string())? = Ok(());
        CatalogCommand::RenameTable {
            table: vec!["db1".into(), "src".into()],
            destination: vec!["dst".into()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        {
            let guard = recorded.lock().map_err(|e| e.to_string())?;
            assert_eq!(guard.len(), 1);
            assert_eq!(guard[0].0, "unity");
            assert!(guard[0].1.contains(&vec![
                "unity".into(),
                "main".into(),
                "db1".into(),
                "src".into()
            ]));
            assert!(guard[0].1.contains(&vec![
                "unity".into(),
                "main".into(),
                "db1".into(),
                "dst".into()
            ]));
        }

        // 3. CommitStateUnknown also invokes invalidation.
        *provider.next_outcome.lock().map_err(|e| e.to_string())? = Err(
            CatalogError::CommitStateUnknown("lost reply".to_string().into()),
        );
        let err = CatalogCommand::RenameTable {
            table: vec!["db1".into(), "src".into()],
            destination: vec!["dst".into()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(err, Err(CatalogError::CommitStateUnknown(_))));
        assert_eq!(recorded.lock().map_err(|e| e.to_string())?.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn ddl_credential_eviction_is_cancel_safe_zero_rpc_and_honors_unknown_and_if_exists()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::{
            StorageAccess, StorageCredential, TableStorageCredentials,
        };
        use sail_object_store::{
            ScopedRouteInstall, StorageCredentialFetch, StorageRouteTarget, TableOwnerKey,
            VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
        };
        use tokio::sync::Notify;

        struct DdlGate {
            started: Arc<Notify>,
            release: Arc<Notify>,
            finished: Arc<Notify>,
        }

        struct VendedDdlProvider {
            lookup_rpcs: AtomicUsize,
            next_error: Mutex<Option<CatalogError>>,
            gate: Mutex<Option<DdlGate>>,
        }

        impl VendedDdlProvider {
            async fn run_ddl(&self) -> CatalogResult<()> {
                let gate = self
                    .gate
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?
                    .take();
                if let Some(DdlGate {
                    started,
                    release,
                    finished,
                }) = gate
                {
                    started.notify_one();
                    release.notified().await;
                    let res = self.take_outcome();
                    finished.notify_one();
                    return res;
                }
                self.take_outcome()
            }

            fn take_outcome(&self) -> CatalogResult<()> {
                match self
                    .next_error
                    .lock()
                    .map_err(|e| CatalogError::External(e.to_string()))?
                    .take()
                {
                    Some(err) => Err(err),
                    None => Ok(()),
                }
            }
        }

        #[async_trait]
        impl CatalogProvider for VendedDdlProvider {
            fn get_name(&self) -> &str {
                "vended_cat"
            }

            fn vended_credentials_enabled(&self) -> bool {
                true
            }

            async fn create_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unreachable!()
            }

            async fn get_database(
                &self,
                database: &crate::provider::Namespace,
            ) -> CatalogResult<DatabaseStatus> {
                self.lookup_rpcs.fetch_add(1, Ordering::SeqCst);
                Ok(DatabaseStatus {
                    catalog: "vended_cat".to_string(),
                    database: database.clone().into(),
                    comment: None,
                    location: Some("memory:///w/db1".to_string()),
                    properties: vec![],
                })
            }

            async fn list_databases(
                &self,
                _prefix: Option<&crate::provider::Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unreachable!()
            }

            async fn drop_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                self.run_ddl().await
            }

            async fn create_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_table(
                &self,
                database: &crate::provider::Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                self.lookup_rpcs.fetch_add(1, Ordering::SeqCst);
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    format!("{:?}.{table}", database),
                ))
            }

            async fn list_tables(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                self.lookup_rpcs.fetch_add(1, Ordering::SeqCst);
                Ok(vec![])
            }

            async fn drop_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: DropTableOptions,
            ) -> CatalogResult<()> {
                self.run_ddl().await
            }

            async fn check_rename_table_supported(&self) -> CatalogResult<()> {
                Ok(())
            }

            async fn rename_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _destination_database: &crate::provider::Namespace,
                _destination_table: &str,
            ) -> CatalogResult<()> {
                self.run_ddl().await
            }

            async fn alter_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_view(
                &self,
                _database: &crate::provider::Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    view.to_string(),
                ))
            }

            async fn list_views(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }

            async fn drop_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }
        }

        let provider = Arc::new(VendedDdlProvider {
            lookup_rpcs: AtomicUsize::new(0),
            next_error: Mutex::new(None),
            gate: Mutex::new(None),
        });
        let manager = Arc::new(CatalogManager::try_new(
            crate::manager::CatalogManagerOptions {
                catalogs: std::iter::once((
                    "vended_cat".to_string(),
                    Arc::clone(&provider) as Arc<dyn CatalogProvider>,
                ))
                .collect(),
                default_catalog: "vended_cat".to_string(),
                default_database: vec!["db1".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            },
        )?);
        // Disable case-insensitive fallback so the simulated `RenameTable IF EXISTS` NotFound
        // branch tests direct eviction without triggering a case-insensitive table listing.
        let manager = Arc::new(manager.with_case_sensitive(true));
        // Default Sail sessions (`file_listing_cache.type = none`) configure the list files cache
        // limit to 0 so `get_list_files_cache()` returns `None`.
        let runtime = RuntimeEnvBuilder::new()
            .with_cache_manager(CacheManagerConfig::default().with_list_files_cache_limit(0))
            .build_arc()?;
        assert!(runtime.cache_manager.get_list_files_cache().is_none());
        runtime.register_object_store(&url::Url::parse("memory:///w")?, Arc::new(InMemory::new()));
        let factory: VendedStoreFactory =
            Arc::new(|_| Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>));
        let vended = Arc::new(VendedObjectStores::with_factory(
            VendedRegistryTarget::Generic(Arc::clone(&runtime.object_store_registry)),
            factory,
        ));
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new()
                .with_extension(Arc::new(DataSourceRegistry::new()))
                .with_extension(plan_service)
                .with_extension(Arc::clone(&manager))
                .with_extension(Arc::clone(&vended)),
            runtime,
        );

        let install = |db: &str,
                       tbl: &str|
         -> Result<
            (TableOwnerKey, StorageRouteTarget),
            Box<dyn std::error::Error>,
        > {
            let loc = format!("memory:///w/{db}/{tbl}");
            let owner = TableOwnerKey::new("vended_cat", &[db.to_string()], tbl, false);
            let target = StorageRouteTarget::from_url(&url::Url::parse(&loc)?)?;
            let creds = TableStorageCredentials {
                credential: StorageCredential::GcsOauth {
                    token: "tok".to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::Read,
            };
            let fetch: StorageCredentialFetch =
                Arc::new(|_| Box::pin(async { Err("unused".to_string()) }));
            vended.install_all(
                &owner,
                vec![ScopedRouteInstall::new(target.clone(), creds, fetch)],
            )?;
            Ok((owner, target))
        };
        let has_cred = |owner: &TableOwnerKey, target: &StorageRouteTarget| -> bool {
            vended.contains_access(owner, target, StorageAccess::Read)
        };

        // 1. DropTable: Forbidden preserves, CommitStateUnknown evicts, cancelled caller evicts on completion, zero RPCs.
        let (t1_owner, t1_target) = install("db1", "t1")?;
        *provider.next_error.lock().map_err(|e| e.to_string())? =
            Some(CatalogError::Forbidden("denied".to_string()));
        let res = CatalogCommand::DropTable {
            table: vec!["db1".to_string(), "t1".to_string()],
            case_sensitive: false,
            options: DropTableOptions {
                if_exists: false,
                purge: false,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(res, Err(CatalogError::Forbidden(_))));
        assert!(has_cred(&t1_owner, &t1_target));

        *provider.next_error.lock().map_err(|e| e.to_string())? = Some(
            CatalogError::CommitStateUnknown("lost ack".to_string().into()),
        );
        let res = CatalogCommand::DropTable {
            table: vec!["db1".to_string(), "t1".to_string()],
            case_sensitive: false,
            options: DropTableOptions {
                if_exists: false,
                purge: false,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(res, Err(CatalogError::CommitStateUnknown(_))));
        assert!(!has_cred(&t1_owner, &t1_target));

        let (t1_owner, t1_target) = install("db1", "t1")?;
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        *provider.gate.lock().map_err(|e| e.to_string())? = Some(DdlGate {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            finished: Arc::clone(&finished),
        });
        {
            let task_ctx = ctx.task_ctx();
            let fut = CatalogCommand::DropTable {
                table: vec!["db1".to_string(), "t1".to_string()],
                case_sensitive: false,
                options: DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            }
            .execute(task_ctx.as_ref(), &manager);
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => return Err("drop_table should wait on gate".into()),
                () = started.notified() => {}
            }
        }
        assert!(has_cred(&t1_owner, &t1_target));
        release.notify_one();
        finished.notified().await;
        for _ in 0..50 {
            if !has_cred(&t1_owner, &t1_target) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!has_cred(&t1_owner, &t1_target));

        // 2. RenameTable: Forbidden preserves both; if_exists NotFound evicts source only;
        //    CommitStateUnknown and cancelled-then-completed evict both; zero lookup RPCs.
        let (src_owner, src_target) = install("db1", "src")?;
        let (dst_owner, dst_target) = install("db1", "dst")?;
        *provider.next_error.lock().map_err(|e| e.to_string())? =
            Some(CatalogError::Forbidden("denied".to_string()));
        let res = CatalogCommand::RenameTable {
            table: vec!["db1".to_string(), "src".to_string()],
            destination: vec!["dst".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(res, Err(CatalogError::Forbidden(_))));
        assert!(has_cred(&src_owner, &src_target));
        assert!(has_cred(&dst_owner, &dst_target));

        *provider.next_error.lock().map_err(|e| e.to_string())? = Some(CatalogError::NotFound(
            CatalogObject::Table,
            "src".to_string(),
        ));
        CatalogCommand::RenameTable {
            table: vec!["db1".to_string(), "src".to_string()],
            destination: vec!["dst".to_string()],
            if_exists: true,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!has_cred(&src_owner, &src_target));
        assert!(has_cred(&dst_owner, &dst_target));

        let (src_owner, src_target) = install("db1", "src")?;
        *provider.next_error.lock().map_err(|e| e.to_string())? = Some(
            CatalogError::CommitStateUnknown("lost ack".to_string().into()),
        );
        let res = CatalogCommand::RenameTable {
            table: vec!["db1".to_string(), "src".to_string()],
            destination: vec!["dst".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(res, Err(CatalogError::CommitStateUnknown(_))));
        assert!(!has_cred(&src_owner, &src_target));
        assert!(!has_cred(&dst_owner, &dst_target));

        let (src_owner, src_target) = install("db1", "src")?;
        let (dst_owner, dst_target) = install("db1", "dst")?;
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        *provider.gate.lock().map_err(|e| e.to_string())? = Some(DdlGate {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            finished: Arc::clone(&finished),
        });
        {
            let task_ctx = ctx.task_ctx();
            let fut = CatalogCommand::RenameTable {
                table: vec!["db1".to_string(), "src".to_string()],
                destination: vec!["dst".to_string()],
                if_exists: false,
            }
            .execute(task_ctx.as_ref(), &manager);
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => return Err("rename_table should wait on gate".into()),
                () = started.notified() => {}
            }
        }
        release.notify_one();
        finished.notified().await;
        for _ in 0..50 {
            if !has_cred(&src_owner, &src_target) && !has_cred(&dst_owner, &dst_target) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!has_cred(&src_owner, &src_target));
        assert!(!has_cred(&dst_owner, &dst_target));

        // 3. DropDatabase: Forbidden preserves; CommitStateUnknown & cancelled-then-completed
        //    evict target namespace while keeping sibling database intact; zero lookup RPCs.
        let (db1_owner, db1_target) = install("db1", "a")?;
        let (db2_owner, db2_target) = install("db2", "b")?;
        *provider.next_error.lock().map_err(|e| e.to_string())? =
            Some(CatalogError::Forbidden("denied".to_string()));
        let res = CatalogCommand::DropDatabase {
            database: vec!["db1".to_string()],
            options: DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(res, Err(CatalogError::Forbidden(_))));
        assert!(has_cred(&db1_owner, &db1_target));
        assert!(has_cred(&db2_owner, &db2_target));

        *provider.next_error.lock().map_err(|e| e.to_string())? = Some(
            CatalogError::CommitStateUnknown("lost ack".to_string().into()),
        );
        let res = CatalogCommand::DropDatabase {
            database: vec!["db1".to_string()],
            options: DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(matches!(res, Err(CatalogError::CommitStateUnknown(_))));
        assert!(!has_cred(&db1_owner, &db1_target));
        assert!(has_cred(&db2_owner, &db2_target));

        let (db1_owner, db1_target) = install("db1", "a")?;
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        *provider.gate.lock().map_err(|e| e.to_string())? = Some(DdlGate {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            finished: Arc::clone(&finished),
        });
        {
            let task_ctx = ctx.task_ctx();
            let fut = CatalogCommand::DropDatabase {
                database: vec!["db1".to_string()],
                options: DropDatabaseOptions {
                    if_exists: false,
                    cascade: true,
                },
            }
            .execute(task_ctx.as_ref(), &manager);
            tokio::pin!(fut);
            tokio::select! {
                _ = &mut fut => return Err("drop_database should wait on gate".into()),
                () = started.notified() => {}
            }
        }
        release.notify_one();
        finished.notified().await;
        for _ in 0..50 {
            if !has_cred(&db1_owner, &db1_target) {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!has_cred(&db1_owner, &db1_target));
        assert!(has_cred(&db2_owner, &db2_target));
        assert_eq!(
            provider.lookup_rpcs.load(Ordering::SeqCst),
            0,
            "zero pre/post catalog lookup RPCs must occur when file_listing_cache is disabled"
        );
        Ok(())
    }

    #[tokio::test]
    async fn hydrate_lakehouse_table_metadata_recovers_empty_schema_and_bypasses_populated()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use datafusion::arrow::datatypes::{DataType, Field, Fields, Schema};
        use sail_common_datafusion::catalog::{
            CatalogPartitionField, TableColumnStatus, TableKind, TableStatus,
        };
        use sail_common_datafusion::lakesource::LakeSourceMetadata;

        #[derive(Default)]
        struct HydrationCatalogObjectDisplay;

        impl CatalogObjectDisplay for HydrationCatalogObjectDisplay {
            type Catalog = TestCatalogOutput;
            type Database = TestCatalogOutput;
            type Table = TestCatalogOutput;
            type TableColumn = TestCatalogOutput;
            type Function = TestCatalogOutput;

            fn catalog(name: String) -> Self::Catalog {
                TestCatalogOutput { value: name }
            }

            fn database(status: DatabaseStatus) -> Self::Database {
                TestCatalogOutput {
                    value: status.database.join("."),
                }
            }

            fn table(status: TableListing) -> Self::Table {
                TestCatalogOutput { value: status.name }
            }

            fn table_column(status: TableColumnStatus) -> Self::TableColumn {
                TestCatalogOutput {
                    value: format!(
                        "{}|{}|{}|{}|{}",
                        status.name,
                        status.data_type,
                        status.nullable,
                        status.is_partition,
                        status.comment.as_deref().unwrap_or("")
                    ),
                }
            }

            fn function(status: sail_common_datafusion::catalog::FunctionStatus) -> Self::Function {
                TestCatalogOutput { value: status.name }
            }
        }

        struct HydrationTestLakeSource {
            calls: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl DataSource for HydrationTestLakeSource {
            fn name(&self) -> &str {
                "delta"
            }

            fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
                Some(self)
            }

            async fn create_source(
                &self,
                _ctx: &dyn Session,
                _info: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn TableSource>> {
                not_impl_err!("unused in test")
            }

            async fn create_writer(
                &self,
                _ctx: &dyn Session,
                _info: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                not_impl_err!("unused in test")
            }
        }

        #[async_trait]
        impl LakeSource for HydrationTestLakeSource {
            async fn infer_table_metadata(
                &self,
                _ctx: &datafusion::execution::TaskContext,
                _path: &str,
                _lakehouse_table: Option<
                    sail_common_datafusion::catalog::LakehouseExecutionContext,
                >,
                _metadata_location: Option<String>,
                _request: TableMetadataRequest,
            ) -> datafusion_common::Result<Option<LakeSourceMetadata>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let mut meta = std::collections::HashMap::new();
                meta.insert("comment".to_string(), "nested payload".to_string());
                let schema = Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new(
                        "payload",
                        DataType::Struct(Fields::from(vec![Field::new("k", DataType::Utf8, true)])),
                        true,
                    )
                    .with_metadata(meta),
                    Field::new("dt", DataType::Utf8, true),
                ]));
                Ok(Some(LakeSourceMetadata {
                    cluster_by: None,
                    schema,
                    properties: vec![],
                    partition_by: Some(vec![CatalogPartitionField {
                        column: "dt".to_string(),
                        transform: None,
                    }]),
                }))
            }
        }

        struct HydrationTestProvider {
            empty_table: TableStatus,
            populated_table: TableStatus,
        }

        #[async_trait]
        impl CatalogProvider for HydrationTestProvider {
            fn get_name(&self) -> &str {
                "unity"
            }

            async fn create_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
                unreachable!()
            }

            async fn get_database(
                &self,
                database: &crate::provider::Namespace,
            ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
                Ok(sail_common_datafusion::catalog::DatabaseStatus {
                    catalog: "unity".to_string(),
                    database: Vec::<String>::from(database.clone()),
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            }

            async fn list_databases(
                &self,
                _prefix: Option<&crate::provider::Namespace>,
            ) -> CatalogResult<Vec<sail_common_datafusion::catalog::DatabaseStatus>> {
                unreachable!()
            }

            async fn drop_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_table(
                &self,
                _database: &crate::provider::Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                match table {
                    "empty_cols" => Ok(self.empty_table.clone()),
                    "populated_cols" => Ok(self.populated_table.clone()),
                    other => Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        other.to_string(),
                    )),
                }
            }

            async fn list_tables(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![self.empty_table.clone(), self.populated_table.clone()])
            }

            async fn drop_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: DropTableOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn alter_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_view(
                &self,
                _database: &crate::provider::Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    view.to_string(),
                ))
            }

            async fn list_views(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }

            async fn drop_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let registry = Arc::new(DataSourceRegistry::new());
        registry.register_data_source(Arc::new(HydrationTestLakeSource {
            calls: Arc::clone(&calls),
        }))?;
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<HydrationCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_extension(registry)
                .with_extension(plan_service),
        );

        let empty_table = TableStatus {
            catalog: Some("unity".to_string()),
            database: vec!["dbo".to_string()],
            name: "empty_cols".to_string(),
            catalog_metadata: vec![],
            kind: TableKind::Table {
                columns: vec![],
                comment: None,
                constraints: vec![],
                location: Some("memory:///empty_cols".to_string()),
                format: "delta".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: true,
            },
        };
        let populated_table = TableStatus {
            catalog: Some("unity".to_string()),
            database: vec!["dbo".to_string()],
            name: "populated_cols".to_string(),
            catalog_metadata: vec![],
            kind: TableKind::Table {
                columns: vec![TableColumnStatus {
                    name: "existing".to_string(),
                    data_type: DataType::Int32,
                    nullable: false,
                    comment: Some("from catalog".to_string()),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                    metadata: Default::default(),
                }],
                comment: None,
                constraints: vec![],
                location: Some("memory:///populated_cols".to_string()),
                format: "delta".to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                properties: vec![],
                is_external: true,
            },
        };

        let mut catalogs = HashMap::new();
        catalogs.insert(
            "unity".to_string(),
            Arc::new(HydrationTestProvider {
                empty_table,
                populated_table,
            }) as Arc<dyn CatalogProvider>,
        );
        let manager = CatalogManager::try_new(crate::manager::CatalogManagerOptions {
            catalogs,
            default_catalog: "unity".to_string(),
            default_database: vec!["dbo".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?;
        let task_ctx = ctx.task_ctx();

        let str_val = |col: &datafusion::arrow::array::ArrayRef, row: usize| -> String {
            datafusion::arrow::util::display::array_value_to_string(col, row).unwrap_or_default()
        };

        // DESCRIBE TABLE and LIST COLUMNS refresh authoritative LakeSource columns even when
        // the catalog entry carries stale populated columns.
        let pop_desc = CatalogCommand::DescribeTable {
            redaction: Default::default(),
            table: vec!["dbo".to_string(), "populated_cols".to_string()],
            extended: false,
        }
        .execute(task_ctx.as_ref(), &manager)
        .await?;
        let pop_desc_names: Vec<String> = (0..pop_desc.num_rows())
            .map(|i| str_val(pop_desc.column(0), i))
            .collect();
        assert_eq!(pop_desc_names, vec!["id", "payload", "dt"]);

        let pop_listed = CatalogCommand::ListColumns {
            table: vec!["dbo".to_string(), "populated_cols".to_string()],
        }
        .execute(task_ctx.as_ref(), &manager)
        .await?;
        assert_eq!(pop_listed.num_rows(), 3);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        // DESCRIBE TABLE recovers nested types, comments, and partition columns.
        let desc = CatalogCommand::DescribeTable {
            redaction: Default::default(),
            table: vec!["dbo".to_string(), "empty_cols".to_string()],
            extended: true,
        }
        .execute(task_ctx.as_ref(), &manager)
        .await?;
        let names: Vec<String> = (0..desc.num_rows())
            .map(|i| str_val(desc.column(0), i))
            .collect();
        assert!(names.iter().any(|n| n == "id"));
        assert!(names.iter().any(|n| n == "payload"));
        assert!(names.iter().any(|n| n == "# Partition Information"));
        let payload_idx = names
            .iter()
            .position(|n| n == "payload")
            .ok_or("missing payload row")?;
        assert_eq!(str_val(desc.column(2), payload_idx), "nested payload");

        // LIST COLUMNS recovers nested types, nullability, comments, and partition flags.
        let listed = CatalogCommand::ListColumns {
            table: vec!["dbo".to_string(), "empty_cols".to_string()],
        }
        .execute(task_ctx.as_ref(), &manager)
        .await?;
        assert_eq!(listed.num_rows(), 3);
        let listed_rows: Vec<String> = (0..listed.num_rows())
            .map(|i| str_val(listed.column(0), i))
            .collect();
        assert_eq!(listed_rows[0], "id|Int64|false|false|");
        assert!(listed_rows[1].starts_with("payload|Struct("));
        assert!(listed_rows[1].ends_with("|true|false|nested payload"));
        assert_eq!(listed_rows[2], "dt|Utf8|true|true|");

        // SHOW TABLE EXTENDED hydrates empty-column tables and leaves populated ones untouched.
        let calls_before_show = calls.load(Ordering::SeqCst);
        let extended = CatalogCommand::ShowTableExtended {
            redaction: Default::default(),
            database: vec!["dbo".to_string()],
            pattern: "*".to_string(),
        }
        .execute(task_ctx.as_ref(), &manager)
        .await?;
        assert_eq!(calls.load(Ordering::SeqCst), calls_before_show + 1);
        let empty_idx = (0..extended.num_rows())
            .find(|&i| str_val(extended.column(1), i) == "empty_cols")
            .ok_or("missing empty_cols in SHOW TABLE EXTENDED")?;
        assert!(str_val(extended.column(3), empty_idx).contains("payload"));
        let pop_idx = (0..extended.num_rows())
            .find(|&i| str_val(extended.column(1), i) == "populated_cols")
            .ok_or("missing populated_cols in SHOW TABLE EXTENDED")?;
        assert!(str_val(extended.column(3), pop_idx).contains("existing"));

        Ok(())
    }

    #[test]
    fn format_show_create_table_covers_tables_views_and_serde() -> CatalogResult<()> {
        use datafusion::arrow::datatypes::{DataType, Field, Fields};
        use sail_common_datafusion::catalog::{
            CatalogPartitionField, CatalogTableBucketBy, CatalogTableSort, PartitionTransform,
            TableColumnStatus, TableStatus,
        };

        let struct_type = DataType::Struct(Fields::from(vec![
            Field::new("x", DataType::Int32, false),
            Field::new("y`z", DataType::Utf8, true)
                .with_metadata([("doc".to_string(), "owner's note".to_string())]),
        ]));
        let managed_table = TableStatus {
            catalog: Some("sail".to_string()),
            database: vec!["default".to_string()],
            name: "events".to_string(),
            kind: TableKind::Table {
                columns: vec![
                    TableColumnStatus {
                        metadata: Default::default(),
                        name: "id".to_string(),
                        data_type: DataType::Int64,
                        nullable: false,
                        comment: Some("primary key".to_string()),
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        is_partition: false,
                        is_bucket: true,
                        is_cluster: false,
                    },
                    TableColumnStatus {
                        metadata: Default::default(),
                        name: "payload".to_string(),
                        data_type: struct_type,
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        is_partition: false,
                        is_bucket: false,
                        is_cluster: false,
                    },
                    TableColumnStatus {
                        metadata: Default::default(),
                        name: "dt".to_string(),
                        data_type: DataType::Date32,
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        is_partition: true,
                        is_bucket: false,
                        is_cluster: false,
                    },
                ],
                comment: Some("event log".to_string()),
                constraints: vec![],
                location: Some("/tmp/warehouse/events".to_string()),
                format: "parquet".to_string(),
                partition_by: vec![CatalogPartitionField {
                    column: "dt".to_string(),
                    transform: Some(PartitionTransform::Identity),
                }],
                sort_by: vec![CatalogTableSort {
                    column: "id".to_string(),
                    ascending: false,
                }],
                bucket_by: Some(CatalogTableBucketBy {
                    columns: vec!["id".to_string()],
                    num_buckets: 4,
                }),
                properties: vec![("custom.prop".to_string(), "val".to_string())],
                is_external: false,
            },
            catalog_metadata: vec![],
        };

        let redactor = PropertyRedaction::default().compile()?;
        let ddl = format_show_create_table(&managed_table, None, false, &redactor)?;
        assert!(ddl.contains("CREATE TABLE `sail`.`default`.`events`"));
        assert!(ddl.contains("`id` BIGINT NOT NULL COMMENT 'primary key'"));
        assert!(ddl.contains(
            r"`payload` STRUCT<`x`: INT NOT NULL, `y``z`: STRING COMMENT 'owner\'s note'>"
        ));
        assert!(ddl.contains("USING parquet"));
        assert!(ddl.contains("PARTITIONED BY (`dt`)"));
        assert!(ddl.contains("CLUSTERED BY (`id`)"));
        assert!(ddl.contains("SORTED BY (`id` DESC)"));
        assert!(ddl.contains("INTO 4 BUCKETS"));
        assert!(ddl.contains("COMMENT 'event log'"));
        assert!(!ddl.contains("LOCATION"));
        assert!(ddl.contains("'custom.prop' = 'val'"));

        assert!(matches!(
            format_show_create_table(&managed_table, None, true, &redactor),
            Err(CatalogError::NotSupported(_))
        ));

        let view = TableStatus {
            catalog: Some("sail".to_string()),
            database: vec!["default".to_string()],
            name: "v_events".to_string(),
            kind: TableKind::View {
                resolution_context: None,
                definition: "SELECT id FROM events".to_string(),
                columns: vec![TableColumnStatus {
                    metadata: Default::default(),
                    name: "id".to_string(),
                    data_type: DataType::Int64,
                    nullable: false,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                }],
                comment: Some("my view".to_string()),
                properties: vec![],
            },
            catalog_metadata: vec![],
        };
        let view_ddl = format_show_create_table(&view, None, false, &redactor)?;
        assert!(view_ddl.contains("CREATE VIEW `sail`.`default`.`v_events`"));
        assert!(view_ddl.contains("COMMENT 'my view'"));
        assert!(view_ddl.contains("AS SELECT id FROM events"));
        assert!(matches!(
            format_show_create_table(&view, None, true, &redactor),
            Err(CatalogError::NotSupported(_))
        ));

        Ok(())
    }

    #[test]
    fn clear_partition_dirs_supports_partial_and_full_partition_specs() -> std::io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let y24_m1 = tmp.path().join("year=2024").join("month=1");
        let y24_m2 = tmp.path().join("year=2024").join("month=2");
        let y25_m1 = tmp.path().join("year=2025").join("month=1");
        let y_null_m1 = tmp
            .path()
            .join("year=__HIVE_DEFAULT_PARTITION__")
            .join("month=1");
        for d in [&y24_m1, &y24_m2, &y25_m1, &y_null_m1] {
            std::fs::create_dir_all(d)?;
            std::fs::write(d.join("part-0.parquet"), b"data")?;
        }
        let make_cols = |filters: &[(&str, Option<&str>)]| {
            ["year", "month"]
                .into_iter()
                .map(|name| {
                    let filter = filters
                        .iter()
                        .find(|(col, _)| *col == name)
                        .map(|(_, val)| match val {
                            None => TruncatePartitionFilter::Null,
                            Some(raw) => TruncatePartitionFilter::Value {
                                raw_expected: (*raw).to_string(),
                                typed_expected: None,
                            },
                        });
                    TruncatePartitionColumn {
                        name: name.to_string(),
                        field: None,
                        filter,
                    }
                })
                .collect::<Vec<_>>()
        };

        // Partial partition spec: only year=2024 is cleared.
        clear_partition_dirs(
            tmp.path(),
            &make_cols(&[("year", Some("2024"))]),
            true,
            None,
            None,
            false,
        )?;
        assert!(!y24_m1.join("part-0.parquet").exists());
        assert!(!y24_m2.join("part-0.parquet").exists());
        assert!(y25_m1.join("part-0.parquet").exists());
        assert!(y_null_m1.join("part-0.parquet").exists());

        // Null partition spec: only __HIVE_DEFAULT_PARTITION__ is cleared.
        clear_partition_dirs(
            tmp.path(),
            &make_cols(&[("year", None)]),
            true,
            None,
            None,
            false,
        )?;
        assert!(!y_null_m1.join("part-0.parquet").exists());
        assert!(y25_m1.join("part-0.parquet").exists());

        // Full partition spec on remaining partition.
        clear_partition_dirs(
            tmp.path(),
            &make_cols(&[("year", Some("2025")), ("month", Some("1"))]),
            true,
            None,
            None,
            false,
        )?;
        assert!(!y25_m1.join("part-0.parquet").exists());
        Ok(())
    }

    #[tokio::test]
    async fn create_table_if_not_exists_revalidates_empty_managed_location_at_execution()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use datafusion::execution::SessionStateBuilder;
        use datafusion::prelude::SessionConfig;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{ObjectStoreExt, PutPayload};
        use sail_common_datafusion::catalog::{DatabaseStatus, TableKind, TableStatus};

        use crate::manager::{CatalogManager, CatalogManagerOptions};
        use crate::provider::{CatalogProvider, Namespace};

        struct OccupiedLocationProvider {
            src_exists: AtomicBool,
            create_calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl CatalogProvider for OccupiedLocationProvider {
            fn get_name(&self) -> &str {
                "glue"
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                vec![LakehouseCapability::RequireEmptyManagedLocation]
            }

            async fn create_database(
                &self,
                _database: &Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                Err(CatalogError::NotSupported("create_database".into()))
            }

            async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
                Ok(DatabaseStatus {
                    catalog: "glue".into(),
                    database: database.clone().into(),
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            }

            async fn list_databases(
                &self,
                _prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                Ok(vec![])
            }

            async fn drop_database(
                &self,
                _database: &Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn create_table(
                &self,
                database: &Namespace,
                table: &str,
                options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                self.create_calls.fetch_add(1, Ordering::SeqCst);
                Ok(TableStatus {
                    catalog: Some("glue".into()),
                    database: database.clone().into(),
                    name: table.into(),
                    kind: TableKind::Table {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: options.location,
                        format: options.format,
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        properties: vec![],
                        is_external: options.is_external,
                    },
                    catalog_metadata: vec![],
                })
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                if table == "src" && self.src_exists.load(Ordering::SeqCst) {
                    Ok(TableStatus {
                        catalog: Some("glue".into()),
                        database: database.clone().into(),
                        name: table.into(),
                        kind: TableKind::Table {
                            columns: vec![],
                            comment: None,
                            constraints: vec![],
                            location: Some("memory://warehouse/db1/src".into()),
                            format: "delta".into(),
                            partition_by: vec![],
                            sort_by: vec![],
                            bucket_by: None,
                            properties: vec![],
                            is_external: false,
                        },
                        catalog_metadata: vec![],
                    })
                } else {
                    Err(CatalogError::NotFound(CatalogObject::Table, table.into()))
                }
            }

            async fn list_tables(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }

            async fn drop_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: DropTableOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn alter_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn create_view(
                &self,
                _database: &Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotSupported("create_view".into()))
            }

            async fn get_view(
                &self,
                _database: &Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(CatalogObject::View, view.into()))
            }

            async fn list_views(&self, _database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }

            async fn drop_view(
                &self,
                _database: &Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }
        }

        let store = Arc::new(InMemory::new());
        store
            .put(
                &ObjectPath::from("db1/src/_delta_log/00000000000000000000.json"),
                PutPayload::from_static(b"{}"),
            )
            .await?;

        let provider = Arc::new(OccupiedLocationProvider {
            src_exists: AtomicBool::new(false),
            create_calls: AtomicUsize::new(0),
        });
        let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::collections::HashMap::from([(
                "glue".to_string(),
                provider.clone() as Arc<dyn CatalogProvider>,
            )]),
            default_catalog: "glue".to_string(),
            default_database: vec!["db1".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?);

        let config = SessionConfig::new().with_extension(manager.clone());
        let state = SessionStateBuilder::new().with_config(config).build();
        state
            .runtime_env()
            .register_object_store(&url::Url::parse("memory://warehouse")?, store);
        let task_ctx = state.task_ctx();

        let options = CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some("memory://warehouse/db1/src".to_string()),
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::CreateIfNotExists,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };
        let table = vec!["glue".to_string(), "db1".to_string(), "src".to_string()];

        // 1. After `src` is renamed away before execution, `CREATE TABLE IF NOT EXISTS src`
        //    must reject the occupied implicit managed location instead of registering it.
        let result = prepare_create_table_storage_metadata(
            task_ctx.as_ref(),
            manager.as_ref(),
            &table,
            options.clone(),
            false,
        )
        .await;
        assert!(
            matches!(
                result,
                Err(CatalogError::InvalidArgument(ref msg)) if msg.contains("LOCATION_ALREADY_EXISTS")
            ),
            "expected LOCATION_ALREADY_EXISTS error"
        );
        assert_eq!(provider.create_calls.load(Ordering::SeqCst), 0);

        // 2. When `src` still exists at execution time, `CREATE TABLE IF NOT EXISTS src` is a
        //    no-op and must not reject the table's own occupied location.
        provider.src_exists.store(true, Ordering::SeqCst);
        let prepared = prepare_create_table_storage_metadata(
            task_ctx.as_ref(),
            manager.as_ref(),
            &table,
            options.clone(),
            true,
        )
        .await?;
        assert!(prepared.is_none());

        // 3. `CREATE OR REPLACE TABLE src` planned while `src` existed and executed after `src`
        //    was renamed away (`existed_before == false`) must also reject the occupied location.
        provider.src_exists.store(false, Ordering::SeqCst);
        let replace_options = CreateTableOptions {
            mode: CreateTableMode::CreateOrReplace,
            ..options
        };
        let replace_missing = prepare_create_table_storage_metadata(
            task_ctx.as_ref(),
            manager.as_ref(),
            &table,
            replace_options.clone(),
            false,
        )
        .await;
        assert!(
            matches!(
                replace_missing,
                Err(CatalogError::InvalidArgument(ref msg)) if msg.contains("LOCATION_ALREADY_EXISTS")
            ),
            "expected LOCATION_ALREADY_EXISTS error for absent CreateOrReplace"
        );
        assert_eq!(provider.create_calls.load(Ordering::SeqCst), 0);

        // 4. `CREATE OR REPLACE TABLE src` replacing an existing catalog entry (`existed_before == true`)
        //    is exempt and may reuse the table's own occupied location.
        provider.src_exists.store(true, Ordering::SeqCst);
        let replace_existing = prepare_create_table_storage_metadata(
            task_ctx.as_ref(),
            manager.as_ref(),
            &table,
            replace_options,
            true,
        )
        .await?;
        assert!(replace_existing.is_some());

        Ok(())
    }

    #[tokio::test]
    async fn delta_replace_rejects_provider_without_atomic_replacement_support()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;
        use datafusion::arrow::datatypes::DataType;
        use datafusion::prelude::{SessionConfig, SessionContext};

        use crate::manager::{CatalogManager, CatalogManagerOptions};
        use crate::provider::{
            AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableColumnOptions,
            CreateTableMode, CreateTableOptions, CreateViewOptions, DropDatabaseOptions,
            DropTableOptions, DropViewOptions, Namespace,
        };

        struct NoReplaceProvider {
            drop_called: AtomicBool,
            create_called: AtomicBool,
        }

        #[async_trait]
        impl CatalogProvider for NoReplaceProvider {
            fn get_name(&self) -> &str {
                "noreplace"
            }
            async fn create_database(
                &self,
                _: &Namespace,
                _: CreateDatabaseOptions,
            ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
                unimplemented!()
            }
            async fn get_database(
                &self,
                database: &Namespace,
            ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
                Ok(sail_common_datafusion::catalog::DatabaseStatus {
                    catalog: "noreplace".into(),
                    database: database.clone().into(),
                    comment: None,
                    location: None,
                    properties: vec![],
                })
            }
            async fn list_databases(
                &self,
                _: Option<&Namespace>,
            ) -> CatalogResult<Vec<sail_common_datafusion::catalog::DatabaseStatus>> {
                Ok(vec![])
            }
            async fn drop_database(
                &self,
                _: &Namespace,
                _: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }
            async fn create_table(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                self.create_called.store(true, Ordering::SeqCst);
                Err(CatalogError::NotSupported("create".into()))
            }
            async fn get_table(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(CatalogObject::Table, "t".into()))
            }
            async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }
            async fn drop_table(
                &self,
                _: &Namespace,
                _: &str,
                _: DropTableOptions,
            ) -> CatalogResult<()> {
                self.drop_called.store(true, Ordering::SeqCst);
                Ok(())
            }
            async fn alter_table(
                &self,
                _: &Namespace,
                _: &str,
                _: AlterTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }
            async fn create_view(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }
            async fn get_view(&self, _: &Namespace, view: &str) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    view.to_string(),
                ))
            }
            async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }
            async fn drop_view(
                &self,
                _: &Namespace,
                _: &str,
                _: DropViewOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }
        }

        let provider = Arc::new(NoReplaceProvider {
            drop_called: AtomicBool::new(false),
            create_called: AtomicBool::new(false),
        });
        let manager = CatalogManager::try_new(CatalogManagerOptions {
            catalogs: HashMap::from([(
                "noreplace".to_string(),
                Arc::clone(&provider) as Arc<dyn CatalogProvider>,
            )]),
            default_catalog: "noreplace".into(),
            default_database: vec!["default".into()],
            global_temporary_database: vec!["global_temp".into()],
        })?;
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let session =
            SessionContext::new_with_config(SessionConfig::new().with_extension(plan_service));
        let ctx = session.task_ctx();

        for mode in [CreateTableMode::CreateOrReplace, CreateTableMode::Replace] {
            let cmd = CatalogCommand::CreateTable {
                table: vec!["noreplace".into(), "default".into(), "t".into()],
                options: CreateTableOptions {
                    columns: vec![CreateTableColumnOptions {
                        metadata: Default::default(),
                        name: "id".into(),
                        data_type: DataType::Int64,
                        nullable: false,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                    }],
                    comment: None,
                    constraints: vec![],
                    location: Some("file:///tmp/t".into()),
                    format: "delta".into(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode,
                    properties: vec![],
                    is_external: true,
                    is_write_precondition: false,
                },
            };
            let Err(err) = cmd.execute(&ctx, &manager).await else {
                return Err("expected UnsupportedCapability error".into());
            };
            assert!(
                matches!(err, CatalogError::UnsupportedCapability(_)),
                "expected UnsupportedCapability, got {err:?}"
            );
            assert!(
                err.to_string().contains("atomic Delta table replacement"),
                "unexpected error message: {err}"
            );
        }
        assert!(!provider.drop_called.load(Ordering::SeqCst));
        assert!(!provider.create_called.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn rename_table_if_exists_resolves_case_mismatched_existing_database()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;

        use datafusion::prelude::{SessionConfig, SessionContext};
        use sail_common_datafusion::catalog::display::DefaultCatalogDisplay;
        use sail_common_datafusion::catalog::{DatabaseStatus, TableStatus};

        struct MissingTableInExistingDbProvider;

        #[async_trait::async_trait]
        impl CatalogProvider for MissingTableInExistingDbProvider {
            fn get_name(&self) -> &str {
                "cat"
            }

            async fn create_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unreachable!()
            }

            async fn get_database(
                &self,
                database: &crate::provider::Namespace,
            ) -> CatalogResult<DatabaseStatus> {
                if database.head.as_ref() == "rdb" && database.tail.is_empty() {
                    Ok(DatabaseStatus {
                        catalog: "cat".to_string(),
                        database: vec!["rdb".to_string()],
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
                prefix: Option<&crate::provider::Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                if prefix.is_none() {
                    Ok(vec![DatabaseStatus {
                        catalog: "cat".to_string(),
                        database: vec!["rdb".to_string()],
                        comment: None,
                        location: None,
                        properties: vec![],
                    }])
                } else {
                    Ok(vec![])
                }
            }

            async fn drop_database(
                &self,
                _database: &crate::provider::Namespace,
                _options: DropDatabaseOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_table(
                &self,
                database: &crate::provider::Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                if database.head.as_ref() != "rdb" || !database.tail.is_empty() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ));
                }
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.to_string(),
                ))
            }

            async fn list_tables(
                &self,
                database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                if database.head.as_ref() != "rdb" || !database.tail.is_empty() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ));
                }
                Ok(vec![])
            }

            async fn drop_table(
                &self,
                _database: &crate::provider::Namespace,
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
                database: &crate::provider::Namespace,
                table: &str,
                _destination_database: &crate::provider::Namespace,
                _destination_table: &str,
            ) -> CatalogResult<()> {
                if database.head.as_ref() != "rdb" || !database.tail.is_empty() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ));
                }
                Err(CatalogError::NotFound(
                    CatalogObject::Table,
                    table.to_string(),
                ))
            }

            async fn alter_table(
                &self,
                _database: &crate::provider::Namespace,
                _table: &str,
                _options: AlterTableOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }

            async fn create_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unreachable!()
            }

            async fn get_view(
                &self,
                _database: &crate::provider::Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    view.to_string(),
                ))
            }

            async fn list_views(
                &self,
                _database: &crate::provider::Namespace,
            ) -> CatalogResult<Vec<TableStatus>> {
                Ok(vec![])
            }

            async fn drop_view(
                &self,
                _database: &crate::provider::Namespace,
                _view: &str,
                _options: DropViewOptions,
            ) -> CatalogResult<()> {
                unreachable!()
            }
        }

        let manager = Arc::new(CatalogManager::try_new(
            crate::manager::CatalogManagerOptions {
                catalogs: std::iter::once((
                    "cat".to_string(),
                    Arc::new(MissingTableInExistingDbProvider) as Arc<dyn CatalogProvider>,
                ))
                .collect(),
                default_catalog: "cat".to_string(),
                default_database: vec!["rdb".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            },
        )?);
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_extension(Arc::new(DataSourceRegistry::new()))
                .with_extension(plan_service)
                .with_extension(Arc::clone(&manager)),
        );
        let task_ctx = ctx.task_ctx();

        // Missing table inside an existing database matched case-insensitively succeeds with if_exists=true.
        CatalogCommand::RenameTable {
            table: vec!["RDB".to_string(), "missing".to_string()],
            destination: vec!["RDB".to_string(), "renamed".to_string()],
            if_exists: true,
        }
        .execute(task_ctx.as_ref(), manager.as_ref())
        .await?;

        // Missing database still errors even with if_exists=true.
        let result = CatalogCommand::RenameTable {
            table: vec!["NO_SUCH_DB".to_string(), "missing".to_string()],
            destination: vec!["NO_SUCH_DB".to_string(), "renamed".to_string()],
            if_exists: true,
        }
        .execute(task_ctx.as_ref(), manager.as_ref())
        .await;
        assert!(matches!(
            result,
            Err(CatalogError::NotFound(CatalogObject::Database, _))
        ));
        Ok(())
    }
}

// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::TaskContext;
use sail_cache::scope::{ListingCacheInvalidation, ListingCacheScope};
use sail_common_datafusion::array::serde::ArrowSerializer;
use sail_common_datafusion::catalog::delta::DeltaCreatedVersion;
use sail_common_datafusion::catalog::{
    FunctionStatus, LakehouseExecutionContext, LakehouseOperation, TableAccessCleanupGuard,
    TableKind,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, is_lakehouse_format};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    CloneMetrics, DeltaCreateOptions, LakeSourceCreateTableColumn, LakeSourceCreateTableInfo,
    LakeSourceCreateTableResult,
};
use sail_common_datafusion::session::plan::PlanService;
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    DeltaInPlaceReplaceRequest, LakehouseCreateMaterialization, LakehouseCreatePlan,
    LakehouseCreateRequest, RegisterStagedDeltaTableRequest, TableStorageCredentialsUpdate,
};
use crate::manager::CatalogManager;
use crate::manager::tracker::{CatalogFunctionId, CatalogLogicalPlanId};
use crate::provider::{
    AlterTableOptions, CreateDatabaseOptions, CreateTableColumnOptions, CreateTableMode,
    CreateTableOptions, CreateTemporaryViewOptions, CreateViewOptions, DropDatabaseOptions,
    DropTableOptions, DropTemporaryViewOptions, DropViewOptions, StagedTableCreate,
};
use crate::storage_credentials::{
    begin_table_access_and_install_credentials, install_create_plan_storage_credentials,
    install_execution_storage_credentials, install_replacement_storage_credentials,
    install_table_storage_credentials, prepare_database_storage_credentials_eviction,
    prepare_resolved_table_storage_credentials_eviction,
    prepare_table_storage_credentials_eviction,
};
use crate::utils::{quote_names_if_needed, quote_namespace_if_needed};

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
    CreateTable {
        table: Vec<String>,
        options: CreateTableOptions,
    },
    CloneTable {
        target: CloneTarget,
        source: Vec<String>,
        location: Option<String>,
        mode: sail_common::spec::CreateTableMode,
        is_external: bool,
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
    },
    TruncateTable {
        table: Vec<String>,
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
            CatalogCommand::CreateTable { .. } => "CreateTable",
            CatalogCommand::CloneTable { .. } => "CloneTable",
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
            CatalogCommand::CreateTemporaryView { .. } => "CreateTemporaryView",
            CatalogCommand::CreateView { .. } => "CreateView",
            CatalogCommand::DescribeTable { .. } => "DescribeTable",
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
            | CatalogCommand::RegisterTableFunction { .. } => display.empty().schema()?,
            CatalogCommand::CurrentCatalog | CatalogCommand::CurrentDatabase => {
                display.strings().schema()?
            }
            CatalogCommand::DescribeTable { .. } => {
                ArrowSerializer::default().schema::<DescribeTableRow>()?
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
            | CatalogCommand::DropTable { .. }
            | CatalogCommand::AlterTable { .. }
            | CatalogCommand::RenameTable { .. }
            | CatalogCommand::DropFunction { .. }
            | CatalogCommand::DropTemporaryView { .. }
            | CatalogCommand::DropView { .. }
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
                let (provider, ns) = manager.resolve_database(&database)?;
                let cache_scope = options
                    .cascade
                    .then(|| ListingCacheScope::resolve(ctx))
                    .flatten();
                let cred_eviction =
                    prepare_database_storage_credentials_eviction(ctx, manager, &database);
                if cache_scope.is_some() || cred_eviction.is_some() {
                    tokio::spawn(async move {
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
                        let result = provider.drop_database(&ns, options).await;
                        if matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                            && let Some(evict) = cred_eviction
                        {
                            evict.evict();
                        }
                        result
                    })
                    .await
                    .map_err(|e| {
                        CatalogError::External(format!("DROP DATABASE task failed: {e}"))
                    })??;
                } else {
                    provider.drop_database(&ns, options).await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::CreateTable { table, options } => {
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
                        properties: plan.properties,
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
                    if !stage_options.is_external {
                        let existing_table = manager.get_table_or_view(&table).await.ok();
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
                            ..
                        }) = existing_table.as_ref().map(|status| &status.kind)
                        {
                            stage_options.location = Some(existing_location.clone());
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
                        let replace_result =
                            execute_empty_table_replacement(ctx, "iceberg", staged.replacement)
                                .await;
                        cleanup_guard.run_now();
                        replace_result?;
                        return Ok(display.bools().to_record_batch(vec![true])?);
                    }
                }
                let existed_before = if options.mode.ignore_if_exists() {
                    match manager.get_table_or_view(&table).await {
                        Ok(_) => true,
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
                let is_write_precondition = options.is_write_precondition;
                let original_columns = options.columns.clone();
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
                    cleanup_guard.run_now();
                    (registered?, TableStorageCredentialsUpdate::NotLoaded)
                } else {
                    let created = manager.create_table_with_credentials(&table, options).await;
                    cleanup_guard.run_now();
                    created?
                };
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
                if !existed_before && !is_write_precondition {
                    prepare_created_table_storage_metadata(
                        ctx,
                        manager,
                        &table,
                        &status,
                        &create_plan,
                        &original_columns,
                    )
                    .await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::CloneTable {
                target,
                source,
                location,
                mode,
                is_external,
            } => {
                let metrics = super::clone::clone_table(
                    ctx,
                    manager,
                    target,
                    source,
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
                let table = manager.get_table_or_view(&table).await?;
                display.tables().to_record_batch(vec![table])?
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
            CatalogCommand::ShowTableExtended { database, pattern } => {
                let rows = manager
                    .list_tables_and_views(&database, Some(pattern.as_str()))
                    .await?;
                let formatter = service.plan_formatter();
                let mut out = Vec::with_capacity(rows.len());
                for mut row in rows {
                    let mut table_name = Vec::new();
                    if let Some(catalog) = &row.catalog {
                        table_name.push(catalog.clone());
                    }
                    table_name.extend(row.database.iter().cloned());
                    table_name.push(row.name.clone());
                    hydrate_lakehouse_table_metadata(
                        ctx,
                        manager,
                        &table_name,
                        &mut row,
                        true,
                        false,
                    )
                    .await?;
                    out.push(ShowTableExtendedRow {
                        database: quote_names_if_needed(&row.database),
                        table_name: row.name.clone(),
                        is_temporary: row.kind.is_temporary(),
                        information: row.show_table_extended_information(formatter)?,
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
                display.tables().to_record_batch(rows)?
            }
            CatalogCommand::ListViews { database, pattern } => {
                let rows = manager
                    .list_views_and_temporary_views(&database, pattern.as_deref())
                    .await?;
                display.tables().to_record_batch(rows)?
            }
            CatalogCommand::DropTable { table, options } => {
                // Gate the pre-drop lookup on an active listing cache so default
                // (`file_listing_cache = none`) sessions make zero extra catalog RPCs.
                // Use `get_table` (not `get_table_or_view`) so a temporary view of the same name
                // does not shadow the catalog table that `drop_table` actually drops. Run the
                // drop, listing-cache guard, and vended-credential eviction in a
                // completion-preserving task whenever either is active so caller cancellation
                // cannot release the guard prematurely or skip credential eviction.
                let (provider, ns, name) = manager.resolve_object(&table)?;
                let cache_scope = ListingCacheScope::resolve(ctx);
                let cred_eviction =
                    prepare_table_storage_credentials_eviction(ctx, manager, &table);
                if cache_scope.is_some() || cred_eviction.is_some() {
                    tokio::spawn(async move {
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
                        let result = provider.drop_table(&ns, &name, options).await;
                        if matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                            && let Some(evict) = cred_eviction
                        {
                            evict.evict();
                        }
                        result
                    })
                    .await
                    .map_err(|e| {
                        CatalogError::External(format!("DROP TABLE task failed: {e}"))
                    })??;
                } else {
                    provider.drop_table(&ns, &name, options).await?;
                }
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::RenameTable {
                table,
                destination,
                if_exists,
            } => {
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
                if cache_scope.is_some() || source_evict.is_some() || target_evict.is_some() {
                    tokio::spawn(async move {
                        let old_location = if cache_scope.is_some() {
                            match provider.get_table(source.database(), source.table()).await {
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
                                source.database(),
                                source.table(),
                                target.database(),
                                target.table(),
                            )
                            .await;
                        let is_missing_if_exists = if_exists
                            && matches!(
                                &result,
                                Err(CatalogError::NotFound(CatalogObject::Table, _))
                            );
                        if (matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                            || is_missing_if_exists)
                            && let Some(evict) = source_evict
                        {
                            evict.evict();
                        }
                        if matches!(&result, Ok(()) | Err(CatalogError::CommitStateUnknown(_)))
                            && let Some(evict) = target_evict
                        {
                            evict.evict();
                        }
                        // Attempt destination readback and invalidation whenever the source was
                        // not definitively missing, covering both `Ok(())` and indeterminate
                        // errors (e.g. `CommitStateUnknown` after the server already moved the
                        // directory).
                        if let Some(cache_scope) = &cache_scope
                            && !is_missing_if_exists
                            && let Ok(status) =
                                provider.get_table(target.database(), target.table()).await
                            && let TableKind::Table {
                                location: Some(new_loc),
                                ..
                            } = status.kind
                            && old_location.as_deref() != Some(new_loc.as_str())
                        {
                            cache_scope.invalidate_location(&new_loc);
                        }
                        if is_missing_if_exists { Ok(()) } else { result }
                    })
                    .await
                    .map_err(|e| {
                        CatalogError::External(format!("RENAME TABLE task failed: {e}"))
                    })??;
                } else {
                    match provider
                        .rename_table(
                            source.database(),
                            source.table(),
                            target.database(),
                            target.table(),
                        )
                        .await
                    {
                        Ok(()) => {}
                        Err(CatalogError::NotFound(CatalogObject::Table, _)) if if_exists => {}
                        Err(e) => return Err(e),
                    }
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

                manager.validate_alter_table(&table, &options)?;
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
                    if !is_lakehouse_format(&format) {
                        manager.alter_table(&table, options).await?;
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
                    &table,
                    &mut table_status,
                    false,
                    false,
                )
                .await?;
                let rows = table_status.kind.columns();
                display.table_columns().to_record_batch(rows)?
            }
            CatalogCommand::DescribeTable { table, extended } => {
                let mut table_status = manager.get_table_or_view(&table).await?;
                hydrate_lakehouse_table_metadata(
                    ctx,
                    manager,
                    &table,
                    &mut table_status,
                    false,
                    extended,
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

                    for (key, value) in table_status.describe_extended_metadata() {
                        rows.push(DescribeTableRow {
                            col_name: key,
                            data_type: value,
                            comment: None,
                        });
                    }
                }

                serializer.build_record_batch(&rows)?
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
            CatalogCommand::TruncateTable { table } => {
                // Resolve views first, as Spark does, so that a temporary view cannot
                // redirect the command to a table of the same name.
                let status = manager.get_table_or_view(&table).await?;
                let TableKind::Table {
                    location,
                    format,
                    partition_by,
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
                    tokio::task::spawn_blocking(move || -> CatalogResult<()> {
                        // Like Spark, recreate the directory if it is gone.
                        if !dir.exists() {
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
                        if partition_columns.is_empty() {
                            replace_with_empty_dir(&dir)
                        } else {
                            clear_partition_dirs(&dir, &partition_columns)
                        }
                        .map_err(|e| {
                            CatalogError::External(format!(
                                "failed to truncate table directory at {}: {e}",
                                dir.display()
                            ))
                        })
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
        match manager.get_table_or_view(table).await {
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

    let LakehouseCreateMaterialization::BeforeCatalogLakeSource { context, .. } =
        &create_plan.materialization
    else {
        return Ok(Some(PreparedTableCreate {
            options,
            create_plan,
            created_metadata: None,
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
    let info = lake_source_create_table_info(
        &options,
        options.mode.is_replace(),
        context.as_deref().cloned(),
        delta_create,
    )?;
    let metadata = materialize_lake_source_create_metadata(ctx, &options.format, info).await?;
    let created_metadata = metadata.created_metadata;
    if let Some(schema) = metadata.schema {
        let declared_columns = std::mem::take(&mut options.columns);
        let mut declared_by_lower: std::collections::HashMap<String, &CreateTableColumnOptions> =
            std::collections::HashMap::with_capacity(declared_columns.len());
        for col in &declared_columns {
            declared_by_lower
                .entry(col.name.to_lowercase())
                .or_insert(col);
        }
        options.columns = schema
            .fields()
            .iter()
            .map(|field| {
                let mut col = CreateTableColumnOptions::from(field.as_ref());
                if !sail_common_datafusion::variant::is_variant_storage_field(field.as_ref()) {
                    let declared = declared_columns
                        .iter()
                        .find(|c| c.name == *field.name())
                        .or_else(|| declared_by_lower.get(&field.name().to_lowercase()).copied());
                    if let Some(declared) = declared {
                        col.data_type = preserve_create_column_timestamp_timezone(
                            &declared.data_type,
                            &col.data_type,
                        );
                    }
                }
                col
            })
            .collect();
    }
    if let Some(partition_by) = metadata.partition_by {
        options.partition_by = partition_by;
    }
    if let Some(authoritative_comment) = metadata.comment {
        options.comment = authoritative_comment;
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
        cleanup_guard,
    }))
}

async fn prepare_created_table_storage_metadata(
    ctx: &TaskContext,
    manager: &CatalogManager,
    table: &[String],
    status: &sail_common_datafusion::catalog::TableStatus,
    create_plan: &LakehouseCreatePlan,
    original_columns: &[CreateTableColumnOptions],
) -> CatalogResult<()> {
    let LakehouseCreateMaterialization::AfterCatalogLakeSource { mode, .. } =
        &create_plan.materialization
    else {
        return Ok(());
    };
    let sail_common_datafusion::catalog::TableKind::Table {
        columns,
        comment,
        location: Some(location),
        format,
        partition_by,
        properties,
        is_external,
        ..
    } = &status.kind
    else {
        return Ok(());
    };

    if matches!(
        *mode,
        crate::provider::LakeSourceCreateMetadataMode::PathManaged
    ) && *is_external
    {
        return Ok(());
    }
    let lakehouse_table = match *mode {
        crate::provider::LakeSourceCreateMetadataMode::PathManaged => None,
        crate::provider::LakeSourceCreateMetadataMode::CatalogCoordinated => {
            let resolved = manager
                .resolve_lakehouse_table_status(
                    table,
                    status,
                    sail_common_datafusion::catalog::LakehouseOperation::Create,
                )
                .await?;
            install_table_storage_credentials(
                ctx,
                table,
                &resolved,
                resolved.initial_credentials.clone(),
            )
            .await?;
            Some(resolved.execution)
        }
    };

    let columns = if !original_columns.is_empty() {
        original_columns
            .iter()
            .map(LakeSourceCreateTableColumn::from)
            .collect()
    } else {
        columns
            .iter()
            .map(LakeSourceCreateTableColumn::from)
            .collect()
    };
    materialize_lake_source_create_metadata(
        ctx,
        format,
        LakeSourceCreateTableInfo {
            path: location.clone(),
            columns,
            comment: comment.clone(),
            partition_by: partition_by.clone(),
            properties: properties.clone(),
            replace: false,
            lakehouse_table,
            delta_create: None,
        },
    )
    .await
    .map(|_| ())
}

fn preserve_create_column_timestamp_timezone(
    declared: &datafusion::arrow::datatypes::DataType,
    inferred: &datafusion::arrow::datatypes::DataType,
) -> datafusion::arrow::datatypes::DataType {
    use datafusion::arrow::datatypes::DataType;
    if sail_common_datafusion::variant::is_marked_variant_storage_type(declared)
        || sail_common_datafusion::variant::is_marked_variant_storage_type(inferred)
    {
        return inferred.clone();
    }
    match (declared, inferred) {
        (DataType::Timestamp(u1, Some(declared_tz)), DataType::Timestamp(u2, Some(_)))
            if u1 == u2 =>
        {
            DataType::Timestamp(*u2, Some(Arc::clone(declared_tz)))
        }
        (DataType::Struct(old_fields), DataType::Struct(new_fields)) => {
            let fields = new_fields
                .iter()
                .map(|nf| {
                    if sail_common_datafusion::variant::is_variant_storage_field(nf) {
                        return Arc::clone(nf);
                    }
                    let old_match =
                        old_fields
                            .iter()
                            .find(|of| of.name() == nf.name())
                            .or_else(|| {
                                let lower = nf.name().to_lowercase();
                                old_fields
                                    .iter()
                                    .find(|of| of.name().to_lowercase() == lower)
                            });
                    if let Some(of) = old_match {
                        let dt = preserve_create_column_timestamp_timezone(
                            of.data_type(),
                            nf.data_type(),
                        );
                        Arc::new(nf.as_ref().clone().with_data_type(dt))
                    } else {
                        Arc::clone(nf)
                    }
                })
                .collect::<Vec<_>>();
            DataType::Struct(fields.into())
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::List(new_e),
        ) if !sail_common_datafusion::variant::is_variant_storage_field(new_e) => {
            let dt =
                preserve_create_column_timestamp_timezone(old_e.data_type(), new_e.data_type());
            DataType::List(Arc::new(new_e.as_ref().clone().with_data_type(dt)))
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::LargeList(new_e),
        ) if !sail_common_datafusion::variant::is_variant_storage_field(new_e) => {
            let dt =
                preserve_create_column_timestamp_timezone(old_e.data_type(), new_e.data_type());
            DataType::LargeList(Arc::new(new_e.as_ref().clone().with_data_type(dt)))
        }
        (
            DataType::List(old_e)
            | DataType::LargeList(old_e)
            | DataType::FixedSizeList(old_e, _)
            | DataType::ListView(old_e)
            | DataType::LargeListView(old_e),
            DataType::FixedSizeList(new_e, size),
        ) if !sail_common_datafusion::variant::is_variant_storage_field(new_e) => {
            let dt =
                preserve_create_column_timestamp_timezone(old_e.data_type(), new_e.data_type());
            DataType::FixedSizeList(Arc::new(new_e.as_ref().clone().with_data_type(dt)), *size)
        }
        (DataType::Map(old_entries, _), DataType::Map(new_entries, sorted)) => {
            if let (DataType::Struct(old_kv), DataType::Struct(new_kv)) =
                (old_entries.data_type(), new_entries.data_type())
                && let ([ok, ov], [nk, nv]) = (old_kv.as_ref(), new_kv.as_ref())
            {
                let k_dt = if sail_common_datafusion::variant::is_variant_storage_field(nk) {
                    nk.data_type().clone()
                } else {
                    preserve_create_column_timestamp_timezone(ok.data_type(), nk.data_type())
                };
                let v_dt = if sail_common_datafusion::variant::is_variant_storage_field(nv) {
                    nv.data_type().clone()
                } else {
                    preserve_create_column_timestamp_timezone(ov.data_type(), nv.data_type())
                };
                let updated_kv = vec![
                    Arc::new(nk.as_ref().clone().with_data_type(k_dt)),
                    Arc::new(nv.as_ref().clone().with_data_type(v_dt)),
                ];
                DataType::Map(
                    Arc::new(
                        new_entries
                            .as_ref()
                            .clone()
                            .with_data_type(DataType::Struct(updated_kv.into())),
                    ),
                    *sorted,
                )
            } else {
                inferred.clone()
            }
        }
        _ => inferred.clone(),
    }
}

async fn hydrate_lakehouse_table_metadata(
    ctx: &TaskContext,
    manager: &CatalogManager,
    table: &[String],
    table_status: &mut sail_common_datafusion::catalog::TableStatus,
    only_if_columns_empty: bool,
    refresh_properties: bool,
) -> CatalogResult<()> {
    let (location, format) = match &table_status.kind {
        TableKind::Table {
            columns,
            location: Some(location),
            format,
            ..
        } if (!only_if_columns_empty || columns.is_empty()) && is_lakehouse_format(format) => {
            (location.clone(), format.clone())
        }
        _ => return Ok(()),
    };
    let Ok(registry) = ctx.extension::<DataSourceRegistry>() else {
        return Ok(());
    };
    let Some(lake_source) = registry
        .get_lake_source_if_supported(&format)
        .map_err(|e| CatalogError::External(e.to_string()))?
    else {
        return Ok(());
    };
    let resolved = manager
        .resolve_lakehouse_table_status(
            table,
            table_status,
            sail_common_datafusion::catalog::LakehouseOperation::Read,
        )
        .await?;
    if !matches!(
        resolved.execution.pointer,
        sail_common_datafusion::catalog::MetadataPointerAuthority::StorageDiscovery
            | sail_common_datafusion::catalog::MetadataPointerAuthority::DeltaRatifiedCommits
    ) {
        return Ok(());
    }
    install_table_storage_credentials(ctx, table, &resolved, resolved.initial_credentials.clone())
        .await?;
    let Some(metadata) = lake_source
        .infer_table_metadata(ctx, &location, Some(resolved.execution))
        .await
        .map_err(|e| CatalogError::External(e.to_string()))?
    else {
        return Ok(());
    };
    sail_common_datafusion::lakesource::apply_lake_source_metadata_to_table_status(
        table_status,
        metadata,
        refresh_properties && format.eq_ignore_ascii_case("delta"),
        false,
    );
    Ok(())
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
        properties: options.properties.clone(),
        replace,
        lakehouse_table,
        delta_create,
    })
}

/// Resolves a table location to the local directory that Sail's own table I/O reads and writes:
/// a `file:` URI is converted to a path (percent-decoded, `localhost` authority accepted), a bare
/// path is taken literally, and a relative path is resolved against the current directory.
/// A location with any other scheme is not local.
fn local_table_dir(location: &str) -> CatalogResult<Option<std::path::PathBuf>> {
    if location
        .get(..5)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file:"))
    {
        let path = url::Url::parse(location)
            .ok()
            .and_then(|url| url.to_file_path().ok());
        return match path {
            Some(path) => Ok(Some(path)),
            None => Err(CatalogError::External(format!(
                "TRUNCATE TABLE cannot resolve the table location {location} to a local path"
            ))),
        };
    }
    if location.split_once(':').is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    }) {
        return Ok(None);
    }
    if location.is_empty() {
        return Err(CatalogError::External(
            "TRUNCATE TABLE requires a non-empty table location".to_string(),
        ));
    }
    let path = std::path::PathBuf::from(location);
    if path.is_absolute() {
        return Ok(Some(path));
    }
    let cwd = std::env::current_dir().map_err(|e| {
        CatalogError::External(format!("TRUNCATE TABLE cannot resolve table location: {e}"))
    })?;
    Ok(Some(cwd.join(path)))
}

/// Empties the partition directories of a Hive-partitioned table (`col=value/...`, one level per
/// partition column) and leaves everything else under `dir` in place, as Spark's
/// `TruncateTableCommand` does with the partition locations it gets from the catalog. Each
/// partition directory is replaced by an empty one, so a symlinked partition becomes a plain
/// directory and its target is left alone.
fn clear_partition_dirs(dir: &std::path::Path, columns: &[String]) -> std::io::Result<()> {
    let Some((column, rest)) = columns.split_first() else {
        return replace_with_empty_dir(dir);
    };
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        // `Path::is_dir` follows symlinks, as the table reads do.
        let is_partition = path.is_dir()
            && entry.file_name().to_str().is_some_and(|name| {
                sail_common::utils::hive_partition::partition_value_for_column(name, column, false)
                    .is_some()
            });
        if is_partition {
            clear_partition_dirs(&path, rest)?;
        }
    }
    Ok(())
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
        AlterTableOptions::AddCheckConstraint { name, expression } => {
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

        fn table(status: TableStatus) -> Self::Table {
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

        clear_partition_dirs(tmp.path(), &["a=b".to_string(), "k'2".to_string()])?;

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
                _ = &mut fut => panic!("rename should be paused on gate"),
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
    async fn hydrate_missing_lakehouse_columns_recovers_empty_schema_and_bypasses_populated()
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

            fn table(status: TableStatus) -> Self::Table {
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
                    schema,
                    properties: vec![],
                    partition_by: Some(vec![CatalogPartitionField {
                        column: "dt".to_string(),
                        transform: None,
                    }]),
                    comment: None,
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
}

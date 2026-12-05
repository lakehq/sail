// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::execution::TaskContext;
use sail_common_datafusion::array::serde::ArrowSerializer;
use sail_common_datafusion::catalog::{
    FunctionStatus, LakehouseExecutionContext, LakehouseOperation, TableKind,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, is_lakehouse_format};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakesource::{
    CloneMetrics, LakeSourceCreateTableColumn, LakeSourceCreateTableInfo,
    LakeSourceCreateTableResult,
};
use sail_common_datafusion::session::plan::PlanService;
use serde::{Deserialize, Serialize};

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::lakehouse::{
    LakehouseCreateMaterialization, LakehouseCreatePlan, LakehouseCreateRequest,
};
use crate::manager::CatalogManager;
use crate::manager::tracker::{CatalogFunctionId, CatalogLogicalPlanId};
use crate::provider::{
    AlterTableOptions, CreateDatabaseOptions, CreateTableOptions, CreateTemporaryViewOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropTemporaryViewOptions,
    DropViewOptions,
};
use crate::storage_credentials::{
    InitialStorageCredentials, install_create_plan_storage_credentials,
    install_execution_storage_credentials, install_table_storage_credentials,
    remove_table_storage_credentials,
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
                let tables_to_evict = if options.cascade
                    && ctx
                        .extension::<sail_object_store::VendedObjectStores>()
                        .is_ok()
                {
                    manager
                        .list_tables(&database, None)
                        .await
                        .ok()
                        .unwrap_or_default()
                } else {
                    vec![]
                };
                manager.drop_database(&database, options).await?;
                for status in tables_to_evict {
                    let mut by_input = Vec::with_capacity(database.len().saturating_add(1));
                    by_input.extend(database.iter().cloned());
                    by_input.push(status.name.clone());
                    remove_table_storage_credentials(ctx, &by_input);

                    let mut by_status = Vec::with_capacity(
                        status
                            .database
                            .len()
                            .saturating_add(usize::from(status.catalog.is_some()))
                            .saturating_add(1),
                    );
                    if let Some(catalog) = status.catalog {
                        by_status.push(catalog);
                    }
                    by_status.extend(status.database);
                    by_status.push(status.name);
                    if by_status != by_input {
                        remove_table_storage_credentials(ctx, &by_status);
                    }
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
                {
                    match manager
                        .stage_table_replacement(&table, options.clone())
                        .await
                    {
                        Ok(replacement)
                            if matches!(
                                replacement.authority,
                                sail_common_datafusion::catalog::ReplacementAuthority::DeltaInPlaceReplace { .. }
                            ) =>
                        {
                            if let Some(execution) = replacement.authority.execution() {
                                install_execution_storage_credentials(
                                    ctx,
                                    &table,
                                    Some(&replacement.location),
                                    execution,
                                    None,
                                    None,
                                    InitialStorageCredentials::Fetch,
                                )
                                .await?;
                            }
                            execute_empty_table_replacement(ctx, "delta", replacement).await?;
                            return Ok(display.bools().to_record_batch(vec![true])?);
                        }
                        Ok(_) | Err(CatalogError::UnsupportedCapability(_)) => {}
                        Err(e) => return Err(e),
                    }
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
                    let mut replacement = manager
                        .stage_table_replacement(&table, stage_options)
                        .await?;
                    if !matches!(
                        replacement.authority,
                        sail_common_datafusion::catalog::ReplacementAuthority::Path { .. }
                    ) {
                        let is_staged_create = matches!(
                            replacement.authority,
                            sail_common_datafusion::catalog::ReplacementAuthority::IcebergRestStagedCreate { .. }
                        );
                        let mut installed_staging_credentials = false;
                        if let Some(execution) = replacement.authority.execution() {
                            let initial = InitialStorageCredentials::from_optional_scoped(
                                replacement.initial_credentials.take(),
                                false,
                            );
                            installed_staging_credentials =
                                matches!(initial, InitialStorageCredentials::Provided(_));
                            install_execution_storage_credentials(
                                ctx,
                                &table,
                                Some(&replacement.location),
                                execution,
                                None,
                                None,
                                initial,
                            )
                            .await?;
                        }
                        let replace_result =
                            execute_empty_table_replacement(ctx, "iceberg", replacement).await;
                        if installed_staging_credentials
                            && (is_staged_create || replace_result.is_err())
                        {
                            remove_table_storage_credentials(ctx, &table);
                        }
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
                let Some((options, create_plan)) = prepare_create_table_storage_metadata(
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
                let was_staged = options.staged.is_some();
                let created = manager.create_table_with_credentials(&table, options).await;
                if was_staged {
                    remove_table_storage_credentials(ctx, &table);
                }
                let (status, initial_credentials) = created?;
                if let Some(entries) = initial_credentials
                    && !entries.is_empty()
                    && create_plan.table.execution.commit
                        == sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                {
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
                        None,
                        InitialStorageCredentials::Provided(entries),
                    )
                    .await?;
                }
                if !existed_before {
                    prepare_created_table_storage_metadata(
                        ctx,
                        manager,
                        &table,
                        &status,
                        &create_plan,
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
                let rows = rows
                    .into_iter()
                    .map(|row| {
                        Ok(ShowTableExtendedRow {
                            database: quote_names_if_needed(&row.database),
                            table_name: row.name.clone(),
                            is_temporary: row.kind.is_temporary(),
                            information: row.show_table_extended_information(formatter)?,
                        })
                    })
                    .collect::<CatalogResult<Vec<_>>>()?;
                ArrowSerializer::default().build_record_batch(&rows)?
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
                manager.drop_table(&table, options).await?;
                remove_table_storage_credentials(ctx, &table);
                display.bools().to_record_batch(vec![true])?
            }
            CatalogCommand::RenameTable {
                table,
                destination,
                if_exists,
            } => {
                let resolved_target = manager.resolve_rename_target(&table, &destination).ok();
                let renamed = match manager.rename_table(&table, &destination).await {
                    Err(CatalogError::NotFound(CatalogObject::Table, _)) if if_exists => false,
                    result => {
                        result?;
                        true
                    }
                };
                if let Some((_, source, target)) = resolved_target {
                    remove_table_storage_credentials(ctx, &source.into_parts());
                    if renamed {
                        remove_table_storage_credentials(ctx, &target.into_parts());
                    }
                } else {
                    remove_table_storage_credentials(ctx, &table);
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

                // Fetch the table status (and lakehouse resolution, including any vended
                // storage credentials) in a single catalog lookup before altering.
                let (table_status, resolved_table) = match manager.find_temporary_view(&table).await
                {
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
                    if !matches!(options, AlterTableOptions::AlterSnapshotReference { .. })
                        && matches!(
                            resolved.execution.commit,
                            sail_common_datafusion::catalog::CommitAuthority::IcebergRestCommit
                                | sail_common_datafusion::catalog::CommitAuthority::VersionedCatalogCommit
                        )
                    {
                        manager.alter_table(&table, options).await?;
                        return Ok(display.bools().to_record_batch(vec![true])?);
                    }
                    let initial = InitialStorageCredentials::from_optional_scoped(
                        resolved.initial_credentials.clone(),
                        resolved.execution.format
                            == sail_common_datafusion::catalog::LakehouseFormat::Delta,
                    );
                    install_table_storage_credentials(ctx, &table, &resolved, None, initial)
                        .await?;
                    let lakehouse_table = resolved.execution;
                    let result = lake_source
                        .alter_table(ctx, &location, storage_operation, Some(lakehouse_table))
                        .await
                        .map_err(|e| CatalogError::External(e.to_string()))?;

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
                let rows = manager.get_table_or_view(&table).await?.kind.columns();
                display.table_columns().to_record_batch(rows)?
            }
            CatalogCommand::DescribeTable { table, extended } => {
                let table_status = manager.get_table_or_view(&table).await?;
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
                    tokio::task::spawn_blocking(move || -> CatalogResult<()> {
                        // Like Spark, recreate the directory if it is gone.
                        if !dir.exists() {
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

async fn prepare_create_table_storage_metadata<C: SessionExtensionAccessor>(
    ctx: &C,
    manager: &CatalogManager,
    table: &[String],
    mut options: CreateTableOptions,
    existed_before: bool,
) -> CatalogResult<Option<(CreateTableOptions, LakehouseCreatePlan)>> {
    if options.mode.ignore_if_exists() && existed_before {
        return Ok(None);
    }
    if !options.mode.ignore_if_exists() {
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

    install_create_plan_storage_credentials(ctx, table, &mut create_plan).await?;

    let LakehouseCreateMaterialization::BeforeCatalogLakeSource { context, .. } =
        &create_plan.materialization
    else {
        return Ok(Some((options, create_plan)));
    };
    // The catalog may plan the storage metadata at a location it allocated and, for a
    // staged table, with properties it requires.
    if create_plan.table.status.location.is_some() {
        options.location = create_plan.table.status.location.clone();
    }
    if let Some(staged) = &create_plan.staged {
        options.properties = staged.properties.clone();
    }
    options.staged = create_plan.staged.clone();
    let is_staged = options.staged.is_some();
    let metadata = async {
        let info = lake_source_create_table_info(
            &options,
            options.mode.is_replace(),
            context.as_deref().cloned(),
        )?;
        materialize_lake_source_create_metadata(ctx, &options.format, info).await
    }
    .await;
    let metadata = match metadata {
        Ok(metadata) => metadata,
        Err(err) => {
            if is_staged {
                remove_table_storage_credentials(ctx, table);
            }
            return Err(err);
        }
    };
    if let Some(staged) = options.staged.as_mut() {
        staged.created_metadata = metadata.created_metadata;
    }
    if options.columns.is_empty() {
        if let Some(schema) = metadata.schema {
            options.columns = schema
                .fields()
                .iter()
                .map(|field| crate::provider::CreateTableColumnOptions::from(field.as_ref()))
                .collect();
        }
        if let Some(partition_by) = metadata.partition_by {
            options.partition_by = partition_by;
        }
    }
    options.properties.extend(metadata.properties);
    Ok(Some((options, create_plan)))
}

async fn prepare_created_table_storage_metadata<C: SessionExtensionAccessor>(
    ctx: &C,
    manager: &CatalogManager,
    table: &[String],
    status: &sail_common_datafusion::catalog::TableStatus,
    create_plan: &LakehouseCreatePlan,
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
            let initial = InitialStorageCredentials::from_optional_scoped(
                resolved.initial_credentials.clone(),
                resolved.execution.format
                    == sail_common_datafusion::catalog::LakehouseFormat::Delta,
            );
            install_table_storage_credentials(ctx, table, &resolved, None, initial).await?;
            Some(resolved.execution)
        }
    };

    let columns = columns
        .iter()
        .map(lake_source_create_table_column)
        .collect();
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
            staging_table_id: None,
            required_protocol: None,
        },
    )
    .await
    .map(|_| ())
}

async fn materialize_lake_source_create_metadata<C: SessionExtensionAccessor>(
    ctx: &C,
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
        .create_table_metadata(ctx.runtime_env(), &ctx.session_config(), info)
        .await
        .map_err(CatalogError::DataFusionError)
}

/// The definition of a table that the catalog staged, which the first commit of a write
/// creates at the staged location before the table is registered in the catalog.
pub fn staged_lake_source_create_table_info(
    options: &CreateTableOptions,
    lakehouse_table: LakehouseExecutionContext,
) -> CatalogResult<LakeSourceCreateTableInfo> {
    lake_source_create_table_info(options, false, Some(lakehouse_table))
}

/// The definition of the table of a CREATE TABLE statement for the lake source that
/// creates its storage metadata.
fn lake_source_create_table_info(
    options: &CreateTableOptions,
    replace: bool,
    lakehouse_table: Option<LakehouseExecutionContext>,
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
            .map(lake_source_create_table_column)
            .collect(),
        comment: options.comment.clone(),
        partition_by: options.partition_by.clone(),
        properties: options.properties.clone(),
        replace,
        lakehouse_table,
        staging_table_id: options
            .staged
            .as_ref()
            .and_then(|staged| staged.staging_table_id.clone()),
        required_protocol: options
            .staged
            .as_ref()
            .and_then(|staged| staged.required_protocol.clone()),
    })
}

fn lake_source_create_table_column(
    column: &impl CreateTableColumnView,
) -> LakeSourceCreateTableColumn {
    LakeSourceCreateTableColumn {
        metadata: column.metadata().clone(),
        name: column.name().to_string(),
        data_type: column.data_type().clone(),
        nullable: column.nullable(),
        comment: column.comment().cloned(),
        default: column.default().cloned(),
        generated_always_as: column.generated_always_as().cloned(),
        identity: column.identity().cloned(),
    }
}

trait CreateTableColumnView {
    fn metadata(&self) -> &std::collections::BTreeMap<String, String>;
    fn name(&self) -> &str;
    fn data_type(&self) -> &datafusion::arrow::datatypes::DataType;
    fn nullable(&self) -> bool;
    fn comment(&self) -> Option<&String>;
    fn default(&self) -> Option<&String>;
    fn generated_always_as(&self) -> Option<&String>;
    fn identity(&self) -> Option<&sail_common_datafusion::catalog::CatalogTableColumnIdentity>;
}

impl CreateTableColumnView for crate::provider::CreateTableColumnOptions {
    fn metadata(&self) -> &std::collections::BTreeMap<String, String> {
        &self.metadata
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn data_type(&self) -> &datafusion::arrow::datatypes::DataType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn comment(&self) -> Option<&String> {
        self.comment.as_ref()
    }

    fn default(&self) -> Option<&String> {
        self.default.as_ref()
    }

    fn generated_always_as(&self) -> Option<&String> {
        self.generated_always_as.as_ref()
    }

    fn identity(&self) -> Option<&sail_common_datafusion::catalog::CatalogTableColumnIdentity> {
        self.identity.as_ref()
    }
}

impl CreateTableColumnView for sail_common_datafusion::catalog::TableColumnStatus {
    fn metadata(&self) -> &std::collections::BTreeMap<String, String> {
        &self.metadata
    }
    fn name(&self) -> &str {
        &self.name
    }

    fn data_type(&self) -> &datafusion::arrow::datatypes::DataType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn comment(&self) -> Option<&String> {
        self.comment.as_ref()
    }

    fn default(&self) -> Option<&String> {
        self.default.as_ref()
    }

    fn generated_always_as(&self) -> Option<&String> {
        self.generated_always_as.as_ref()
    }

    fn identity(&self) -> Option<&sail_common_datafusion::catalog::CatalogTableColumnIdentity> {
        self.identity.as_ref()
    }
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
    let prefix = format!("{column}=");
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        // `Path::is_dir` follows symlinks, as the table reads do.
        let is_partition = path.is_dir()
            && entry
                .file_name()
                .to_str()
                .and_then(|n| n.get(..prefix.len()))
                .is_some_and(|head| head.eq_ignore_ascii_case(&prefix));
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
    use datafusion::execution::context::SessionConfig;
    use datafusion::prelude::SessionContext;
    use datafusion_common::not_impl_err;
    use datafusion_expr::{LogicalPlan, TableSource};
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
            _database: &crate::provider::Namespace,
        ) -> CatalogResult<sail_common_datafusion::catalog::DatabaseStatus> {
            unreachable!()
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
    /// A lake source that reads a file of the table when it alters the table.
    struct ReadingLakeSource {
        file: object_store::path::Path,
        read: std::sync::Mutex<Option<bool>>,
    }

    #[async_trait]
    impl DataSource for ReadingLakeSource {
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
    impl LakeSource for ReadingLakeSource {
        async fn alter_table(
            &self,
            ctx: &datafusion::execution::TaskContext,
            path: &str,
            _operation: LakeSourceAlterTableOperation,
            _lakehouse_table: Option<sail_common_datafusion::catalog::LakehouseExecutionContext>,
        ) -> datafusion_common::Result<sail_common_datafusion::lakesource::LakeSourceAlterTableResult>
        {
            use object_store::ObjectStoreExt;

            let url = url::Url::parse(path)
                .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
            let store = ctx.runtime_env().object_store_registry.get_store(&url)?;
            let read = store.get(&self.file).await.is_ok();
            *self
                .read
                .lock()
                .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))? =
                Some(read);
            Ok(Default::default())
        }
    }

    #[tokio::test]
    async fn alter_table_accesses_catalog_managed_storage_with_vended_credentials() {
        use object_store::memory::InMemory;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_object_store::{VendedObjectStores, VendedStoreFactory};

        let location = "memory:///warehouse/items";
        let file = object_store::path::Path::from("warehouse/items/_delta_log/0.json");
        // Only the store that uses the vended credentials has the file.
        let vended = Arc::new(InMemory::new());
        let put = vended.put(&file, "{}".into()).await;
        assert!(put.is_ok(), "{put:?}");
        let factory: VendedStoreFactory = {
            let vended = vended.clone();
            Arc::new(move |_| Ok(vended.clone() as Arc<dyn ObjectStore>))
        };
        let lake_source = Arc::new(ReadingLakeSource {
            file,
            read: std::sync::Mutex::new(None),
        });
        let registry = Arc::new(DataSourceRegistry::new());
        let registered = registry.register_data_source(lake_source.clone());
        assert!(registered.is_ok(), "{registered:?}");
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let catalog = crate::testing::ManagedDeltaCatalog::vending(location);
        let manager = crate::testing::single_catalog_manager(Arc::new(catalog));
        assert!(manager.is_ok());
        let Ok(manager) = manager else {
            unreachable!();
        };
        let manager = Arc::new(manager);
        let config = SessionConfig::new()
            .with_extension(registry)
            .with_extension(plan_service)
            .with_extension(manager.clone())
            .with_extension(Arc::new(VendedObjectStores::with_factory(factory)));
        let ctx = SessionContext::new_with_config(config);
        let url = url::Url::parse(location);
        assert!(url.is_ok());
        let Ok(url) = url else {
            unreachable!();
        };
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));

        let command = CatalogCommand::AlterTable {
            table: vec!["items".to_string()],
            if_exists: false,
            options: AlterTableOptions::SetTableProperties {
                properties: vec![("owner".to_string(), "alice".to_string())],
            },
        };
        let result = command.execute(ctx.task_ctx().as_ref(), &manager).await;
        assert!(result.is_ok(), "{result:?}");
        let read = lake_source.read.lock().map(|read| *read);
        assert!(matches!(read, Ok(Some(true))), "{read:?}");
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

    #[tokio::test]
    async fn drop_database_cascade_and_rename_table_evict_vended_credentials() {
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::{
            DatabaseStatus, TableStatus, TableStorageCredentials,
        };
        use sail_object_store::{VendedObjectStores, VendedStoreFactory};

        use crate::lakehouse::{
            LakehouseCapability, LakehouseResolvedTable, ResolveLakehouseTableRequest,
            TableStorageCredentialsRequest,
        };
        use crate::provider::{
            CatalogProvider, CreateDatabaseOptions, CreateViewOptions, DropDatabaseOptions,
            DropTableOptions, DropViewOptions, Namespace,
        };

        struct LifecycleVendingCatalog {
            inner: crate::testing::ManagedDeltaCatalog,
            tables: Vec<String>,
        }

        #[async_trait]
        impl CatalogProvider for LifecycleVendingCatalog {
            fn get_name(&self) -> &str {
                self.inner.get_name()
            }

            fn case_insensitive_identifiers(&self) -> bool {
                self.inner.case_insensitive_identifiers()
            }

            fn canonical_namespace(&self, database: &Namespace) -> Namespace {
                self.inner.canonical_namespace(database)
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                self.inner.lakehouse_capabilities()
            }

            async fn resolve_lakehouse_table(
                &self,
                database: &Namespace,
                table: &str,
                status: &TableStatus,
                request: ResolveLakehouseTableRequest,
            ) -> CatalogResult<LakehouseResolvedTable> {
                self.inner
                    .resolve_lakehouse_table(database, table, status, request)
                    .await
            }

            async fn get_table_storage_credentials(
                &self,
                database: &Namespace,
                table: &str,
                request: TableStorageCredentialsRequest,
            ) -> CatalogResult<Option<TableStorageCredentials>> {
                self.inner
                    .get_table_storage_credentials(database, table, request)
                    .await
            }

            async fn create_database(
                &self,
                database: &Namespace,
                options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                self.inner.create_database(database, options).await
            }

            async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
                self.inner.get_database(database).await
            }

            async fn list_databases(
                &self,
                prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                self.inner.list_databases(prefix).await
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
                self.inner.create_table(database, table, options).await
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let mut status = self.inner.get_table(database, table).await?;
                if let TableKind::Table { location, .. } = &mut status.kind {
                    *location = Some(format!("{}/{table}", self.inner.location));
                }
                Ok(status)
            }

            async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                let mut out = Vec::with_capacity(self.tables.len());
                for table in &self.tables {
                    out.push(self.get_table(database, table).await?);
                }
                Ok(out)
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
                database: &Namespace,
                table: &str,
                options: AlterTableOptions,
            ) -> CatalogResult<()> {
                self.inner.alter_table(database, table, options).await
            }

            async fn rename_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _destination_database: &Namespace,
                _destination_table: &str,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn create_view(
                &self,
                database: &Namespace,
                view: &str,
                options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                self.inner.create_view(database, view, options).await
            }

            async fn get_view(
                &self,
                database: &Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                self.inner.get_view(database, view).await
            }

            async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                self.inner.list_views(database).await
            }

            async fn drop_view(
                &self,
                database: &Namespace,
                view: &str,
                options: DropViewOptions,
            ) -> CatalogResult<()> {
                self.inner.drop_view(database, view, options).await
            }
        }

        let location = "memory:///warehouse/items";
        let url = url::Url::parse(location);
        assert!(url.is_ok());
        let Ok(url) = url else {
            unreachable!();
        };
        let src_url = url::Url::parse(&format!("{location}/src"));
        assert!(src_url.is_ok());
        let Ok(src_url) = src_url else {
            unreachable!();
        };
        let dst_url = url::Url::parse(&format!("{location}/dst"));
        assert!(dst_url.is_ok());
        let Ok(dst_url) = dst_url else {
            unreachable!();
        };
        let vended = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let vended = vended.clone();
            Arc::new(move |_| Ok(vended.clone() as Arc<dyn ObjectStore>))
        };
        let stores = Arc::new(VendedObjectStores::with_factory(factory));
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let catalog = Arc::new(LifecycleVendingCatalog {
            inner: crate::testing::ManagedDeltaCatalog::vending(location),
            tables: vec!["src".to_string(), "dst".to_string()],
        });
        let manager = crate::testing::single_catalog_manager(catalog);
        assert!(manager.is_ok());
        let Ok(manager) = manager else {
            unreachable!();
        };
        let manager = Arc::new(manager);
        let config = SessionConfig::new()
            .with_extension(plan_service)
            .with_extension(manager.clone())
            .with_extension(stores.clone());
        let ctx = SessionContext::new_with_config(config);
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));

        let install = |table: Vec<String>| {
            let ctx = &ctx;
            let manager = &manager;
            async move {
                let status = manager.get_table(&table).await;
                assert!(status.is_ok(), "{status:?}");
                let Ok(status) = status else {
                    unreachable!();
                };
                let resolved = manager
                    .resolve_lakehouse_table_status(&table, &status, LakehouseOperation::Read)
                    .await;
                assert!(resolved.is_ok(), "{resolved:?}");
                let Ok(resolved) = resolved else {
                    unreachable!();
                };
                let res = install_table_storage_credentials(
                    ctx,
                    &table,
                    &resolved,
                    None,
                    InitialStorageCredentials::Fetch,
                )
                .await;
                assert!(res.is_ok(), "{res:?}");
            }
        };

        // RenameTable evicts credentials for BOTH source and destination.
        install(vec!["default".to_string(), "src".to_string()]).await;
        install(vec!["default".to_string(), "dst".to_string()]).await;
        let src_owner = format!("{:?}", vec!["unity", "default", "src"]);
        let dst_owner = format!("{:?}", vec!["unity", "default", "dst"]);
        assert!(stores.contains(&src_url, &src_owner));
        assert!(stores.contains(&dst_url, &dst_owner));

        let rename = CatalogCommand::RenameTable {
            table: vec!["default".to_string(), "src".to_string()],
            destination: vec!["default".to_string(), "dst".to_string()],
            if_exists: false,
        };
        let res = rename.execute(ctx.task_ctx().as_ref(), &manager).await;
        assert!(res.is_ok(), "{res:?}");
        assert!(!stores.contains(&src_url, &src_owner));
        assert!(!stores.contains(&dst_url, &dst_owner));

        // DropDatabase with cascade=true evicts credentials for tables in the schema.
        install(vec!["default".to_string(), "src".to_string()]).await;
        install(vec!["default".to_string(), "dst".to_string()]).await;
        assert!(stores.contains(&src_url, &src_owner));
        assert!(stores.contains(&dst_url, &dst_owner));

        let drop_db = CatalogCommand::DropDatabase {
            database: vec!["default".to_string()],
            options: DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        };
        let res = drop_db.execute(ctx.task_ctx().as_ref(), &manager).await;
        assert!(res.is_ok(), "{res:?}");
        assert!(!stores.contains(&src_url, &src_owner));
        assert!(!stores.contains(&dst_url, &dst_owner));
    }

    #[tokio::test]
    async fn canonical_namespace_commands_evict_vended_credentials_across_alias_forms()
    -> Result<(), Box<dyn std::error::Error>> {
        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::{
            DatabaseStatus, TableStatus, TableStorageCredentials,
        };
        use sail_object_store::{VendedObjectStores, VendedStoreFactory};

        use crate::lakehouse::{
            LakehouseCapability, LakehouseResolvedTable, ResolveLakehouseTableRequest,
            TableStorageCredentialsRequest,
        };
        use crate::manager::CatalogManagerOptions;
        use crate::provider::{
            CatalogProvider, CreateDatabaseOptions, CreateViewOptions, DropDatabaseOptions,
            DropTableOptions, DropViewOptions, Namespace,
        };

        struct DefaultCatalogAliasLifecycleCatalog {
            name: String,
            default_catalog: String,
            inner: crate::testing::ManagedDeltaCatalog,
            tables: Vec<String>,
        }

        #[async_trait]
        impl CatalogProvider for DefaultCatalogAliasLifecycleCatalog {
            fn get_name(&self) -> &str {
                &self.name
            }

            fn canonical_namespace(&self, database: &Namespace) -> Namespace {
                if database.tail.is_empty() {
                    Namespace {
                        head: Arc::from(self.default_catalog.as_str()),
                        tail: vec![Arc::clone(&database.head)],
                    }
                } else {
                    database.clone()
                }
            }

            fn case_insensitive_identifiers(&self) -> bool {
                true
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                self.inner.lakehouse_capabilities()
            }

            async fn resolve_lakehouse_table(
                &self,
                database: &Namespace,
                table: &str,
                status: &TableStatus,
                request: ResolveLakehouseTableRequest,
            ) -> CatalogResult<LakehouseResolvedTable> {
                self.inner
                    .resolve_lakehouse_table(database, table, status, request)
                    .await
            }

            async fn get_table_storage_credentials(
                &self,
                database: &Namespace,
                table: &str,
                request: TableStorageCredentialsRequest,
            ) -> CatalogResult<Option<TableStorageCredentials>> {
                self.inner
                    .get_table_storage_credentials(database, table, request)
                    .await
            }

            async fn create_database(
                &self,
                database: &Namespace,
                options: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                self.inner.create_database(database, options).await
            }

            async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
                self.inner.get_database(database).await
            }

            async fn list_databases(
                &self,
                prefix: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                self.inner.list_databases(prefix).await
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
                self.inner.create_table(database, table, options).await
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let mut status = self.inner.get_table(database, table).await?;
                status.catalog = Some(self.name.clone());
                status.database = self.canonical_namespace(database).into();
                if let TableKind::Table { location, .. } = &mut status.kind {
                    *location = Some(format!("{}/{table}", self.inner.location));
                }
                Ok(status)
            }

            async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                let mut out = Vec::with_capacity(self.tables.len());
                for table in &self.tables {
                    out.push(self.get_table(database, table).await?);
                }
                Ok(out)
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
                database: &Namespace,
                table: &str,
                options: AlterTableOptions,
            ) -> CatalogResult<()> {
                self.inner.alter_table(database, table, options).await
            }

            async fn rename_table(
                &self,
                _database: &Namespace,
                _table: &str,
                _destination_database: &Namespace,
                _destination_table: &str,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn create_view(
                &self,
                database: &Namespace,
                view: &str,
                options: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                self.inner.create_view(database, view, options).await
            }

            async fn get_view(
                &self,
                database: &Namespace,
                view: &str,
            ) -> CatalogResult<TableStatus> {
                self.inner.get_view(database, view).await
            }

            async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                self.inner.list_views(database).await
            }

            async fn drop_view(
                &self,
                database: &Namespace,
                view: &str,
                options: DropViewOptions,
            ) -> CatalogResult<()> {
                self.inner.drop_view(database, view, options).await
            }
        }

        let location = "memory:///warehouse/uc_alias";
        let url = url::Url::parse(location)?;
        let t_url = url::Url::parse(&format!("{location}/t"))?;
        let vended = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let vended = vended.clone();
            Arc::new(move |_| Ok(vended.clone() as Arc<dyn ObjectStore>))
        };
        let stores = Arc::new(VendedObjectStores::with_factory(factory));
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let catalog = Arc::new(DefaultCatalogAliasLifecycleCatalog {
            name: "uc".to_string(),
            default_catalog: "unity".to_string(),
            inner: crate::testing::ManagedDeltaCatalog::vending(location),
            tables: vec!["t".to_string()],
        });
        let manager = Arc::new(CatalogManager::try_new(CatalogManagerOptions {
            catalogs: std::iter::once((
                "uc".to_string(),
                catalog.clone() as Arc<dyn CatalogProvider>,
            ))
            .collect(),
            default_catalog: "uc".to_string(),
            default_database: vec!["default".to_string()],
            global_temporary_database: vec!["global_temp".to_string()],
        })?);
        let config = SessionConfig::new()
            .with_extension(plan_service)
            .with_extension(manager.clone())
            .with_extension(stores.clone());
        let ctx = SessionContext::new_with_config(config);
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));

        let owner = format!("{:?}", vec!["uc", "unity", "default", "t"]);
        let install = |table: Vec<String>| {
            let ctx = &ctx;
            let manager = &manager;
            async move {
                let status = manager.get_table(&table).await?;
                let resolved = manager
                    .resolve_lakehouse_table_status(&table, &status, LakehouseOperation::Read)
                    .await?;
                install_table_storage_credentials(
                    ctx,
                    &table,
                    &resolved,
                    None,
                    InitialStorageCredentials::Fetch,
                )
                .await?;
                Ok::<_, CatalogError>(())
            }
        };

        // 1. Install via short form `default.t`, evict via explicit `DROP TABLE uc.unity.default.t`.
        install(vec!["default".to_string(), "t".to_string()]).await?;
        assert!(stores.contains(&t_url, &owner));
        CatalogCommand::DropTable {
            table: vec![
                "uc".to_string(),
                "unity".to_string(),
                "default".to_string(),
                "t".to_string(),
            ],
            options: DropTableOptions {
                if_exists: false,
                purge: false,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!stores.contains(&t_url, &owner));

        // 2. Install via short form `default.t`, evict via `DROP DATABASE unity.default CASCADE`.
        install(vec!["default".to_string(), "t".to_string()]).await?;
        assert!(stores.contains(&t_url, &owner));
        CatalogCommand::DropDatabase {
            database: vec!["unity".to_string(), "default".to_string()],
            options: DropDatabaseOptions {
                if_exists: false,
                cascade: true,
            },
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!stores.contains(&t_url, &owner));

        // 3. Install via explicit `uc.unity.default.t`, evict via short `RENAME TABLE default.t`.
        install(vec![
            "uc".to_string(),
            "unity".to_string(),
            "default".to_string(),
            "t".to_string(),
        ])
        .await?;
        assert!(stores.contains(&t_url, &owner));
        CatalogCommand::RenameTable {
            table: vec!["default".to_string(), "t".to_string()],
            destination: vec!["default".to_string(), "t2".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!stores.contains(&t_url, &owner));
        Ok(())
    }

    #[tokio::test]
    async fn alter_table_snapshot_reference_installs_all_multi_prefix_iceberg_credentials()
    -> Result<(), Box<dyn std::error::Error>> {
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use object_store::{ObjectStore, ObjectStoreExt};
        use sail_common::spec::{
            SnapshotReferenceCreateMode, SnapshotReferenceOperation, SnapshotReferenceType,
        };
        use sail_common_datafusion::catalog::{
            ScopedTableStorageCredentials, StorageAccess, StorageCredential,
            TableStorageCredentials,
        };
        use sail_object_store::{VendedObjectStores, VendedStoreFactory};

        use crate::lakehouse::{
            LakehouseCapability, LakehouseResolvedTable, ResolveLakehouseTableRequest,
            resolve_lakehouse_table_status,
        };
        use crate::provider::{
            CreateDatabaseOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions,
            DropViewOptions, Namespace,
        };

        struct MultiPrefixIcebergCatalog {
            table_location: String,
            scoped_credentials: Vec<ScopedTableStorageCredentials>,
        }

        #[async_trait]
        impl CatalogProvider for MultiPrefixIcebergCatalog {
            fn get_name(&self) -> &str {
                "ice"
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                vec![
                    LakehouseCapability::TableAccessSessions,
                    LakehouseCapability::CredentialVending,
                    LakehouseCapability::IcebergRestCommit,
                ]
            }

            async fn get_lakehouse_table(
                &self,
                database: &Namespace,
                table: &str,
                request: ResolveLakehouseTableRequest,
            ) -> CatalogResult<(TableStatus, LakehouseResolvedTable)> {
                let status = self.get_table(database, table).await?;
                let mut resolved = resolve_lakehouse_table_status(
                    self.get_name(),
                    request.catalog_table,
                    &status,
                    request.operation,
                    &self.lakehouse_capabilities(),
                );
                resolved.initial_credentials = Some(self.scoped_credentials.clone());
                Ok((status, resolved))
            }

            async fn create_database(
                &self,
                _: &Namespace,
                _: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn list_databases(
                &self,
                _: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unimplemented!()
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
                unimplemented!()
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                Ok(TableStatus {
                    catalog: Some("ice".to_string()),
                    database: database.clone().into(),
                    name: table.to_string(),
                    kind: TableKind::Table {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: Some(self.table_location.clone()),
                        format: "iceberg".to_string(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        properties: vec![],
                        is_external: false,
                    },
                })
            }

            async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_table(
                &self,
                _: &Namespace,
                _: &str,
                _: DropTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn alter_table(
                &self,
                _: &Namespace,
                _: &str,
                _: AlterTableOptions,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn create_view(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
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

        struct MultiPrefixCheckIcebergSource {
            checks: Vec<(String, ObjectPath)>,
            all_readable: std::sync::Mutex<Option<bool>>,
        }

        #[async_trait]
        impl DataSource for MultiPrefixCheckIcebergSource {
            fn name(&self) -> &str {
                "iceberg"
            }

            fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
                Some(self)
            }

            async fn create_source(
                &self,
                _: &dyn Session,
                _: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn TableSource>> {
                not_impl_err!("unused in test")
            }

            async fn create_writer(
                &self,
                _: &dyn Session,
                _: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                not_impl_err!("unused in test")
            }
        }

        #[async_trait]
        impl LakeSource for MultiPrefixCheckIcebergSource {
            async fn alter_table(
                &self,
                ctx: &datafusion::execution::TaskContext,
                _path: &str,
                _operation: LakeSourceAlterTableOperation,
                _lakehouse_table: Option<LakehouseExecutionContext>,
            ) -> datafusion_common::Result<
                sail_common_datafusion::lakesource::LakeSourceAlterTableResult,
            > {
                let mut ok = true;
                for (url_str, path) in &self.checks {
                    let url = url::Url::parse(url_str)
                        .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
                    let store = ctx.runtime_env().object_store_registry.get_store(&url)?;
                    ok &= store.get(path).await.is_ok();
                }
                *self
                    .all_readable
                    .lock()
                    .map_err(|e| datafusion_common::DataFusionError::Internal(e.to_string()))? =
                    Some(ok);
                Ok(
                    sail_common_datafusion::lakesource::LakeSourceAlterTableResult {
                        catalog_updated: true,
                        ..Default::default()
                    },
                )
            }
        }

        let s3_creds = |key: &str| TableStorageCredentials {
            credential: StorageCredential::S3 {
                access_key_id: key.to_string(),
                secret_access_key: "secret".to_string(),
                session_token: None,
                endpoint: None,
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        };

        let table_location = "memory:///warehouse/db/t_sub";
        let meta_prefix = "memory:///warehouse/db/t_sub/metadata";
        let data_prefix = "memory:///warehouse/db/t_sub/data";
        let disjoint_prefix = "memory:///meta_zone/t_sub";

        let meta_store = Arc::new(InMemory::new());
        let data_store = Arc::new(InMemory::new());
        let disjoint_store = Arc::new(InMemory::new());
        let meta_path = ObjectPath::from("warehouse/db/t_sub/metadata/v1.metadata.json");
        let data_path = ObjectPath::from("warehouse/db/t_sub/data/part-0.parquet");
        let disjoint_path = ObjectPath::from("meta_zone/t_sub/v2.metadata.json");
        assert!(meta_store.put(&meta_path, "{}".into()).await.is_ok());
        assert!(data_store.put(&data_path, "data".into()).await.is_ok());
        assert!(
            disjoint_store
                .put(&disjoint_path, "{}".into())
                .await
                .is_ok()
        );

        let factory: VendedStoreFactory = {
            let meta_store = Arc::clone(&meta_store);
            let data_store = Arc::clone(&data_store);
            let disjoint_store = Arc::clone(&disjoint_store);
            Arc::new(move |req| match req.kind {
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "KEY_META" => {
                    Ok(Arc::clone(&meta_store) as Arc<dyn ObjectStore>)
                }
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "KEY_DATA" => {
                    Ok(Arc::clone(&data_store) as Arc<dyn ObjectStore>)
                }
                StorageCredential::S3 { access_key_id, .. } if access_key_id == "KEY_DISJOINT" => {
                    Ok(Arc::clone(&disjoint_store) as Arc<dyn ObjectStore>)
                }
                _ => Ok(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>),
            })
        };
        let stores = Arc::new(VendedObjectStores::with_factory(factory));

        let catalog = Arc::new(MultiPrefixIcebergCatalog {
            table_location: table_location.to_string(),
            scoped_credentials: vec![
                ScopedTableStorageCredentials {
                    location: meta_prefix.to_string(),
                    credentials: s3_creds("KEY_META"),
                },
                ScopedTableStorageCredentials {
                    location: data_prefix.to_string(),
                    credentials: s3_creds("KEY_DATA"),
                },
                ScopedTableStorageCredentials {
                    location: disjoint_prefix.to_string(),
                    credentials: s3_creds("KEY_DISJOINT"),
                },
            ],
        });
        let manager = Arc::new(crate::manager::CatalogManager::try_new(
            crate::manager::CatalogManagerOptions {
                catalogs: std::collections::HashMap::from([(
                    "ice".to_string(),
                    catalog as Arc<dyn CatalogProvider>,
                )]),
                default_catalog: "ice".to_string(),
                default_database: vec!["db".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            },
        )?);

        let lake_source = Arc::new(MultiPrefixCheckIcebergSource {
            checks: vec![
                (meta_prefix.to_string(), meta_path),
                (data_prefix.to_string(), data_path),
                (disjoint_prefix.to_string(), disjoint_path),
            ],
            all_readable: std::sync::Mutex::new(None),
        });
        let registry = Arc::new(DataSourceRegistry::new());
        registry.register_data_source(lake_source.clone())?;
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_extension(registry)
                .with_extension(plan_service)
                .with_extension(manager.clone())
                .with_extension(stores.clone()),
        );
        let root_url = url::Url::parse(table_location)?;
        ctx.runtime_env()
            .register_object_store(&root_url, Arc::new(InMemory::new()));

        let command = CatalogCommand::AlterTable {
            table: vec!["ice".to_string(), "db".to_string(), "t_sub".to_string()],
            if_exists: false,
            options: AlterTableOptions::AlterSnapshotReference {
                operation: SnapshotReferenceOperation::Create {
                    name: "b_sub".to_string(),
                    kind: SnapshotReferenceType::Branch,
                    mode: SnapshotReferenceCreateMode::Create,
                    snapshot_id: None,
                    max_ref_age_ms: None,
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                },
            },
        };
        command.execute(ctx.task_ctx().as_ref(), &manager).await?;
        let all_readable = lake_source.all_readable.lock().map(|v| *v);
        assert!(matches!(all_readable, Ok(Some(true))), "{all_readable:?}");

        let owner = format!("{:?}", vec!["ice", "db", "t_sub"]);
        for prefix in [meta_prefix, data_prefix, disjoint_prefix] {
            let url = url::Url::parse(prefix)?;
            assert!(
                stores.contains(&url, &owner),
                "expected multi-prefix route to be installed for {prefix}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn create_or_replace_delta_table_on_non_ratified_catalog_preserves_managed_and_cross_format_replace()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;
        use std::sync::Mutex;

        use sail_common::spec::CreateTableMode;

        use crate::provider::{
            CreateDatabaseOptions, CreateTableColumnOptions, CreateTableMetadataRequirement,
            CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
            StageTableOptions, plain_lakehouse_create_table_metadata_requirement,
        };

        /// Minimal non-ratified catalog provider mirroring `MemoryCatalogProvider`:
        /// - Declares no `DeltaRatifiedCommits` capability.
        /// - Its `stage_table_replacement` rejects relocation and cross-format replacement.
        /// - Its `create_table` handles `CreateOrReplace` and `Replace`.
        struct NonRatifiedMemoryLikeCatalog {
            tables: Mutex<HashMap<String, TableStatus>>,
        }

        #[async_trait]
        impl CatalogProvider for NonRatifiedMemoryLikeCatalog {
            fn get_name(&self) -> &str {
                "memory"
            }

            fn create_table_metadata_requirement(
                &self,
                options: &CreateTableOptions,
            ) -> CatalogResult<CreateTableMetadataRequirement> {
                Ok(plain_lakehouse_create_table_metadata_requirement(options))
            }

            async fn stage_table_replacement(
                &self,
                _database: &Namespace,
                table: &str,
                options: StageTableOptions,
            ) -> CatalogResult<sail_common_datafusion::catalog::TableReplacement> {
                let StageTableOptions::Definition(opts) = options else {
                    return Err(CatalogError::UnsupportedCapability("resolved".into()));
                };
                let guard = self
                    .tables
                    .lock()
                    .map_err(|e| CatalogError::Internal(e.to_string()))?;
                if let Some(existing) = guard.get(table)
                    && let TableKind::Table {
                        format, location, ..
                    } = &existing.kind
                {
                    if !format.eq_ignore_ascii_case(&opts.format) {
                        return Err(CatalogError::NotSupported(
                            "replacement requires the same lakehouse table format".into(),
                        ));
                    }
                    if location.as_deref() != opts.location.as_deref() {
                        return Err(CatalogError::NotSupported(
                            "relocating a lakehouse table during replacement".into(),
                        ));
                    }
                }
                Err(CatalogError::NotSupported(
                    "unexpected stage_table_replacement call for non-ratified Delta".into(),
                ))
            }

            async fn create_database(
                &self,
                _: &Namespace,
                _: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn list_databases(
                &self,
                _: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unimplemented!()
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
                database: &Namespace,
                table: &str,
                options: CreateTableOptions,
            ) -> CatalogResult<TableStatus> {
                let mut guard = self
                    .tables
                    .lock()
                    .map_err(|e| CatalogError::Internal(e.to_string()))?;
                if guard.contains_key(table) {
                    if !options.mode.is_replace() {
                        return Err(CatalogError::AlreadyExists(
                            CatalogObject::Table,
                            table.to_string(),
                        ));
                    }
                } else if options.mode.replace_requires_existing() {
                    return Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
                let status = TableStatus {
                    catalog: Some("memory".to_string()),
                    database: database.clone().into(),
                    name: table.to_string(),
                    kind: TableKind::Table {
                        columns: vec![],
                        comment: options.comment,
                        constraints: vec![],
                        location: options.location,
                        format: options.format,
                        partition_by: options.partition_by,
                        sort_by: options.sort_by,
                        bucket_by: options.bucket_by,
                        properties: options.properties,
                        is_external: options.is_external,
                    },
                };
                guard.insert(table.to_string(), status.clone());
                Ok(status)
            }

            async fn get_table(
                &self,
                _database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let guard = self
                    .tables
                    .lock()
                    .map_err(|e| CatalogError::Internal(e.to_string()))?;
                guard
                    .get(table)
                    .cloned()
                    .ok_or_else(|| CatalogError::NotFound(CatalogObject::Table, table.to_string()))
            }

            async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_table(
                &self,
                _: &Namespace,
                _: &str,
                _: DropTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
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

            async fn get_view(&self, _: &Namespace, table: &str) -> CatalogResult<TableStatus> {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    table.to_string(),
                ))
            }

            async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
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

        struct NoopDeltaLakeSource;

        #[async_trait]
        impl DataSource for NoopDeltaLakeSource {
            fn name(&self) -> &str {
                "delta"
            }

            fn as_lake_source(self: Arc<Self>) -> Option<Arc<dyn LakeSource>> {
                Some(self)
            }

            async fn create_source(
                &self,
                _: &dyn Session,
                _: SourceInfo,
            ) -> datafusion_common::Result<Arc<dyn TableSource>> {
                not_impl_err!("unused in test")
            }

            async fn create_writer(
                &self,
                _: &dyn Session,
                _: SinkInfo,
            ) -> datafusion_common::Result<LogicalPlan> {
                not_impl_err!("unused in test")
            }
        }

        #[async_trait]
        impl LakeSource for NoopDeltaLakeSource {}

        let catalog = Arc::new(NonRatifiedMemoryLikeCatalog {
            tables: Mutex::new(HashMap::new()),
        });
        let manager = Arc::new(crate::manager::CatalogManager::try_new(
            crate::manager::CatalogManagerOptions {
                catalogs: HashMap::from([(
                    "memory".to_string(),
                    catalog.clone() as Arc<dyn CatalogProvider>,
                )]),
                default_catalog: "memory".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            },
        )?);
        let registry = Arc::new(DataSourceRegistry::new());
        assert!(
            registry
                .register_data_source(Arc::new(NoopDeltaLakeSource))
                .is_ok()
        );
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_extension(registry)
                .with_extension(plan_service)
                .with_extension(manager.clone()),
        );

        let make_options =
            |format: &str, location: &str, mode: CreateTableMode| CreateTableOptions {
                columns: vec![CreateTableColumnOptions {
                    metadata: std::collections::BTreeMap::new(),
                    name: "id".to_string(),
                    data_type: datafusion::arrow::datatypes::DataType::Int32,
                    nullable: true,
                    comment: None,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                }],
                comment: None,
                constraints: vec![],
                location: Some(location.to_string()),
                format: format.to_string(),
                partition_by: vec![],
                sort_by: vec![],
                bucket_by: None,
                mode,
                properties: vec![],
                is_external: false,
                is_write_precondition: false,
                staged: None,
            };

        // 1. Managed Delta table created at uuid-1, then `CREATE OR REPLACE` at uuid-2 succeeds.
        let t_rep = vec!["default".to_string(), "d3_rep".to_string()];
        let res = CatalogCommand::CreateTable {
            table: t_rep.clone(),
            options: make_options(
                "delta",
                "memory:///wh/d3_rep-uuid1",
                CreateTableMode::Create,
            ),
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(res.is_ok(), "{res:?}");

        let res = CatalogCommand::CreateTable {
            table: t_rep.clone(),
            options: make_options(
                "delta",
                "memory:///wh/d3_rep-uuid2",
                CreateTableMode::CreateOrReplace,
            ),
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(res.is_ok(), "CREATE OR REPLACE Delta failed: {res:?}");

        // 2. Managed `REPLACE TABLE` at uuid-3 succeeds.
        let res = CatalogCommand::CreateTable {
            table: t_rep.clone(),
            options: make_options(
                "delta",
                "memory:///wh/d3_rep-uuid3",
                CreateTableMode::Replace,
            ),
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(res.is_ok(), "REPLACE TABLE Delta failed: {res:?}");

        // 3. Cross-format `CREATE OR REPLACE TABLE ... USING delta` over an existing Parquet table succeeds.
        let t_cross = vec!["default".to_string(), "d3_cross".to_string()];
        let res = CatalogCommand::CreateTable {
            table: t_cross.clone(),
            options: make_options(
                "parquet",
                "memory:///wh/d3_cross-pq",
                CreateTableMode::Create,
            ),
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(res.is_ok(), "{res:?}");

        let res = CatalogCommand::CreateTable {
            table: t_cross.clone(),
            options: make_options(
                "delta",
                "memory:///wh/d3_cross-delta",
                CreateTableMode::CreateOrReplace,
            ),
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await;
        assert!(
            res.is_ok(),
            "cross-format CREATE OR REPLACE over Parquet failed: {res:?}"
        );
        let status = manager.get_table(&t_cross).await?;
        assert!(
            matches!(
                status,
                TableStatus {
                    kind: TableKind::Table { ref format, .. },
                    ..
                } if format == "delta"
            ),
            "{status:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn rename_table_evicts_relative_destinations_across_catalogs_and_databases()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;

        use object_store::ObjectStore;
        use object_store::memory::InMemory;
        use sail_common_datafusion::catalog::{
            ScopedTableStorageCredentials, StorageAccess, StorageCredential,
            TableStorageCredentials,
        };
        use sail_object_store::{VendedObjectStores, VendedStoreFactory};

        use crate::lakehouse::LakehouseCapability;
        use crate::provider::{
            CreateDatabaseOptions, CreateViewOptions, DropDatabaseOptions, DropTableOptions,
            DropViewOptions, Namespace,
        };

        struct NamedRenameCatalog {
            name: &'static str,
            location: &'static str,
        }

        #[async_trait]
        impl CatalogProvider for NamedRenameCatalog {
            fn get_name(&self) -> &str {
                self.name
            }

            fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
                vec![LakehouseCapability::IcebergRestCommit]
            }

            async fn create_database(
                &self,
                _: &Namespace,
                _: CreateDatabaseOptions,
            ) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn get_database(&self, _: &Namespace) -> CatalogResult<DatabaseStatus> {
                unimplemented!()
            }

            async fn list_databases(
                &self,
                _: Option<&Namespace>,
            ) -> CatalogResult<Vec<DatabaseStatus>> {
                unimplemented!()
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
                unimplemented!()
            }

            async fn get_table(
                &self,
                database: &Namespace,
                table: &str,
            ) -> CatalogResult<TableStatus> {
                let db = Vec::<String>::from(database.clone()).join("/");
                Ok(TableStatus {
                    catalog: Some(self.name.to_string()),
                    database: database.clone().into(),
                    name: table.to_string(),
                    kind: TableKind::Table {
                        columns: vec![],
                        comment: None,
                        constraints: vec![],
                        location: Some(format!("{}/{}/{db}/{table}", self.location, self.name)),
                        format: "iceberg".to_string(),
                        partition_by: vec![],
                        sort_by: vec![],
                        bucket_by: None,
                        properties: vec![],
                        is_external: false,
                    },
                })
            }

            async fn list_tables(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
            }

            async fn drop_table(
                &self,
                _: &Namespace,
                _: &str,
                _: DropTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn alter_table(
                &self,
                _: &Namespace,
                _: &str,
                _: AlterTableOptions,
            ) -> CatalogResult<()> {
                unimplemented!()
            }

            async fn rename_table(
                &self,
                _: &Namespace,
                _: &str,
                _: &Namespace,
                _: &str,
            ) -> CatalogResult<()> {
                Ok(())
            }

            async fn create_view(
                &self,
                _: &Namespace,
                _: &str,
                _: CreateViewOptions,
            ) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn get_view(&self, _: &Namespace, _: &str) -> CatalogResult<TableStatus> {
                unimplemented!()
            }

            async fn list_views(&self, _: &Namespace) -> CatalogResult<Vec<TableStatus>> {
                unimplemented!()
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

        let location = "memory:///warehouse/rename_shared";
        let url = url::Url::parse(location)?;
        let vended = Arc::new(InMemory::new());
        let factory: VendedStoreFactory = {
            let vended = Arc::clone(&vended);
            Arc::new(move |_| Ok(Arc::clone(&vended) as Arc<dyn ObjectStore>))
        };
        let stores = Arc::new(VendedObjectStores::with_factory(factory));
        let plan_service = Arc::new(PlanService::new(
            Box::new(DefaultCatalogDisplay::<TestCatalogObjectDisplay>::default()),
            Box::new(TestPlanFormatter),
        ));
        let manager = Arc::new(crate::manager::CatalogManager::try_new(
            crate::manager::CatalogManagerOptions {
                catalogs: HashMap::from([
                    (
                        "sail".to_string(),
                        Arc::new(NamedRenameCatalog {
                            name: "sail",
                            location,
                        }) as Arc<dyn CatalogProvider>,
                    ),
                    (
                        "ice".to_string(),
                        Arc::new(NamedRenameCatalog {
                            name: "ice",
                            location,
                        }) as Arc<dyn CatalogProvider>,
                    ),
                ]),
                default_catalog: "sail".to_string(),
                default_database: vec!["default".to_string()],
                global_temporary_database: vec!["global_temp".to_string()],
            },
        )?);
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_extension(plan_service)
                .with_extension(manager.clone())
                .with_extension(stores.clone()),
        );
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));

        let table_url = |table: &[&str]| -> Result<url::Url, url::ParseError> {
            url::Url::parse(&format!("{location}/{}", table.join("/")))
        };
        let install = |table: Vec<String>| {
            let ctx = &ctx;
            let manager = &manager;
            async move {
                let status = manager.get_table(&table).await?;
                let resolved = manager
                    .resolve_lakehouse_table_status(&table, &status, LakehouseOperation::Read)
                    .await?;
                let table_location = format!("{location}/{}", table.join("/"));
                let creds = TableStorageCredentials {
                    credential: StorageCredential::S3 {
                        access_key_id: "KEY".to_string(),
                        secret_access_key: "SECRET".to_string(),
                        session_token: None,
                        endpoint: None,
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                };
                install_table_storage_credentials(
                    ctx,
                    &table,
                    &resolved,
                    None,
                    InitialStorageCredentials::Provided(vec![ScopedTableStorageCredentials {
                        location: table_location,
                        credentials: creds,
                    }]),
                )
                .await
            }
        };

        // Install credentials on unrelated tables in default catalog `sail` that share the
        // unqualified / 2-part names, and verify they are NEVER evicted by `ice` renames.
        install(vec![
            "sail".to_string(),
            "default".to_string(),
            "t2".to_string(),
        ])
        .await?;
        install(vec![
            "sail".to_string(),
            "db2".to_string(),
            "t2_2p".to_string(),
        ])
        .await?;
        let sail_default_t2 = format!("{:?}", vec!["sail", "default", "t2"]);
        let sail_db2_t2 = format!("{:?}", vec!["sail", "db2", "t2_2p"]);
        let sail_default_t2_url = table_url(&["sail", "default", "t2"])?;
        let sail_db2_t2_url = table_url(&["sail", "db2", "t2_2p"])?;
        assert!(stores.contains(&sail_default_t2_url, &sail_default_t2));
        assert!(stores.contains(&sail_db2_t2_url, &sail_db2_t2));

        // 1. 1-part destination (`t2`) resolves relative to `ice.db1`.
        install(vec!["ice".to_string(), "db1".to_string(), "t1".to_string()]).await?;
        install(vec!["ice".to_string(), "db1".to_string(), "t2".to_string()]).await?;
        let ice_db1_t1_url = table_url(&["ice", "db1", "t1"])?;
        let ice_db1_t2_url = table_url(&["ice", "db1", "t2"])?;
        assert!(stores.contains(&ice_db1_t1_url, &format!("{:?}", vec!["ice", "db1", "t1"])));
        assert!(stores.contains(&ice_db1_t2_url, &format!("{:?}", vec!["ice", "db1", "t2"])));
        CatalogCommand::RenameTable {
            table: vec!["ice".to_string(), "db1".to_string(), "t1".to_string()],
            destination: vec!["t2".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!stores.contains(&ice_db1_t1_url, &format!("{:?}", vec!["ice", "db1", "t1"])));
        assert!(!stores.contains(&ice_db1_t2_url, &format!("{:?}", vec!["ice", "db1", "t2"])));
        assert!(stores.contains(&sail_default_t2_url, &sail_default_t2));
        assert!(stores.contains(&sail_db2_t2_url, &sail_db2_t2));

        // 2. 2-part destination (`db2.t2_2p`) resolves relative to `ice`.
        install(vec![
            "ice".to_string(),
            "db1".to_string(),
            "t1_2p".to_string(),
        ])
        .await?;
        install(vec![
            "ice".to_string(),
            "db2".to_string(),
            "t2_2p".to_string(),
        ])
        .await?;
        let ice_db1_t1_2p_url = table_url(&["ice", "db1", "t1_2p"])?;
        let ice_db2_t2_2p_url = table_url(&["ice", "db2", "t2_2p"])?;
        assert!(stores.contains(
            &ice_db1_t1_2p_url,
            &format!("{:?}", vec!["ice", "db1", "t1_2p"])
        ));
        assert!(stores.contains(
            &ice_db2_t2_2p_url,
            &format!("{:?}", vec!["ice", "db2", "t2_2p"])
        ));
        CatalogCommand::RenameTable {
            table: vec!["ice".to_string(), "db1".to_string(), "t1_2p".to_string()],
            destination: vec!["db2".to_string(), "t2_2p".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!stores.contains(
            &ice_db1_t1_2p_url,
            &format!("{:?}", vec!["ice", "db1", "t1_2p"])
        ));
        assert!(!stores.contains(
            &ice_db2_t2_2p_url,
            &format!("{:?}", vec!["ice", "db2", "t2_2p"])
        ));
        assert!(stores.contains(&sail_default_t2_url, &sail_default_t2));
        assert!(stores.contains(&sail_db2_t2_url, &sail_db2_t2));

        // 3. 3-part destination (`ice.db2.t2_3p`).
        install(vec![
            "ice".to_string(),
            "db1".to_string(),
            "t1_3p".to_string(),
        ])
        .await?;
        install(vec![
            "ice".to_string(),
            "db2".to_string(),
            "t2_3p".to_string(),
        ])
        .await?;
        let ice_db1_t1_3p_url = table_url(&["ice", "db1", "t1_3p"])?;
        let ice_db2_t2_3p_url = table_url(&["ice", "db2", "t2_3p"])?;
        assert!(stores.contains(
            &ice_db1_t1_3p_url,
            &format!("{:?}", vec!["ice", "db1", "t1_3p"])
        ));
        assert!(stores.contains(
            &ice_db2_t2_3p_url,
            &format!("{:?}", vec!["ice", "db2", "t2_3p"])
        ));
        CatalogCommand::RenameTable {
            table: vec!["ice".to_string(), "db1".to_string(), "t1_3p".to_string()],
            destination: vec!["ice".to_string(), "db2".to_string(), "t2_3p".to_string()],
            if_exists: false,
        }
        .execute(ctx.task_ctx().as_ref(), &manager)
        .await?;
        assert!(!stores.contains(
            &ice_db1_t1_3p_url,
            &format!("{:?}", vec!["ice", "db1", "t1_3p"])
        ));
        assert!(!stores.contains(
            &ice_db2_t2_3p_url,
            &format!("{:?}", vec!["ice", "db2", "t2_3p"])
        ));
        assert!(stores.contains(&sail_default_t2_url, &sail_default_t2));
        assert!(stores.contains(&sail_db2_t2_url, &sail_db2_t2));
        Ok(())
    }
}

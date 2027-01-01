// SPDX-License-Identifier: Apache-2.0

mod prepare;
mod provider;
mod resolve;

use datafusion::prelude::SessionContext;
pub(super) use prepare::plan_lake_procedure;
pub(super) use resolve::analyze_lake_procedure;
use sail_catalog::lakehouse::{ResolveLakehouseTableRequest, TableAccessPurpose};
use sail_catalog::manager::CatalogManager;
use sail_catalog::storage_credentials::begin_table_access_and_install_credentials;
use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, TableStatus,
};
use sail_common_datafusion::datasource::SourceInfo;
use sail_common_datafusion::lakeprocedure::{
    LakeProcedureAccess, LakeProcedureInvocation, LakeProcedureValue,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::parse_multipart_identifier;

struct ProcedureTablePlanning {
    binding: LakehouseExecutionContext,
    access: LakehouseExecutionContext,
}

fn validate_and_qualify_catalog_procedure_tables(
    manager: &CatalogManager,
    procedure_catalog: &str,
    invocation: &mut LakeProcedureInvocation,
) -> PlanServiceResult<Option<Vec<String>>> {
    let catalog_scoped = matches!(
        invocation.procedure.name.as_str(),
        "register_table" | "register_view" | "unregister_table"
    );
    let mut destination = None;
    for (parameter, value) in invocation
        .procedure
        .parameters
        .iter()
        .zip(&mut invocation.arguments)
    {
        if matches!(parameter.name.as_str(), "source_table" | "table" | "view")
            && let LakeProcedureValue::Utf8(name) = value
        {
            if name.is_empty() {
                return Err(PlanServiceError::InvalidInput(format!(
                    "Cannot handle an empty identifier for argument {}",
                    parameter.name
                )));
            }
            let parts = parse_multipart_identifier(name)?;
            let parts = if catalog_scoped {
                let reference = manager
                    .resolve_table_reference_with_default_catalog(procedure_catalog, &parts)?;
                if reference.catalog() != procedure_catalog {
                    let kind = if parameter.name == "view" {
                        "view"
                    } else {
                        "table"
                    };
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Cannot run procedure from catalog '{procedure_catalog}' against {kind} '{name}' in catalog '{}'",
                        reference.catalog()
                    )));
                }
                reference.into_parts()
            } else {
                manager.resolve_fully_qualified_object_name(&parts)?
            };
            *name = parts
                .iter()
                .map(|part| format!("`{}`", part.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(".");
            if parameter.name == "table" {
                destination = Some(parts);
            }
        }
    }
    Ok(destination)
}

async fn resolve_procedure_table_planning(
    ctx: &SessionContext,
    manager: &CatalogManager,
    table: &[String],
    format: &str,
    access: LakeProcedureAccess,
) -> PlanServiceResult<ProcedureTablePlanning> {
    let resolved = manager
        .resolve_lakehouse_table(
            table,
            ResolveLakehouseTableRequest {
                catalog_table: table.to_vec(),
                operation: LakehouseOperation::Maintenance,
                requested_format: Some(LakehouseFormat::from_format_name(format)),
                options: vec![],
            },
        )
        .await?;
    let binding = resolved.execution.clone();
    let purpose = match access {
        LakeProcedureAccess::MetadataRead => TableAccessPurpose::MetadataRead,
        LakeProcedureAccess::MetadataCommit => TableAccessPurpose::Commit,
    };
    let access = begin_table_access_and_install_credentials(
        ctx,
        table,
        None,
        binding.clone(),
        purpose,
        resolved.initial_credentials,
    )
    .await?;
    Ok(ProcedureTablePlanning { binding, access })
}

fn table_name_for_display(status: &TableStatus) -> String {
    status
        .catalog
        .iter()
        .chain(status.database.iter())
        .chain(std::iter::once(&status.name))
        .cloned()
        .collect::<Vec<_>>()
        .join(".")
}

fn procedure_path_source(path: String, case_sensitive: bool) -> SourceInfo {
    SourceInfo {
        paths: vec![path],
        lakehouse_table: None,
        schema: None,
        constraints: Default::default(),
        partition_by: vec![],
        bucket_by: None,
        sort_order: vec![],
        options: vec![],
        read_case_sensitive: case_sensitive,
        snapshot_pins: None,
    }
}

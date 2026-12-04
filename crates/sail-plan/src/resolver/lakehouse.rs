// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{
    BeginTableAccessRequest, LakehouseResolvedTable, ResolveLakehouseTableRequest,
    TableAccessPurpose,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{CatalogProvider, Namespace};
use sail_common_datafusion::catalog::{
    LakehouseExecutionContext, LakehouseFormat, LakehouseOperation, ScopedTableStorageCredentials,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;

impl PlanResolver<'_> {
    pub(super) async fn resolve_lakehouse_table_context(
        &self,
        table: &[String],
        operation: LakehouseOperation,
        requested_format: Option<&str>,
        options: Vec<(String, String)>,
    ) -> PlanResult<LakehouseExecutionContext> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let resolved = manager
            .resolve_lakehouse_table(
                table,
                ResolveLakehouseTableRequest {
                    catalog_table: table.to_vec(),
                    operation,
                    requested_format: requested_format.map(LakehouseFormat::from_format_name),
                    options,
                },
            )
            .await?;
        self.begin_lakehouse_table_access(
            table,
            None,
            resolved.execution,
            table_access_purpose(operation),
            resolved.initial_credentials,
        )
        .await
    }

    /// Begins access for `operation` to a table from a catalog table lookup of the query.
    pub(super) async fn begin_resolved_table_access(
        &self,
        resolved: &LakehouseResolvedTable,
        operation: LakehouseOperation,
    ) -> PlanResult<LakehouseExecutionContext> {
        self.begin_lakehouse_table_access(
            &resolved.execution.catalog_table,
            None,
            resolved.execution.for_operation(operation),
            table_access_purpose(operation),
            resolved.initial_credentials.clone(),
        )
        .await
    }

    /// Begins access to a table that the catalog has already resolved. For a global temporary
    /// view over a session-local catalog from another session, `session_catalog` supplies
    /// that catalog provider directly.
    pub(super) async fn begin_lakehouse_table_access(
        &self,
        table: &[String],
        session_catalog: Option<&Arc<dyn CatalogProvider>>,
        execution: LakehouseExecutionContext,
        access_purpose: TableAccessPurpose,
        initial_credentials: Option<Vec<ScopedTableStorageCredentials>>,
    ) -> PlanResult<LakehouseExecutionContext> {
        let request = BeginTableAccessRequest {
            context: execution.clone(),
            purpose: access_purpose,
        };
        let session = match session_catalog {
            Some(provider) => {
                let (database, name) = split_fqn_database_and_table(table)?;
                provider.begin_table_access(&database, name, request).await
            }
            None => {
                let manager = self.ctx.extension::<CatalogManager>()?;
                manager.begin_table_access(table, request).await
            }
        };
        let (context, session_credentials) = match session {
            Ok(session) => (session.context, session.initial_credentials),
            Err(CatalogError::NotSupported(_) | CatalogError::UnsupportedCapability(_)) => {
                (execution, None)
            }
            Err(error) => return Err(error.into()),
        };
        let initial =
            sail_catalog::storage_credentials::InitialStorageCredentials::from_resolved_and_session(
                initial_credentials,
                session_credentials,
            );
        sail_catalog::storage_credentials::install_execution_storage_credentials(
            self.ctx,
            table,
            None,
            &context,
            session_catalog,
            initial,
        )
        .await?;
        Ok(context)
    }
}

pub(super) fn split_fqn_database_and_table(
    table: &[String],
) -> Result<(Namespace, &str), CatalogError> {
    if table.len() < 3 {
        return Err(CatalogError::Internal(format!(
            "expected fully qualified table name [catalog, database..., table], got: {table:?}"
        )));
    }
    let database = Namespace::try_from(table[1..table.len() - 1].to_vec())?;
    let name = table[table.len() - 1].as_str();
    Ok((database, name))
}

fn table_access_purpose(operation: LakehouseOperation) -> TableAccessPurpose {
    match operation {
        LakehouseOperation::Read => TableAccessPurpose::DataRead,
        LakehouseOperation::Write
        | LakehouseOperation::WritePrecondition
        | LakehouseOperation::Create
        | LakehouseOperation::Register => TableAccessPurpose::DataWrite,
        LakehouseOperation::Alter | LakehouseOperation::Maintenance => {
            TableAccessPurpose::MetadataRead
        }
    }
}

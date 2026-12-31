// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::Schema as ArrowSchema;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_plan::ExecutionPlan;
use url::Url;

use super::IcebergMetadataRelationType;
use crate::datasource::splits::SplitOptions;
use crate::options::r#gen::IcebergReadOptions;
use crate::physical_plan::metadata_relation_exec::{
    IcebergMetadataRelationExec, MetadataRelationScan, MetadataScanSource,
};
use crate::table::Table;
use crate::table::files::{balance_by_size, scan_manifests};

#[cfg_attr(not(test), expect(dead_code))]
pub(crate) async fn metadata_relation_provider(
    session: &dyn Session,
    table_url: Url,
    metadata_location: Option<String>,
    relation_type: IcebergMetadataRelationType,
    options: &IcebergReadOptions,
) -> Result<Arc<dyn TableProvider>> {
    metadata_relation_provider_for_table(
        session,
        table_url,
        metadata_location,
        relation_type,
        options,
        None,
    )
    .await
}

pub(crate) async fn metadata_relation_provider_for_table(
    session: &dyn Session,
    table_url: Url,
    metadata_location: Option<String>,
    relation_type: IcebergMetadataRelationType,
    options: &IcebergReadOptions,
    catalog_table: Option<(&str, &[String])>,
) -> Result<Arc<dyn TableProvider>> {
    if options.start_snapshot_id.is_some() {
        return Err(DataFusionError::NotImplemented(
            "Incremental append scans are not supported for Iceberg metadata tables".to_string(),
        ));
    }
    if !relation_type.is_supported() {
        return Err(DataFusionError::NotImplemented(
            relation_type.unsupported_reason(),
        ));
    }
    let table = Arc::new(
        Table::load_with_session_for_table(session, table_url, metadata_location, catalog_table)
            .await?,
    );
    let snapshot_id = if relation_type == IcebergMetadataRelationType::PositionDeletes {
        // Only the position deletes metadata table inherits the base table's
        // write.wap.enabled property. Explicit read selectors take precedence.
        let mut options = options.clone();
        crate::wap::apply_wap_read_branch(session, table.metadata(), &mut options)?;
        table.resolve_metadata_snapshot_id(&options)?
    } else if relation_type.supports_time_travel() {
        table.resolve_metadata_snapshot_id(options)?
    } else {
        // A named branch is valid only when it resolves to the scan's current snapshot.
        if options.has_snapshot_selector()
            && (options.branch.is_none()
                || table.resolve_metadata_snapshot_id(options)?
                    != table.metadata().current_snapshot_id)
        {
            return Err(DataFusionError::NotImplemented(format!(
                "SQL time travel is not supported for lake relation '{}'",
                relation_type.name()
            )));
        }
        None
    };
    let schema = relation_type.schema(table.metadata())?;
    let splits = SplitOptions::new(options, &table.metadata().properties)?;
    Ok(Arc::new(IcebergMetadataRelationProvider {
        splits,
        table,
        relation_type,
        snapshot_id,
        schema,
    }))
}

struct IcebergMetadataRelationProvider {
    splits: SplitOptions,
    table: Arc<Table>,
    relation_type: IcebergMetadataRelationType,
    snapshot_id: Option<i64>,
    schema: Arc<ArrowSchema>,
}

impl std::fmt::Debug for IcebergMetadataRelationProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergMetadataRelationProvider")
            .field("table_url", self.table.table_url())
            .field("metadata_location", &self.table.metadata_location())
            .field("relation_type", &self.relation_type)
            .field("snapshot_id", &self.snapshot_id)
            .finish()
    }
}

#[async_trait]
impl TableProvider for IcebergMetadataRelationProvider {
    fn schema(&self) -> Arc<ArrowSchema> {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let source = if self.relation_type.uses_manifest_entry_scan() {
            let (manifest_scope, selection) =
                self.relation_type.manifest_scan_config(self.snapshot_id)?;
            let manifests = scan_manifests(
                self.table.store_context(),
                self.table.metadata(),
                &manifest_scope,
            )
            .await?;
            let groups = match self.splits.plan(session, true)? {
                Some(plan) => plan.manifests(manifests),
                None => balance_by_size(
                    manifests,
                    session.config().target_partitions(),
                    |manifest| manifest.manifest_length.max(0) as u64,
                ),
            };
            MetadataScanSource::ManifestEntries { groups, selection }
        } else {
            MetadataScanSource::TableMetadata
        };
        // Filters remain residual expressions above this scan.
        let limit = if filters.is_empty() { limit } else { None };
        Ok(Arc::new(IcebergMetadataRelationExec::try_new(
            self.schema.clone(),
            MetadataRelationScan {
                table_url: self.table.table_url().to_string(),
                metadata_location: self.table.metadata_location().to_string(),
                relation: self.relation_type,
                source,
                projection: projection
                    .map(<[usize]>::to_vec)
                    .unwrap_or_else(|| (0..self.schema.fields().len()).collect()),
                limit,
                snapshot_id: self.snapshot_id,
            },
        )?))
    }
}

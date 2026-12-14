// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion_common::{Constraints, Result, ScalarValue, ToDFSchema, internal_datafusion_err};
use datafusion_datasource::TableSchema;
use datafusion_expr::{Expr, TableProviderFilterPushDown, TableSource, TableType};
use sail_common_datafusion::datasource::{
    DataSourceRegistry, RegisteredPartition, SourceInfo, get_partition_columns_and_file_schema,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;

use crate::listing::source::{
    nullable_listing_table_schema, reconcile_schema_names_case_insensitive,
};
use crate::listing::table::{
    ListingTableSource, RegisteredReadOptions, listing_filter_pushdown, partition_column_names,
};
use crate::listing::utils::{can_be_evaluated_for_partition_pruning, sample_listing_files};

/// Catalog schema and partition values available before selecting a file reader.
#[derive(Debug)]
pub struct RegisteredTableSource {
    schema: TableSchema,
    format: String,
    info: SourceInfo,
    partitions: Vec<RegisteredPartition>,
}

impl RegisteredTableSource {
    pub fn try_new(
        format: String,
        info: SourceInfo,
        partitions: Vec<RegisteredPartition>,
    ) -> Result<Self> {
        let catalog_schema = info
            .schema
            .as_ref()
            .ok_or_else(|| internal_datafusion_err!("missing catalog schema"))?;
        let (fields, file_schema) =
            get_partition_columns_and_file_schema(catalog_schema, info.partition_by.clone())?;
        let schema = nullable_listing_table_schema(&file_schema, fields);
        Ok(Self {
            schema,
            format,
            info,
            partitions,
        })
    }

    pub(super) async fn resolve(
        &self,
        session: &dyn Session,
        filters: &[Expr],
    ) -> Result<Option<Arc<dyn TableSource>>> {
        if self.partitions.is_empty() {
            return Ok(None);
        }
        let partitions = self.prune_partitions(session, filters)?;
        if partitions.is_empty() {
            return Ok(None);
        }
        let source = session
            .extension::<DataSourceRegistry>()?
            .get_data_source(&self.format)?
            .create_partitioned_source(session, self.info.clone(), partitions)
            .await?;
        Ok(Some(source))
    }

    fn prune_partitions(
        &self,
        session: &dyn Session,
        filters: &[Expr],
    ) -> Result<Vec<RegisteredPartition>> {
        let names = partition_column_names(&self.schema);
        let filters = filters
            .iter()
            .filter(|expr| can_be_evaluated_for_partition_pruning(&names, expr));
        let Some(predicate) = datafusion_expr::utils::conjunction(filters.cloned()) else {
            return Ok(self.partitions.clone());
        };
        let fields = self.schema.table_partition_cols();
        let columns = (0..fields.len())
            .map(|i| {
                let values = self
                    .partitions
                    .iter()
                    .map(|p| {
                        p.values.get(i).cloned().ok_or_else(|| {
                            internal_datafusion_err!("missing registered partition value")
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                ScalarValue::iter_to_array(values)
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields.clone())), columns)?;
        let predicate = session.create_physical_expr(predicate, &batch.schema().to_dfschema()?)?;
        let mask = predicate.evaluate(&batch)?.into_array(batch.num_rows())?;
        if matches!(mask.data_type(), arrow::datatypes::DataType::Null) {
            return Ok(vec![]);
        }
        let mask = mask.as_boolean_opt().ok_or_else(|| {
            internal_datafusion_err!(
                "expected boolean partition pruning predicate, got {}",
                mask.data_type()
            )
        })?;
        Ok(self
            .partitions
            .iter()
            .zip(mask.iter())
            .filter(|(_, keep)| *keep == Some(true))
            .map(|(partition, _)| partition.clone())
            .collect())
    }
}

impl TableSource for RegisteredTableSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.schema.table_schema())
    }

    fn constraints(&self) -> Option<&Constraints> {
        Some(&self.info.constraints)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(listing_filter_pushdown(&self.schema, filters))
    }
}

pub(super) async fn prepare_registered_scan(
    source: &ListingTableSource,
    session: &dyn Session,
    options: RegisteredReadOptions,
) -> Result<ListingTableSource> {
    let mut config = source.config().clone();
    // Parquet, Arrow, and Avro use the catalog schema and resolve physical field names per file.
    if config.table_paths.is_empty() || matches!(options.format, "parquet" | "arrow" | "avro") {
        return ListingTableSource::try_new(config);
    }

    // These partition locations share a reader and object store, so use one sampling budget.
    let urls = config
        .table_paths
        .iter()
        .map(|(url, _)| url.clone())
        .collect::<Vec<_>>();
    let (samples, _) = sample_listing_files(
        session,
        std::slice::from_ref(&urls),
        config.path_glob_filter.as_ref(),
        config.partition_directories_only,
        None,
        false,
        true,
        options.sampling,
    )
    .await?;
    config.compression = config
        .read_format
        .infer_compression(session, &samples)
        .await?;
    if !options.case_sensitive
        && let Ok(physical) = config
            .read_format
            .infer_schema(session, &samples, config.compression)
            .await
    {
        let file_schema = reconcile_schema_names_case_insensitive(
            config.schema.file_schema().as_ref().clone(),
            &physical,
            &[],
            config.read_format.corrupt_record_column(),
        )?;
        config.schema = TableSchema::builder(Arc::new(file_schema))
            .with_table_partition_cols(config.schema.table_partition_cols().clone())
            .build();
    }
    ListingTableSource::try_new(config)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{DataType, Field};
    use datafusion::prelude::SessionContext;
    use datafusion_expr::col;

    use super::*;

    #[test]
    fn registered_table_source_widens_schema_and_prunes_null_partitions() -> Result<()> {
        let catalog_schema = Schema::new(vec![
            Field::new(
                "s",
                DataType::Struct(vec![Field::new("a", DataType::Int32, false)].into()),
                false,
            ),
            Field::new("p", DataType::Int32, false),
        ]);
        let info = SourceInfo {
            paths: vec![],
            lakehouse_table: None,
            schema: Some(catalog_schema),
            constraints: Constraints::default(),
            partition_by: vec!["p".to_string()],
            bucket_by: None,
            sort_order: vec![],
            options: vec![],
            read_case_sensitive: false,
            snapshot_pins: None,
        };
        let partitions = vec![
            RegisteredPartition {
                values: vec![ScalarValue::Int32(Some(1))],
                location: Some("file:///tmp/p=1".to_string()),
            },
            RegisteredPartition {
                values: vec![ScalarValue::Int32(None)],
                location: Some("file:///tmp/p=__HIVE_DEFAULT_PARTITION__".to_string()),
            },
        ];

        let source = RegisteredTableSource::try_new("parquet".to_string(), info, partitions)?;
        let schema = source.schema();
        assert!(schema.field_with_name("s")?.is_nullable());
        let DataType::Struct(children) = schema.field_with_name("s")?.data_type() else {
            unreachable!()
        };
        assert!(children[0].is_nullable());
        assert!(schema.field_with_name("p")?.is_nullable());

        let ctx = SessionContext::new();
        let kept = source.prune_partitions(&ctx.state(), &[col("p").is_null()])?;
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].values, vec![ScalarValue::Int32(None)]);

        let none_kept =
            source.prune_partitions(&ctx.state(), &[datafusion_expr::lit(ScalarValue::Null)])?;
        assert!(none_kept.is_empty());
        Ok(())
    }
}

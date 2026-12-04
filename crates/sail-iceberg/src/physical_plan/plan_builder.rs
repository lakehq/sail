// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{LexOrdering, PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, Partitioning};
use sail_common_datafusion::catalog::CatalogPartitionField;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::PhysicalSinkMode;
use url::Url;

use crate::operations::SnapshotUpdateKind;
use crate::physical_plan::write_context::IcebergWriteContext;
use crate::physical_plan::writer_exec::IcebergWriterExec;
use crate::physical_plan::writer_options::IcebergWriterExecOptions;
use crate::wap::SnapshotCommitTarget;

pub struct IcebergTableConfig {
    pub table_url: Url,
    pub partition_columns: Vec<CatalogPartitionField>,
    pub table_exists: bool,
    pub options: IcebergWriterExecOptions,
    pub write_context: IcebergWriteContext,
}

pub struct IcebergPlanBuilder<'a> {
    output: CommandOutput,
    input: Arc<dyn ExecutionPlan>,
    table_config: IcebergTableConfig,
    sink_mode: PhysicalSinkMode,
    sort_order: Option<Vec<PhysicalSortExpr>>,
    commit_target: SnapshotCommitTarget,
    expected_snapshot_id: Option<Option<i64>>,
    table_replacement: Option<crate::operations::replacement::IcebergTableReplacement>,
    removed_data_file_paths: Vec<String>,
    dynamic_partition_overwrite: bool,
    overwrite_filter: Option<crate::operations::conflict::OverwriteFilter>,
    preserve_input_partitions: bool,
    #[expect(unused)]
    session: &'a dyn Session,
}

impl<'a> IcebergPlanBuilder<'a> {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        table_config: IcebergTableConfig,
        sink_mode: PhysicalSinkMode,
        sort_order: Option<Vec<PhysicalSortExpr>>,
        session: &'a dyn Session,
    ) -> Self {
        Self {
            output: CommandOutput::Count,
            input,
            table_config,
            sink_mode,
            sort_order,
            commit_target: SnapshotCommitTarget::default(),
            expected_snapshot_id: None,
            table_replacement: None,
            removed_data_file_paths: Vec::new(),
            dynamic_partition_overwrite: false,
            overwrite_filter: None,
            preserve_input_partitions: false,
            session,
        }
    }

    pub fn with_table_replacement(
        mut self,
        replacement: Option<crate::operations::replacement::IcebergTableReplacement>,
    ) -> Self {
        self.table_replacement = replacement;
        self
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self
    }

    pub fn with_commit_target(mut self, commit_target: SnapshotCommitTarget) -> Self {
        self.commit_target = commit_target;
        self
    }

    pub fn with_expected_snapshot_id(mut self, expected_snapshot_id: Option<Option<i64>>) -> Self {
        self.expected_snapshot_id = expected_snapshot_id;
        self
    }

    pub fn with_removed_data_file_paths(mut self, paths: Vec<String>) -> Self {
        self.removed_data_file_paths = paths;
        self
    }

    pub fn with_dynamic_partition_overwrite(mut self, enabled: bool) -> Self {
        self.dynamic_partition_overwrite = enabled;
        self
    }

    pub fn with_overwrite_filter(
        mut self,
        overwrite_filter: Option<crate::operations::conflict::OverwriteFilter>,
    ) -> Self {
        self.overwrite_filter = overwrite_filter;
        self
    }

    pub fn preserve_input_partitions(mut self) -> Self {
        self.preserve_input_partitions = true;
        self
    }

    pub async fn build(self) -> Result<Arc<dyn ExecutionPlan>> {
        self.add_projection_node(self.input.clone())
            .and_then(|plan| self.add_repartition_node(plan))
            .and_then(|plan| self.add_sort_node(plan))
            .and_then(|plan| self.add_writer_node(plan))
            .and_then(|plan| self.add_commit_node(plan))
    }

    pub async fn build_writer(self) -> Result<Arc<dyn ExecutionPlan>> {
        self.add_projection_node(self.input.clone())
            .and_then(|plan| self.add_repartition_node(plan))
            .and_then(|plan| self.add_sort_node(plan))
            .and_then(|plan| self.add_writer_node(plan))
    }

    fn add_projection_node(&self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = input.schema();
        let source_columns = self.partition_source_columns()?;
        if source_columns
            .iter()
            .all(|name| schema.index_of(name).is_ok())
        {
            return Ok(input);
        }
        let mut expressions = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                (
                    Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>,
                    field.name().clone(),
                )
            })
            .collect::<Vec<_>>();
        let writer_schema = self.table_config.write_context.writer_arrow_schema()?;
        for source_name in source_columns {
            if expressions.iter().any(|(_, name)| name == &source_name) {
                continue;
            }
            let target = writer_schema.field_with_name(&source_name)?;
            let value = match sail_common_datafusion::schema_evolution::field_default(target)? {
                Some(value) => value,
                None if target.is_nullable() => {
                    datafusion_common::ScalarValue::try_from(target.data_type())?
                }
                None => {
                    return Err(datafusion::common::DataFusionError::Plan(format!(
                        "Required partition column '{}' is missing and has no write default",
                        source_name
                    )));
                }
            };
            expressions.push((
                Arc::new(datafusion::physical_expr::expressions::Literal::new(value)),
                source_name,
            ));
        }
        Ok(Arc::new(
            datafusion::physical_plan::projection::ProjectionExec::try_new(expressions, input)?,
        ))
    }

    fn add_repartition_node(
        &self,
        input: Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if self.preserve_input_partitions {
            return Ok(input);
        }
        let repartitioning = if self.table_config.partition_columns.is_empty() {
            Partitioning::RoundRobinBatch(4)
        } else {
            let schema = input.schema();
            let partition_source_columns = self.partition_source_columns()?;
            let exprs: Vec<Arc<dyn PhysicalExpr>> = partition_source_columns
                .iter()
                .map(|name| {
                    let idx = schema.index_of(name).map_err(|_| {
                        datafusion::common::DataFusionError::Plan(format!(
                            "Partition column '{}' not found in schema",
                            name
                        ))
                    })?;
                    Ok(Arc::new(Column::new(name, idx)) as Arc<dyn PhysicalExpr>)
                })
                .collect::<Result<Vec<_>>>()?;
            Partitioning::Hash(exprs, 4)
        };

        Ok(Arc::new(RepartitionExec::try_new(input, repartitioning)?))
    }

    fn partition_source_columns(&self) -> Result<Vec<String>> {
        let context = &self.table_config.write_context;
        let mut columns = Vec::new();
        if let Some(spec) = &context.writer_partition_spec {
            for field in spec.fields() {
                if field.transform == crate::spec::Transform::Void {
                    continue;
                }
                let path = context
                    .writer_schema
                    .field_path_by_id(field.source_id)
                    .ok_or_else(|| {
                        datafusion::common::DataFusionError::Plan(format!(
                            "Cannot resolve partition source field ID {}",
                            field.source_id
                        ))
                    })?;
                let source = path.first().ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(
                        "Empty partition source path".to_string(),
                    )
                })?;
                if !columns.contains(&source.name) {
                    columns.push(source.name.clone());
                }
            }
        }
        Ok(columns)
    }

    fn add_sort_node(&self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        // IcebergWriterExec enforces write_context.sort_order via required_input_ordering().
        if !self.table_config.write_context.sort_order.is_unsorted() {
            return Ok(input);
        }
        match self.sort_order.clone() {
            Some(sort_exprs) => {
                let lex = LexOrdering::new(sort_exprs).ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal("Invalid sort order".to_string())
                })?;
                Ok(Arc::new(
                    SortExec::new(lex, input)
                        .with_preserve_partitioning(self.preserve_input_partitions),
                ))
            }
            _ => Ok(input),
        }
    }

    fn add_writer_node(&self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(IcebergWriterExec::new(
            input,
            self.table_config.table_url.clone(),
            self.table_config.partition_columns.clone(),
            self.sink_mode.clone(),
            self.table_config.table_exists,
            self.table_config.options.clone(),
            self.table_config.write_context.clone(),
        )?))
    }

    fn add_commit_node(&self, input: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
        let snapshot_update_kind = if self.table_config.table_exists {
            match &self.sink_mode {
                PhysicalSinkMode::Overwrite => SnapshotUpdateKind::FullOverwrite,
                PhysicalSinkMode::OverwriteIf { .. } | PhysicalSinkMode::OverwritePartitions => {
                    SnapshotUpdateKind::CopyOnWrite
                }
                _ => SnapshotUpdateKind::FastAppend,
            }
        } else {
            SnapshotUpdateKind::FastAppend
        };
        Ok(Arc::new(
            crate::physical_plan::commit::commit_exec::IcebergCommitExec::new(
                input,
                self.table_config.table_url.clone(),
                self.table_config.options.lakehouse_table.clone(),
                snapshot_update_kind,
            )
            .with_output(self.output)
            .with_commit_target(self.commit_target.clone())
            .with_table_replacement(self.table_replacement.clone())
            .with_expected_snapshot_id(self.expected_snapshot_id)
            .with_removed_data_file_paths(self.removed_data_file_paths.clone())
            .with_dynamic_partition_overwrite(self.dynamic_partition_overwrite)
            .with_overwrite_filter(self.overwrite_filter.clone()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use sail_common_datafusion::variant::VariantShreddingConfig;

    use super::*;
    use crate::datasource::type_converter::arrow_schema_to_iceberg;
    use crate::spec::{NullOrder, SortDirection, SortField, SortOrder, Transform};

    fn test_plan_builder<'a>(
        input: Arc<dyn ExecutionPlan>,
        sort_order: SortOrder,
        physical_sort: Option<Vec<PhysicalSortExpr>>,
        session: &'a dyn Session,
    ) -> Result<IcebergPlanBuilder<'a>> {
        let writer_schema = arrow_schema_to_iceberg(&input.schema())?;
        let table_url = Url::parse("file:///tmp/iceberg-plan-builder-test/")
            .map_err(|e| datafusion::common::DataFusionError::Plan(e.to_string()))?;
        let write_context = IcebergWriteContext {
            operation: None,
            rewrite_lineage: false,
            base_table: None,
            writer_schema,
            writer_partition_spec: None,
            data_location: "file:///tmp/iceberg-plan-builder-test/data".to_string(),
            commit_writer_schema: false,
            commit_writer_partition_spec: false,
            requirements: vec![],
            variant_shredding: VariantShreddingConfig::default(),
            sort_order,
        };
        let table_config = IcebergTableConfig {
            table_url,
            partition_columns: vec![],
            table_exists: false,
            options: IcebergWriterExecOptions::default(),
            write_context,
        };
        Ok(IcebergPlanBuilder::new(
            input,
            table_config,
            PhysicalSinkMode::Append,
            physical_sort,
            session,
        ))
    }

    #[tokio::test]
    async fn add_sort_node_skipped_when_write_context_has_sort_order() -> Result<()> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)]));
        let input: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let physical_sort = vec![PhysicalSortExpr::new(
            Arc::new(Column::new("x", 0)),
            SortOptions::default(),
        )];

        // Pre-optimization behavior: when write_context.sort_order is unsorted, add_sort_node
        // leaves the legacy SortExec path unchanged.
        let unsorted_builder = test_plan_builder(
            Arc::clone(&input),
            SortOrder::unsorted_order(),
            Some(physical_sort.clone()),
            &state,
        )?;
        let unsorted_node = unsorted_builder.add_sort_node(Arc::clone(&input))?;
        assert!(unsorted_node.is::<SortExec>());

        let unsorted_writer = unsorted_builder.build_writer().await?;
        let writer_children = unsorted_writer.children();
        assert_eq!(writer_children.len(), 1);
        assert!(writer_children[0].is::<SortExec>());

        // When write_context.sort_order is set, add_sort_node returns input unchanged and
        // IcebergWriterExec requests the sort order directly via required_input_ordering().
        let iceberg_schema = arrow_schema_to_iceberg(&input.schema())?;
        let source_id = iceberg_schema.field_id_by_name("x").ok_or_else(|| {
            datafusion::common::DataFusionError::Internal("missing field x".to_string())
        })?;
        let table_sort_order = SortOrder {
            order_id: 1,
            fields: vec![SortField {
                source_id,
                source_ids: vec![],
                transform: Transform::Identity,
                direction: SortDirection::Ascending,
                null_order: NullOrder::First,
            }],
        };
        let sorted_builder = test_plan_builder(
            Arc::clone(&input),
            table_sort_order,
            Some(physical_sort),
            &state,
        )?;
        let skipped_node = sorted_builder.add_sort_node(Arc::clone(&input))?;
        assert!(!skipped_node.is::<SortExec>());
        assert!(Arc::ptr_eq(&skipped_node, &input));

        let sorted_writer = sorted_builder.build_writer().await?;
        let sorted_children = sorted_writer.children();
        assert_eq!(sorted_children.len(), 1);
        assert!(!sorted_children[0].is::<SortExec>());
        assert!(sorted_writer.required_input_ordering()[0].is_some());
        Ok(())
    }
}

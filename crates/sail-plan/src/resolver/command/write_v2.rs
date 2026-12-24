// SPDX-License-Identifier: Apache-2.0

use datafusion_expr::LogicalPlan;
use sail_common::spec;

use crate::error::PlanResult;
use crate::resolver::PlanResolver;
use crate::resolver::command::write::{WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget};
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    /// Resolves the write operation for the Spark DataFrameWriter v2 API.
    pub(super) async fn resolve_command_write_to(
        &self,
        write_to: spec::WriteTo,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::WriteToMode;

        let spec::WriteTo {
            input,
            provider,
            table,
            mode,
            partitioning_columns,
            clustering_columns,
            options,
            table_properties,
        } = write_to;

        let input = self.resolve_write_input(*input, state).await?;
        let partition_by = self.resolve_write_partition_by_expressions(partitioning_columns)?;
        let cluster_by = self.resolve_write_cluster_by_columns(clustering_columns)?;

        let mut builder = WritePlanBuilder::new()
            .with_partition_by(partition_by)
            .with_cluster_by(cluster_by)
            .with_options(options)
            .with_write_to_properties(table_properties);

        if let Some(provider) = provider {
            builder = builder.with_format(provider);
        }

        let mode = match mode {
            WriteToMode::Append => WriteMode::Append {
                error_if_absent: true,
            },
            WriteToMode::Overwrite { condition } => WriteMode::TruncateIf {
                condition: Box::new(spec::ExprWithSource {
                    expr: *condition,
                    source: None,
                }),
            },
            WriteToMode::OverwritePartitions => WriteMode::TruncatePartitions,
            WriteToMode::Create => WriteMode::ErrorIfExists,
            WriteToMode::CreateOrReplace => WriteMode::Replace {
                error_if_absent: false,
            },
            WriteToMode::Replace => WriteMode::Replace {
                error_if_absent: true,
            },
        };
        if !matches!(mode, WriteMode::ErrorIfExists | WriteMode::Replace { .. }) {
            return self
                .resolve_dataframe_insert(
                    input,
                    table,
                    mode,
                    WriteColumnMatch::ByName,
                    builder,
                    state,
                )
                .await;
        }
        let builder = builder
            .with_write_v2_create_replace()
            .with_mode(mode)
            .with_target(WriteTarget::Table {
                table,
                column_match: WriteColumnMatch::ByName,
            });
        Box::pin(self.resolve_write_with_builder(input, builder, state)).await
    }
}

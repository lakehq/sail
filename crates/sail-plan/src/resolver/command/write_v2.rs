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
            mut options,
            mut table_properties,
        } = write_to;

        let input = self.resolve_write_input(*input, state).await?;
        let partition_by = self.resolve_write_partition_by_expressions(partitioning_columns)?;
        let cluster_by = self.resolve_write_cluster_by_columns(clustering_columns)?;

        if matches!(
            mode,
            WriteToMode::Create | WriteToMode::CreateOrReplace | WriteToMode::Replace
        ) {
            // Spark reserves the location property. Keep the path property alias for
            // writers that supply it as their only destination.
            let has_write_location = spec::has_path_or_location(None, &options);
            let has_location_property = table_properties.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case("location") && !value.trim().is_empty()
            });
            table_properties.retain(|(key, value)| {
                let location = key.eq_ignore_ascii_case("location");
                let path_alias = key.eq_ignore_ascii_case("path")
                    && !has_write_location
                    && !has_location_property
                    && !value.trim().is_empty();
                if (location || path_alias) && !has_write_location && !value.trim().is_empty() {
                    options.insert(0, ("path".to_string(), value.clone()));
                }
                !location && !path_alias
            });
        }

        let mut builder = WritePlanBuilder::new()
            .with_partition_by(partition_by)
            .with_cluster_by(cluster_by)
            .with_options(options)
            .with_table_properties(table_properties);

        if let Some(provider) = provider {
            builder = builder.with_format(provider);
        }

        match mode {
            WriteToMode::Append => {
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByName,
                    })
                    .with_mode(WriteMode::Append {
                        error_if_absent: true,
                    });
            }
            WriteToMode::Create => {
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByName,
                    })
                    .with_mode(WriteMode::ErrorIfExists);
            }
            WriteToMode::CreateOrReplace => {
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByName,
                    })
                    .with_mode(WriteMode::Replace {
                        error_if_absent: false,
                    });
            }
            WriteToMode::Overwrite { condition } => {
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByName,
                    })
                    .with_mode(WriteMode::TruncateIf {
                        condition: Box::new(spec::ExprWithSource {
                            expr: *condition,
                            source: None,
                        }),
                    });
            }
            WriteToMode::OverwritePartitions => {
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByName,
                    })
                    .with_mode(WriteMode::TruncatePartitions);
            }
            WriteToMode::Replace => {
                builder = builder
                    .with_target(WriteTarget::Table {
                        table,
                        column_match: WriteColumnMatch::ByName,
                    })
                    .with_mode(WriteMode::Replace {
                        error_if_absent: true,
                    });
            }
        };
        self.resolve_write_with_builder(input, builder, state).await
    }
}

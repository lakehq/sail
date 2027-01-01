// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use arrow::array::StringArray;
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::SessionContext;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{DataFusionError, Result as DataFusionResult, exec_datafusion_err};
use educe::Educe;
use sail_catalog::manager::CatalogManager;
use sail_common_datafusion::catalog::TableKind;
use sail_common_datafusion::catalog::display::{PropertyRedaction, is_user_table_property};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_backend::arrow::{relation_schema_to_arrow, schema_from_arrow};
use sail_plan_backend::error::{PlanBackendError, PlanBackendResult};
use sail_plan_backend::registry::PinnedPlanBuilder;
use sail_plan_core::graph::{
    BinaryOperator, ColumnReference, CommandEffects, CommandId, Deferred, Distinct, Expression,
    ExpressionId, ExpressionKind, Filter, Origin, PlanGraph, Project, Relation, RelationKind, Scan,
    SelectItem, ShowPartitions, ShowTableProperties, SnapshotSelector, SourceSyntax,
    UnresolvedColumn,
};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::compile::scalar_value_to_expression;
use crate::config::ServicePlanConfig;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::write::lake_write_capabilities;
use crate::services::command::write::partition::decode_partition_items;
use crate::services::command::write::target::{
    infer_lake_path_metadata_with_ctx, resolve_write_lakehouse_table,
};
use crate::services::command::{
    build_schema_description, name_parts, noop_prepare_response, optional_symbol_string,
};
use crate::services::function::{ConstantEvalOutcome, evaluate_constant_expression};

pub(super) fn resolve_show_partitions() -> PlanServiceResult<ExternalSchemaDescription> {
    let schema = Schema::new(vec![Field::new("partition", DataType::Utf8, false)]);
    build_schema_description(&schema, None, CommandEffects::read_only(), false)
}

pub(super) fn resolve_show_table_properties(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &ShowTableProperties,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Utf8, false),
    ]));
    let builder: Arc<dyn PinnedPlanBuilder> = Arc::new(ShowTablePropertiesBuilder {
        context: op.context.clone(),
        table: name_parts(graph, &cmd.table)?,
        property: optional_symbol_string(graph, cmd.property)?,
        case_sensitive: op.config.case_sensitive,
        property_redaction: op.config.property_redaction.clone(),
        schema: Arc::clone(&schema),
    });
    let req = builder.requires_driver_handle();
    op.registry.register_site_builder(scope_id, site, builder);
    build_schema_description(&schema, None, CommandEffects::read_only(), req)
}

pub(crate) async fn analyze_show_partitions(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    round: u8,
    c: &ShowPartitions,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    if round == 0 {
        let table_parts = name_parts(graph, &c.table)?;
        let part_items = decode_partition_items(graph, &c.partition)?;
        match try_resolve_catalog_show_partitions(op, graph, &table_parts, &part_items).await? {
            CatalogShowPartitionsOutcome::Rows(rows) => {
                op.catalog_state.pin_show_partitions(command_id, rows);
                let schema = Schema::new(vec![Field::new("partition", DataType::Utf8, false)]);
                let mut out = ExternalCommandAnalysis::done();
                let portable = schema_from_arrow(&mut out.symbols, &mut out.data_types, &schema)?;
                out.schema = Some(portable);
                return Ok(out);
            }
            CatalogShowPartitionsOutcome::DeltaQuery {
                effective_table,
                fallback_catalog_error,
            } => {
                let q = build_show_partitions_query_graph(
                    op,
                    graph,
                    &effective_table,
                    &part_items,
                    fallback_catalog_error,
                )
                .await?;
                let mut out = ExternalCommandAnalysis::done();
                out.extra_executable_inputs.push(q);
                out.needs_reanalysis = true;
                return Ok(out);
            }
        }
    }
    let Some(cmd) = graph.command(command_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let mut exec_inputs = Vec::new();
    cmd.push_executable_relations(&mut exec_inputs);
    let Some(&relation_id) = exec_inputs.first() else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let Some(relation_schema) = graph.relation_schema(relation_id) else {
        return Ok(ExternalCommandAnalysis::done());
    };
    let arrow_schema =
        relation_schema_to_arrow(graph.symbols(), graph.data_types(), relation_schema)?;
    let mut out = ExternalCommandAnalysis::done();
    let portable = schema_from_arrow(&mut out.symbols, &mut out.data_types, &arrow_schema)?;
    out.schema = Some(portable);
    Ok(out)
}

pub(crate) async fn prepare_show_partitions(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    command_id: CommandId,
    site: u32,
    scope_id: u32,
    c: &ShowPartitions,
) -> PlanServiceResult<CommandPrepareResponse> {
    let mut exec_inputs = Vec::new();
    if let Some(cmd) = graph.command(command_id) {
        cmd.push_executable_relations(&mut exec_inputs);
    }
    if exec_inputs.is_empty() {
        if let Some(rows) = op.catalog_state.take_show_partitions(command_id) {
            op.registry.register_site_builder(
                scope_id,
                site,
                Arc::new(CatalogShowPartitionsBuilder { rows }),
            );
            return Ok(noop_prepare_response());
        }
        let table_parts = name_parts(graph, &c.table)?;
        let part_items = decode_partition_items(graph, &c.partition)?;
        if let CatalogShowPartitionsOutcome::Rows(rows) =
            try_resolve_catalog_show_partitions(op, graph, &table_parts, &part_items).await?
        {
            op.registry.register_site_builder(
                scope_id,
                site,
                Arc::new(CatalogShowPartitionsBuilder { rows }),
            );
            return Ok(noop_prepare_response());
        }
    }
    op.registry
        .register_site_builder(scope_id, site, Arc::new(PassThroughInputBuilder));
    Ok(noop_prepare_response())
}

struct CatalogShowPartitionsBuilder {
    rows: Vec<String>,
}

#[async_trait]
impl PinnedPlanBuilder for CatalogShowPartitionsBuilder {
    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "partition",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(StringArray::from_iter_values(&self.rows))],
        )?;
        Ok(
            datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                &[vec![batch]],
                schema,
                None,
            )?,
        )
    }
}

enum CatalogShowPartitionsOutcome {
    Rows(Vec<String>),
    DeltaQuery {
        effective_table: Vec<String>,
        fallback_catalog_error: Option<sail_catalog::error::CatalogError>,
    },
}

async fn try_resolve_catalog_show_partitions(
    op: &PlanningOperation,
    source_graph: &PlanGraph,
    table_parts: &[String],
    partition: &[(String, Option<ExpressionId>)],
) -> PlanServiceResult<CatalogShowPartitionsOutcome> {
    use sail_catalog::data_type::hive::CHAR_VARCHAR_TYPE_STRING;
    use sail_catalog::error::CatalogError;
    use sail_common::utils::hive_partition::{
        DEFAULT_PARTITION_NAME, escape_path_name, get_partition_value_string,
    };
    use sail_common_datafusion::catalog::{resolve_column_index, resolve_storage_column_index};
    use sail_common_datafusion::datasource::is_lakehouse_format;
    use sail_data_source::listing::partition_write::binary_partition_string;
    use sail_data_source::listing::{
        cast_catalog_partition_value, cast_interval_partition_value, format_partition_scalar_value,
    };

    let registry = op.context.extension::<DataSourceRegistry>()?;
    let path_format = match table_parts {
        [format, path] => {
            let normalized = format.to_ascii_lowercase();
            registry.get_lake_source(&normalized).ok().map(|_| {
                let is_explicit_path = path.contains(['/', '\\'])
                    || url::Url::parse(path).is_ok_and(|u| !u.cannot_be_a_base());
                (normalized, is_explicit_path)
            })
        }
        _ => None,
    };
    if let Some((ref fmt, true)) = path_format {
        return if lake_write_capabilities(&op.context, fmt).partition_writes {
            Ok(CatalogShowPartitionsOutcome::DeltaQuery {
                effective_table: table_parts.to_vec(),
                fallback_catalog_error: None,
            })
        } else {
            Err(PlanServiceError::Unsupported(format!(
                "SHOW PARTITIONS is not supported for {fmt} tables"
            )))
        };
    }

    let manager = op.context.extension::<CatalogManager>()?;
    if let Some(view) = manager
        .find_ddl_temporary_view(table_parts, op.config.case_sensitive)
        .await?
    {
        return Err(PlanServiceError::InvalidInput(format!(
            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'SHOW PARTITIONS' expects a table but `{}` is a view.",
            view.name
        )));
    }
    let status = match manager.get_table_or_view(table_parts).await {
        Ok(status) => status,
        Err(
            err @ (CatalogError::NotFound(_, _)
            | CatalogError::InvalidNamespace(_)
            | CatalogError::NotSupported(_)),
        ) => {
            return match path_format {
                Some((ref fmt, _))
                    if lake_write_capabilities(&op.context, fmt).partition_writes =>
                {
                    Ok(CatalogShowPartitionsOutcome::DeltaQuery {
                        effective_table: table_parts.to_vec(),
                        fallback_catalog_error: None,
                    })
                }
                Some((fmt, _)) => Err(PlanServiceError::Unsupported(format!(
                    "SHOW PARTITIONS is not supported for {fmt} tables"
                ))),
                None => Err(err.into()),
            };
        }
        Err(err)
            if path_format.as_ref().is_some_and(|(fmt, _)| {
                lake_write_capabilities(&op.context, fmt).partition_writes
            }) =>
        {
            return Ok(CatalogShowPartitionsOutcome::DeltaQuery {
                effective_table: table_parts.to_vec(),
                fallback_catalog_error: Some(err),
            });
        }
        Err(err) => return Err(err.into()),
    };
    let TableKind::Table {
        format,
        columns,
        partition_by,
        ..
    } = status.kind
    else {
        return Err(PlanServiceError::InvalidInput(format!(
            "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'SHOW PARTITIONS' expects a table but `{}` is a view.",
            status.name
        )));
    };
    let fmt = format.to_ascii_lowercase();
    if lake_write_capabilities(&op.context, &fmt).partition_writes {
        let qualified = manager
            .resolve_fully_qualified_object_name(table_parts)
            .unwrap_or_else(|_| table_parts.to_vec());
        return Ok(CatalogShowPartitionsOutcome::DeltaQuery {
            effective_table: qualified,
            fallback_catalog_error: None,
        });
    }
    if is_lakehouse_format(&fmt) {
        return Err(PlanServiceError::Unsupported(format!(
            "SHOW PARTITIONS is not supported for {fmt} tables"
        )));
    }

    let display_name = table_parts.join(".");
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[INVALID_PARTITION_OPERATION.PARTITION_SCHEMA_IS_EMPTY] SHOW PARTITIONS is not allowed on a table that is not partitioned: {display_name}"
        )));
    }

    let partition_columns = partition_by
        .iter()
        .map(|key| {
            resolve_storage_column_index(
                columns.iter().map(|c| c.name.as_str()),
                &key.column,
                false,
            )
            .map(|index| columns[index].field())
            .ok_or_else(|| {
                PlanServiceError::InvalidInput(format!(
                    "partition column `{}` missing from table schema",
                    key.column
                ))
            })
        })
        .collect::<PlanServiceResult<Vec<_>>>()?;

    let mut filter_values: Vec<Option<String>> = vec![None; partition_columns.len()];
    for (requested, val_opt) in partition {
        let Some(index) = resolve_column_index(
            partition_columns.iter().map(|c| c.name().as_str()),
            requested,
            op.config.case_sensitive,
        )
        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
        else {
            return Err(PlanServiceError::InvalidInput(format!(
                "[PARTITIONS_NOT_FOUND] Non-partitioning column `{requested}` is specified for SHOW PARTITIONS on table `{display_name}`"
            )));
        };
        let field = &partition_columns[index];
        let canonical_col = field.name();
        if filter_values[index].is_some() {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DUPLICATE_KEY] Duplicate partition column `{canonical_col}`"
            )));
        }
        let Some(val_expr_id) = val_opt else {
            return Err(PlanServiceError::InvalidInput(format!(
                "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{canonical_col}`"
            )));
        };
        let scalar = match evaluate_constant_expression(
            source_graph,
            *val_expr_id,
            op.kernels.as_ref(),
            &op.registry,
        ) {
            ConstantEvalOutcome::Value(s) => s,
            ConstantEvalOutcome::NotFoldable => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "SHOW PARTITIONS requires a foldable constant value for partition column `{canonical_col}`"
                )));
            }
            ConstantEvalOutcome::Error(err) => return Err(err),
        };
        let normalized = if scalar.is_null() {
            DEFAULT_PARTITION_NAME.to_string()
        } else {
            let text = match &scalar {
                datafusion_common::ScalarValue::Binary(Some(bytes))
                | datafusion_common::ScalarValue::LargeBinary(Some(bytes))
                | datafusion_common::ScalarValue::BinaryView(Some(bytes)) => {
                    binary_partition_string(bytes).into_owned()
                }
                v if let Some(Some(s)) = v.try_as_str() => s.to_string(),
                other => other.to_string(),
            };
            if text == DEFAULT_PARTITION_NAME {
                text
            } else if op.config.legacy_char_varchar_as_string
                || op.config.legacy_skip_type_validation_on_alter_partition
                || field.data_type().is_string()
                || field.data_type().is_binary()
            {
                let mut text = text;
                if field.data_type().is_string()
                    && !op.config.legacy_char_varchar_as_string
                    && let Some(raw) = field.metadata().get(CHAR_VARCHAR_TYPE_STRING)
                {
                    let Some((length, pad)) =
                        sail_sql_analyzer::parser::parse_char_varchar_type(raw)
                    else {
                        return Err(PlanServiceError::InvalidInput(format!(
                            "Invalid Hive partition type {raw} for column {}",
                            field.name()
                        )));
                    };
                    let count = text.chars().count();
                    if count > length {
                        let end = text
                            .char_indices()
                            .nth(length)
                            .map_or(text.len(), |(i, _)| i);
                        if !text[end..].bytes().all(|b| b == b' ') {
                            return Err(PlanServiceError::InvalidInput(format!(
                                "[EXCEED_LIMIT_LENGTH] Exceeds char/varchar type length limitation: {length}"
                            )));
                        }
                        text.truncate(end);
                    } else if pad {
                        text.extend(std::iter::repeat_n(' ', length - count));
                    }
                }
                if text.is_empty() {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[INVALID_PARTITION_SPEC] Partition column {} cannot have an empty string value",
                        field.name()
                    )));
                }
                text
            } else {
                let zone = &op.config.session_timezone;
                let strict = op.config.store_assignment_policy
                    != crate::config::StoreAssignmentPolicy::Legacy;
                let cast = match field.data_type() {
                    DataType::Interval(_) | DataType::Duration(_) => {
                        cast_interval_partition_value(&text, field)
                    }
                    ty => cast_catalog_partition_value(text, ty, strict, zone),
                }
                .map_err(|e| PlanServiceError::InvalidInput(format!("[CAST_INVALID_INPUT] {e}")))?;
                if cast.is_null() {
                    DEFAULT_PARTITION_NAME.to_string()
                } else {
                    format_partition_scalar_value(field, &cast, Some(zone), op.config.ansi_mode)
                        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
                }
            }
        };
        filter_values[index] = Some(normalized);
    }

    let Some(partitions) = manager
        .list_file_partition_values(table_parts, &partition_columns, &filter_values)
        .await?
    else {
        return Err(PlanServiceError::Unsupported(
            "SHOW PARTITIONS requires a Delta table or a catalog that tracks file partitions"
                .to_string(),
        ));
    };

    let mut rows = Vec::with_capacity(partitions.len());
    for values in partitions {
        if values.len() != partition_columns.len() {
            return Err(PlanServiceError::InvalidInput(
                "catalog partition value count does not match its columns".to_string(),
            ));
        }
        if !filter_values
            .iter()
            .zip(&values)
            .all(|(expected, actual)| expected.as_ref().is_none_or(|v| v == actual))
        {
            continue;
        }
        let formatted = partition_columns
            .iter()
            .zip(&values)
            .map(|(col, val)| {
                format!(
                    "{}={}",
                    escape_path_name(col.name()),
                    get_partition_value_string(Some(val.as_str()))
                )
            })
            .collect::<Vec<_>>()
            .join("/");
        rows.push(formatted);
    }
    rows.sort_unstable_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
    Ok(CatalogShowPartitionsOutcome::Rows(rows))
}

async fn validate_show_partitions_target(
    context: &SessionContext,
    config: &ServicePlanConfig,
    table_parts: &[String],
    partition_cols: &[(String, bool)],
    fallback_catalog_error: Option<sail_catalog::error::CatalogError>,
) -> PlanServiceResult<(Vec<String>, Arc<Schema>)> {
    let is_path_table = matches!(
        table_parts,
        [fmt, path]
            if lake_write_capabilities(context, fmt).partition_writes
                && (fallback_catalog_error.is_some()
                    || path.contains(['/', '\\'])
                    || url::Url::parse(path).is_ok_and(|u| !u.cannot_be_a_base()))
    );
    let (format, partition_by, table_schema) = if is_path_table {
        let fmt = table_parts[0].to_ascii_lowercase();
        let path = table_parts[1].clone();
        let registry = context.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source(&fmt)?;
        let metadata = match lake_source
            .infer_metadata(
                &context.state(),
                SourceInfo {
                    paths: vec![path],
                    lakehouse_table: None,
                    schema: None,
                    constraints: Default::default(),
                    partition_by: Vec::new(),
                    bucket_by: None,
                    sort_order: Vec::new(),
                    options: Vec::new(),
                    read_case_sensitive: config.case_sensitive,
                    snapshot_pins: None,
                },
            )
            .await
        {
            Ok(metadata) => metadata,
            Err(err) => {
                if let Some(catalog_err) = fallback_catalog_error {
                    let msg = err.to_string();
                    if msg.contains("PATH_NOT_FOUND")
                        || msg.contains("Path does not exist")
                        || msg.contains("DELTA_TABLE_NOT_FOUND")
                        || msg.contains("doesn't exist")
                        || msg.contains("is not a Delta table")
                        || msg.contains("Not a Delta table")
                        || msg.contains("no log files")
                        || msg.contains("No such file or directory")
                        || msg.contains("Not found")
                    {
                        return Err(catalog_err.into());
                    }
                }
                return Err(err.into());
            }
        };
        let parts: Vec<String> = metadata
            .partition_by
            .unwrap_or_default()
            .into_iter()
            .map(|p| p.column)
            .collect();
        (fmt, parts, metadata.schema)
    } else {
        let manager = context.extension::<CatalogManager>()?;
        let status = manager.get_table_or_view(table_parts).await?;
        match status.kind {
            TableKind::Table {
                format,
                columns,
                location,
                partition_by,
                properties,
                ..
            } => {
                let fmt = format.to_ascii_lowercase();
                let mut parts: Vec<String> = partition_by.into_iter().map(|p| p.column).collect();
                let mut schema = Arc::new(Schema::new(
                    columns.iter().map(|c| c.field()).collect::<Vec<_>>(),
                ));
                if lake_write_capabilities(context, &fmt).partition_writes
                    && let Some(loc) = location
                {
                    let lakehouse_table =
                        resolve_write_lakehouse_table(context, manager.as_ref(), table_parts)
                            .await?;
                    if let Some((inferred_cols, inferred_parts, _)) =
                        infer_lake_path_metadata_with_ctx(
                            context,
                            &context.state(),
                            config,
                            &fmt,
                            &loc,
                            lakehouse_table,
                            &properties,
                        )
                        .await
                    {
                        parts = inferred_parts.into_iter().map(|p| p.column).collect();
                        if !inferred_cols.is_empty() {
                            schema = Arc::new(Schema::new(
                                inferred_cols.iter().map(|c| c.field()).collect::<Vec<_>>(),
                            ));
                        }
                    }
                }
                (fmt, parts, schema)
            }
            _ => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'SHOW PARTITIONS' expects a table but `{}` is a view.",
                    status.name
                )));
            }
        }
    };
    if !lake_write_capabilities(context, &format).partition_writes {
        return Err(PlanServiceError::Unsupported(
            "SHOW PARTITIONS requires a Delta table".to_string(),
        ));
    }
    if partition_by.is_empty() {
        return Err(PlanServiceError::InvalidInput(format!(
            "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_TABLE] SHOW PARTITIONS is not allowed on a table that is not partitioned: {}",
            table_parts.join(".")
        )));
    }
    let mut seen = HashSet::new();
    for (col_name, has_value) in partition_cols {
        let Some(matched_part) = partition_by
            .iter()
            .find(|p| p.as_str() == col_name.as_str())
        else {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN] Non-partitioning column(s) [{col_name}] are specified for SHOW PARTITIONS"
            )));
        };
        if !seen.insert(matched_part.clone()) {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DUPLICATE_KEY] Duplicate partition column `{col_name}`"
            )));
        }
        if !has_value {
            return Err(PlanServiceError::InvalidInput(format!(
                "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{col_name}`"
            )));
        }
    }
    let proj_fields: Vec<Arc<Field>> = partition_by
        .iter()
        .map(|col| {
            table_schema
                .fields()
                .iter()
                .find(|f| {
                    if config.case_sensitive {
                        f.name() == col
                    } else {
                        f.name().eq_ignore_ascii_case(col)
                    }
                })
                .cloned()
                .unwrap_or_else(|| Arc::new(Field::new(col.clone(), DataType::Utf8, true)))
        })
        .collect();
    Ok((partition_by, Arc::new(Schema::new(proj_fields))))
}

async fn build_show_partitions_query_graph(
    op: &PlanningOperation,
    source_graph: &PlanGraph,
    table_parts: &[String],
    partition: &[(String, Option<ExpressionId>)],
    fallback_catalog_error: Option<sail_catalog::error::CatalogError>,
) -> PlanServiceResult<PlanGraph> {
    let part_cols: Vec<(String, bool)> = partition
        .iter()
        .map(|(c, v)| (c.clone(), v.is_some()))
        .collect();
    let (partition_by, part_schema) = validate_show_partitions_target(
        &op.context,
        &op.config,
        table_parts,
        &part_cols,
        fallback_catalog_error,
    )
    .await?;

    let mut q = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let scan_site = q.allocate_site_id().map_err(PlanBackendError::from)?;
    let name_syms = table_parts
        .iter()
        .map(|p| q.intern_symbol(p))
        .collect::<Result<Vec<_>, _>>()
        .map_err(PlanBackendError::from)?;
    let mut current_relation = q
        .add_relation_detached(Relation::new(
            RelationKind::Scan(Scan {
                site: scan_site,
                source: Deferred::Pending(SourceSyntax::NamedTable {
                    name: name_syms,
                    options: Vec::new(),
                }),
                snapshot: Deferred::Pending(SnapshotSelector::Latest),
                read: Deferred::pending(),
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;

    let mut combined_pred: Option<ExpressionId> = None;
    for (col_name, val_opt) in partition {
        let Some((part_idx, matched_part)) = partition_by
            .iter()
            .enumerate()
            .find(|(_, p)| p.as_str() == col_name.as_str())
        else {
            return Err(PlanServiceError::InvalidInput(format!(
                "[DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN] Non-partitioning column(s) [{col_name}] are specified for SHOW PARTITIONS"
            )));
        };
        let field = part_schema.field(part_idx);
        let val_expr_id = val_opt.ok_or_else(|| {
            PlanServiceError::InvalidInput(format!(
                "[INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE] SHOW PARTITIONS requires a value for partition column `{col_name}`"
            ))
        })?;
        let scalar = match evaluate_constant_expression(
            source_graph,
            val_expr_id,
            op.kernels.as_ref(),
            &op.registry,
        ) {
            ConstantEvalOutcome::Value(s) => s,
            ConstantEvalOutcome::NotFoldable => {
                return Err(PlanServiceError::InvalidInput(format!(
                    "SHOW PARTITIONS requires a foldable constant value for partition column `{col_name}`"
                )));
            }
            ConstantEvalOutcome::Error(err) => return Err(err),
        };
        let col_sym = q
            .intern_symbol(matched_part)
            .map_err(PlanBackendError::from)?;
        let col_expr = q
            .add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: col_sym,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                })),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;

        let eq_expr = if scalar.is_null() {
            q.add_expression(Expression::new(
                ExpressionKind::Unary {
                    operator: sail_plan_core::graph::UnaryOperator::IsNull,
                    expression: col_expr,
                },
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?
        } else {
            use sail_common::utils::hive_partition::DEFAULT_PARTITION_NAME;
            use sail_data_source::listing::cast_catalog_partition_value;
            use sail_data_source::listing::partition_write::binary_partition_string;

            let text = match &scalar {
                datafusion_common::ScalarValue::Binary(Some(bytes))
                | datafusion_common::ScalarValue::LargeBinary(Some(bytes))
                | datafusion_common::ScalarValue::BinaryView(Some(bytes)) => {
                    binary_partition_string(bytes).into_owned()
                }
                v if let Some(Some(s)) = v.try_as_str() => s.to_string(),
                other => other.to_string(),
            };
            let ansi = op.config.ansi_mode;
            let ty = field.data_type();
            let comparison_type = match ty {
                ty if ansi && ty.is_signed_integer() => &DataType::Int64,
                ty if ansi && (ty.is_floating() || ty.is_decimal()) => &DataType::Float64,
                DataType::Decimal32(_, scale)
                | DataType::Decimal64(_, scale)
                | DataType::Decimal128(_, scale)
                | DataType::Decimal256(_, scale)
                    if *scale > 0 =>
                {
                    &DataType::Float64
                }
                ty => ty,
            };
            let left_expr = if comparison_type != ty {
                let portable_ty = match comparison_type {
                    DataType::Int64 => sail_plan_core::graph::DataType::Int64,
                    _ => sail_plan_core::graph::DataType::Float64,
                };
                let target_type = q
                    .add_data_type(portable_ty)
                    .map_err(PlanBackendError::from)?;
                q.add_expression(Expression::new(
                    ExpressionKind::Cast(sail_plan_core::graph::CastExpression {
                        expression: col_expr,
                        target_type,
                        naming: sail_plan_core::graph::CastNaming::Cast,
                        is_try: false,
                    }),
                    Origin::none(),
                ))
                .map_err(PlanBackendError::from)?
            } else {
                col_expr
            };
            let literal_scalar = if comparison_type.is_string() {
                datafusion_common::ScalarValue::Utf8(Some(text))
                    .cast_to(comparison_type)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
            } else if matches!(
                comparison_type,
                DataType::Binary | DataType::BinaryView | DataType::LargeBinary
            ) {
                datafusion_common::ScalarValue::Binary(Some(text.into_bytes()))
                    .cast_to(comparison_type)
                    .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?
            } else if text == DEFAULT_PARTITION_NAME && ansi {
                return Err(PlanServiceError::InvalidInput(format!(
                    "[CAST_INVALID_INPUT] Cannot cast '{text}' to {comparison_type}"
                )));
            } else {
                cast_catalog_partition_value(
                    text,
                    comparison_type,
                    ansi,
                    &op.config.session_timezone,
                )
                .map_err(|e| PlanServiceError::InvalidInput(format!("[CAST_INVALID_INPUT] {e}")))?
            };
            let lit_expr = scalar_value_to_expression(&mut q, &literal_scalar)?;
            q.add_expression(Expression::new(
                ExpressionKind::Binary {
                    operator: BinaryOperator::IsNotDistinctFrom,
                    left: left_expr,
                    right: lit_expr,
                },
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?
        };
        combined_pred = match combined_pred {
            None => Some(eq_expr),
            Some(prev) => Some(
                q.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::And,
                        left: prev,
                        right: eq_expr,
                    },
                    Origin::none(),
                ))
                .map_err(PlanBackendError::from)?,
            ),
        };
    }
    if let Some(predicate) = combined_pred {
        current_relation = q
            .add_relation_detached(Relation::new(
                RelationKind::Filter(Filter {
                    input: current_relation,
                    predicate,
                }),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
    }

    let mut proj_items = Vec::with_capacity(partition_by.len());
    for col in &partition_by {
        let sym = q.intern_symbol(col).map_err(PlanBackendError::from)?;
        let col_expr = q
            .add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: sym,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: None,
                })),
                Origin::none(),
            ))
            .map_err(PlanBackendError::from)?;
        proj_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: None,
            metadata: None,
        });
    }
    current_relation = q
        .add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: current_relation,
                items: proj_items,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    current_relation = q
        .add_relation_detached(Relation::new(
            RelationKind::Distinct(Distinct {
                input: current_relation,
                on_expressions: None,
            }),
            Origin::none(),
        ))
        .map_err(PlanBackendError::from)?;
    q.set_relation_root(current_relation)
        .map_err(PlanBackendError::from)?;
    Ok(q)
}

struct PassThroughInputBuilder;

#[async_trait]
impl PinnedPlanBuilder for PassThroughInputBuilder {
    async fn build(
        &self,
        mut inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        if inputs.is_empty() {
            return Err(PlanBackendError::MissingArgument(
                "SHOW PARTITIONS missing planned input relation".to_string(),
            ));
        }
        Ok(inputs.remove(0))
    }
}

struct ShowTablePropertiesBuilder {
    context: SessionContext,
    table: Vec<String>,
    property: Option<String>,
    case_sensitive: bool,
    property_redaction: PropertyRedaction,
    schema: Arc<Schema>,
}

#[async_trait]
impl PinnedPlanBuilder for ShowTablePropertiesBuilder {
    fn requires_driver_handle(&self) -> bool {
        true
    }

    async fn build(
        &self,
        _inputs: Vec<Arc<dyn ExecutionPlan>>,
        _state: &SessionState,
    ) -> PlanBackendResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(ShowTablePropertiesExec::new(
            self.context.clone(),
            self.table.clone(),
            self.property.clone(),
            self.case_sensitive,
            self.property_redaction.clone(),
            Arc::clone(&self.schema),
        )))
    }
}

#[derive(Educe)]
#[educe(Debug)]
struct ShowTablePropertiesExec {
    #[educe(Debug(ignore))]
    context: SessionContext,
    table: Vec<String>,
    property: Option<String>,
    case_sensitive: bool,
    property_redaction: PropertyRedaction,
    schema: Arc<Schema>,
    plan_properties: Arc<PlanProperties>,
}

impl ShowTablePropertiesExec {
    fn new(
        context: SessionContext,
        table: Vec<String>,
        property: Option<String>,
        case_sensitive: bool,
        property_redaction: PropertyRedaction,
        schema: Arc<Schema>,
    ) -> Self {
        let plan_properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            context,
            table,
            property,
            case_sensitive,
            property_redaction,
            schema,
            plan_properties,
        }
    }
}

impl DisplayAs for ShowTablePropertiesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ShowTablePropertiesExec: {}", self.table.join("."))
    }
}

impl ExecutionPlan for ShowTablePropertiesExec {
    fn name(&self) -> &str {
        "ShowTablePropertiesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        _partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let session_ctx = self.context.clone();
        let table = self.table.clone();
        let property = self.property.clone();
        let case_sensitive = self.case_sensitive;
        let property_redaction = self.property_redaction.clone();
        let schema = Arc::clone(&self.schema);
        let stream_schema = Arc::clone(&schema);
        let stream = futures::stream::once(async move {
            let registry = session_ctx.extension::<DataSourceRegistry>()?;
            let path_table = match table.as_slice() {
                [fmt, path]
                    if registry.get_lake_source(&fmt.to_ascii_lowercase()).is_ok()
                        && (Path::new(path).is_absolute() || path.contains("://")) =>
                {
                    Some((fmt.to_ascii_lowercase(), path.clone()))
                }
                _ => None,
            };
            let (raw_props, temporary) = if let Some((fmt, path)) = path_table {
                let props = registry
                    .get_lake_source(&fmt)?
                    .table_properties(
                        &session_ctx.state(),
                        SourceInfo {
                            paths: vec![path],
                            lakehouse_table: None,
                            schema: None,
                            constraints: Default::default(),
                            partition_by: Vec::new(),
                            bucket_by: None,
                            sort_order: Vec::new(),
                            options: Vec::new(),
                            read_case_sensitive: case_sensitive,
                            snapshot_pins: None,
                        },
                    )
                    .await?;
                (props, false)
            } else {
                let manager = context.extension::<CatalogManager>()?;
                let status = manager
                    .get_table_or_view(&table)
                    .await
                    .map_err(|e| exec_datafusion_err!("{e}"))?;
                let is_temp = status.kind.is_temporary();
                let props = match &status.kind {
                    TableKind::Table {
                        format,
                        location: Some(loc),
                        properties,
                        ..
                    } if registry
                        .get_lake_source(&format.to_ascii_lowercase())
                        .is_ok() =>
                    {
                        let fmt = format.to_ascii_lowercase();
                        let lakehouse_table =
                            resolve_write_lakehouse_table(&session_ctx, manager.as_ref(), &table)
                                .await
                                .map_err(|e| DataFusionError::External(Box::new(e)))?;
                        registry
                            .get_lake_source(&fmt)?
                            .table_properties(
                                &session_ctx.state(),
                                SourceInfo {
                                    paths: vec![loc.clone()],
                                    lakehouse_table,
                                    schema: None,
                                    constraints: Default::default(),
                                    partition_by: Vec::new(),
                                    bucket_by: None,
                                    sort_order: Vec::new(),
                                    options: vec![OptionLayer::TablePropertyList {
                                        items: properties.clone(),
                                    }],
                                    read_case_sensitive: case_sensitive,
                                    snapshot_pins: None,
                                },
                            )
                            .await?
                    }
                    kind => kind.properties().to_vec(),
                };
                (props, is_temp)
            };
            let mut props: BTreeMap<String, String> = raw_props
                .into_iter()
                .filter(|(k, _)| is_user_table_property(k))
                .collect();
            let redactor = property_redaction
                .compile()
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            for (key, value) in &mut props {
                *value = redactor
                    .value(key, value)
                    .map_err(|e| exec_datafusion_err!("{e}"))?
                    .to_owned();
            }
            let rows: Vec<(String, String)> = if temporary {
                Vec::new()
            } else if let Some(key) = property {
                let value = props.remove(&key).unwrap_or_else(|| {
                    format!("Table {} does not have property: {key}", table.join("."))
                });
                vec![(key, value)]
            } else {
                props.into_iter().collect()
            };
            let keys: Vec<String> = rows.iter().map(|(k, _)| k.clone()).collect();
            let vals: Vec<String> = rows.iter().map(|(_, v)| v.clone()).collect();
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(keys)),
                    Arc::new(StringArray::from(vals)),
                ],
            )?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            stream,
        )))
    }
}

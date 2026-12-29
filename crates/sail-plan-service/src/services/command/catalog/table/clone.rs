// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion_common::ScalarValue;
use sail_catalog::command::{CatalogCommand as HostCatalogCommand, CloneTarget};
use sail_catalog::manager::CatalogManager;
use sail_common::table::CreateTableMode;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_plan_analyzer::analysis::{ExternalCommandAnalysis, ExternalSchemaDescription};
use sail_plan_core::graph::{CloneTable, CommandEffects, PlanGraph, TableTemporal};
use sail_plan_engine::runtime::CommandPrepareResponse;

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;
use crate::services::command::catalog::catalog_builder;
use crate::services::command::catalog::table::create::{
    convert_create_table_mode, resolve_default_table_location,
};
use crate::services::command::{
    cmd_options, make_schema_desc, name_parts, noop_prepare_response, sym_opt,
};

pub(crate) fn resolve(
    op: &PlanningOperation,
    graph: &PlanGraph,
    cmd: &CloneTable,
) -> PlanServiceResult<ExternalSchemaDescription> {
    let def = &cmd.definition;
    if !def.columns.is_empty()
        || def.comment.is_some()
        || def.file_format.is_some()
        || !def.partition_by.is_empty()
        || !def.sort_by.is_empty()
        || def.bucket_by.is_some()
        || def.cluster_by.is_some()
        || !def.options.is_empty()
    {
        return Err(PlanServiceError::Unsupported(
            "SHALLOW CLONE supports only LOCATION and TBLPROPERTIES; schema and layout are inherited from the source"
                .to_string(),
        ));
    }
    let props = cmd_options(graph, &def.properties)?;
    let mut seen_keys = std::collections::HashSet::new();
    for (key, _) in &props {
        if !seen_keys.insert(key.as_str()) {
            let escaped = key.replace('`', "``").replace('.', "`.`");
            return Err(PlanServiceError::InvalidInput(format!(
                "[DUPLICATE_KEY] Found duplicate keys `{escaped}`."
            )));
        }
    }
    let schema = HostCatalogCommand::CloneTable {
        target: CloneTarget::Path(String::new()),
        source: Vec::new(),
        version_as_of: None,
        timestamp_as_of: None,
        properties: Vec::new(),
        location: None,
        mode: CreateTableMode::Create,
        is_external: false,
    }
    .schema(&op.context)?;
    make_schema_desc(&schema, None, CommandEffects::catalog_and_data(), true)
}

pub(crate) fn analyze(
    op: &PlanningOperation,
    graph: &PlanGraph,
    cmd: &CloneTable,
) -> PlanServiceResult<ExternalCommandAnalysis> {
    let _ = resolve_clone_temporal_target(op, graph, cmd.temporal.as_ref())?;
    Ok(ExternalCommandAnalysis::done())
}

pub(crate) async fn prepare(
    op: &mut PlanningOperation,
    graph: &PlanGraph,
    site: u32,
    scope_id: u32,
    cmd: &CloneTable,
) -> PlanServiceResult<CommandPrepareResponse> {
    let table_parts = name_parts(graph, &cmd.table)?;
    let source_parts = name_parts(graph, &cmd.source)?;
    let location = sym_opt(graph, cmd.definition.location)?;
    let properties = cmd_options(graph, &cmd.definition.properties)?;
    let mode = convert_create_table_mode(cmd.mode);
    let (version_as_of, timestamp_as_of) =
        resolve_clone_temporal_target(op, graph, cmd.temporal.as_ref())?;
    let manager = op.context.extension::<CatalogManager>()?;
    let target = if let Some(delta_path) = manager.delta_table_path(&table_parts).await? {
        CloneTarget::Path(delta_path.to_string())
    } else {
        let default_location = match &location {
            Some(loc) => loc.clone(),
            None => resolve_default_table_location(&op.context, &op.config, &table_parts).await?,
        };
        CloneTarget::Table {
            name: table_parts,
            default_location,
        }
    };
    let (_, _, builder) = catalog_builder(
        &op.context,
        HostCatalogCommand::CloneTable {
            target,
            source: source_parts,
            version_as_of,
            timestamp_as_of,
            properties,
            location,
            mode,
            is_external: cmd.definition.external,
        },
        CommandEffects::catalog_and_data(),
    )?;
    op.registry.register_site_builder(scope_id, site, builder);
    Ok(noop_prepare_response())
}

fn resolve_clone_temporal_target(
    op: &PlanningOperation,
    graph: &PlanGraph,
    temporal: Option<&TableTemporal>,
) -> PlanServiceResult<(Option<i64>, Option<String>)> {
    let Some(temporal) = temporal else {
        return Ok((None, None));
    };
    match temporal {
        TableTemporal::Version { value } => {
            let scalar = match crate::services::function::evaluate_constant_expression(
                graph,
                *value,
                op.kernels.as_ref(),
                &op.registry,
            ) {
                crate::services::function::ConstantEvalOutcome::Value(s) => s,
                crate::services::function::ConstantEvalOutcome::NotFoldable => {
                    return Err(PlanServiceError::InvalidInput(
                        "Invalid time travel spec: version must be a foldable constant".to_string(),
                    ));
                }
                crate::services::function::ConstantEvalOutcome::Error(err) => return Err(err),
            };
            let version = match scalar {
                ScalarValue::Int8(Some(n)) => i64::from(n),
                ScalarValue::Int16(Some(n)) => i64::from(n),
                ScalarValue::Int32(Some(n)) => i64::from(n),
                ScalarValue::Int64(Some(n)) => n,
                ScalarValue::UInt8(Some(n)) => i64::from(n),
                ScalarValue::UInt16(Some(n)) => i64::from(n),
                ScalarValue::UInt32(Some(n)) => i64::from(n),
                ScalarValue::UInt64(Some(n)) => i64::try_from(n).map_err(|_| {
                    PlanServiceError::InvalidInput(
                        "Invalid time travel spec: version is out of range".to_string(),
                    )
                })?,
                other => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "Invalid time travel spec: version must be an integer, got {other:?}"
                    )));
                }
            };
            Ok((Some(version), None))
        }
        TableTemporal::Timestamp { value } => {
            // Use Spark LTZ try_cast for DST gaps and overlaps even when the default is NTZ.
            let tz: Arc<str> = Arc::from(op.config.session_timezone.as_str());
            let target_field = arrow_schema::Field::new(
                "ts",
                arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(tz)),
                true,
            );
            let scalar = match crate::services::function::evaluate_constant_expression_with_cast(
                graph,
                *value,
                crate::services::function::ConstantCastOptions {
                    target_field: &target_field,
                    is_try: true,
                    ansi_mode: op.config.ansi_mode,
                    session_timezone: &op.config.session_timezone,
                },
                op.kernels.as_ref(),
                &op.registry,
            ) {
                crate::services::function::ConstantEvalOutcome::Value(s) => s,
                crate::services::function::ConstantEvalOutcome::NotFoldable => {
                    return Err(PlanServiceError::InvalidInput(
                        "[DELTA_TIMESTAMP_INVALID] Timestamp expression must be a foldable constant."
                            .to_string(),
                    ));
                }
                crate::services::function::ConstantEvalOutcome::Error(err) => {
                    return Err(PlanServiceError::InvalidInput(err.to_string()));
                }
            };
            if scalar.is_null() {
                return Err(PlanServiceError::InvalidInput(
                    "[DELTA_TIMESTAMP_INVALID] The provided timestamp cannot be converted to a valid timestamp."
                        .to_string(),
                ));
            }
            let ts_str = match scalar {
                ScalarValue::TimestampMicrosecond(Some(micros), _) => {
                    let dt = chrono::DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                        PlanServiceError::InvalidInput(
                            "[DELTA_TIMESTAMP_INVALID] Timestamp is out of range.".to_string(),
                        )
                    })?;
                    dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
                }
                other => {
                    return Err(PlanServiceError::InvalidInput(format!(
                        "[DELTA_TIMESTAMP_INVALID] Timestamp expression evaluated to {other:?}"
                    )));
                }
            };
            Ok((None, Some(ts_str)))
        }
    }
}

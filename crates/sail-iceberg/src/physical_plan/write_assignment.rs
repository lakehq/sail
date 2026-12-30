// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::catalog::Session;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion_common::{Result, ToDFSchema, plan_err};
use datafusion_expr::Expr;
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::schema_evolution::{StructFieldIndex, StructFieldMatching};
use sail_common_datafusion::session::config::SessionConfigService;
use sail_common_datafusion::session::time_zone::session_time_zone;
use sail_common_datafusion::uuid::contains_uuid;
use sail_common_datafusion::variant::is_variant_storage_field;
use sail_logical_plan::row_level::{StructFieldAlignment, align_row_level_value};
use sail_logical_plan::store_assignment::{
    ansi_store_assignment_compatible, strict_store_assignment_compatible,
};

use crate::datasource::type_converter::ICEBERG_FIELD_WRITE_DEFAULT;
use crate::schema_evolution::SchemaEvolver;

/// Only align Spark-compatible inputs. Keep unknown fields and incompatible types
/// intact so schema validation can reject them without silently dropping data.
fn can_assign(
    source: &DataType,
    target: &DataType,
    policy: &str,
    matching: StructFieldMatching,
) -> Result<bool> {
    use DataType::*;

    match (source, target) {
        (Struct(input), Struct(output)) => {
            let children = StructFieldIndex::new(input, matching);
            for field in output {
                let Some((_, child)) = children.find_matching_field(field)? else {
                    if field.metadata().contains_key(ICEBERG_FIELD_WRITE_DEFAULT) {
                        // The writer supplies nested defaults during schema alignment.
                        return Ok(false);
                    }
                    return plan_err!(
                        "Missing field '{}' in Iceberg struct assignment",
                        field.name()
                    );
                };
                if !can_assign(child.data_type(), field.data_type(), policy, matching)? {
                    return Ok(false);
                }
            }
            Ok(input.len() == output.len())
        }
        (List(input) | LargeList(input), List(output) | LargeList(output))
        | (Map(input, _), Map(output, _)) => {
            can_assign(input.data_type(), output.data_type(), policy, matching)
        }
        // LEGACY does not allow assignment casts in a V2 write. Storage labels,
        // nested nullability and metadata do not affect the Spark value type.
        _ if policy.eq_ignore_ascii_case("LEGACY") => {
            if source == target
                || (source.is_binary() && target.is_binary())
                || (source.is_string() && target.is_string())
                || matches!(
                    (source, target),
                    (Timestamp(_, Some(_)), Timestamp(_, Some(_)))
                )
            {
                Ok(true)
            } else {
                plan_err!("LEGACY store assignment policy is disallowed in Spark data source V2")
            }
        }
        (Null, _) => Ok(!policy.eq_ignore_ascii_case("STRICT")),
        _ if policy.eq_ignore_ascii_case("STRICT") => {
            Ok(strict_store_assignment_compatible(source, target))
        }
        _ => Ok(ansi_store_assignment_compatible(source, target)),
    }
}

pub(crate) fn align_path_input(
    ctx: &dyn Session,
    input: Arc<dyn ExecutionPlan>,
    table: &Schema,
    merge_schema: bool,
    accept_any_schema: bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let settings = ctx
        .config()
        .get_extension::<SessionConfigService>()
        .map(|service| {
            service.get_options(&[
                "spark.sql.storeAssignmentPolicy",
                "spark.sql.caseSensitive",
                "spark.sql.mapKeyDedupPolicy",
            ])
        })
        .transpose()?
        .unwrap_or_default();
    let policy = settings
        .first()
        .and_then(Option::as_deref)
        .unwrap_or("ANSI")
        .trim();
    let case_sensitive = settings
        .get(1)
        .and_then(Option::as_deref)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let last_value_wins = settings
        .get(2)
        .and_then(Option::as_deref)
        .is_some_and(|v| v.eq_ignore_ascii_case("LAST_WIN"));
    let matching = if case_sensitive {
        StructFieldMatching::Name
    } else {
        StructFieldMatching::CaseInsensitiveName
    };

    let schema = input.schema();
    let df_schema = schema.as_ref().clone().to_dfschema()?;
    let zone = session_time_zone(ctx.config_options()).unwrap_or("UTC");
    let targets = StructFieldIndex::new(table.fields(), matching);
    let mut assigned = HashSet::new();
    let mut changed = false;
    let expressions = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, source)| {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(source.name(), index));
            let Some((id, target)) = targets.find_matching_field(source)? else {
                return Ok((column, source.name().clone()));
            };
            if !assigned.insert(id) {
                return plan_err!(
                    "Multiple input columns match Iceberg field '{}'",
                    target.name()
                );
            }
            changed |= source.name() != target.name();
            let from = source.data_type();
            let to = target.data_type();
            // Preserve Iceberg additions and promotions on explicit schema evolution.
            // Spark maps both of its narrow integral types to Iceberg INT.
            let narrow_int =
                matches!(from, DataType::Int8 | DataType::Int16) && matches!(to, DataType::Int32);
            let evolving = merge_schema
                && (to.is_nested()
                    || SchemaEvolver::is_allowed_type_promotion(to, from)
                    || (accept_any_schema && !narrow_int));
            // Arrow ignores nested names when comparing data types. Iceberg checks
            // the names but allows UTC and zone-free timestamps to share storage.
            // Skip rebuilding required collections when only field metadata differs.
            let same_type =
                from.equals_datatype(to) && SchemaEvolver::nested_types_equivalent(to, from);
            let expr = if !same_type
                && !evolving
                && !contains_uuid(target)
                && !is_variant_storage_field(target)
                && can_assign(from, to, policy, matching)?
            {
                changed = true;
                let value = align_row_level_value(
                    Expr::Column(datafusion_common::Column::from_name(source.name())),
                    from,
                    // Cast expressions can be nullable. The writer checks required
                    // fields against actual values before it writes each batch.
                    nullable_query_field(target).data_type(),
                    case_sensitive,
                    StructFieldAlignment::StoreAssignment { last_value_wins },
                    zone,
                )?;
                ctx.create_physical_expr(value, &df_schema)?
            } else {
                column
            };
            Ok((expr, target.name().clone()))
        })
        .collect::<Result<Vec<_>>>()?;
    if !changed {
        return Ok(input);
    }
    Ok(Arc::new(ProjectionExec::try_new(expressions, input)?))
}

// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::Arc;

use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion_common::arrow::datatypes::{DataType, Field, FieldRef, Metadata};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result, ScalarValue, plan_err,
};
use datafusion_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion_expr::{
    Expr, ExprSchemable, HigherOrderUDF, LogicalPlan, LogicalPlanBuilder, ScalarUDF, TableSource,
    UserDefinedLogicalNodeCore, cast, col, lit, when,
};
use educe::Educe;
use sail_common_datafusion::catalog::LakehouseExecutionContext;
use sail_common_datafusion::column_features::ColumnFeatureKey;
use sail_common_datafusion::command::CommandOutput;
use sail_common_datafusion::datasource::{
    DeltaCheckConstraintExpr, MergeIntoOptions, OPERATION_COLUMN, OptionLayer, RowLevelCommand,
    RowLevelOperationType, RowLevelTarget, RowLevelWriteMode, UpdateAssignment, UpdateInfo,
};
use sail_common_datafusion::logical_expr::ExprWithSource;
use sail_common_datafusion::metadata::{
    cast_expr_to_field, cast_with_type_metadata, field_has_type_metadata,
    fields_have_same_logical_type, type_metadata,
};
use sail_common_datafusion::schema::nullable_query_field;
use sail_common_datafusion::schema_evolution::FIELD_DEFAULT_METADATA_KEY;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_function::scalar::array::array_transform::ArrayTransform;
use sail_function::scalar::map::transform_keys::TransformKeys;
use sail_function::scalar::map::transform_values::TransformValues;
use sail_function::scalar::r#struct::struct_from_fields::StructFromFields;

use crate::check_constraints::apply_delta_check_constraint_filter;

/// Reconfigure a row-level target scan without changing its schema or row filters.
pub fn map_target_table_source<T: TableSource>(
    plan: LogicalPlan,
    configure: impl Fn(&T) -> Arc<dyn TableSource>,
) -> Result<LogicalPlan> {
    plan.transform_up(|mut plan| {
        if let LogicalPlan::TableScan(scan) = &mut plan
            && let Some(source) = scan.source.downcast_ref::<T>()
        {
            scan.source = configure(source);
            return Ok(Transformed::yes(plan));
        }
        Ok(Transformed::no(plan))
    })
    .map(|result| result.data)
}

/// Format-selected auxiliary effects for a row-level expansion.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowLevelEffectRequirements {
    pub touched_files: bool,
    pub row_index_deletes: bool,
    pub change_data: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StructFieldAlignment {
    Exact,
    FillMissingWithNull,
    /// Replace an Iceberg value, aligning nested map keys to the stored schema.
    Evolve,
    /// UPDATE * can inherit omitted siblings from the existing target.
    PreserveTarget {
        target: Expr,
        nested_coercion: bool,
        expand_null: bool,
    },
}

impl StructFieldAlignment {
    pub(crate) fn expands_null_for(&self, data_type: &DataType) -> bool {
        matches!(data_type, DataType::Struct(_))
            && matches!(
                self,
                Self::PreserveTarget {
                    expand_null: true,
                    ..
                }
            )
    }

    pub(crate) fn needs_nested_null_expansion(&self, data_type: &DataType) -> bool {
        matches!(
            self,
            Self::PreserveTarget {
                nested_coercion: true,
                ..
            }
        ) && has_required_struct(data_type)
    }
}

fn has_required_struct(data_type: &DataType) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    fields.iter().any(|field| {
        matches!(field.data_type(), DataType::Struct(_))
            && (!field.is_nullable() || has_required_struct(field.data_type()))
    })
}

fn typed_null_for_field(field: &Field) -> Result<Expr> {
    let meta = type_metadata(&FieldMetadata::new_from_field(field));
    let meta = (!meta.is_empty()).then_some(meta);
    Ok(Expr::Literal(
        ScalarValue::try_new_null(field.data_type())?,
        meta,
    ))
}

fn cast_to_target_field(expr: Expr, target_field: &Field) -> Expr {
    if field_has_type_metadata(target_field) {
        cast_with_type_metadata(expr, target_field)
    } else {
        cast(expr, target_field.data_type().clone())
    }
}

pub fn align_row_level_value(
    value: Expr,
    source_field: &Field,
    target_field: &Field,
    case_sensitive: bool,
    alignment: StructFieldAlignment,
) -> Result<Expr> {
    let (aligned, _) =
        align_row_level_value_inner(value, source_field, target_field, case_sensitive, alignment)?;
    Ok(aligned)
}

// The flag indicates that a target-only field is preserved somewhere in the subtree.
fn align_row_level_value_inner(
    value: Expr,
    source_field: &Field,
    target_field: &Field,
    case_sensitive: bool,
    alignment: StructFieldAlignment,
) -> Result<(Expr, bool)> {
    let source_type = source_field.data_type();
    let target_type = target_field.data_type();
    let expand_null = alignment.expands_null_for(target_type);
    if fields_have_same_logical_type(source_field, target_field)
        && !expand_null
        && !alignment.needs_nested_null_expansion(target_type)
    {
        return Ok((value, false));
    }

    // Collection values replace the old collection as a whole. Align each element
    // by name and fill missing fields with null, even for UPDATE SET *.
    let mut value = value;
    let evolving = matches!(
        alignment,
        StructFieldAlignment::Evolve | StructFieldAlignment::PreserveTarget { .. }
    );
    let collection = match (source_type, target_type) {
        (
            DataType::List(source) | DataType::LargeList(source),
            DataType::List(target) | DataType::LargeList(target),
        ) => Some((source, target, false)),
        (DataType::Map(source, _), DataType::Map(target, _)) => {
            match (source.data_type(), target.data_type()) {
                (DataType::Struct(source), DataType::Struct(target)) => {
                    if let ([source_key, source_val], [target_key, target_val]) =
                        (source.as_ref(), target.as_ref())
                    {
                        // Map keys cannot evolve. Align source struct keys to
                        // the existing key type before converting map values.
                        if evolving
                            && source_key.data_type().is_nested()
                            && !fields_have_same_logical_type(source_key, target_key)
                        {
                            let key = "__sail_key".to_string();
                            let variable = Expr::LambdaVariable(LambdaVariable::new(
                                key.clone(),
                                Some(Arc::clone(source_key)),
                            ));
                            let body = align_row_level_value(
                                variable,
                                source_key,
                                target_key,
                                case_sensitive,
                                StructFieldAlignment::Evolve,
                            )?;
                            let params = vec![key, "__sail_value".to_string()];
                            value = Expr::HigherOrderFunction(HigherOrderFunction::new(
                                Arc::new(HigherOrderUDF::new_from_impl(TransformKeys::default())),
                                vec![value, Expr::Lambda(Lambda::new(params, body))],
                            ));
                        }
                        Some((source_val, target_val, true))
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        _ => None,
    };
    if let Some((source, target, is_map)) = collection
        && source.data_type().is_nested()
        && !fields_have_same_logical_type(source, target)
    {
        let parameter = "__sail_value".to_string();
        let variable = Expr::LambdaVariable(LambdaVariable::new(
            parameter.clone(),
            Some(Arc::clone(source)),
        ));
        let body = align_row_level_value(
            variable,
            source,
            target,
            case_sensitive,
            if evolving {
                StructFieldAlignment::Evolve
            } else {
                StructFieldAlignment::FillMissingWithNull
            },
        )?;
        let (function, params) = if is_map {
            (
                HigherOrderUDF::new_from_impl(TransformValues::new()),
                vec!["__sail_key".to_string(), parameter],
            )
        } else {
            (
                HigherOrderUDF::new_from_impl(ArrayTransform::new()),
                vec![parameter],
            )
        };
        let transformed = Expr::HigherOrderFunction(HigherOrderFunction::new(
            Arc::new(function),
            vec![value, Expr::Lambda(Lambda::new(params, body))],
        ));
        let cast_transformed =
            if field_has_type_metadata(source_field) || field_has_type_metadata(target_field) {
                cast_with_type_metadata(transformed, target_field)
            } else {
                cast(transformed, target_type.clone())
            };
        return Ok((cast_transformed, false));
    }

    let (DataType::Struct(source_fields), DataType::Struct(target_fields)) =
        (source_type, target_type)
    else {
        return Ok((cast_expr_to_field(value, source_field, target_field), false));
    };

    let names_equal = |left: &str, right: &str| {
        if case_sensitive {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    };
    let mut preserves_target = false;
    let mut child_values = Vec::with_capacity(target_fields.len());
    for target_child in target_fields {
        let mut matching_fields = source_fields
            .iter()
            .filter(|source_child| names_equal(source_child.name(), target_child.name()));
        let source_child = matching_fields.next();
        if matching_fields.next().is_some() {
            return plan_err!(
                "ambiguous source struct field '{}' during row-level assignment",
                target_child.name()
            );
        }
        let child_alignment = match &alignment {
            StructFieldAlignment::Exact => StructFieldAlignment::Exact,
            StructFieldAlignment::FillMissingWithNull => StructFieldAlignment::FillMissingWithNull,
            StructFieldAlignment::Evolve => StructFieldAlignment::Evolve,
            StructFieldAlignment::PreserveTarget {
                target,
                nested_coercion,
                ..
            } => StructFieldAlignment::PreserveTarget {
                target: target.clone().field(target_child.name().clone()),
                nested_coercion: *nested_coercion,
                expand_null: *nested_coercion && !target_child.is_nullable(),
            },
        };
        let (child_value, preserves_child) = match source_child {
            Some(source_child) => align_row_level_value_inner(
                value.clone().field(source_child.name().clone()),
                source_child,
                target_child,
                case_sensitive,
                child_alignment,
            )?,
            None => match child_alignment {
                StructFieldAlignment::FillMissingWithNull | StructFieldAlignment::Evolve => {
                    (typed_null_for_field(target_child)?, false)
                }
                StructFieldAlignment::PreserveTarget { target, .. } => (target, true),
                StructFieldAlignment::Exact => {
                    return plan_err!(
                        "source struct is missing target field '{}' during row-level assignment",
                        target_child.name()
                    );
                }
            },
        };
        preserves_target |= preserves_child;
        child_values.push(child_value);
    }

    let field_names = target_fields
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let rebuilt = ScalarUDF::from(StructFromFields::new(field_names)).call(child_values);
    let rebuilt = cast_to_target_field(rebuilt, target_field);
    // Spark expands UPDATE * into individual assignments with nested
    // coercion. Only nullable target paths retain a null parent struct.
    if expand_null {
        return Ok((rebuilt, preserves_target));
    }
    // A null source still updates the supplied fields of a non-null target struct.
    let null_struct = match alignment {
        StructFieldAlignment::PreserveTarget { target, .. } if preserves_target => {
            value.is_null().and(target.is_null())
        }
        _ => value.is_null(),
    };
    let aligned = when(null_struct, typed_null_for_field(target_field)?).otherwise(rebuilt)?;
    Ok((aligned, preserves_target))
}

pub fn evolve_row_level_field(
    target_field: &Field,
    source_field: &Field,
    case_sensitive: bool,
    widen_types: bool,
) -> Result<Field> {
    let evolved_type = evolve_row_level_data_type(
        target_field.data_type(),
        source_field.data_type(),
        case_sensitive,
        widen_types,
    )?;
    // A direct assignment proposes a schema change. Only equivalent Arrow
    // representations and Iceberg promotions are valid for primitive fields.
    // A store-assignment cast here could round numbers or truncate time.
    if widen_types && !valid_evolved_type(&evolved_type, source_field.data_type()) {
        return plan_err!(
            "[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot change column type: {}: {} -> {}",
            target_field.name(),
            target_field.data_type(),
            source_field.data_type()
        );
    }
    Ok(target_field.clone().with_data_type(evolved_type))
}

fn valid_evolved_type(evolved: &DataType, source: &DataType) -> bool {
    // Matching containers have already checked their children recursively.
    match (evolved, source) {
        // Untyped NULL leaves an existing field unchanged (Spark ResolveSchemaEvolution).
        (_, DataType::Null) => true,
        (DataType::Struct(_), DataType::Struct(_))
        | (
            DataType::List(_) | DataType::LargeList(_),
            DataType::List(_) | DataType::LargeList(_),
        )
        | (DataType::Map(_, _), DataType::Map(_, _)) => true,
        (DataType::Timestamp(unit, tz), DataType::Timestamp(other_unit, other_tz)) => {
            unit == other_unit && tz.is_some() == other_tz.is_some()
        }
        _ => {
            evolved == source
                || widen_row_level_primitive_type(source, evolved).is_some()
                || (evolved.is_string() && source.is_string())
                || (evolved.is_binary()
                    && source.is_binary()
                    && !matches!(evolved, DataType::FixedSizeBinary(_))
                    && !matches!(source, DataType::FixedSizeBinary(_)))
        }
    }
}

fn widen_row_level_primitive_type(
    target_type: &DataType,
    source_type: &DataType,
) -> Option<DataType> {
    match (target_type, source_type) {
        (DataType::Int32, DataType::Int64) => Some(DataType::Int64),
        (DataType::Float32, DataType::Float64) => Some(DataType::Float64),
        (DataType::Decimal128(old_p, old_s), DataType::Decimal128(new_p, new_s))
            if old_s == new_s && new_p > old_p =>
        {
            Some(DataType::Decimal128(*new_p, *new_s))
        }
        (DataType::Decimal128(old_p, old_s), DataType::Decimal256(new_p, new_s))
            if old_s == new_s && new_p > old_p =>
        {
            Some(DataType::Decimal256(*new_p, *new_s))
        }
        (DataType::Decimal256(old_p, old_s), DataType::Decimal256(new_p, new_s))
            if old_s == new_s && new_p > old_p =>
        {
            Some(DataType::Decimal256(*new_p, *new_s))
        }
        _ => None,
    }
}

/// Prepares a newly added evolved field from a source field: recursively
/// widens nullability and strips source-owned field IDs and defaults while
/// preserving logical-type annotations.
pub fn evolved_new_field(field: &Field) -> Field {
    strip_source_owned_metadata(&nullable_query_field(field))
}

fn strip_source_owned_metadata(field: &Field) -> Field {
    let data_type = strip_source_owned_data_type_metadata(field.data_type());
    let mut metadata = field.metadata().clone();
    metadata.remove("PARQUET:field_id");
    metadata.remove("iceberg.field.initial-default");
    metadata.remove("iceberg.field.write-default");
    metadata.remove(FIELD_DEFAULT_METADATA_KEY);
    metadata.remove(ColumnFeatureKey::CurrentDefault.as_str());
    metadata.remove(ColumnFeatureKey::CurrentDefaultValue.as_str());
    field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata)
}

fn strip_source_owned_data_type_metadata(data_type: &DataType) -> DataType {
    let child = |field: &FieldRef| Arc::new(strip_source_owned_metadata(field));
    match data_type {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(child).collect()),
        DataType::List(value) => DataType::List(child(value)),
        DataType::LargeList(value) => DataType::LargeList(child(value)),
        DataType::FixedSizeList(value, size) => DataType::FixedSizeList(child(value), *size),
        DataType::ListView(value) => DataType::ListView(child(value)),
        DataType::LargeListView(value) => DataType::LargeListView(child(value)),
        DataType::Map(entries, sorted) => DataType::Map(child(entries), *sorted),
        DataType::Dictionary(key, value) => DataType::Dictionary(
            key.clone(),
            Box::new(strip_source_owned_data_type_metadata(value)),
        ),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), child(values))
        }
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(id, field)| (id, child(field)))
                .collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

fn evolve_row_level_data_type(
    target_type: &DataType,
    source_type: &DataType,
    case_sensitive: bool,
    widen_types: bool,
) -> Result<DataType> {
    let evolved_type = match (target_type, source_type) {
        (DataType::Struct(target_fields), DataType::Struct(source_fields)) => {
            let names_equal = |left: &str, right: &str| {
                if case_sensitive {
                    left == right
                } else {
                    left.eq_ignore_ascii_case(right)
                }
            };
            let mut evolved_fields = target_fields
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>();
            for source_child in source_fields {
                if let Some(index) = evolved_fields
                    .iter()
                    .position(|target_child| names_equal(target_child.name(), source_child.name()))
                {
                    evolved_fields[index] = evolve_row_level_field(
                        &evolved_fields[index],
                        source_child.as_ref(),
                        case_sensitive,
                        widen_types,
                    )?;
                } else {
                    // Spark makes newly added Iceberg fields nullable recursively.
                    // Existing fields retain their declared nullability.
                    evolved_fields.push(if widen_types {
                        evolved_new_field(source_child)
                    } else {
                        source_child.as_ref().clone().with_nullable(true)
                    });
                }
            }
            DataType::Struct(evolved_fields.into())
        }
        (
            DataType::List(target_elem) | DataType::LargeList(target_elem),
            DataType::List(source_elem) | DataType::LargeList(source_elem),
        ) if widen_types => {
            let element = Arc::new(evolve_row_level_field(
                target_elem,
                source_elem,
                case_sensitive,
                widen_types,
            )?);
            if matches!(target_type, DataType::LargeList(_)) {
                DataType::LargeList(element)
            } else {
                DataType::List(element)
            }
        }
        (DataType::Map(target_entries, sorted), DataType::Map(source_entries, _))
            if widen_types =>
        {
            if let (DataType::Struct(target_kv), DataType::Struct(source_kv)) =
                (target_entries.data_type(), source_entries.data_type())
                && target_kv.len() == 2
                && source_kv.len() == 2
            {
                // Iceberg map keys are immutable, even for otherwise legal promotions.
                let key = evolve_row_level_field(
                    &target_kv[0],
                    &source_kv[0],
                    case_sensitive,
                    widen_types,
                )?;
                if key.data_type() != target_kv[0].data_type() {
                    return plan_err!("Cannot change column type for an Iceberg map key");
                }
                let value_field = Arc::new(evolve_row_level_field(
                    &target_kv[1],
                    &source_kv[1],
                    case_sensitive,
                    widen_types,
                )?);
                let entries_struct =
                    DataType::Struct(vec![Arc::clone(&target_kv[0]), value_field].into());
                DataType::Map(
                    Arc::new(
                        target_entries
                            .as_ref()
                            .clone()
                            .with_data_type(entries_struct),
                    ),
                    *sorted,
                )
            } else {
                target_type.clone()
            }
        }
        _ if widen_types => widen_row_level_primitive_type(target_type, source_type)
            .unwrap_or_else(|| target_type.clone()),
        _ => target_type.clone(),
    };
    Ok(evolved_type)
}

/// Sparse logical plans required to materialize a row-level write.
///
/// The slots are ordered for DataFusion extension planning as write rows,
/// touched files, row-index deletes, then change data. A missing slot means the selected
/// write mode does not require that effect.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd)]
pub struct RowLevelEffectPlans {
    write_rows: Option<Arc<LogicalPlan>>,
    touched_files: Option<Arc<LogicalPlan>>,
    row_index_deletes: Option<Arc<LogicalPlan>>,
    change_data: Option<Arc<LogicalPlan>>,
    /// Packed preimages on the write stream, consumed by a single data/CDC writer.
    change_data_preimage: Option<String>,
}

impl RowLevelEffectPlans {
    pub fn new(
        write_rows: Option<Arc<LogicalPlan>>,
        touched_files: Option<Arc<LogicalPlan>>,
        row_index_deletes: Option<Arc<LogicalPlan>>,
        change_data: Option<Arc<LogicalPlan>>,
    ) -> Self {
        Self {
            write_rows,
            touched_files,
            row_index_deletes,
            change_data,
            change_data_preimage: None,
        }
    }

    pub fn with_change_data_preimage(mut self, column: Option<String>) -> Self {
        self.change_data_preimage = column;
        self
    }

    pub fn change_data_preimage(&self) -> Option<&str> {
        self.change_data_preimage.as_deref()
    }

    pub fn write_rows(&self) -> Option<&Arc<LogicalPlan>> {
        self.write_rows.as_ref()
    }

    pub fn touched_files(&self) -> Option<&Arc<LogicalPlan>> {
        self.touched_files.as_ref()
    }

    pub fn row_index_deletes(&self) -> Option<&Arc<LogicalPlan>> {
        self.row_index_deletes.as_ref()
    }

    pub fn change_data(&self) -> Option<&Arc<LogicalPlan>> {
        self.change_data.as_ref()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn len(&self) -> usize {
        usize::from(self.write_rows.is_some())
            + usize::from(self.touched_files.is_some())
            + usize::from(self.row_index_deletes.is_some())
            + usize::from(self.change_data.is_some())
    }

    fn plans(&self) -> impl Iterator<Item = &LogicalPlan> {
        [
            self.write_rows.as_deref(),
            self.touched_files.as_deref(),
            self.row_index_deletes.as_deref(),
            self.change_data.as_deref(),
        ]
        .into_iter()
        .flatten()
    }

    fn replace_plans(&self, plans: Vec<LogicalPlan>) -> Result<Self> {
        if plans.len() != self.len() {
            return Err(DataFusionError::Internal(format!(
                "RowLevelEffectPlans expected {} plans, got {}",
                self.len(),
                plans.len()
            )));
        }
        let mut plans = plans.into_iter();
        let mut replace = |present: bool| -> Result<Option<Arc<LogicalPlan>>> {
            if !present {
                return Ok(None);
            }
            plans.next().map(Arc::new).map(Some).ok_or_else(|| {
                DataFusionError::Internal(
                    "RowLevelEffectPlans replacement plan is missing".to_string(),
                )
            })
        };
        Ok(Self {
            write_rows: replace(self.write_rows.is_some())?,
            touched_files: replace(self.touched_files.is_some())?,
            row_index_deletes: replace(self.row_index_deletes.is_some())?,
            change_data: replace(self.change_data.is_some())?,
            change_data_preimage: self.change_data_preimage.clone(),
        })
    }
}

/// Builds an unqualified schema whose fields carry `resolved_target_field_names` paired with
/// `input_schema`'s types, nullability, and metadata.
pub fn resolved_target_predicate_schema(
    input_schema: &DFSchemaRef,
    resolved_target_field_names: &[String],
) -> Result<DFSchemaRef> {
    if input_schema.fields().len() != resolved_target_field_names.len() {
        return plan_err!(
            "row-level target schema has {} fields but {} resolved names",
            input_schema.fields().len(),
            resolved_target_field_names.len()
        );
    }
    let fields = input_schema
        .fields()
        .iter()
        .zip(resolved_target_field_names)
        .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name.clone())))
        .collect::<Vec<_>>();
    Ok(Arc::new(DFSchema::from_unqualified_fields(
        fields.into(),
        input_schema.metadata().clone(),
    )?))
}

/// Information retained until the format-specific commit is planned.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RowLevelCommitInfo {
    Truncate,
    Delete {
        predicate: Option<ExprWithSource>,
        predicate_schema: Option<DFSchemaRef>,
    },
    Update {
        predicate: Option<ExprWithSource>,
        predicate_schema: Option<DFSchemaRef>,
    },
    Merge {
        options: Box<MergeIntoOptions>,
    },
}

impl RowLevelCommitInfo {
    pub fn command(&self) -> RowLevelCommand {
        match self {
            Self::Truncate => RowLevelCommand::Truncate,
            Self::Delete { .. } => RowLevelCommand::Delete,
            Self::Update { .. } => RowLevelCommand::Update,
            Self::Merge { .. } => RowLevelCommand::Merge,
        }
    }

    pub fn predicate(&self) -> Option<&ExprWithSource> {
        match self {
            Self::Delete { predicate, .. } | Self::Update { predicate, .. } => predicate.as_ref(),
            Self::Truncate | Self::Merge { .. } => None,
        }
    }

    pub fn predicate_schema(&self) -> Option<&DFSchemaRef> {
        match self {
            Self::Delete {
                predicate_schema, ..
            }
            | Self::Update {
                predicate_schema, ..
            } => predicate_schema.as_ref(),
            Self::Truncate | Self::Merge { .. } => None,
        }
    }

    pub fn merge_options(&self) -> Option<&MergeIntoOptions> {
        match self {
            Self::Merge { options } => Some(options),
            Self::Truncate | Self::Delete { .. } | Self::Update { .. } => None,
        }
    }
}

/// Unified post-expansion node for DELETE, UPDATE, and MERGE.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct RowLevelWriteNode {
    target: RowLevelTarget,
    raw_target: Arc<LogicalPlan>,
    mode: RowLevelWriteMode,
    effects: RowLevelEffectPlans,
    #[educe(PartialOrd(method(partial_cmp_by_equality), rank = 0))]
    commit: RowLevelCommitInfo,
    /// `Some` means the target scan must still match at commit time. The inner
    /// value is `None` when the table had no current snapshot when it was read.
    expected_snapshot_id: Option<Option<i64>>,
    output: CommandOutput,
    #[educe(PartialOrd(method(partial_cmp_by_equality), rank = 1))]
    schema: DFSchemaRef,
}

fn partial_cmp_by_equality<T: PartialEq>(left: &T, right: &T) -> Option<Ordering> {
    left.eq(right).then_some(Ordering::Equal)
}

impl RowLevelWriteNode {
    pub fn new_truncate(
        raw_target: Arc<LogicalPlan>,
        mode: RowLevelWriteMode,
        target: RowLevelTarget,
    ) -> Result<Self> {
        Ok(Self {
            target,
            raw_target,
            mode,
            effects: RowLevelEffectPlans::default(),
            commit: RowLevelCommitInfo::Truncate,
            expected_snapshot_id: None,
            output: CommandOutput::Count,
            schema: Arc::new(DFSchema::from_unqualified_fields(
                vec![Field::new("count", DataType::Int64, true)].into(),
                Metadata::new(),
            )?),
        })
    }

    pub fn new_merge(
        raw_target: Arc<LogicalPlan>,
        mode: RowLevelWriteMode,
        effects: RowLevelEffectPlans,
        options: MergeIntoOptions,
        schema: DFSchemaRef,
    ) -> Self {
        Self {
            target: options.target.clone(),
            raw_target,
            mode,
            effects,
            commit: RowLevelCommitInfo::Merge {
                options: Box::new(options),
            },
            expected_snapshot_id: None,
            output: CommandOutput::Empty,
            schema,
        }
    }

    pub fn new_delete(
        raw_target: Arc<LogicalPlan>,
        mode: RowLevelWriteMode,
        effects: RowLevelEffectPlans,
        condition: Option<ExprWithSource>,
        target: RowLevelTarget,
    ) -> Self {
        Self {
            target,
            raw_target,
            mode,
            effects,
            commit: RowLevelCommitInfo::Delete {
                predicate: condition,
                predicate_schema: None,
            },
            expected_snapshot_id: None,
            output: CommandOutput::Empty,
            schema: Arc::new(DFSchema::empty()),
        }
    }

    pub fn new_update(
        raw_target: Arc<LogicalPlan>,
        mode: RowLevelWriteMode,
        effects: RowLevelEffectPlans,
        condition: Option<ExprWithSource>,
        target: RowLevelTarget,
        schema: DFSchemaRef,
    ) -> Self {
        Self {
            target,
            raw_target,
            mode,
            effects,
            commit: RowLevelCommitInfo::Update {
                predicate: condition,
                predicate_schema: None,
            },
            expected_snapshot_id: None,
            output: CommandOutput::Empty,
            schema,
        }
    }

    pub fn with_predicate_schema(mut self, predicate_schema: Option<DFSchemaRef>) -> Self {
        match &mut self.commit {
            RowLevelCommitInfo::Delete {
                predicate_schema: slot,
                ..
            }
            | RowLevelCommitInfo::Update {
                predicate_schema: slot,
                ..
            } => {
                *slot = predicate_schema;
            }
            RowLevelCommitInfo::Truncate | RowLevelCommitInfo::Merge { .. } => {}
        }
        self
    }

    pub fn predicate_schema(&self) -> Option<&DFSchemaRef> {
        self.commit.predicate_schema()
    }

    /// Rewrites commit-time predicates stored on this node against the node's
    /// authoritative real-column-name target predicate schema.
    pub fn map_commit_predicates<F>(&self, mut f: F) -> Result<Transformed<Self>>
    where
        F: FnMut(Expr, &DFSchemaRef) -> Result<Expr>,
    {
        match &self.commit {
            RowLevelCommitInfo::Truncate => Ok(Transformed::no(self.clone())),
            RowLevelCommitInfo::Delete {
                predicate,
                predicate_schema,
            } => {
                let Some(pred) = predicate else {
                    return Ok(Transformed::no(self.clone()));
                };
                let schema = predicate_schema
                    .as_ref()
                    .unwrap_or_else(|| self.raw_target.schema());
                let rewritten = f(pred.expr.clone(), schema)?;
                if rewritten == pred.expr {
                    return Ok(Transformed::no(self.clone()));
                }
                let mut updated = self.clone();
                updated.commit = RowLevelCommitInfo::Delete {
                    predicate: Some(ExprWithSource::new(rewritten, pred.source.clone())),
                    predicate_schema: predicate_schema.clone(),
                };
                Ok(Transformed::yes(updated))
            }
            RowLevelCommitInfo::Update {
                predicate,
                predicate_schema,
            } => {
                let Some(pred) = predicate else {
                    return Ok(Transformed::no(self.clone()));
                };
                let schema = predicate_schema
                    .as_ref()
                    .unwrap_or_else(|| self.raw_target.schema());
                let rewritten = f(pred.expr.clone(), schema)?;
                if rewritten == pred.expr {
                    return Ok(Transformed::no(self.clone()));
                }
                let mut updated = self.clone();
                updated.commit = RowLevelCommitInfo::Update {
                    predicate: Some(ExprWithSource::new(rewritten, pred.source.clone())),
                    predicate_schema: predicate_schema.clone(),
                };
                Ok(Transformed::yes(updated))
            }
            RowLevelCommitInfo::Merge { options } => {
                if options.target_only_predicates.is_empty() {
                    return Ok(Transformed::no(self.clone()));
                }
                let schema = if !options.resolved_target_field_names.is_empty()
                    && options.resolved_target_field_names.len()
                        == options.resolved_target_schema.fields().len()
                {
                    resolved_target_predicate_schema(
                        &options.resolved_target_schema,
                        &options.resolved_target_field_names,
                    )?
                } else {
                    Arc::clone(&options.resolved_target_schema)
                };
                let mut changed = false;
                let mut rewritten_preds = Vec::with_capacity(options.target_only_predicates.len());
                for pred in &options.target_only_predicates {
                    let rewritten = f(pred.clone(), &schema)?;
                    if rewritten != *pred {
                        changed = true;
                    }
                    rewritten_preds.push(rewritten);
                }
                if !changed {
                    return Ok(Transformed::no(self.clone()));
                }
                let mut updated = self.clone();
                let mut new_options = options.clone();
                new_options.target_only_predicates = rewritten_preds;
                updated.commit = RowLevelCommitInfo::Merge {
                    options: new_options,
                };
                Ok(Transformed::yes(updated))
            }
        }
    }

    pub fn with_output(mut self, output: CommandOutput) -> Self {
        self.output = output;
        self.schema = output.df_schema();
        self
    }

    pub fn output(&self) -> CommandOutput {
        self.output
    }

    pub fn with_expected_snapshot_id(mut self, expected_snapshot_id: Option<Option<i64>>) -> Self {
        self.expected_snapshot_id = expected_snapshot_id;
        self
    }

    pub fn command(&self) -> RowLevelCommand {
        self.commit.command()
    }

    pub fn target(&self) -> &RowLevelTarget {
        &self.target
    }

    pub fn mode(&self) -> RowLevelWriteMode {
        self.mode
    }

    pub fn effects(&self) -> &RowLevelEffectPlans {
        &self.effects
    }

    pub fn merge_options(&self) -> Option<&MergeIntoOptions> {
        self.commit.merge_options()
    }

    pub fn raw_target(&self) -> &Arc<LogicalPlan> {
        &self.raw_target
    }

    pub fn condition(&self) -> Option<&ExprWithSource> {
        self.commit.predicate()
    }

    pub fn target_format(&self) -> &str {
        &self.target.format
    }

    pub fn target_location(&self) -> &str {
        &self.target.location
    }

    pub fn target_options(&self) -> &[OptionLayer] {
        &self.target.options
    }

    pub fn target_lakehouse_table(&self) -> Option<&LakehouseExecutionContext> {
        self.target.lakehouse_table.as_ref()
    }

    pub fn expected_snapshot_id(&self) -> Option<Option<i64>> {
        self.expected_snapshot_id
    }

    pub fn with_schema_evolution(&self) -> bool {
        self.merge_options()
            .is_some_and(|options| options.with_schema_evolution)
    }
}

impl UserDefinedLogicalNodeCore for RowLevelWriteNode {
    fn name(&self) -> &str {
        "RowLevelWrite"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.effects.plans().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut Formatter) -> std::fmt::Result {
        let table = self
            .target
            .table_name
            .last()
            .map(String::as_str)
            .unwrap_or(&self.target.location);
        write!(
            f,
            "RowLevelWrite: command={:?}, mode={:?}, target={}, format={}",
            self.command(),
            self.mode,
            table,
            self.target.format
        )?;
        match &self.commit {
            RowLevelCommitInfo::Truncate => {}
            RowLevelCommitInfo::Delete { predicate, .. }
            | RowLevelCommitInfo::Update { predicate, .. } => {
                if let Some(source) = predicate.as_ref().and_then(|value| value.source.as_deref()) {
                    write!(f, ", condition={}", source.trim())?;
                }
            }
            RowLevelCommitInfo::Merge { options } => {
                write!(
                    f,
                    ", matched={}, not_matched={}, not_matched_by_source={}",
                    options.matched_clauses.len(),
                    options.not_matched_by_target_clauses.len(),
                    options.not_matched_by_source_clauses.len()
                )?;
            }
        }
        Ok(())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        exprs.zero()?;
        let effects = self.effects.replace_plans(inputs)?;
        Ok(Self {
            target: self.target.clone(),
            raw_target: self.raw_target.clone(),
            mode: self.mode,
            effects,
            commit: self.commit.clone(),
            expected_snapshot_id: self.expected_snapshot_id,
            output: self.output,
            schema: self.schema.clone(),
        })
    }

    fn necessary_children_exprs(&self, _output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        None
    }
}

struct NormalizedRowLevelTarget {
    plan: LogicalPlan,
    field_names: Vec<String>,
    rename_map: TargetExpressionNames,
}

fn normalize_row_level_target(
    plan: LogicalPlan,
    input_schema: &DFSchemaRef,
    resolved_field_names: &[String],
    path_column: &str,
    row_index_column: Option<&str>,
    metadata_columns: &[&str],
) -> Result<NormalizedRowLevelTarget> {
    let rename_map =
        row_level_target_rename_map(input_schema, plan.schema(), resolved_field_names)?;
    let mut projections = Vec::with_capacity(
        resolved_field_names.len() + 1 + usize::from(row_index_column.is_some()),
    );
    for (plan_field, resolved_name) in plan.schema().fields().iter().zip(resolved_field_names) {
        projections.push(
            Expr::Column(Column::from_name(plan_field.name().clone())).alias(resolved_name.clone()),
        );
    }

    append_metadata_projection(&plan, &mut projections, path_column)?;
    if let Some(row_index_column) = row_index_column {
        append_metadata_projection(&plan, &mut projections, row_index_column)?;
    }

    for column in metadata_columns {
        append_metadata_projection(&plan, &mut projections, column)?;
    }
    let plan = LogicalPlanBuilder::from(plan)
        .project(projections)?
        .build()?;
    Ok(NormalizedRowLevelTarget {
        plan,
        field_names: resolved_field_names.to_vec(),
        rename_map,
    })
}

struct TargetExpressionNames {
    columns: HashMap<String, String>,
    correlations: HashMap<Column, String>,
}

fn row_level_target_rename_map(
    input_schema: &DFSchemaRef,
    plan_schema: &DFSchemaRef,
    resolved_field_names: &[String],
) -> Result<TargetExpressionNames> {
    if input_schema.fields().len() != resolved_field_names.len() {
        return plan_err!(
            "row-level target schema has {} fields but {} resolved names",
            input_schema.fields().len(),
            resolved_field_names.len()
        );
    }
    if plan_schema.fields().len() < resolved_field_names.len() {
        return plan_err!(
            "row-level target plan has {} fields but {} data columns are required",
            plan_schema.fields().len(),
            resolved_field_names.len()
        );
    }

    let mut rename_map = HashMap::new();
    for ((input_field, plan_field), resolved_name) in input_schema
        .fields()
        .iter()
        .zip(plan_schema.fields())
        .zip(resolved_field_names)
    {
        rename_map.insert(input_field.name().clone(), resolved_name.clone());
        rename_map.insert(plan_field.name().clone(), resolved_name.clone());
        rename_map.insert(resolved_name.clone(), resolved_name.clone());
    }
    let mut correlations = HashMap::new();
    for ((input, plan), name) in input_schema
        .columns()
        .into_iter()
        .zip(plan_schema.columns())
        .zip(resolved_field_names)
    {
        correlations.insert(input, name.clone());
        correlations.insert(plan, name.clone());
    }
    Ok(TargetExpressionNames {
        columns: rename_map,
        correlations,
    })
}

fn append_metadata_projection(
    plan: &LogicalPlan,
    projections: &mut Vec<Expr>,
    column: &str,
) -> Result<()> {
    if plan
        .schema()
        .index_of_column_by_name(None, column)
        .is_none()
    {
        return plan_err!("row-level target plan is missing required metadata column {column}");
    }
    projections.push(col(column).alias(column));
    Ok(())
}

fn rewrite_target_outer_refs(expr: Expr, names: &TargetExpressionNames) -> Result<Expr> {
    expr.transform_up(|expr| {
        if let Expr::OuterReferenceColumn(field, mut column) = expr {
            if let Some(name) = names.correlations.get(&column) {
                column.relation = None;
                column.name = name.clone();
                return Ok(Transformed::yes(Expr::OuterReferenceColumn(
                    Arc::new(field.as_ref().clone().with_name(name)),
                    column,
                )));
            }
            return Ok(Transformed::no(Expr::OuterReferenceColumn(field, column)));
        }
        Ok(Transformed::no(expr))
    })
    .map(|result| result.data)
}

fn rewrite_target_subquery(
    subquery: datafusion_expr::Subquery,
    names: &TargetExpressionNames,
) -> Result<datafusion_expr::Subquery> {
    let plan = LogicalPlan::Subquery(subquery)
        .transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Subquery(mut subquery) => {
                subquery.outer_ref_columns = subquery
                    .outer_ref_columns
                    .into_iter()
                    .map(|expr| rewrite_target_outer_refs(expr, names))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Transformed::yes(LogicalPlan::Subquery(subquery)))
            }
            plan => plan.map_expressions(|expr| {
                let rewritten = rewrite_target_outer_refs(expr.clone(), names)?;
                Ok(Transformed::new(
                    rewritten.clone(),
                    rewritten != expr,
                    datafusion_common::tree_node::TreeNodeRecursion::Continue,
                ))
            }),
        })?
        .data;
    let LogicalPlan::Subquery(subquery) = plan else {
        return plan_err!("expected subquery while rewriting row-level correlations");
    };
    Ok(subquery)
}

fn rewrite_target_expr(expr: Expr, names: &TargetExpressionNames) -> Result<Expr> {
    expr.transform_up(|expr| {
        let rewritten = match expr {
            Expr::Column(mut column) => {
                if let Some(name) = names.columns.get(&column.name) {
                    column.relation = None;
                    column.name = name.clone();
                    return Ok(Transformed::yes(Expr::Column(column)));
                }
                return Ok(Transformed::no(Expr::Column(column)));
            }
            Expr::ScalarSubquery(subquery) => {
                Expr::ScalarSubquery(rewrite_target_subquery(subquery, names)?)
            }
            Expr::Exists(mut exists) => {
                exists.subquery = rewrite_target_subquery(exists.subquery, names)?;
                Expr::Exists(exists)
            }
            Expr::InSubquery(mut query) => {
                query.subquery = rewrite_target_subquery(query.subquery, names)?;
                Expr::InSubquery(query)
            }
            Expr::SetComparison(mut query) => {
                query.subquery = rewrite_target_subquery(query.subquery, names)?;
                Expr::SetComparison(query)
            }
            expr => return Ok(Transformed::no(expr)),
        };
        Ok(Transformed::yes(rewritten))
    })
    .map(|transformed| transformed.data)
}

pub fn row_level_expr_contains_subquery(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| {
        Ok(matches!(
            expr,
            Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::SetComparison(_)
        ))
    })
}

pub fn rewrite_row_level_target_condition(
    condition: Option<ExprWithSource>,
    input_schema: &DFSchemaRef,
    plan_schema: &DFSchemaRef,
    resolved_field_names: &[String],
) -> Result<Option<ExprWithSource>> {
    let rename_map = row_level_target_rename_map(input_schema, plan_schema, resolved_field_names)?;
    condition
        .map(|condition| {
            Ok(ExprWithSource::new(
                rewrite_target_expr(condition.expr, &rename_map)?,
                condition.source,
            ))
        })
        .transpose()
}

pub fn expand_update(
    info: UpdateInfo,
    mode: RowLevelWriteMode,
    requirements: RowLevelEffectRequirements,
    path_column: &str,
    row_index_column: Option<&str>,
    metadata_columns: &[&str],
) -> Result<RowLevelWriteNode> {
    let UpdateInfo {
        target_plan,
        target,
        condition,
        assignments,
        input_schema,
        resolved_target_field_names,
        case_sensitive,
        generated_column_exprs,
        check_constraint_exprs,
    } = info;
    validate_row_level_internal_columns(
        &input_schema,
        &resolved_target_field_names,
        path_column,
        row_index_column,
        case_sensitive,
    )?;
    let normalized = normalize_row_level_target(
        target_plan.as_ref().clone(),
        &input_schema,
        &resolved_target_field_names,
        path_column,
        row_index_column,
        metadata_columns,
    )?;
    let condition = condition
        .map(|condition| -> Result<_> {
            Ok(ExprWithSource::new(
                rewrite_target_expr(condition.expr, &normalized.rename_map)?,
                condition.source,
            ))
        })
        .transpose()?;
    let predicate = condition
        .as_ref()
        .map(|condition| condition.expr.clone())
        .unwrap_or_else(|| lit(true));

    let assignments = rewrite_assignments(
        assignments,
        &normalized.rename_map,
        &normalized.field_names,
        case_sensitive,
    )?;
    let assigned_columns = assignments
        .iter()
        .map(|assignment| row_level_name_key(&assignment.column, case_sensitive))
        .collect::<std::collections::HashSet<_>>();
    let assignment_map = assignments
        .into_iter()
        .map(|assignment| {
            (
                row_level_name_key(&assignment.column, case_sensitive),
                assignment.value,
            )
        })
        .collect::<HashMap<_, _>>();
    let split_subqueries = row_level_expr_contains_subquery(&predicate)?
        || assignment_map
            .values()
            .map(row_level_expr_contains_subquery)
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .any(|value| value);
    let mut write_projection = Vec::with_capacity(normalized.field_names.len() + 2);
    let mut copy_projection = Vec::with_capacity(normalized.field_names.len() + 2);
    for (index, name) in normalized.field_names.iter().enumerate() {
        let current = Expr::Column(Column::from_name(name));
        copy_projection.push(current.clone().alias(name));
        let value = match assignment_map.get(&row_level_name_key(name, case_sensitive)) {
            Some(value) => {
                let target_field = input_schema.fields().get(index).ok_or_else(|| {
                    DataFusionError::Internal(
                        "UPDATE target field is missing during projection".to_string(),
                    )
                })?;
                let updated = match value.to_field(normalized.plan.schema()) {
                    Ok((_, source_field)) => {
                        cast_expr_to_field(value.clone(), &source_field, target_field)
                    }
                    Err(_) => cast_to_target_field(value.clone(), target_field),
                };
                if split_subqueries {
                    updated
                } else {
                    when(predicate.clone(), updated).otherwise(current)?
                }
            }
            None => current,
        };
        write_projection.push(value.alias(name));
    }
    for name in std::iter::once(path_column).chain(metadata_columns.iter().copied()) {
        write_projection.push(col(name).alias(name));
        copy_projection.push(col(name).alias(name));
    }
    let write_rows = if split_subqueries {
        write_projection.push(lit(RowLevelOperationType::Update.as_i32()).alias(OPERATION_COLUMN));
        copy_projection.push(lit(RowLevelOperationType::Copy.as_i32()).alias(OPERATION_COLUMN));
        let updated = LogicalPlanBuilder::from(normalized.plan.clone())
            .filter(predicate.clone())?
            .project(write_projection)?
            .build()?;
        let copied = LogicalPlanBuilder::from(normalized.plan.clone())
            .filter(predicate.clone().is_not_true())?
            .project(copy_projection)?
            .build()?;
        LogicalPlanBuilder::from(updated).union(copied)?.build()?
    } else {
        write_projection.push(
            when(
                predicate.clone(),
                lit(RowLevelOperationType::Update.as_i32()),
            )
            .otherwise(lit(RowLevelOperationType::Copy.as_i32()))?
            .alias(OPERATION_COLUMN),
        );
        LogicalPlanBuilder::from(normalized.plan.clone())
            .project(write_projection)?
            .build()?
    };

    let generated_column_exprs = generated_column_exprs
        .into_iter()
        .map(|(name, expression)| {
            Ok((
                name,
                rewrite_target_expr(expression, &normalized.rename_map)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let write_rows = apply_update_generation(
        write_rows,
        &generated_column_exprs,
        &assigned_columns,
        case_sensitive,
    )?;
    let constraints = check_constraint_exprs
        .into_iter()
        .map(|constraint| {
            Ok(DeltaCheckConstraintExpr {
                name: constraint.name,
                expression: constraint.expression,
                expr: rewrite_target_expr(constraint.expr, &normalized.rename_map)?,
                violation: constraint.violation,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let write_rows = apply_delta_check_constraint_filter(
        write_rows,
        &constraints,
        Some(col(OPERATION_COLUMN).eq(lit(RowLevelOperationType::Update.as_i32()))),
    )?;

    let change_data = if requirements.change_data {
        let mut before = normalized
            .field_names
            .iter()
            .map(|name| Expr::Column(Column::from_name(name)))
            .collect::<Vec<_>>();
        before.push(lit("update_preimage").alias("_change_type"));
        let before = LogicalPlanBuilder::from(normalized.plan.clone())
            .filter(predicate.clone())?
            .project(before)?
            .build()?;
        let mut after = normalized
            .field_names
            .iter()
            .map(|name| Expr::Column(Column::from_name(name)))
            .collect::<Vec<_>>();
        after.push(lit("update_postimage").alias("_change_type"));
        let after = LogicalPlanBuilder::from(write_rows.clone())
            .filter(col(OPERATION_COLUMN).eq(lit(RowLevelOperationType::Update.as_i32())))?
            .project(after)?
            .build()?;
        Some(Arc::new(
            LogicalPlanBuilder::from(before).union(after)?.build()?,
        ))
    } else {
        None
    };

    let touched_files = requirements
        .touched_files
        .then(|| {
            LogicalPlanBuilder::from(normalized.plan.clone())
                .filter(predicate.clone())?
                .aggregate(vec![col(path_column)], Vec::<Expr>::new())?
                .project(vec![col(path_column).alias(path_column)])?
                .build()
        })
        .transpose()?
        .map(Arc::new);
    let row_index_deletes = if let (true, Some(row_index_column)) =
        (requirements.row_index_deletes, row_index_column)
    {
        Some(Arc::new(
            LogicalPlanBuilder::from(normalized.plan)
                .filter(predicate)?
                .project(vec![
                    col(path_column).alias(path_column),
                    col(row_index_column).alias(row_index_column),
                ])?
                .build()?,
        ))
    } else {
        None
    };
    let effects = RowLevelEffectPlans::new(
        Some(Arc::new(write_rows)),
        touched_files,
        row_index_deletes,
        change_data,
    );

    let predicate_schema =
        resolved_target_predicate_schema(&input_schema, &resolved_target_field_names)?;
    Ok(RowLevelWriteNode::new_update(
        target_plan,
        mode,
        effects,
        condition,
        target,
        Arc::new(DFSchema::empty()),
    )
    .with_predicate_schema(Some(predicate_schema)))
}

fn rewrite_assignments(
    assignments: Vec<UpdateAssignment>,
    rename_map: &TargetExpressionNames,
    field_names: &[String],
    case_sensitive: bool,
) -> Result<Vec<UpdateAssignment>> {
    assignments
        .into_iter()
        .map(|assignment| {
            let UpdateAssignment { column, value } = assignment;
            let column = rename_map.columns.get(&column).cloned().unwrap_or(column);
            let column =
                resolve_assignment_column(&column, field_names, case_sensitive)?.to_string();
            Ok(UpdateAssignment {
                column,
                value: rewrite_target_expr(value, rename_map)?,
            })
        })
        .collect()
}

pub fn validate_row_level_internal_columns(
    input_schema: &DFSchemaRef,
    resolved_field_names: &[String],
    path_column: &str,
    row_index_column: Option<&str>,
    case_sensitive: bool,
) -> Result<()> {
    let reserved = [OPERATION_COLUMN, path_column]
        .into_iter()
        .chain(row_index_column);
    for reserved_name in reserved {
        if resolved_field_names.iter().any(|name| {
            if case_sensitive {
                name == reserved_name
            } else {
                name.eq_ignore_ascii_case(reserved_name)
            }
        }) || input_schema.fields().iter().any(|field| {
            if case_sensitive {
                field.name() == reserved_name
            } else {
                field.name().eq_ignore_ascii_case(reserved_name)
            }
        }) {
            return plan_err!(
                "row-level target column '{reserved_name}' uses a reserved internal column name"
            );
        }
    }
    Ok(())
}

fn apply_update_generation(
    plan: LogicalPlan,
    generated_column_exprs: &[(String, Expr)],
    assigned_columns: &std::collections::HashSet<String>,
    case_sensitive: bool,
) -> Result<LogicalPlan> {
    if generated_column_exprs.is_empty() {
        return Ok(plan);
    }
    let generated = generated_column_exprs
        .iter()
        .map(|(name, expression)| (row_level_name_key(name, case_sensitive), expression))
        .collect::<HashMap<_, _>>();
    let update_row = col(OPERATION_COLUMN).eq(lit(RowLevelOperationType::Update.as_i32()));
    let projection = plan
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let name = field.name();
            if let Some(generation_expr) = generated.get(&row_level_name_key(name, case_sensitive))
            {
                let generated_value = if assigned_columns
                    .contains(&row_level_name_key(name, case_sensitive))
                {
                    let current_value = Expr::Column(Column::from_name(name));
                    let matches_generation = Expr::BinaryExpr(
                        datafusion_expr::expr::BinaryExpr::new(
                            Box::new(current_value.clone()),
                            datafusion_expr::Operator::IsNotDistinctFrom,
                            Box::new((*generation_expr).clone()),
                        ),
                    );
                    let message = format!(
                        "[DELTA_GENERATED_COLUMNS_VALUE_MISMATCH] CHECK constraint for generated column `{name}` violated: user-provided value does not match the generation expression."
                    );
                    let raise = datafusion_expr::ScalarUDF::from(
                        sail_function::scalar::misc::raise_error::RaiseError::new(),
                    )
                    .call(vec![lit(message)]);
                    when(matches_generation, current_value).otherwise(raise)?
                } else {
                    (*generation_expr).clone()
                };
                when(update_row.clone(), generated_value)
                    .otherwise(Expr::Column(Column::from_name(name)))
                    .map(|expr| expr.alias(name))
            } else {
                Ok(Expr::Column(Column::from_name(name)))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    LogicalPlanBuilder::from(plan).project(projection)?.build()
}

fn resolve_assignment_column<'a>(
    column: &str,
    field_names: &'a [String],
    case_sensitive: bool,
) -> Result<&'a str> {
    let matches = field_names
        .iter()
        .filter(|field| {
            if case_sensitive {
                field.as_str() == column
            } else {
                field.eq_ignore_ascii_case(column)
            }
        })
        .collect::<Vec<_>>();
    if matches.len() != 1 {
        return plan_err!("unable to resolve column {column} in UPDATE target projection");
    }
    Ok(matches[0])
}

fn row_level_name_key(name: &str, case_sensitive: bool) -> String {
    if case_sensitive {
        name.to_string()
    } else {
        name.to_ascii_lowercase()
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::{LogicalPlanBuilder, UserDefinedLogicalNode, lit};

    use super::*;

    fn named_plan(name: &str) -> Result<Arc<LogicalPlan>> {
        Ok(Arc::new(
            LogicalPlanBuilder::empty(false)
                .project(vec![lit(1_i32).alias(name)])?
                .build()?,
        ))
    }

    #[test]
    fn sparse_effect_plans_preserve_slots_when_replaced() -> Result<()> {
        let write_rows = named_plan("write_rows")?;
        let row_index_deletes = named_plan("row_index_deletes")?;
        let change_data = named_plan("change_data")?;
        let effects = RowLevelEffectPlans::new(
            Some(write_rows),
            None,
            Some(row_index_deletes),
            Some(change_data),
        );

        assert_eq!(effects.len(), 3);
        assert!(effects.write_rows().is_some());
        assert!(effects.touched_files().is_none());
        assert!(effects.row_index_deletes().is_some());

        let replacement_write_rows = named_plan("replacement_write_rows")?;
        let replacement_row_index_deletes = named_plan("replacement_row_index_deletes")?;
        let replacement_change_data = named_plan("replacement_change_data")?;
        let replaced = effects.replace_plans(vec![
            replacement_write_rows.as_ref().clone(),
            replacement_row_index_deletes.as_ref().clone(),
            replacement_change_data.as_ref().clone(),
        ])?;

        assert_eq!(replaced.write_rows(), Some(&replacement_write_rows));
        assert!(replaced.touched_files().is_none());
        assert_eq!(
            replaced.row_index_deletes(),
            Some(&replacement_row_index_deletes)
        );
        assert_eq!(replaced.change_data(), Some(&replacement_change_data));
        Ok(())
    }

    #[test]
    fn delete_node_preserves_empty_snapshot_requirement() -> Result<()> {
        let plan = Arc::new(LogicalPlanBuilder::empty(false).build()?);
        let target = RowLevelTarget {
            table_name: vec!["catalog".into(), "schema".into(), "table".into()],
            format: "iceberg".into(),
            location: "file:///tmp/table".into(),
            partition_by: vec![],
            options: vec![],
            lakehouse_table: None,
        };
        let node = RowLevelWriteNode::new_delete(
            plan,
            RowLevelWriteMode::MergeOnRead,
            RowLevelEffectPlans::default(),
            None,
            target,
        )
        .with_expected_snapshot_id(Some(None));

        assert_eq!(node.command(), RowLevelCommand::Delete);
        assert_eq!(node.mode(), RowLevelWriteMode::MergeOnRead);
        assert!(node.effects().is_empty());
        assert_eq!(node.expected_snapshot_id(), Some(None));

        let rebuilt = UserDefinedLogicalNodeCore::with_exprs_and_inputs(&node, vec![], vec![])?;
        assert_eq!(rebuilt.expected_snapshot_id(), Some(None));
        assert_eq!(rebuilt.target_format(), "iceberg");
        for output in [
            CommandOutput::Empty,
            CommandOutput::AffectedRows,
            CommandOutput::MergeRows,
            CommandOutput::Count,
        ] {
            let node = node.clone().with_output(output);
            let rebuilt = UserDefinedLogicalNodeCore::with_exprs_and_inputs(&node, vec![], vec![])?;
            assert_eq!(rebuilt.output(), output);
            assert_eq!(
                UserDefinedLogicalNodeCore::schema(&rebuilt).as_arrow(),
                output.schema().as_ref()
            );
        }
        Ok(())
    }

    #[test]
    fn row_level_write_partial_order_matches_equality() -> Result<()> {
        let plan = Arc::new(LogicalPlanBuilder::empty(false).build()?);
        let target = RowLevelTarget {
            table_name: vec!["catalog".into(), "schema".into(), "table".into()],
            format: "iceberg".into(),
            location: "file:///tmp/table".into(),
            partition_by: vec![],
            options: vec![],
            lakehouse_table: None,
        };
        let node = RowLevelWriteNode::new_delete(
            plan,
            RowLevelWriteMode::CopyOnWrite,
            RowLevelEffectPlans::default(),
            None,
            target,
        );
        let mut distinct_commit = node.clone();
        distinct_commit.commit = RowLevelCommitInfo::Delete {
            predicate: Some(ExprWithSource::new(lit(true), Some("true".into()))),
            predicate_schema: None,
        };
        let mut distinct_mode = node.clone();
        distinct_mode.mode = RowLevelWriteMode::MergeOnRead;

        assert_ne!(node, distinct_commit);
        assert_ne!(node, distinct_mode);
        assert_eq!(node.partial_cmp(&node), Some(Ordering::Equal));
        assert_ne!(node.partial_cmp(&distinct_commit), Some(Ordering::Equal));
        assert_ne!(distinct_commit.partial_cmp(&node), Some(Ordering::Equal));

        let node_trait: &dyn UserDefinedLogicalNode = &node;
        let distinct_trait: &dyn UserDefinedLogicalNode = &distinct_commit;
        assert!(node_trait.dyn_eq(node_trait));
        assert_eq!(node_trait.dyn_ord(node_trait), Some(Ordering::Equal));
        assert!(!node_trait.dyn_eq(distinct_trait));
        assert_ne!(node_trait.dyn_ord(distinct_trait), Some(Ordering::Equal));
        assert_ne!(distinct_trait.dyn_ord(node_trait), Some(Ordering::Equal));
        Ok(())
    }
}

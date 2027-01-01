// SPDX-License-Identifier: Apache-2.0

use sail_plan_backend::arrow::schema_from_arrow;
use sail_plan_backend::error::PlanBackendError;
use sail_plan_core::graph::{
    ColumnReference, Command, CommandEffects, CommandId, CommandKind, CommandResultContract,
    DataType, DataTypeId, Deferred, DynamicExpression, DynamicExpressionRole,
    DynamicExpressionStatus, ExpressionFragment, ExpressionId, ExpressionKind, ExpressionScope,
    ExpressionUseContext, Field, Metadata, MetadataEntry, Origin, PlanGraph, PlanRoot,
    RelationSchema, Schema, SchemaBinding, SymbolId, SymbolTable, TimestampZone, UnionField,
};
use sail_plan_engine::schedule::{AnalyzedPlan, PlanningOutput, ScheduleMode};

use crate::compile::PlanningMetrics;
use crate::compile::driver::drive_schedule_observed;
use crate::diagnostics::OriginMap;
use crate::error::{PlanServiceError, PlanServiceResult};
use crate::operation::PlanningOperation;

/// Schema-only binding input for standalone expression analysis through `analyze_expressions`.
pub struct ExpressionSchemaBinding<'a> {
    pub schema: &'a arrow_schema::Schema,
    pub qualifier: Option<&'a str>,
    pub plan_id: Option<i64>,
}

/// One expression item submitted to `analyze_expressions`.
pub struct ExpressionAnalysisItem<'a> {
    pub fragment: &'a ExpressionFragment,
    pub root_index: usize,
    pub scope: ExpressionScope,
    pub context: ExpressionUseContext,
    pub role: DynamicExpressionRole,
    pub required: bool,
}

/// Analyzed expression batch returned by `analyze_expressions`, preserving the analyzed graph,
/// allocated schema bindings, and per-item outcomes in submission order.
pub struct AnalyzedExpressionBatch {
    pub analyzed: AnalyzedPlan,
    pub command_id: CommandId,
    pub expressions: Vec<(ExpressionId, DynamicExpressionStatus)>,
}

impl AnalyzedExpressionBatch {
    pub fn graph(&self) -> &PlanGraph {
        self.analyzed.graph()
    }

    pub fn schema_binding(&self, index: u32) -> Option<&SchemaBinding> {
        self.analyzed
            .graph()
            .command_schema_binding(self.command_id, index)
    }
}

/// Convenience API for standalone command expression analysis backed by the shared unified
/// scheduler (`ScheduleMode::Analyze`) using schema-only bindings and dynamic expressions
/// directly inside `op`, with no temporary compilation or synthetic scan relations.
pub async fn analyze_expressions(
    op: &mut PlanningOperation,
    bindings: &[ExpressionSchemaBinding<'_>],
    items: &[ExpressionAnalysisItem<'_>],
) -> PlanServiceResult<AnalyzedExpressionBatch> {
    let mut graph = PlanGraph::from_empty(op.plan_context(), false, Origin::none());
    let mut schema_bindings = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let rel_schema = intern_arrow_schema_binding(&mut graph, binding.schema)?;
        let qualifier = binding
            .qualifier
            .map(|q| graph.intern_symbol(q).map_err(PlanBackendError::from))
            .transpose()?;
        schema_bindings.push(SchemaBinding {
            schema: rel_schema,
            qualifier,
            plan_id: binding.plan_id,
        });
    }

    // Import each distinct fragment pointer once when contiguous items share a multi-root fragment,
    // while still preserving per-use dynamic expression slots in submission order.
    let mut dynamic_expressions = Vec::with_capacity(items.len());
    let mut last_ptr: Option<usize> = None;
    let mut last_imported: Vec<ExpressionId> = Vec::new();
    for item in items {
        let ptr = item.fragment as *const ExpressionFragment as usize;
        if last_ptr != Some(ptr) {
            last_imported = graph
                .import_expression_fragment(item.fragment, &[], None)
                .map_err(PlanBackendError::from)?;
            last_ptr = Some(ptr);
        }
        let Some(&expr_id) = last_imported.get(item.root_index) else {
            return Err(PlanServiceError::InvalidInput(format!(
                "missing expression root {} in expression fragment",
                item.root_index
            )));
        };
        let mut ctx = item.context;
        ctx.required = item.required;
        dynamic_expressions.push(DynamicExpression {
            expression: expr_id,
            role: item.role,
            label: None,
            scope: item.scope.clone(),
            context: ctx,
            status: DynamicExpressionStatus::Pending,
        });
    }

    let mut origins = OriginMap::new();
    populate_expression_origins(&mut graph, &mut origins);

    let mut cmd = Command::new(CommandKind::Noop, Origin::none());
    cmd.schema = Deferred::Ready(Schema::new(Vec::new()));
    cmd.result = Deferred::Ready(CommandResultContract::empty());
    cmd.effects = Deferred::Ready(CommandEffects::read_only());
    cmd.executable_inputs = Deferred::Ready(Vec::new());
    cmd.schema_bindings = schema_bindings;
    cmd.dynamic_expressions = dynamic_expressions;

    let cmd_id = graph
        .add_command(cmd)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;
    graph
        .set_command_root(cmd_id)
        .map_err(|e| PlanServiceError::from_plan_error(e, &origins))?;

    let mut metrics = PlanningMetrics::default();
    let output = Box::pin(drive_schedule_observed(
        op,
        &mut origins,
        ScheduleMode::Analyze,
        graph,
        &mut metrics,
        None,
        None,
    ))
    .await?;
    let analyzed = match output {
        PlanningOutput::Analyzed(analyzed) => analyzed,
        PlanningOutput::Physical(_) => {
            return Err(PlanServiceError::InvalidInput(
                "expected analyzed output from Analyze schedule".to_string(),
            ));
        }
    };
    let PlanRoot::Command(final_cmd_id) = analyzed.graph().root() else {
        return Err(PlanServiceError::InvalidInput(
            "expected command root in analyzed expression batch".to_string(),
        ));
    };
    let command = analyzed.graph().command(final_cmd_id).ok_or_else(|| {
        PlanServiceError::InvalidInput("missing root command in analyzed expression batch".into())
    })?;
    let expressions = command
        .dynamic_expressions
        .iter()
        .map(|d| (d.expression, d.status))
        .collect();
    Ok(AnalyzedExpressionBatch {
        analyzed,
        command_id: final_cmd_id,
        expressions,
    })
}

pub(crate) fn intern_arrow_schema_binding(
    graph: &mut PlanGraph,
    schema: &arrow_schema::Schema,
) -> PlanServiceResult<RelationSchema> {
    let mut tmp_symbols = SymbolTable::new();
    let mut tmp_types = Vec::new();
    let portable_schema = schema_from_arrow(&mut tmp_symbols, &mut tmp_types, schema)?;
    let mut sym_map = Vec::with_capacity(tmp_symbols.len());
    for i in 0..tmp_symbols.len() {
        let s = tmp_symbols.get(SymbolId(i as u32)).unwrap_or("");
        sym_map.push(graph.intern_symbol(s).map_err(PlanBackendError::from)?);
    }
    let mut type_map = Vec::with_capacity(tmp_types.len());
    for dt in &tmp_types {
        let mapped = remap_portable_data_type(dt, &sym_map, &type_map);
        type_map.push(
            graph
                .add_data_type(mapped)
                .map_err(PlanBackendError::from)?,
        );
    }
    let fields: Vec<Field> = portable_schema
        .fields
        .iter()
        .map(|f| remap_portable_field(f, &sym_map, &type_map))
        .collect();
    let attributes = graph
        .allocate_attributes(fields.as_slice())
        .map_err(PlanBackendError::from)?;
    Ok(RelationSchema::new(attributes))
}

pub(crate) fn populate_expression_origins(graph: &mut PlanGraph, origins: &mut OriginMap) {
    let expr_count = graph.expressions().len();
    for i in 0..expr_count {
        let expr_id = ExpressionId(i as u32);
        let label = match graph.expression(expr_id).map(|e| &e.kind) {
            Some(ExpressionKind::Column(ColumnReference::Unresolved(col))) => {
                let mut parts: Vec<&str> = col
                    .qualifier
                    .iter()
                    .filter_map(|&s| graph.symbols().get(s))
                    .collect();
                if let Some(name) = graph.symbols().get(col.name) {
                    parts.push(name);
                }
                if parts.is_empty() {
                    None
                } else {
                    Some(parts.join("."))
                }
            }
            Some(ExpressionKind::FunctionCall(call)) => match &call.function {
                Deferred::Pending(syntax) => {
                    let parts: Vec<&str> = syntax
                        .name
                        .iter()
                        .filter_map(|&s| graph.symbols().get(s))
                        .collect();
                    if parts.is_empty() {
                        None
                    } else {
                        Some(parts.join("."))
                    }
                }
                Deferred::Ready(_) => None,
            },
            _ => None,
        };
        if let Some(name) = label {
            let origin = origins.record(name, None);
            if let Some(expr) = graph.expression_mut(expr_id) {
                expr.origin = origin;
            }
        }
    }
}

fn remap_portable_field(field: &Field, sym_map: &[SymbolId], type_map: &[DataTypeId]) -> Field {
    Field {
        name: sym_map[field.name.0 as usize],
        data_type: type_map[field.data_type.0 as usize],
        nullable: field.nullable,
        metadata: Metadata {
            entries: field
                .metadata
                .entries
                .iter()
                .map(|e| MetadataEntry {
                    key: sym_map[e.key.0 as usize],
                    value: sym_map[e.value.0 as usize],
                })
                .collect(),
        },
    }
}

fn remap_portable_data_type(
    dt: &DataType,
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> DataType {
    match dt {
        DataType::Timestamp { unit, zone } => DataType::Timestamp {
            unit: *unit,
            zone: match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => TimestampZone::Named(sym_map[sym.0 as usize]),
            },
        },
        DataType::List { item } => DataType::List {
            item: remap_portable_field(item, sym_map, type_map),
        },
        DataType::LargeList { item } => DataType::LargeList {
            item: remap_portable_field(item, sym_map, type_map),
        },
        DataType::FixedSizeList { item, length } => DataType::FixedSizeList {
            item: remap_portable_field(item, sym_map, type_map),
            length: *length,
        },
        DataType::Struct { fields } => DataType::Struct {
            fields: fields
                .iter()
                .map(|f| remap_portable_field(f, sym_map, type_map))
                .collect(),
        },
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => DataType::Map {
            entry_name: sym_map[entry_name.0 as usize],
            key: remap_portable_field(key, sym_map, type_map),
            value: remap_portable_field(value, sym_map, type_map),
            keys_sorted: *keys_sorted,
        },
        DataType::Union { fields, mode } => DataType::Union {
            fields: fields
                .iter()
                .map(|uf| UnionField {
                    tag: uf.tag,
                    field: remap_portable_field(&uf.field, sym_map, type_map),
                })
                .collect(),
            mode: *mode,
        },
        DataType::Dictionary { key, value } => DataType::Dictionary {
            key: type_map[key.0 as usize],
            value: type_map[value.0 as usize],
        },
        DataType::RunEndEncoded { run_ends, values } => DataType::RunEndEncoded {
            run_ends: remap_portable_field(run_ends, sym_map, type_map),
            values: remap_portable_field(values, sym_map, type_map),
        },
        other => other.clone(),
    }
}

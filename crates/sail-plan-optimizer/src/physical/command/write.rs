// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    ColumnReference, Command, CommandKind, CommandPhysicalRequirements, CommandResultContract,
    Deferred, Expression, ExpressionKind, ExpressionProperties, Origin, PlanGraph, Relation,
    RelationId, RelationKind, RelationSchema, Repartition, RepartitionKind, SchemaBinding, Sort,
    SortOrderExpr, SymbolId, WriteCommand, WriteDistribution,
};

/// Resolves the ordered executable relational input slots selected for `command`.
pub(crate) fn resolve_command_executable_inputs(command: &Command) -> Vec<RelationId> {
    if command.skipped {
        return Vec::new();
    }
    match &command.executable_inputs {
        Deferred::Ready(inputs) => inputs.clone(),
        Deferred::Pending(()) => command.default_executable_inputs(),
    }
}

fn find_input_column_expression(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    schema_bindings: &[SchemaBinding],
    column_name: SymbolId,
    origin: Origin,
) -> PlanResult<sail_plan_core::graph::ExpressionId> {
    let case_sensitive = graph.context().semantic.case_sensitive;
    let mut matched = None;
    let mut i = 0usize;
    while i < input_schema.attributes.len() && matched.is_none() {
        let attr = &input_schema.attributes[i];
        if graph
            .symbols()
            .matches(attr.field.name, column_name, case_sensitive)
        {
            matched = Some((attr.id, attr.field.clone()));
        }
        i += 1;
    }
    if matched.is_none()
        && let Some(target_binding) = schema_bindings.first()
        && target_binding.schema.attributes.len() == input_schema.attributes.len()
    {
        let mut ti = 0usize;
        while ti < target_binding.schema.attributes.len() && matched.is_none() {
            if graph.symbols().matches(
                target_binding.schema.attributes[ti].field.name,
                column_name,
                case_sensitive,
            ) {
                let attr = &input_schema.attributes[ti];
                matched = Some((attr.id, attr.field.clone()));
            }
            ti += 1;
        }
    }
    let Some((attr_id, field)) = matched else {
        return Err(PlanError::InvalidGraph { origin });
    };
    graph.add_expression(Expression {
        kind: ExpressionKind::Column(ColumnReference::Resolved(attr_id)),
        field: Deferred::Ready(field),
        properties: Deferred::Ready(ExpressionProperties {
            volatile: false,
            fallible: false,
            constant: false,
        }),
        origin,
    })
}

fn build_hash_expressions(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    schema_bindings: &[SchemaBinding],
    cols: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<sail_plan_core::graph::ExpressionId>> {
    if cols.is_empty() {
        return Err(PlanError::InvalidGraph { origin });
    }
    let mut hash_exprs = Vec::with_capacity(cols.len());
    let mut ci = 0usize;
    while ci < cols.len() {
        let expr_id =
            find_input_column_expression(graph, input_schema, schema_bindings, cols[ci], origin)?;
        hash_exprs.push(expr_id);
        ci += 1;
    }
    Ok(hash_exprs)
}

fn build_sort_orders(
    graph: &mut PlanGraph,
    input_schema: &RelationSchema,
    schema_bindings: &[SchemaBinding],
    ordering: &[sail_plan_core::graph::WriteSortRequirement],
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut order = Vec::with_capacity(ordering.len());
    let mut oi = 0usize;
    while oi < ordering.len() {
        let item = ordering[oi];
        let expr_id = find_input_column_expression(
            graph,
            input_schema,
            schema_bindings,
            item.column,
            origin,
        )?;
        order.push(SortOrderExpr {
            expression: expr_id,
            ascending: !item.descending,
            nulls_first: item.nulls_first,
            explicit_direction: true,
            explicit_nulls: true,
        });
        oi += 1;
    }
    Ok(order)
}

/// Applies provider-supplied physical distribution and ordering requirements to the primary
/// executable input slot of a command by inserting detached portable `Repartition` and `Sort`
/// operators without modifying `PlanGraph::root`.
pub(crate) fn enforce_command_physical_requirements(
    graph: &mut PlanGraph,
    requirements: &CommandPhysicalRequirements,
    schema_bindings: &[SchemaBinding],
    skipped: bool,
    origin: Origin,
    executable_inputs: &mut [RelationId],
) -> PlanResult<()> {
    if skipped || executable_inputs.is_empty() {
        return Ok(());
    }
    let has_distribution = !matches!(
        requirements.required_distribution,
        WriteDistribution::Unspecified
    );
    let has_ordering = !requirements.required_ordering.is_empty();
    if !has_distribution && !has_ordering {
        return Ok(());
    }
    let mut current = executable_inputs[0];
    let Some(input_schema) = graph.relation_schema(current).cloned() else {
        return Err(PlanError::InvalidGraph { origin });
    };

    match &requirements.required_distribution {
        WriteDistribution::Unspecified => {}
        WriteDistribution::SinglePartition => {
            let mut rel = Relation::new(
                RelationKind::Repartition(Repartition {
                    input: current,
                    kind: RepartitionKind::Coalesce,
                    num_partitions: Some(1),
                }),
                origin,
            );
            rel.schema = Deferred::Ready(input_schema.clone());
            current = graph.add_relation_detached(rel)?;
        }
        WriteDistribution::HashPartitioned(cols) => {
            let hash_exprs = build_hash_expressions(
                graph,
                &input_schema,
                schema_bindings,
                cols.as_slice(),
                origin,
            )?;
            let mut rel = Relation::new(
                RelationKind::Repartition(Repartition {
                    input: current,
                    kind: RepartitionKind::Hash(hash_exprs),
                    num_partitions: None,
                }),
                origin,
            );
            rel.schema = Deferred::Ready(input_schema.clone());
            current = graph.add_relation_detached(rel)?;
        }
    }

    if has_ordering {
        let order = build_sort_orders(
            graph,
            &input_schema,
            schema_bindings,
            requirements.required_ordering.as_slice(),
            origin,
        )?;
        let mut rel = Relation::new(
            RelationKind::Sort(Sort {
                input: current,
                order,
                is_global: false,
                fetch: None,
            }),
            origin,
        );
        rel.schema = Deferred::Ready(input_schema);
        current = graph.add_relation_detached(rel)?;
    }

    executable_inputs[0] = current;
    Ok(())
}

/// Resolves the default portable result contract for `command` when not already set by analysis
/// or host metadata.
pub(crate) fn resolve_command_result_contract(command: &Command) -> CommandResultContract {
    if let Deferred::Ready(existing) = command.result {
        return existing;
    }
    match &command.kind {
        CommandKind::Display(_) | CommandKind::Explain(_) => {
            CommandResultContract::formatted_text()
        }
        CommandKind::Noop => CommandResultContract::empty(),
        CommandKind::Write(write) => match write {
            WriteCommand::Delete(_) | WriteCommand::Update(_) => {
                CommandResultContract::affected_rows()
            }
            WriteCommand::Merge(_) => CommandResultContract::provider_metrics(),
            WriteCommand::Insert(_) | WriteCommand::Truncate(_) | WriteCommand::Load(_) => {
                CommandResultContract::empty()
            }
        },
        CommandKind::Procedure(_) => CommandResultContract::dynamic(),
        CommandKind::Catalog(_)
        | CommandKind::Maintenance(_)
        | CommandKind::Cache(_)
        | CommandKind::Session(_)
        | CommandKind::Streaming(_) => CommandResultContract::dynamic(),
    }
}

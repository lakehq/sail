// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::command::{Command, CommandKind};
use crate::graph::deferred::Deferred;
use crate::graph::expression::{
    AliasSyntax, BetweenSyntax, CastExpression, Expression, ExpressionKind, FunctionCall,
    SelectItem,
};
use crate::graph::id::{CommandId, ExpressionId, RelationId};
use crate::graph::origin::Origin;
use crate::graph::relation::{
    ExchangeDistribution, ExchangeRead, ExchangeWrite, Filter, Project, PushedFilter, Relation,
    RelationKind, Scan, ScanRead, SubqueryAlias,
};
use crate::graph::{PlanGraph, PlanRoot};
use crate::rewrite::expression::{remap_call_arguments, require_mapped_expression};
use crate::rewrite::relation::require_mapped_relation;

impl PlanGraph {
    /// Marks relations reachable from the graph root.
    pub fn reachable_relations(&self) -> Vec<bool> {
        let mut reachable = vec![false; self.relations.len()];
        let mut stack = Vec::new();
        match self.root {
            PlanRoot::Relation(relation_id) => stack.push(relation_id),
            PlanRoot::Command(command_id) => {
                if let Some(command) = self.command(command_id)
                    && let CommandKind::Explain {
                        target: PlanRoot::Relation(relation_id),
                    } = command.kind
                {
                    stack.push(relation_id);
                }
            }
        }
        while let Some(relation_id) = stack.pop() {
            let index = relation_id.0 as usize;
            if index < reachable.len() && !reachable[index] {
                reachable[index] = true;
                if let Some(relation) = self.relation(relation_id)
                    && let Some(input) = relation.kind.single_input()
                {
                    stack.push(input);
                }
            }
        }
        reachable
    }

    /// Marks expressions reachable from the reachable relations (including pushed filters and routing keys).
    pub fn reachable_expressions(&self) -> Vec<bool> {
        let reachable_relations = self.reachable_relations();
        let mut reachable_expressions = vec![false; self.expressions.len()];
        let mut stack = Vec::new();
        for (i, relation) in self.relations.iter().enumerate() {
            if i < reachable_relations.len() && reachable_relations[i] {
                collect_relation_root_expressions(relation, &mut stack);
            }
        }
        while let Some(expression_id) = stack.pop() {
            let index = expression_id.0 as usize;
            if index < reachable_expressions.len() && !reachable_expressions[index] {
                reachable_expressions[index] = true;
                if let Some(expression) = self.expression(expression_id) {
                    expression.push_children(&mut stack);
                }
            }
        }
        reachable_expressions
    }

    /// Compacts the graph from its root, dropping unreachable relations and expressions while
    /// preserving all reachable indices, schemas, resources, and contracts.
    pub fn compact(&self) -> PlanResult<PlanGraph> {
        if !self.is_valid_storage() {
            return Err(PlanError::InvalidStorage {
                origin: Origin::none(),
            });
        }
        let reachable_relations = self.reachable_relations();
        let reachable_expressions = self.reachable_expressions();
        let (expressions, expression_map) =
            self.compact_expressions(reachable_expressions.as_slice())?;
        let (relations, relation_map) =
            self.compact_relations(reachable_relations.as_slice(), expression_map.as_slice())?;

        let mut commands = Vec::new();
        let root = match self.root {
            PlanRoot::Relation(relation_id) => {
                let mapped =
                    require_mapped_relation(relation_map.as_slice(), relation_id, Origin::none())?;
                PlanRoot::Relation(mapped)
            }
            PlanRoot::Command(command_id) => {
                let Some(command) = self.command(command_id) else {
                    return Err(PlanError::InvalidStorage {
                        origin: Origin::none(),
                    });
                };
                let kind = match command.kind {
                    CommandKind::Noop => CommandKind::Noop,
                    CommandKind::Explain {
                        target: PlanRoot::Relation(relation_id),
                    } => {
                        let mapped = require_mapped_relation(
                            relation_map.as_slice(),
                            relation_id,
                            Origin::none(),
                        )?;
                        CommandKind::Explain {
                            target: PlanRoot::Relation(mapped),
                        }
                    }
                    CommandKind::Explain {
                        target: PlanRoot::Command(_),
                    } => {
                        return Err(PlanError::NotImplemented {
                            origin: command.origin,
                        });
                    }
                };
                commands.push(Command {
                    kind,
                    schema: command.schema.clone(),
                    effect: command.effect,
                    origin: command.origin,
                });
                PlanRoot::Command(CommandId(0))
            }
        };

        Ok(PlanGraph {
            root,
            context: self.context.clone(),
            symbols: self.symbols.clone(),
            data_types: self.data_types.clone(),
            values: self.values.clone(),
            expressions,
            relations,
            commands,
            resources: self.resources.clone(),
            next_attribute_id: self.next_attribute_id,
            next_site_id: self.next_site_id,
        })
    }

    fn compact_expressions(
        &self,
        reachable: &[bool],
    ) -> PlanResult<(Vec<Expression>, Vec<Option<ExpressionId>>)> {
        let mut expression_map = vec![None; self.expressions.len()];
        let mut compacted = Vec::new();
        for (i, expression) in self.expressions.iter().enumerate() {
            if i < reachable.len() && reachable[i] {
                let remapped = remap_expression(expression, expression_map.as_slice())?;
                let id = ExpressionId(compacted.len() as u32);
                compacted.push(remapped);
                expression_map[i] = Some(id);
            }
        }
        Ok((compacted, expression_map))
    }

    fn compact_relations(
        &self,
        reachable: &[bool],
        expression_map: &[Option<ExpressionId>],
    ) -> PlanResult<(Vec<Relation>, Vec<Option<RelationId>>)> {
        let mut relation_map = vec![None; self.relations.len()];
        let mut compacted = Vec::new();
        for (i, relation) in self.relations.iter().enumerate() {
            if i < reachable.len() && reachable[i] {
                let remapped = remap_relation(relation, relation_map.as_slice(), expression_map)?;
                let id = RelationId(compacted.len() as u32);
                compacted.push(remapped);
                relation_map[i] = Some(id);
            }
        }
        Ok((compacted, relation_map))
    }
}

fn collect_relation_root_expressions(relation: &Relation, stack: &mut Vec<ExpressionId>) {
    match &relation.kind {
        RelationKind::Scan(scan) => {
            if let Deferred::Ready(read) = &scan.read {
                for filter in &read.pushed_filters {
                    stack.push(filter.expression);
                }
            }
        }
        RelationKind::Project(project) => {
            for item in &project.items {
                if let SelectItem::Expression { expression, .. } = item {
                    stack.push(*expression);
                }
            }
        }
        RelationKind::Filter(filter) => stack.push(filter.predicate),
        RelationKind::ExchangeWrite(write) => {
            if let ExchangeDistribution::Hash { keys, .. } = &write.distribution {
                stack.extend_from_slice(keys.as_slice());
            }
        }
        RelationKind::SubqueryAlias(_)
        | RelationKind::Empty(_)
        | RelationKind::ExchangeRead(_)
        | RelationKind::FragmentInput(_) => {}
    }
}

fn remap_expression(
    expression: &Expression,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Expression> {
    let origin = Origin::none();
    let kind = match &expression.kind {
        ExpressionKind::Literal(typed_value) => ExpressionKind::Literal(*typed_value),
        ExpressionKind::Column(column) => ExpressionKind::Column(column.clone()),
        ExpressionKind::Unary {
            operator,
            expression: child,
        } => ExpressionKind::Unary {
            operator: *operator,
            expression: require_mapped_expression(expression_map, *child, origin)?,
        },
        ExpressionKind::Binary {
            operator,
            left,
            right,
        } => ExpressionKind::Binary {
            operator: *operator,
            left: require_mapped_expression(expression_map, *left, origin)?,
            right: require_mapped_expression(expression_map, *right, origin)?,
        },
        ExpressionKind::Cast(cast) => ExpressionKind::Cast(CastExpression {
            expression: require_mapped_expression(expression_map, cast.expression, origin)?,
            target_type: cast.target_type,
            naming: cast.naming,
            is_try: cast.is_try,
        }),
        ExpressionKind::FunctionCall(call) => {
            let arguments =
                remap_call_arguments(call.arguments.as_slice(), expression_map, origin)?;
            ExpressionKind::FunctionCall(FunctionCall {
                site: call.site,
                function: call.function.clone(),
                arguments,
            })
        }
        ExpressionKind::Alias(alias) => ExpressionKind::Alias(AliasSyntax {
            expression: require_mapped_expression(expression_map, alias.expression, origin)?,
            name: alias.name,
            metadata: alias.metadata.clone(),
        }),
        ExpressionKind::Between(between) => ExpressionKind::Between(BetweenSyntax {
            expression: require_mapped_expression(expression_map, between.expression, origin)?,
            low: require_mapped_expression(expression_map, between.low, origin)?,
            high: require_mapped_expression(expression_map, between.high, origin)?,
            negated: between.negated,
        }),
    };
    Ok(Expression {
        kind,
        field: expression.field.clone(),
        properties: expression.properties,
        origin: expression.origin,
    })
}

fn remap_pushed_filters(
    filters: &[PushedFilter],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<PushedFilter>> {
    let mut pushed = Vec::with_capacity(filters.len());
    for filter in filters {
        let mapped = require_mapped_expression(expression_map, filter.expression, Origin::none())?;
        pushed.push(PushedFilter {
            expression: mapped,
            exact: filter.exact,
        });
    }
    Ok(pushed)
}

fn remap_select_item(
    item: &SelectItem,
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let mapped = require_mapped_expression(expression_map, *expression, Origin::none())?;
            Ok(SelectItem::Expression {
                expression: mapped,
                alias: *alias,
                metadata: metadata.clone(),
            })
        }
        SelectItem::Wildcard { qualifier } => Ok(SelectItem::Wildcard {
            qualifier: qualifier.clone(),
        }),
    }
}

fn remap_select_items(
    items: &[SelectItem],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<SelectItem>> {
    let mut remapped = Vec::with_capacity(items.len());
    for item in items {
        remapped.push(remap_select_item(item, expression_map)?);
    }
    Ok(remapped)
}

fn remap_expression_list(
    keys: &[ExpressionId],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Vec<ExpressionId>> {
    let mut remapped = Vec::with_capacity(keys.len());
    for &key in keys {
        remapped.push(require_mapped_expression(
            expression_map,
            key,
            Origin::none(),
        )?);
    }
    Ok(remapped)
}

fn remap_relation(
    relation: &Relation,
    relation_map: &[Option<RelationId>],
    expression_map: &[Option<ExpressionId>],
) -> PlanResult<Relation> {
    let origin = Origin::none();
    let kind = match &relation.kind {
        RelationKind::Scan(scan) => {
            let read = match &scan.read {
                Deferred::Pending(_) => Deferred::pending(),
                Deferred::Ready(read) => {
                    let pushed_filters =
                        remap_pushed_filters(read.pushed_filters.as_slice(), expression_map)?;
                    Deferred::Ready(ScanRead {
                        projection: read.projection.clone(),
                        pushed_filters,
                        partition_count: read.partition_count,
                    })
                }
            };
            RelationKind::Scan(Scan {
                site: scan.site,
                source: scan.source.clone(),
                snapshot: scan.snapshot.clone(),
                read,
            })
        }
        RelationKind::Project(project) => {
            let items = remap_select_items(project.items.as_slice(), expression_map)?;
            RelationKind::Project(Project {
                input: require_mapped_relation(relation_map, project.input, origin)?,
                items,
            })
        }
        RelationKind::Filter(filter) => RelationKind::Filter(Filter {
            input: require_mapped_relation(relation_map, filter.input, origin)?,
            predicate: require_mapped_expression(expression_map, filter.predicate, origin)?,
        }),
        RelationKind::SubqueryAlias(alias) => RelationKind::SubqueryAlias(SubqueryAlias {
            input: require_mapped_relation(relation_map, alias.input, origin)?,
            alias: alias.alias,
        }),
        RelationKind::Empty(empty) => RelationKind::Empty(*empty),
        RelationKind::ExchangeWrite(write) => {
            let distribution = match &write.distribution {
                ExchangeDistribution::Single => ExchangeDistribution::Single,
                ExchangeDistribution::RoundRobin { partitions } => {
                    ExchangeDistribution::RoundRobin {
                        partitions: *partitions,
                    }
                }
                ExchangeDistribution::Hash { keys, partitions } => {
                    let keys = remap_expression_list(keys.as_slice(), expression_map)?;
                    ExchangeDistribution::Hash {
                        keys,
                        partitions: *partitions,
                    }
                }
            };
            RelationKind::ExchangeWrite(ExchangeWrite {
                input: require_mapped_relation(relation_map, write.input, origin)?,
                distribution,
                mode: write.mode,
                placement: write.placement,
            })
        }
        RelationKind::ExchangeRead(read) => RelationKind::ExchangeRead(ExchangeRead {
            producer: require_mapped_relation(relation_map, read.producer, origin)?,
            mode: read.mode,
        }),
        RelationKind::FragmentInput(input_id) => RelationKind::FragmentInput(*input_id),
    };
    Ok(Relation {
        kind,
        schema: relation.schema.clone(),
        origin: relation.origin,
    })
}

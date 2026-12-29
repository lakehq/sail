// SPDX-License-Identifier: Apache-2.0

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    Aggregate, AggregateMode, BinaryOperator, CallArgument, CaseExpression, CastExpression,
    CastNaming, ColumnReference, CommandKind, DataType, DataTypeId, Deferred, Distinct, Empty,
    Expression, ExpressionId, ExpressionKind, Field, Filter, FunctionCall, FunctionSyntax,
    Generate, GroupingSetExpr, Join, JoinCondition, JoinCriteriaSyntax, JoinKeyPair, JoinKind,
    LateralJoin, Limit, Metadata, Origin, PivotSyntax, PlanGraph, Project, Relation,
    RelationExtension, RelationId, RelationKind, Repartition, RepartitionKind, ResolvedPivotData,
    ResolvedPivotValue, Sample, Schema, SelectItem, SetOperation, Sort, SortOrderExpr,
    SurfaceRelationOp, SymbolId, SymbolTable, TableSampleMethod, Tail, TemporalLiteralKind,
    TimeUnit, TimestampZone, TypedValue, UnaryOperator, UnpivotSyntax, UnresolvedColumn, Value,
    Values, WildcardOptions, WindowItem, WindowRelation, WriteCommand,
};
use sail_plan_core::rewrite::{
    ExpressionRewriter, ExpressionVisitor, RelationRewriter, WalkControl,
    require_mapped_expression, require_mapped_relation, rewrite_expression, rewrite_relations,
    rewrite_relations_without_compact, set_mapped_relation_root, walk_expression_unique,
};
use sail_plan_macro::rule;

use crate::analysis::command::{
    CommandExprRewriter, command_primary_input, reachable_commands_with_expressions,
    rewrite_command_expressions,
};
use crate::analysis::helpers::{
    rebuild_expression_preserving_bound_fn, rebuild_expression_with_mapped_children,
    relation_inputs_unchanged, remap_mapped_opt_expr, remap_mapped_sort_orders,
};

type DesugaredAggregateList = (Vec<ExpressionId>, Vec<Option<SymbolId>>, Vec<SymbolId>);

/// Desugars surface relations and expressions (`SubqueryAlias`, `Hint`, `PlanIdScope`,
/// `SurfaceOp`, `Wildcard`, `Regex`, `Alias`, `MultiAlias`, `Between`, `IsUnknown`, `HAVING`,
/// and generator/window/aggregate extractions) before resolution.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(Desugared),
    preserves(),
)]
pub struct DesugarPlan;

impl DesugarPlan {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let rel_count = graph.relations().len();
        let root_rels = collect_plan_root_relations(&graph);
        let outer_index_sentinel = graph.intern_symbol("__sail_outer_index")?;
        let cmd_ids = reachable_commands_with_expressions(&graph);
        let preserve_wrappers = collect_deferred_command_wrapper_rels(&graph);
        let mut rewriter = DesugarPlanRelationRewriter {
            case_sensitive: graph.context().semantic.case_sensitive,
            group_by_aliases: graph.context().semantic.group_by_aliases,
            group_by_ordinal: graph.context().semantic.group_by_ordinal,
            outer_index_sentinel,
            root_rels,
            preserve_wrappers,
            scopes: vec![None; rel_count],
            mapped_rels: vec![None; rel_count],
        };
        if !cmd_ids.is_empty() {
            let mapped = rewrite_relations_without_compact(&mut graph, &mut rewriter)?;
            desugar_commands(&mut graph, &rewriter, cmd_ids.as_slice())?;
            set_mapped_relation_root(&mut graph, mapped.as_slice())?;
            graph.compact()
        } else {
            rewrite_relations(graph, &mut rewriter)
        }
    }
}

fn desugar_commands(
    graph: &mut PlanGraph,
    rewriter: &DesugarPlanRelationRewriter,
    cmd_ids: &[sail_plan_core::graph::CommandId],
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < cmd_ids.len() {
        let cmd_id = cmd_ids[i];
        let mut cmd_rewriter = DesugarCommandExprRewriter {
            rel_rewriter: rewriter,
        };
        rewrite_command_expressions(graph, cmd_id, &mut cmd_rewriter)?;
        i += 1;
    }
    Ok(())
}

fn scope_info_from_schema_binding(
    binding: &sail_plan_core::graph::SchemaBinding,
    alias_override: Option<SymbolId>,
) -> ScopeInfo {
    let qualifier = match alias_override.or(binding.qualifier) {
        Some(q) => vec![q],
        None => Vec::new(),
    };
    let plan_ids = match binding.plan_id {
        Some(pid) => vec![pid],
        None => Vec::new(),
    };
    let mut columns = Vec::with_capacity(binding.schema.attributes.len());
    let mut i = 0usize;
    while i < binding.schema.attributes.len() {
        let attr = &binding.schema.attributes[i];
        columns.push(ScopedColumn {
            name: attr.field.name,
            qualifier: qualifier.clone(),
            plan_ids: plan_ids.clone(),
            data_type: Some(attr.field.data_type),
            hidden_metadata: false,
            hidden_using_key: false,
            origin: None,
        });
        i += 1;
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn inherit_scope_qualifier_and_plan_ids(info: &mut ScopeInfo, source: &ScopeInfo) {
    if source.columns.is_empty() {
        return;
    }
    let qualifier = source.columns[0].qualifier.clone();
    let plan_ids = source.columns[0].plan_ids.clone();
    let mut i = 0usize;
    while i < info.columns.len() {
        info.columns[i].qualifier = qualifier.clone();
        info.columns[i].plan_ids = plan_ids.clone();
        i += 1;
    }
}

fn merge_evolved_target_relation(
    graph: &PlanGraph,
    command_id: sail_plan_core::graph::CommandId,
    index: u32,
) -> Option<RelationId> {
    let cmd = graph.command(command_id)?;
    match &cmd.kind {
        CommandKind::Write(WriteCommand::Merge(merge)) => match merge.target_schema_binding {
            Some(bound) if bound == index => Some(merge.target.relation),
            _ => None,
        },
        _ => None,
    }
}

fn resolve_scope_input_info(
    graph: &PlanGraph,
    scopes: &[Option<ScopeInfo>],
    command_id: sail_plan_core::graph::CommandId,
    input: sail_plan_core::graph::ScopeInput,
) -> PlanResult<ScopeInfo> {
    match input {
        sail_plan_core::graph::ScopeInput::Relation(rel_id) => {
            Ok(require_scope(scopes, rel_id, Origin::none())?.clone())
        }
        sail_plan_core::graph::ScopeInput::Schema { index, alias } => {
            if let Some(binding) = graph.command_schema_binding(command_id, index) {
                let mut info = scope_info_from_schema_binding(binding, alias);
                if let Some(target_rel) = merge_evolved_target_relation(graph, command_id, index) {
                    let target_scope = require_scope(scopes, target_rel, Origin::none())?;
                    inherit_scope_qualifier_and_plan_ids(&mut info, &target_scope);
                }
                return Ok(info);
            }
            if let Some(primary) = command_primary_input(graph, command_id) {
                return Ok(require_scope(scopes, primary, Origin::none())?.clone());
            }
            Ok(ScopeInfo {
                columns: Vec::new(),
                transparent_parent: None,
            })
        }
    }
}

fn append_remaining_scopes(
    graph: &PlanGraph,
    scopes: &[Option<ScopeInfo>],
    command_id: sail_plan_core::graph::CommandId,
    inputs: &[sail_plan_core::graph::ScopeInput],
    mut combined: ScopeInfo,
) -> PlanResult<ScopeInfo> {
    let mut i = 2usize;
    while i < inputs.len() {
        let next = resolve_scope_input_info(graph, scopes, command_id, inputs[i])?;
        combined = combine_scopes(&combined, &next);
        i += 1;
    }
    Ok(combined)
}

fn combine_scopes(target: &ScopeInfo, source: &ScopeInfo) -> ScopeInfo {
    let mut columns = Vec::with_capacity(target.columns.len() + source.columns.len());
    for col in &target.columns {
        columns.push(col.clone());
    }
    for col in &source.columns {
        columns.push(col.clone());
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

struct DesugarCommandExprRewriter<'a> {
    rel_rewriter: &'a DesugarPlanRelationRewriter,
}

fn scope_has_any_plan_ids(scope: &ScopeInfo) -> bool {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if !scope.columns[i].plan_ids.is_empty() {
            return true;
        }
        i += 1;
    }
    false
}

fn find_unique_column_index_in_scope(
    symbols: &SymbolTable,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<u32> {
    let mut found: Option<u32> = None;
    let mut i = 0usize;
    while i < scope.columns.len() {
        if !scope.columns[i].hidden_metadata
            && !scope.columns[i].hidden_using_key
            && symbols.matches(scope.columns[i].name, name, case_sensitive)
        {
            if found.is_some() {
                return None;
            }
            found = Some(i as u32);
        }
        i += 1;
    }
    found
}

fn scope_contains_visible_column(
    symbols: &SymbolTable,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if !scope.columns[i].hidden_metadata
            && !scope.columns[i].hidden_using_key
            && symbols.matches(scope.columns[i].name, name, case_sensitive)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn disambiguate_spark_connect_merge_columns_functional(
    graph: &mut PlanGraph,
    root: ExpressionId,
    target_scope: &ScopeInfo,
    source_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    if scope_has_any_plan_ids(target_scope) || !scope_has_any_plan_ids(source_scope) {
        return Ok(root);
    }
    let target_len = target_scope.columns.len() as u32;
    let mut rewriter = MergeUnqualifiedDisambiguator {
        target_scope,
        source_scope,
        target_len,
        case_sensitive,
    };
    rewrite_expression(graph, root, true, &mut rewriter)
}

struct MergeUnqualifiedDisambiguator<'a> {
    target_scope: &'a ScopeInfo,
    source_scope: &'a ScopeInfo,
    target_len: u32,
    case_sensitive: bool,
}

impl ExpressionRewriter for MergeUnqualifiedDisambiguator<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let saved_field = expression.field;
        let saved_props = expression.properties;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(mut u))
                if u.qualifier.is_empty()
                    && u.plan_id.is_none()
                    && !u.is_metadata_column
                    && u.resolved_index.is_none() =>
            {
                let slot_opt = if let Some(t_idx) = find_unique_column_index_in_scope(
                    graph.symbols(),
                    self.target_scope,
                    u.name,
                    self.case_sensitive,
                ) {
                    Some(t_idx as usize)
                } else if !scope_contains_visible_column(
                    graph.symbols(),
                    self.target_scope,
                    u.name,
                    self.case_sensitive,
                ) {
                    find_unique_column_index_in_scope(
                        graph.symbols(),
                        self.source_scope,
                        u.name,
                        self.case_sensitive,
                    )
                    .map(|s_idx| (self.target_len + s_idx) as usize)
                } else {
                    None
                };
                if let Some(slot_idx) = slot_opt {
                    u.resolved_index = Some(slot_idx);
                    return graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(u)),
                        origin,
                    ));
                }
                Ok(id)
            }
            ExpressionKind::Lambda(_) => Ok(id),
            other => rebuild_expression_preserving_bound_fn(
                graph,
                other,
                saved_field,
                saved_props,
                mapped,
                origin,
            ),
        }
    }
}

fn collect_deferred_command_wrapper_rels(graph: &PlanGraph) -> Vec<bool> {
    let rel_count = graph.relations().len();
    let mut keep = vec![false; rel_count];
    let cmd_count = graph.commands().len();
    let mut c = 0usize;
    while c < cmd_count {
        if let Some(cmd) = graph.command(sail_plan_core::graph::CommandId(c as u32))
            && cmd.defer_command_expressions
        {
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            let mut j = 0usize;
            while j < inputs.len() {
                mark_wrapper_chain(graph, inputs[j], &mut keep);
                j += 1;
            }
        }
        c += 1;
    }
    keep
}

fn wrapper_child_relation(graph: &PlanGraph, id: RelationId) -> Option<RelationId> {
    let rel = graph.relation(id)?;
    match &rel.kind {
        RelationKind::SubqueryAlias(s) => Some(s.input),
        RelationKind::PlanIdScope(p) => Some(p.input),
        RelationKind::Hint(h) => Some(h.input),
        _ => None,
    }
}

fn mark_wrapper_chain(graph: &PlanGraph, start: RelationId, keep: &mut [bool]) {
    let mut cur = start;
    let mut steps = 0usize;
    let limit = keep.len();
    while steps < limit {
        let idx = cur.0 as usize;
        if idx >= keep.len() {
            break;
        }
        match wrapper_child_relation(graph, cur) {
            Some(child) => {
                keep[idx] = true;
                cur = child;
                steps += 1;
            }
            None => break,
        }
    }
}

impl DesugarCommandExprRewriter<'_> {
    fn rewrite_for_scope(
        &self,
        graph: &mut PlanGraph,
        command_id: sail_plan_core::graph::CommandId,
        expr: ExpressionId,
        scope: &sail_plan_core::graph::ExpressionScope,
    ) -> PlanResult<ExpressionId> {
        let scopes = self.rel_rewriter.scopes.as_slice();
        if scope.inputs.is_empty() {
            let empty_scope = ScopeInfo {
                columns: Vec::new(),
                transparent_parent: None,
            };
            return self
                .rel_rewriter
                .desugar_expression(graph, expr, &empty_scope);
        }
        if scope.inputs.len() == 1 {
            let single = resolve_scope_input_info(graph, scopes, command_id, scope.inputs[0])?;
            return self.rel_rewriter.desugar_expression(graph, expr, &single);
        }
        let first = resolve_scope_input_info(graph, scopes, command_id, scope.inputs[0])?;
        let second = resolve_scope_input_info(graph, scopes, command_id, scope.inputs[1])?;
        let effective_expr = if scope.inputs.len() == 2 {
            disambiguate_spark_connect_merge_columns_functional(
                graph,
                expr,
                &first,
                &second,
                self.rel_rewriter.case_sensitive,
            )?
        } else {
            expr
        };
        let combined = append_remaining_scopes(
            graph,
            scopes,
            command_id,
            scope.inputs.as_slice(),
            combine_scopes(&first, &second),
        )?;
        self.rel_rewriter
            .desugar_expression(graph, effective_expr, &combined)
    }
}

impl CommandExprRewriter for DesugarCommandExprRewriter<'_> {
    fn rewrite_expr(
        &mut self,
        graph: &mut PlanGraph,
        command_id: sail_plan_core::graph::CommandId,
        expr: ExpressionId,
        scope: &sail_plan_core::graph::ExpressionScope,
        _context: sail_plan_core::graph::ExpressionUseContext,
    ) -> PlanResult<ExpressionId> {
        self.rewrite_for_scope(graph, command_id, expr, scope)
    }
}

#[derive(Clone)]
struct ScopedColumn {
    name: SymbolId,
    qualifier: Vec<SymbolId>,
    plan_ids: Vec<i64>,
    data_type: Option<DataTypeId>,
    hidden_metadata: bool,
    hidden_using_key: bool,
    origin: Option<(RelationId, u32)>,
}

impl ScopedColumn {
    fn plain(name: SymbolId) -> Self {
        Self {
            name,
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: None,
            hidden_metadata: false,
            hidden_using_key: false,
            origin: None,
        }
    }

    fn is_hidden(&self) -> bool {
        self.hidden_metadata || self.hidden_using_key
    }

    fn has_plan_id(&self, pid: i64) -> bool {
        for &id in &self.plan_ids {
            if id == pid {
                return true;
            }
        }
        false
    }
}

#[derive(Clone)]
struct ScopeInfo {
    columns: Vec<ScopedColumn>,
    transparent_parent: Option<RelationId>,
}

impl ScopeInfo {
    fn empty() -> Self {
        Self {
            columns: Vec::new(),
            transparent_parent: None,
        }
    }

    fn from_fields(graph: &PlanGraph, fields: &[Field], qualifier: Vec<SymbolId>) -> Self {
        let mut columns = Vec::with_capacity(fields.len());
        for field in fields {
            columns.push(ScopedColumn {
                name: field.name,
                qualifier: qualifier.clone(),
                plan_ids: Vec::new(),
                data_type: Some(field.data_type),
                hidden_metadata: field_is_hidden_metadata(graph, field),
                hidden_using_key: false,
                origin: None,
            });
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    fn from_names(names: &[SymbolId]) -> Self {
        let mut columns = Vec::with_capacity(names.len());
        for &name in names {
            columns.push(ScopedColumn::plain(name));
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    fn renamed_preserving_types(&self, new_names: &[SymbolId]) -> Self {
        let mut columns = Vec::with_capacity(new_names.len());
        let mut i = 0usize;
        while i < new_names.len() {
            let mut col = ScopedColumn::plain(new_names[i]);
            if i < self.columns.len() {
                col.data_type = self.columns[i].data_type;
                col.hidden_metadata = self.columns[i].hidden_metadata;
            }
            columns.push(col);
            i += 1;
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    fn with_transparent_parent(mut self, parent: RelationId) -> Self {
        self.transparent_parent = Some(parent);
        self
    }

    fn with_qualifier(&self, qualifier: Vec<SymbolId>) -> Self {
        let mut columns = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            let next_qualifier = if col.hidden_using_key {
                col.qualifier.clone()
            } else {
                qualifier.clone()
            };
            columns.push(ScopedColumn {
                name: col.name,
                qualifier: next_qualifier,
                plan_ids: col.plan_ids.clone(),
                data_type: col.data_type,
                hidden_metadata: col.hidden_metadata,
                hidden_using_key: col.hidden_using_key,
                origin: col.origin,
            });
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }

    fn with_plan_id(&self, plan_id: i64) -> Self {
        let mut columns = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            let mut plan_ids = col.plan_ids.clone();
            if !col.hidden_using_key && !col.has_plan_id(plan_id) {
                plan_ids.push(plan_id);
            }
            columns.push(ScopedColumn {
                name: col.name,
                qualifier: col.qualifier.clone(),
                plan_ids,
                data_type: col.data_type,
                hidden_metadata: col.hidden_metadata,
                hidden_using_key: col.hidden_using_key,
                origin: col.origin,
            });
        }
        Self {
            columns,
            transparent_parent: self.transparent_parent,
        }
    }

    fn concat_for_join(&self, other: &Self, join_rel_id: RelationId) -> Self {
        let mut columns = Vec::with_capacity(self.columns.len() + other.columns.len());
        for col in &self.columns {
            columns.push(col.clone());
        }
        let mut i = 0usize;
        while i < other.columns.len() {
            let mut col = other.columns[i].clone();
            if let Some(orig) = col.origin
                && scope_has_origin(self.columns.as_slice(), orig)
            {
                let first_pos = find_first_origin_index(other.columns.as_slice(), orig);
                col.origin = Some((join_rel_id, first_pos as u32));
            }
            columns.push(col);
            i += 1;
        }
        Self {
            columns,
            transparent_parent: None,
        }
    }
}

struct DesugarPlanRelationRewriter {
    case_sensitive: bool,
    group_by_aliases: bool,
    group_by_ordinal: bool,
    outer_index_sentinel: SymbolId,
    root_rels: Vec<RelationId>,
    preserve_wrappers: Vec<bool>,
    scopes: Vec<Option<ScopeInfo>>,
    mapped_rels: Vec<Option<RelationId>>,
}

impl RelationRewriter for DesugarPlanRelationRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let origin = relation.origin;
        let rewritten = self.rewrite_relation(graph, id, relation, mapped)?;
        let index = id.0 as usize;
        if let Some(Some(scope)) = self.scopes.get_mut(index) {
            stamp_default_column_origins(scope, id);
        }
        let final_rel = self.maybe_strip_root_hidden_columns(graph, id, rewritten, origin)?;
        if index < self.mapped_rels.len() {
            self.mapped_rels[index] = Some(final_rel);
        }
        Ok(final_rel)
    }
}

impl DesugarPlanRelationRewriter {
    fn maybe_strip_root_hidden_columns(
        &mut self,
        graph: &mut PlanGraph,
        orig_id: RelationId,
        rewritten: RelationId,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        if !contains_relation_id(self.root_rels.as_slice(), orig_id) {
            return Ok(rewritten);
        }
        let index = orig_id.0 as usize;
        let Some(scope) = self.scopes.get(index).and_then(|s| s.clone()) else {
            return Ok(rewritten);
        };
        if !scope_has_hidden_columns(&scope) {
            return Ok(rewritten);
        }
        let (stripped, visible_scope) =
            strip_hidden_columns_from_relation(graph, rewritten, scope, origin)?;
        self.scopes[index] = Some(visible_scope);
        Ok(stripped)
    }
}

impl DesugarPlanRelationRewriter {
    fn rewrite_relation(
        &mut self,
        graph: &mut PlanGraph,
        id: RelationId,
        relation: Relation,
        mapped: &[Option<RelationId>],
    ) -> PlanResult<RelationId> {
        let index = id.0 as usize;
        let origin = relation.origin;
        let is_wrapper = matches!(
            relation.kind,
            RelationKind::SubqueryAlias(_) | RelationKind::PlanIdScope(_) | RelationKind::Hint(_)
        );
        if !is_wrapper
            && !matches!(relation.kind, RelationKind::Scan(_))
            && relation.schema.is_ready()
            && relation_inputs_unchanged(&relation.kind, mapped)
        {
            self.scopes[index] = Some(scope_from_deferred_schema(graph, &relation.schema));
            return Ok(id);
        }
        match relation.kind {
            RelationKind::Scan(scan) => {
                let Deferred::Ready(source_id) = scan.source else {
                    return Err(PlanError::UnresolvedSource { origin });
                };
                let (identifier, fields) = {
                    let source = graph.require_source(source_id, origin)?;
                    let fields = match &relation.schema {
                        Deferred::Ready(rel_schema) => rel_schema.to_schema().fields,
                        Deferred::Pending(_) => source.schema.fields.clone(),
                    };
                    (source.key.identifier, fields)
                };
                let qualifier = split_scan_qualifier(graph, identifier, origin)?;
                let scope = ScopeInfo::from_fields(graph, fields.as_slice(), qualifier);
                self.scopes[index] = Some(scope);
                Ok(id)
            }
            RelationKind::Empty(_) => {
                self.scopes[index] = Some(ScopeInfo::empty());
                Ok(id)
            }
            RelationKind::Range(_) => {
                let id_sym = graph.intern_symbol("id")?;
                self.scopes[index] = Some(ScopeInfo::from_names(&[id_sym]));
                Ok(id)
            }
            RelationKind::LocalRelation(_) | RelationKind::FragmentInput(_) => {
                let scope = scope_from_deferred_schema(graph, &relation.schema);
                self.scopes[index] = Some(scope);
                Ok(id)
            }
            RelationKind::Extension(ext) => {
                let scope = scope_from_deferred_schema(graph, &relation.schema);
                self.scopes[index] = Some(scope);
                let inputs = remap_inputs(mapped, ext.inputs.as_slice(), origin)?;
                graph.add_relation_detached(Relation {
                    kind: RelationKind::Extension(RelationExtension {
                        site: ext.site,
                        kind: ext.kind,
                        payload_id: ext.payload_id,
                        inputs,
                        effect: ext.effect,
                    }),
                    schema: relation.schema,
                    origin,
                })
            }
            RelationKind::Values(values) => {
                let empty_scope = ScopeInfo::empty();
                let rows = self.desugar_value_rows(graph, values.rows.as_slice(), &empty_scope)?;
                let col_count = if rows.is_empty() { 0 } else { rows[0].len() };
                let names = intern_value_col_names(graph, col_count)?;
                self.scopes[index] = Some(ScopeInfo::from_names(names.as_slice()));
                graph.add_relation_detached(Relation::new(
                    RelationKind::Values(Values { rows }),
                    origin,
                ))
            }
            RelationKind::SubqueryAlias(alias) => {
                let keep_wrapper =
                    index < self.preserve_wrappers.len() && self.preserve_wrappers[index];
                let (rewritten, scope) =
                    self.desugar_subquery_alias(graph, alias, mapped, keep_wrapper, origin)?;
                self.scopes[index] = Some(scope);
                Ok(rewritten)
            }
            RelationKind::PlanIdScope(plan_scope) => {
                let mapped_input = require_mapped_relation(mapped, plan_scope.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), plan_scope.input, origin)?;
                self.scopes[index] = Some(
                    input_scope
                        .with_plan_id(plan_scope.plan_id)
                        .with_transparent_parent(plan_scope.input),
                );
                let keep_wrapper =
                    index < self.preserve_wrappers.len() && self.preserve_wrappers[index];
                if keep_wrapper {
                    graph.add_relation_detached(Relation::new(
                        RelationKind::PlanIdScope(sail_plan_core::graph::PlanIdScope {
                            input: mapped_input,
                            plan_id: plan_scope.plan_id,
                        }),
                        origin,
                    ))
                } else {
                    Ok(mapped_input)
                }
            }
            RelationKind::Hint(hint) => {
                let mapped_input = require_mapped_relation(mapped, hint.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), hint.input, origin)?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(hint.input));
                let keep_wrapper =
                    index < self.preserve_wrappers.len() && self.preserve_wrappers[index];
                if keep_wrapper {
                    graph.add_relation_detached(Relation::new(
                        RelationKind::Hint(sail_plan_core::graph::Hint {
                            input: mapped_input,
                            name: hint.name,
                            parameters: hint.parameters,
                        }),
                        origin,
                    ))
                } else {
                    Ok(mapped_input)
                }
            }
            RelationKind::Filter(filter) => {
                let (rewritten, out_scope) = self.desugar_filter(graph, filter, mapped, origin)?;
                self.scopes[index] = Some(out_scope);
                Ok(rewritten)
            }
            RelationKind::Project(project) => {
                let mapped_input = require_mapped_relation(mapped, project.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), project.input, origin)?;
                let (rewritten, mut output_scope, has_global_agg) = self.desugar_project(
                    graph,
                    mapped_input,
                    project.items.as_slice(),
                    &input_scope,
                    origin,
                )?;
                if let Deferred::Ready(ref rel_schema) = relation.schema {
                    fill_scope_types_from_schema(&mut output_scope, rel_schema);
                }
                let final_scope = if has_global_agg {
                    output_scope
                } else {
                    output_scope.with_transparent_parent(project.input)
                };
                self.scopes[index] = Some(final_scope);
                Ok(rewritten)
            }
            RelationKind::Join(join) => {
                let (rewritten, output_scope) =
                    self.desugar_join(graph, id, join, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::LateralJoin(join) => {
                let (rewritten, output_scope) =
                    self.desugar_lateral_join(graph, id, join, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Aggregate(agg) => {
                let (rewritten, output_scope) =
                    self.desugar_aggregate(graph, agg, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Window(window) => {
                let (rewritten, output_scope) =
                    self.desugar_window_relation(graph, window, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Sort(sort) => {
                let (rewritten, out_scope) = self.desugar_sort(graph, sort, mapped, origin)?;
                self.scopes[index] = Some(out_scope);
                Ok(rewritten)
            }
            RelationKind::Limit(limit) => {
                let (rewritten, output_scope) = self.desugar_limit(graph, limit, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Distinct(distinct) => {
                let (rewritten, output_scope) =
                    self.desugar_distinct(graph, distinct, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::SetOperation(op) => {
                let (rewritten, output_scope) =
                    self.desugar_set_operation(graph, op, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Generate(gen_node) => {
                let (rewritten, output_scope) =
                    self.desugar_generate(graph, gen_node, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Repartition(rep) => {
                let (rewritten, output_scope) =
                    self.desugar_repartition(graph, rep, mapped, origin)?;
                self.scopes[index] = Some(output_scope);
                Ok(rewritten)
            }
            RelationKind::Sample(sample) => {
                let input = require_mapped_relation(mapped, sample.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), sample.input, origin)?;
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::Sample(Sample {
                        input,
                        lower_bound_bits: sample.lower_bound_bits,
                        upper_bound_bits: sample.upper_bound_bits,
                        with_replacement: sample.with_replacement,
                        seed: sample.seed,
                        deterministic_order: sample.deterministic_order,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope);
                Ok(rewritten)
            }
            RelationKind::Tail(tail) => {
                let input = require_mapped_relation(mapped, tail.input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), tail.input, origin)?;
                let limit = self.desugar_expression(graph, tail.limit, &input_scope)?;
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::Tail(Tail {
                        input,
                        limit,
                        resolved_limit: tail.resolved_limit,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope);
                Ok(rewritten)
            }
            RelationKind::MonotonicId(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let mut input_scope = require_scope(self.scopes.as_slice(), node.input, origin)?;
                input_scope
                    .columns
                    .push(ScopedColumn::plain(node.column_name));
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::MonotonicId(sail_plan_core::graph::MonotonicId {
                        input,
                        column_name: node.column_name,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(node.input));
                Ok(rewritten)
            }
            RelationKind::SparkPartitionId(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let mut input_scope = require_scope(self.scopes.as_slice(), node.input, origin)?;
                input_scope
                    .columns
                    .push(ScopedColumn::plain(node.column_name));
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::SparkPartitionId(sail_plan_core::graph::SparkPartitionId {
                        input,
                        column_name: node.column_name,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(node.input));
                Ok(rewritten)
            }
            RelationKind::SeededRandom(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let mut input_scope = require_scope(self.scopes.as_slice(), node.input, origin)?;
                input_scope
                    .columns
                    .push(ScopedColumn::plain(node.column_name));
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::SeededRandom(sail_plan_core::graph::SeededRandom {
                        input,
                        column_name: node.column_name,
                        seed: node.seed,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(input_scope.with_transparent_parent(node.input));
                Ok(rewritten)
            }
            RelationKind::SchemaPivot(node) => {
                let input = require_mapped_relation(mapped, node.input, origin)?;
                let scope = ScopeInfo::from_names(node.names.as_slice());
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::SchemaPivot(sail_plan_core::graph::SchemaPivot {
                        input,
                        names: node.names,
                        values: node.values,
                    }),
                    origin,
                ))?;
                self.scopes[index] = Some(scope);
                Ok(rewritten)
            }
            RelationKind::SurfaceOp(op) => {
                let (rewritten, scope) = self.desugar_surface_op(graph, op, mapped, origin)?;
                self.scopes[index] = Some(scope);
                Ok(rewritten)
            }
            RelationKind::WithCtes(_)
            | RelationKind::WithRelations(_)
            | RelationKind::WithParameters(_)
            | RelationKind::NamedWindows(_)
            | RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_) => Err(PlanError::ConstraintViolation { origin }),
        }
    }
}

fn is_hidden_metadata_key(graph: &PlanGraph, key: SymbolId) -> bool {
    match graph.symbols().get(key) {
        Some(s) => s == "__sail_hidden_metadata",
        None => false,
    }
}

fn field_is_hidden_metadata(graph: &PlanGraph, field: &Field) -> bool {
    let mut i = 0usize;
    while i < field.metadata.entries.len() {
        let key = field.metadata.entries[i].key;
        if is_hidden_metadata_key(graph, key) {
            return true;
        }
        i += 1;
    }
    false
}

fn scope_from_deferred_schema(
    graph: &PlanGraph,
    schema: &Deferred<sail_plan_core::graph::RelationSchema>,
) -> ScopeInfo {
    match schema {
        Deferred::Ready(schema) => scope_from_relation_schema(graph, schema),
        Deferred::Pending(_) => ScopeInfo::empty(),
    }
}

impl DesugarPlanRelationRewriter {
    fn desugar_subquery_alias(
        &self,
        graph: &mut PlanGraph,
        alias: sail_plan_core::graph::SubqueryAlias,
        mapped: &[Option<RelationId>],
        keep_wrapper: bool,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, alias.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), alias.input, origin)?;
        let raw_alias = alias.alias;
        let raw_qualifier = alias.qualifier.clone();
        let mut qualifier = alias.qualifier;
        qualifier.push(raw_alias);
        if alias.columns.is_empty() {
            let rewritten = if keep_wrapper {
                graph.add_relation_detached(Relation::new(
                    RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
                        input: mapped_input,
                        alias: raw_alias,
                        qualifier: raw_qualifier,
                        columns: Vec::new(),
                    }),
                    origin,
                ))?
            } else {
                mapped_input
            };
            Ok((rewritten, input_scope.with_qualifier(qualifier)))
        } else {
            let visible_count = count_visible_columns(input_scope.columns.as_slice());
            if alias.columns.len() != visible_count {
                return Err(PlanError::InvalidProjection { origin });
            }
            let items = build_visible_rename_projection_items(
                graph,
                input_scope.columns.as_slice(),
                alias.columns.as_slice(),
                origin,
            )?;
            let proj = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: mapped_input,
                    items,
                }),
                origin,
            ))?;
            let rewritten = if keep_wrapper {
                graph.add_relation_detached(Relation::new(
                    RelationKind::SubqueryAlias(sail_plan_core::graph::SubqueryAlias {
                        input: proj,
                        alias: raw_alias,
                        qualifier: raw_qualifier,
                        columns: Vec::new(),
                    }),
                    origin,
                ))?
            } else {
                proj
            };
            let renamed_scope = renamed_visible_scope(&input_scope, alias.columns.as_slice())
                .with_qualifier(qualifier);
            Ok((rewritten, renamed_scope))
        }
    }

    fn desugar_join(
        &self,
        graph: &mut PlanGraph,
        join_rel_id: RelationId,
        join: Join,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_scope = require_scope(self.scopes.as_slice(), join.left, origin)?;
        let right_scope = require_scope(self.scopes.as_slice(), join.right, origin)?;
        if !matches!(
            join.kind,
            JoinKind::LeftSemi
                | JoinKind::LeftAnti
                | JoinKind::RightSemi
                | JoinKind::RightAnti
                | JoinKind::LeftMark
                | JoinKind::RightMark
        ) {
            match &join.condition {
                Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                    return self.desugar_using_join(
                        graph,
                        left,
                        right,
                        join.kind,
                        names.as_slice(),
                        &left_scope,
                        &right_scope,
                        join.join_data_type,
                        join.strategy,
                        origin,
                    );
                }
                Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                    let common = find_natural_join_names(
                        graph,
                        &left_scope,
                        &right_scope,
                        self.case_sensitive,
                    );
                    return self.desugar_using_join(
                        graph,
                        left,
                        right,
                        join.kind,
                        common.as_slice(),
                        &left_scope,
                        &right_scope,
                        join.join_data_type,
                        join.strategy,
                        origin,
                    );
                }
                _ => {}
            }
        }
        let combined_scope = left_scope.concat_for_join(&right_scope, join_rel_id);
        let condition = match join.condition {
            Deferred::Pending(JoinCriteriaSyntax::On(expr)) => {
                let expr = self.desugar_expression(graph, expr, &combined_scope)?;
                Deferred::Pending(JoinCriteriaSyntax::On(expr))
            }
            Deferred::Pending(other) => Deferred::Pending(other),
            Deferred::Ready(cond) => {
                let equi_keys = self.desugar_join_keys(
                    graph,
                    cond.equi_keys.as_slice(),
                    &left_scope,
                    &right_scope,
                )?;
                let filter = match cond.filter {
                    Some(f) => Some(self.desugar_expression(graph, f, &combined_scope)?),
                    None => None,
                };
                Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter,
                    null_aware: cond.null_aware,
                })
            }
        };
        let output_scope = compute_join_scope(
            graph,
            join_rel_id,
            join.kind,
            &condition,
            &left_scope,
            &right_scope,
            self.case_sensitive,
        );
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Join(Join {
                left,
                right,
                kind: join.kind,
                condition,
                join_data_type: join.join_data_type,
                strategy: join.strategy,
            }),
            origin,
        ))?;
        Ok((rewritten, output_scope))
    }

    #[expect(clippy::too_many_arguments)]
    fn desugar_using_join(
        &self,
        graph: &mut PlanGraph,
        left: RelationId,
        right: RelationId,
        kind: JoinKind,
        using_names: &[SymbolId],
        left_scope: &ScopeInfo,
        right_scope: &ScopeInfo,
        join_data_type: Option<sail_plan_core::graph::JoinDataType>,
        strategy: Deferred<sail_plan_core::graph::JoinStrategy>,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let dedup_names = dedup_symbol_list(graph, using_names, self.case_sensitive);
        let (left_key_indices, right_key_indices) = resolve_using_key_indices(
            graph,
            dedup_names.as_slice(),
            left_scope,
            right_scope,
            self.case_sensitive,
            origin,
        )?;
        let equi_keys = build_using_equi_keys(
            graph,
            left_key_indices.as_slice(),
            right_key_indices.as_slice(),
            left_scope,
            right_scope,
            origin,
        )?;
        let join_id = graph.add_relation_detached(Relation::new(
            RelationKind::Join(Join {
                left,
                right,
                kind,
                condition: Deferred::Ready(JoinCondition {
                    equi_keys,
                    filter: None,
                    null_aware: false,
                }),
                join_data_type,
                strategy,
            }),
            origin,
        ))?;
        let coalesce_sym = graph.intern_symbol("coalesce")?;
        let left_len = left_scope.columns.len();
        let mut proj_items = Vec::new();
        let mut out_cols = Vec::new();
        append_using_merged_key_items(
            graph,
            kind,
            coalesce_sym,
            dedup_names.as_slice(),
            left_key_indices.as_slice(),
            right_key_indices.as_slice(),
            left_scope,
            right_scope,
            left_len,
            origin,
            &mut proj_items,
            &mut out_cols,
        )?;
        append_using_side_items(
            graph,
            left_scope.columns.as_slice(),
            0,
            dedup_names.as_slice(),
            left_key_indices.as_slice(),
            self.case_sensitive,
            origin,
            &mut proj_items,
            &mut out_cols,
        )?;
        append_using_side_items(
            graph,
            right_scope.columns.as_slice(),
            left_len,
            dedup_names.as_slice(),
            right_key_indices.as_slice(),
            self.case_sensitive,
            origin,
            &mut proj_items,
            &mut out_cols,
        )?;
        let proj_id = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: join_id,
                items: proj_items,
            }),
            origin,
        ))?;
        Ok((
            proj_id,
            ScopeInfo {
                columns: out_cols,
                transparent_parent: None,
            },
        ))
    }

    fn desugar_lateral_join(
        &self,
        graph: &mut PlanGraph,
        join_rel_id: RelationId,
        join: LateralJoin,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let left = require_mapped_relation(mapped, join.left, origin)?;
        let right = require_mapped_relation(mapped, join.right, origin)?;
        let left_scope = require_scope(self.scopes.as_slice(), join.left, origin)?;
        let right_scope = require_scope(self.scopes.as_slice(), join.right, origin)?;
        let combined = left_scope.concat_for_join(&right_scope, join_rel_id);
        let condition = match join.condition {
            Some(c) => Some(self.desugar_expression(graph, c, &combined)?),
            None => None,
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::LateralJoin(LateralJoin {
                left,
                right,
                kind: join.kind,
                condition,
            }),
            origin,
        ))?;
        Ok((rewritten, combined))
    }

    fn desugar_aggregate_grouping(
        &self,
        graph: &mut PlanGraph,
        grouping: Vec<ExpressionId>,
        aggregates: &[ExpressionId],
        explicit_aliases: &[Option<SymbolId>],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<Vec<ExpressionId>> {
        if grouping.len() == 1
            && is_group_by_all_keyword(
                graph,
                grouping[0],
                input_scope,
                explicit_aliases,
                self.case_sensitive,
                self.group_by_aliases,
            )?
        {
            return Ok(collect_non_aggregate_grouping_exprs(
                graph,
                aggregates,
                explicit_aliases,
                input_scope,
                self.case_sensitive,
            ));
        }
        let expand_opts = GroupingExpandOptions {
            case_sensitive: self.case_sensitive,
            group_by_aliases: self.group_by_aliases,
            group_by_ordinal: self.group_by_ordinal,
        };
        expand_grouping_ordinals_and_aliases(
            graph,
            grouping,
            aggregates,
            explicit_aliases,
            input_scope,
            expand_opts,
            origin,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn desugar_aggregate_having(
        &self,
        graph: &mut PlanGraph,
        having: Option<ExpressionId>,
        input_scope: &ScopeInfo,
        aggregates: &[ExpressionId],
        explicit_aliases: &[Option<SymbolId>],
        flat_grouping: &[ExpressionId],
        extracted_part_ops: &[(PartitionOpKind, SymbolId)],
        extracted_windows: &[(ExpressionId, SymbolId)],
        pure_aggs: &mut Vec<ExpressionId>,
        pure_aliases: &mut Vec<Option<SymbolId>>,
        origin: Origin,
    ) -> PlanResult<Option<ExpressionId>> {
        let Some(having) = having else {
            return Ok(None);
        };
        let desugared_having = self.desugar_expression(graph, having, input_scope)?;
        let desugared_having =
            replace_existing_partition_ops(graph, desugared_having, extracted_part_ops)?;
        let desugared_having = rewrite_having_window_generators(
            graph,
            desugared_having,
            extracted_windows,
            self.case_sensitive,
        )?;
        let desugared_having = substitute_having_select_aliases(
            graph,
            desugared_having,
            aggregates,
            explicit_aliases,
            flat_grouping,
            input_scope,
            self.case_sensitive,
        )?;
        let h = replace_aggregates_with_columns(
            graph,
            desugared_having,
            pure_aggs,
            pure_aliases,
            origin,
        )?;
        let h = replace_grouping_exprs_with_indexed_cols(
            graph,
            h,
            flat_grouping,
            self.case_sensitive,
            origin,
        )?;
        Ok(Some(h))
    }

    fn apply_optional_having_filter(
        graph: &mut PlanGraph,
        agg_id: RelationId,
        rewritten_having: Option<ExpressionId>,
        origin: Origin,
    ) -> PlanResult<RelationId> {
        let Some(pred) = rewritten_having else {
            return Ok(agg_id);
        };
        let (filter_input, pred, _) = extract_partition_ops_from_expr(graph, agg_id, pred, origin)?;
        graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: filter_input,
                predicate: pred,
            }),
            origin,
        ))
    }

    fn maybe_append_grouping_passthrough(
        graph: &mut PlanGraph,
        with_grouping_expressions: bool,
        flat_grouping: &[ExpressionId],
        grouping_aliases: &[Option<SymbolId>],
        origin: Origin,
        proj_items: &mut Vec<SelectItem>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        if with_grouping_expressions {
            append_grouping_passthrough_items(
                graph,
                flat_grouping,
                grouping_aliases,
                origin,
                proj_items,
                output_names,
            )?;
        }
        Ok(())
    }

    fn desugar_aggregate(
        &self,
        graph: &mut PlanGraph,
        agg: Aggregate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, agg.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), agg.input, origin)?;
        let grouping_aliases = extract_grouping_explicit_aliases(graph, agg.grouping.as_slice());
        let raw_grouping = self.desugar_expr_list(graph, agg.grouping.as_slice(), &input_scope)?;
        let (aggregates, explicit_aliases, agg_names) =
            self.desugar_aggregate_list(graph, agg.aggregates.as_slice(), &input_scope, origin)?;
        let grouping = self.desugar_aggregate_grouping(
            graph,
            raw_grouping,
            aggregates.as_slice(),
            explicit_aliases.as_slice(),
            &input_scope,
            origin,
        )?;
        let (input, grouping, aggregates, extracted_part_ops) =
            extract_partition_ops_from_aggregate(graph, input, grouping, aggregates, origin)?;
        let (input, grouping, aggregates, extracted_windows) =
            extract_window_generators_from_aggregate(
                graph,
                input,
                grouping,
                aggregates,
                self.case_sensitive,
                origin,
            )?;
        let flat_grouping =
            flatten_desugar_grouping(graph, grouping.as_slice(), self.case_sensitive);
        let has_grouping_alias = has_any_grouping_alias(grouping_aliases.as_slice());
        let has_grouping_sets = has_any_grouping_set_expr(graph, grouping.as_slice());

        if agg.with_grouping_expressions
            && agg.having.is_none()
            && !has_grouping_alias
            && all_bare_aggregate_calls(graph, aggregates.as_slice())
        {
            return desugar_aggregate_bare(
                graph,
                input,
                grouping,
                flat_grouping,
                aggregates,
                explicit_aliases,
                agg_names,
                agg.mode,
                &input_scope,
                !has_grouping_sets,
                origin,
            );
        }

        self.desugar_aggregate_mixed(
            graph,
            input,
            grouping,
            flat_grouping,
            grouping_aliases,
            aggregates,
            explicit_aliases,
            agg_names,
            agg.having,
            agg.with_grouping_expressions,
            agg.mode,
            extracted_part_ops,
            extracted_windows,
            &input_scope,
            !has_grouping_sets,
            origin,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn desugar_aggregate_mixed(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        grouping: Vec<ExpressionId>,
        flat_grouping: Vec<ExpressionId>,
        grouping_aliases: Vec<Option<SymbolId>>,
        aggregates: Vec<ExpressionId>,
        explicit_aliases: Vec<Option<SymbolId>>,
        agg_names: Vec<SymbolId>,
        having: Option<ExpressionId>,
        with_grouping_expressions: bool,
        mode: AggregateMode,
        extracted_part_ops: Vec<(PartitionOpKind, SymbolId)>,
        extracted_windows: Vec<(ExpressionId, SymbolId)>,
        input_scope: &ScopeInfo,
        include_grouping_in_scope: bool,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        // Mixed aggregate/projection list (e.g. `SELECT k, SUM(v) FROM t GROUP BY k` or
        // `SELECT SUM(v) + 1 FROM t`): extract pure aggregate calls into `Aggregate` and project.
        let mut pure_aggs = Vec::new();
        let mut pure_aliases = Vec::new();
        let mut proj_items = Vec::new();
        let mut output_names = Vec::new();
        Self::maybe_append_grouping_passthrough(
            graph,
            with_grouping_expressions,
            flat_grouping.as_slice(),
            grouping_aliases.as_slice(),
            origin,
            &mut proj_items,
            &mut output_names,
        )?;
        extract_mixed_aggregate_items(
            graph,
            aggregates.as_slice(),
            explicit_aliases.as_slice(),
            agg_names.as_slice(),
            flat_grouping.as_slice(),
            self.case_sensitive,
            origin,
            &mut pure_aggs,
            &mut pure_aliases,
            &mut proj_items,
            &mut output_names,
        )?;
        let rewritten_having = self.desugar_aggregate_having(
            graph,
            having,
            input_scope,
            aggregates.as_slice(),
            explicit_aliases.as_slice(),
            flat_grouping.as_slice(),
            extracted_part_ops.as_slice(),
            extracted_windows.as_slice(),
            &mut pure_aggs,
            &mut pure_aliases,
            origin,
        )?;
        let agg_id = graph.add_relation_detached(Relation::new(
            RelationKind::Aggregate(Aggregate {
                input,
                grouping,
                aggregates: pure_aggs,
                aggregate_aliases: pure_aliases,
                having: None,
                with_grouping_expressions: true,
                mode,
                slot_mapping: None,
            }),
            origin,
        ))?;
        let filtered = Self::apply_optional_having_filter(graph, agg_id, rewritten_having, origin)?;
        let (windowed, proj_items, output_names) = finish_mixed_aggregate_projection(
            graph,
            filtered,
            proj_items,
            output_names,
            self.case_sensitive,
            origin,
        )?;
        let out_scope = build_mixed_aggregate_output_scope(
            graph,
            with_grouping_expressions,
            flat_grouping.as_slice(),
            grouping_aliases.as_slice(),
            proj_items.as_slice(),
            output_names.as_slice(),
            input_scope,
            include_grouping_in_scope,
        );
        let project = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: windowed,
                items: proj_items,
            }),
            origin,
        ))?;
        Ok((project, out_scope))
    }

    fn desugar_window_relation(
        &self,
        graph: &mut PlanGraph,
        window: WindowRelation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, window.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), window.input, origin)?;
        let items = self.desugar_window_items(graph, window.items.as_slice(), &input_scope)?;
        let mut out_scope = input_scope.with_transparent_parent(window.input);
        for item in &items {
            out_scope.columns.push(ScopedColumn::plain(item.alias));
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Window(WindowRelation { input, items }),
            origin,
        ))?;
        Ok((rewritten, out_scope))
    }

    fn desugar_limit(
        &self,
        graph: &mut PlanGraph,
        limit: Limit,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, limit.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), limit.input, origin)?;
        let skip = match limit.skip {
            Some(e) => Some(self.desugar_expression(graph, e, &input_scope)?),
            None => None,
        };
        let fetch = match limit.fetch {
            Some(e) => Some(self.desugar_expression(graph, e, &input_scope)?),
            None => None,
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Limit(Limit {
                input,
                skip,
                fetch,
                resolved_skip: limit.resolved_skip,
                resolved_fetch: limit.resolved_fetch,
            }),
            origin,
        ))?;
        Ok((rewritten, input_scope.with_transparent_parent(limit.input)))
    }

    fn desugar_distinct(
        &self,
        graph: &mut PlanGraph,
        distinct: Distinct,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, distinct.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), distinct.input, origin)?;
        let is_on = distinct.on_exprs.is_some();
        let on_exprs = match distinct.on_exprs {
            Some(exprs) => Some(self.desugar_expr_list(graph, exprs.as_slice(), &input_scope)?),
            None => {
                if scope_has_hidden_columns(&input_scope)
                    && count_visible_columns(input_scope.columns.as_slice()) > 0
                {
                    Some(build_visible_indexed_column_expr_list(
                        graph,
                        input_scope.columns.as_slice(),
                        origin,
                    )?)
                } else {
                    None
                }
            }
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Distinct(Distinct { input, on_exprs }),
            origin,
        ))?;
        let mut out_scope = input_scope;
        if is_on {
            out_scope.transparent_parent = Some(distinct.input);
        } else {
            out_scope.transparent_parent = None;
        }
        Ok((rewritten, out_scope))
    }

    fn desugar_set_operation(
        &self,
        graph: &mut PlanGraph,
        op: SetOperation,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let left = require_mapped_relation(mapped, op.left, origin)?;
        let right = require_mapped_relation(mapped, op.right, origin)?;
        let left_scope = require_scope(self.scopes.as_slice(), op.left, origin)?;
        let right_scope = require_scope(self.scopes.as_slice(), op.right, origin)?;
        let (left, left_scope) =
            strip_hidden_columns_from_relation(graph, left, left_scope, origin)?;
        let (right, right_scope) =
            strip_hidden_columns_from_relation(graph, right, right_scope, origin)?;
        let mut output_scope = if op.by_name && op.allow_missing_columns {
            merge_set_op_scope(graph, &left_scope, &right_scope, self.case_sensitive)
        } else {
            left_scope
        };
        output_scope.transparent_parent = None;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::SetOperation(SetOperation {
                left,
                right,
                kind: op.kind,
                is_all: op.is_all,
                by_name: op.by_name,
                allow_missing_columns: op.allow_missing_columns,
            }),
            origin,
        ))?;
        Ok((rewritten, output_scope))
    }

    fn desugar_generate(
        &self,
        graph: &mut PlanGraph,
        gen_node: Generate,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, gen_node.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), gen_node.input, origin)?;
        let generator = self.desugar_expression(graph, gen_node.generator, &input_scope)?;
        let (work_input, generator, extra_part_cols) =
            extract_partition_ops_from_expr(graph, input, generator, origin)?;
        let mut out_scope = input_scope.clone().with_transparent_parent(gen_node.input);
        let qualifier = match gen_node.qualifier {
            Some(q) => vec![q],
            None => Vec::new(),
        };
        for &col_name in &gen_node.column_names {
            out_scope.columns.push(ScopedColumn {
                name: col_name,
                qualifier: qualifier.clone(),
                plan_ids: Vec::new(),
                data_type: None,
                hidden_metadata: false,
                hidden_using_key: false,
                origin: None,
            });
        }
        let generated = graph.add_relation_detached(Relation::new(
            RelationKind::Generate(Generate {
                input: work_input,
                generator,
                outer: gen_node.outer,
                qualifier: gen_node.qualifier,
                column_names: gen_node.column_names.clone(),
            }),
            origin,
        ))?;
        let rewritten = if extra_part_cols > 0 {
            trim_generate_partition_op_cols(
                graph,
                generated,
                input_scope.columns.as_slice(),
                extra_part_cols,
                gen_node.column_names.as_slice(),
                origin,
            )?
        } else {
            generated
        };
        Ok((rewritten, out_scope))
    }

    fn desugar_repartition(
        &self,
        graph: &mut PlanGraph,
        rep: Repartition,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input = require_mapped_relation(mapped, rep.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), rep.input, origin)?;
        let (rep_input, kind, extra_part_cols) = match rep.kind {
            RepartitionKind::RoundRobin => (input, RepartitionKind::RoundRobin, 0),
            RepartitionKind::Coalesce => (input, RepartitionKind::Coalesce, 0),
            RepartitionKind::Hash(exprs) => {
                let desugared = self.desugar_expr_list(graph, exprs.as_slice(), &input_scope)?;
                let (next_input, rewritten_exprs, extra) =
                    extract_partition_ops_from_expr_list(graph, input, desugared, origin)?;
                (next_input, RepartitionKind::Hash(rewritten_exprs), extra)
            }
        };
        let mut rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Repartition(Repartition {
                input: rep_input,
                kind,
                num_partitions: rep.num_partitions,
            }),
            origin,
        ))?;
        if extra_part_cols > 0 {
            let restore_items = build_passthrough_items_by_index(
                graph,
                input_scope.columns.as_slice(),
                input_scope.columns.len(),
                origin,
            )?;
            rewritten = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: rewritten,
                    items: restore_items,
                }),
                origin,
            ))?;
        }
        Ok((rewritten, input_scope.with_transparent_parent(rep.input)))
    }

    fn desugar_filter(
        &self,
        graph: &mut PlanGraph,
        filter: Filter,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, filter.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), filter.input, origin)?;
        let (work_input, work_scope, recovered) = self.recover_missing_inputs(
            graph,
            filter.input,
            mapped_input,
            &input_scope,
            &[filter.predicate],
            mapped,
            false,
            origin,
        )?;
        let recovered_start = if recovered {
            Some(input_scope.columns.len())
        } else {
            None
        };
        let predicate = self.desugar_expression_with_recovered(
            graph,
            filter.predicate,
            &work_scope,
            recovered_start,
        )?;
        let (work_input, predicate, extra_part_cols) =
            extract_partition_ops_from_expr(graph, work_input, predicate, origin)?;
        let (work_input, predicate, extra_win_cols) =
            extract_windows_from_filter_expr(graph, work_input, predicate, origin)?;
        let filtered = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: work_input,
                predicate,
            }),
            origin,
        ))?;
        if recovered || extra_part_cols > 0 || extra_win_cols > 0 {
            let orig_len = input_scope.columns.len();
            let restore_items = build_passthrough_items_by_index(
                graph,
                input_scope.columns.as_slice(),
                orig_len,
                origin,
            )?;
            let restored = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: filtered,
                    items: restore_items,
                }),
                origin,
            ))?;
            Ok((restored, input_scope.with_transparent_parent(filter.input)))
        } else {
            Ok((filtered, input_scope.with_transparent_parent(filter.input)))
        }
    }

    fn desugar_sort(
        &self,
        graph: &mut PlanGraph,
        sort: Sort,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, sort.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), sort.input, origin)?;
        let mut raw_exprs = Vec::with_capacity(sort.order.len());
        for o in &sort.order {
            raw_exprs.push(o.expression);
        }
        let (work_input, work_scope, recovered) = self.recover_missing_inputs(
            graph,
            sort.input,
            mapped_input,
            &input_scope,
            raw_exprs.as_slice(),
            mapped,
            true,
            origin,
        )?;
        let recovered_start = if recovered {
            Some(input_scope.columns.len())
        } else {
            None
        };
        let order = self.desugar_sort_orders_with_recovered(
            graph,
            sort.order.as_slice(),
            &work_scope,
            recovered_start,
        )?;
        let (work_input, order, extra_agg_cols) = resolve_sort_over_aggregate(
            graph,
            work_input,
            order,
            &work_scope,
            self.case_sensitive,
            origin,
        )?;
        let (work_input, order, extra_part_cols) =
            extract_partition_ops_from_sort_orders(graph, work_input, order, origin)?;
        let sorted = graph.add_relation_detached(Relation::new(
            RelationKind::Sort(Sort {
                input: work_input,
                order,
                is_global: sort.is_global,
                fetch: sort.fetch,
            }),
            origin,
        ))?;
        if recovered || extra_agg_cols > 0 || extra_part_cols > 0 {
            let orig_len = input_scope.columns.len();
            let restore_items = build_passthrough_items_by_index(
                graph,
                input_scope.columns.as_slice(),
                orig_len,
                origin,
            )?;
            let restored = graph.add_relation_detached(Relation::new(
                RelationKind::Project(Project {
                    input: sorted,
                    items: restore_items,
                }),
                origin,
            ))?;
            Ok((restored, input_scope.with_transparent_parent(sort.input)))
        } else {
            Ok((sorted, input_scope.with_transparent_parent(sort.input)))
        }
    }
    fn desugar_project(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        items: &[SelectItem],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo, bool)> {
        let mut desugared = Vec::new();
        let mut item_multi_aliases: Vec<Option<Vec<SymbolId>>> = Vec::new();
        let mut output_names = Vec::new();
        let has_hidden_meta = scope_has_hidden_metadata(input_scope);
        let mut prior_aliases: Vec<SymbolId> = Vec::new();
        for (i, item) in items.iter().enumerate() {
            self.desugar_project_item_step(
                graph,
                item,
                input_scope,
                i,
                has_hidden_meta,
                origin,
                &mut prior_aliases,
                &mut desugared,
                &mut item_multi_aliases,
                &mut output_names,
            )?;
        }

        let orig_input = input;
        // Extract any generator calls (single, multiple, expression-wrapped, or nested).
        // Partition-aware functions inside generator arguments are staged before `Generate`,
        // while sibling partition-aware functions are staged after `Generate`.
        let (input, desugared, output_names) = extract_generators_from_project(
            graph,
            input,
            desugared,
            item_multi_aliases,
            output_names,
            input_scope,
            self.case_sensitive,
            origin,
        )?;

        // Extract any sibling partition-aware functions after generators.
        let (input, desugared) =
            extract_partition_ops_from_project(graph, input, desugared, origin)?;

        // Extract global aggregate calls from `Project` BEFORE windows
        // (e.g. `SELECT sum(count(*)) OVER () FROM t`).
        let before_global_agg = input;
        let (input, desugared) =
            extract_global_aggregates_from_project(graph, input, desugared, origin)?;
        let has_global_agg = input != before_global_agg;

        // Extract window expressions inside projection items into a `WindowRelation` below `Project`.
        let allow_stage_input_file = input.0 == orig_input.0;
        let (input, desugared) = extract_windows_from_project(
            graph,
            input,
            desugared,
            input_scope,
            allow_stage_input_file,
            self.case_sensitive,
            origin,
        )?;

        let out_scope = build_project_output_scope(
            graph,
            desugared.as_slice(),
            output_names.as_slice(),
            input_scope,
            self.case_sensitive,
        )?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input,
                items: desugared,
            }),
            origin,
        ))?;
        Ok((rewritten, out_scope, has_global_agg))
    }

    #[expect(clippy::too_many_arguments)]
    fn desugar_project_item_step(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        input_scope: &ScopeInfo,
        position: usize,
        has_hidden_meta: bool,
        origin: Origin,
        prior_aliases: &mut Vec<SymbolId>,
        desugared: &mut Vec<SelectItem>,
        item_multi_aliases: &mut Vec<Option<Vec<SymbolId>>>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        let multi_alias = extract_item_multi_alias(graph, item);
        let before = desugared.len();
        let item_scope = if has_hidden_meta && !prior_aliases.is_empty() {
            shadow_hidden_metadata_by_aliases(
                graph,
                input_scope,
                prior_aliases.as_slice(),
                self.case_sensitive,
            )
        } else {
            input_scope.clone()
        };
        self.desugar_select_item(
            graph,
            item,
            &item_scope,
            position,
            origin,
            desugared,
            output_names,
        )?;
        if has_hidden_meta && let Some(explicit_alias) = extract_item_explicit_alias(graph, item) {
            prior_aliases.push(explicit_alias);
        }
        let added = desugared.len() - before;
        push_item_multi_aliases(item_multi_aliases, multi_alias, added);
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn desugar_select_expression_item(
        &self,
        graph: &mut PlanGraph,
        expression: ExpressionId,
        alias: Option<SymbolId>,
        metadata: &Option<Metadata>,
        input_scope: &ScopeInfo,
        position: usize,
        items: &mut Vec<SelectItem>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        let (expression, hoisted_alias, hoisted_metadata) = unwrap_top_alias(graph, expression)?;
        let alias = match alias {
            Some(alias) => Some(alias),
            None => hoisted_alias,
        };
        let metadata = match metadata {
            Some(metadata) => Some(metadata.clone()),
            None => hoisted_metadata,
        };
        let dotted_leaf = if alias.is_none() {
            extract_dotted_unresolved_leaf(graph, expression)
        } else {
            None
        };
        let expression = self.desugar_expression(graph, expression, input_scope)?;
        let alias = match alias {
            Some(alias) => Some(alias),
            None => match dotted_leaf {
                Some(leaf) if is_extract_value_expr(graph, expression) => Some(leaf),
                _ => None,
            },
        };
        let derived_name = match alias {
            Some(alias) => alias,
            None => derive_expression_name(graph, expression, position)?,
        };
        output_names.push(derived_name);
        items.push(SelectItem::Expression {
            expression,
            alias,
            metadata,
        });
        Ok(())
    }

    fn desugar_select_item(
        &self,
        graph: &mut PlanGraph,
        item: &SelectItem,
        input_scope: &ScopeInfo,
        position: usize,
        origin: Origin,
        items: &mut Vec<SelectItem>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        match item {
            SelectItem::Wildcard {
                qualifier,
                plan_id,
                options,
            } => self.expand_wildcard(
                graph,
                qualifier.as_slice(),
                *plan_id,
                options,
                input_scope,
                origin,
                items,
                output_names,
            ),
            SelectItem::Regex { pattern, plan_id } => self.expand_regex_item(
                graph,
                *pattern,
                *plan_id,
                input_scope,
                origin,
                items,
                output_names,
            ),
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                if let Some(expr) = graph.expression(*expression)
                    && let Some((pattern, plan_id)) = expr.kind.as_unresolved_regex()
                {
                    return self.expand_regex_item(
                        graph,
                        pattern,
                        plan_id,
                        input_scope,
                        origin,
                        items,
                        output_names,
                    );
                }
                self.desugar_select_expression_item(
                    graph,
                    *expression,
                    *alias,
                    metadata,
                    input_scope,
                    position,
                    items,
                    output_names,
                )
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    fn expand_wildcard(
        &self,
        graph: &mut PlanGraph,
        qualifier: &[SymbolId],
        plan_id: Option<i64>,
        options: &WildcardOptions,
        input_scope: &ScopeInfo,
        origin: Origin,
        items: &mut Vec<SelectItem>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        let mut matched_any = false;
        for (col_idx, col) in input_scope.columns.iter().enumerate() {
            if !column_matches_target(graph, col, qualifier, plan_id, self.case_sensitive) {
                continue;
            }
            matched_any = true;
            if col.hidden_metadata {
                continue;
            }
            if is_column_excluded(graph, col.name, options, self.case_sensitive) {
                continue;
            }
            if let Some(ilike) = options.ilike_pattern
                && !matches_ilike_pattern(graph, col.name, ilike, origin)?
            {
                continue;
            }
            let renamed = find_column_rename(graph, col.name, options, self.case_sensitive);
            let replaced = find_column_replace(graph, col.name, options, self.case_sensitive);
            let (expr, alias_opt, out_name) = match replaced {
                Some(replace_expr) => {
                    let desugared = self.desugar_expression(graph, replace_expr, input_scope)?;
                    let out = renamed.unwrap_or(col.name);
                    (desugared, Some(out), out)
                }
                None => {
                    let col_expr = graph.add_expression(Expression::new(
                        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                            qualifier: Vec::new(),
                            name: col.name,
                            plan_id: None,
                            is_metadata_column: false,
                            resolved_index: Some(col_idx),
                        })),
                        origin,
                    ))?;
                    let out = renamed.unwrap_or(col.name);
                    (col_expr, renamed, out)
                }
            };
            items.push(SelectItem::Expression {
                expression: expr,
                alias: alias_opt,
                metadata: None,
            });
            output_names.push(out_name);
        }
        if !matched_any && !qualifier.is_empty() {
            let expanded = expand_struct_wildcard(
                graph,
                qualifier,
                plan_id,
                input_scope,
                self.case_sensitive,
                origin,
                items,
                output_names,
            )?;
            if expanded {
                return Ok(());
            }
        }
        if !matched_any && (!qualifier.is_empty() || plan_id.is_some()) {
            return Err(PlanError::UnresolvedColumn { origin });
        }
        Ok(())
    }

    fn expand_regex_item(
        &self,
        graph: &mut PlanGraph,
        pattern: SymbolId,
        plan_id: Option<i64>,
        input_scope: &ScopeInfo,
        origin: Origin,
        items: &mut Vec<SelectItem>,
        output_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        let pattern_text = graph.require_symbol_owned(pattern, origin)?;
        expand_regex_columns(
            graph,
            pattern_text.as_str(),
            plan_id,
            input_scope.columns.as_slice(),
            self.case_sensitive,
            origin,
            items,
            output_names,
        )
    }

    fn desugar_surface_op(
        &self,
        graph: &mut PlanGraph,
        op: SurfaceRelationOp,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        match op {
            SurfaceRelationOp::ToDf {
                input,
                column_names,
            } => self.desugar_to_df(graph, input, column_names, mapped, origin),
            SurfaceRelationOp::WithColumnsRenamed { input, renames } => {
                self.desugar_with_columns_renamed(graph, input, renames, mapped, origin)
            }
            SurfaceRelationOp::Drop {
                input,
                columns,
                column_names,
            } => self.desugar_drop(graph, input, columns, column_names, mapped, origin),
            SurfaceRelationOp::WithColumns { input, aliases } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                let (rewritten, out_scope) = self.desugar_with_columns(
                    graph,
                    mapped_input,
                    aliases.as_slice(),
                    &input_scope,
                    origin,
                )?;
                Ok((rewritten, out_scope.with_transparent_parent(input)))
            }
            SurfaceRelationOp::ToSchema {
                input,
                target_schema,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                self.desugar_to_schema(graph, mapped_input, &target_schema, origin)
            }
            SurfaceRelationOp::FillNa {
                input,
                columns,
                values,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_fill_na(
                    graph,
                    mapped_input,
                    columns.as_slice(),
                    values.as_slice(),
                    &input_scope,
                    origin,
                )
            }
            SurfaceRelationOp::DropNa {
                input,
                columns,
                min_non_nulls,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_drop_na(
                    graph,
                    mapped_input,
                    columns.as_slice(),
                    min_non_nulls,
                    &input_scope,
                    origin,
                )
            }
            SurfaceRelationOp::Replace {
                input,
                columns,
                replacements,
            } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                self.desugar_replace(
                    graph,
                    mapped_input,
                    columns.as_slice(),
                    replacements.as_slice(),
                    &input_scope,
                    origin,
                )
            }
            SurfaceRelationOp::Deduplicate {
                input,
                column_names,
                all_columns_as_keys,
                within_watermark: _,
            } => self.desugar_deduplicate(
                graph,
                input,
                column_names,
                all_columns_as_keys,
                mapped,
                origin,
            ),
            SurfaceRelationOp::LateralView {
                input,
                function,
                arguments,
                table_alias,
                column_aliases,
                outer,
            } => self.desugar_lateral_view(
                graph,
                input,
                function,
                arguments,
                table_alias,
                column_aliases,
                outer,
                mapped,
                origin,
            ),
            SurfaceRelationOp::TableSample {
                input,
                method,
                seed: _,
            } => self.desugar_table_sample(graph, input, method, mapped, origin),
            SurfaceRelationOp::Pivot(pivot) => self.desugar_pivot(graph, pivot, mapped, origin),
            SurfaceRelationOp::Unpivot(unpivot) => {
                self.desugar_unpivot(graph, unpivot, mapped, origin)
            }
            SurfaceRelationOp::StatCov {
                input,
                left_column,
                right_column,
            } => desugar_stat_binary_agg(
                graph,
                input,
                left_column,
                right_column,
                "covar_samp",
                mapped,
                origin,
            ),
            SurfaceRelationOp::StatCorr {
                input,
                left_column,
                right_column,
                method: _,
            } => desugar_stat_binary_agg(
                graph,
                input,
                left_column,
                right_column,
                "corr",
                mapped,
                origin,
            ),
            SurfaceRelationOp::StatSummary { input, .. }
            | SurfaceRelationOp::StatDescribe { input, .. }
            | SurfaceRelationOp::StatCrosstab { input, .. }
            | SurfaceRelationOp::StatSampleBy { input, .. } => {
                let mapped_input = require_mapped_relation(mapped, input, origin)?;
                let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
                Ok((mapped_input, input_scope))
            }
        }
    }

    fn desugar_to_df(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        column_names: Vec<SymbolId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let visible_count = count_visible_columns(input_scope.columns.as_slice());
        if column_names.len() != visible_count {
            return Err(PlanError::InvalidProjection { origin });
        }
        let (items, out_scope) = if visible_count == input_scope.columns.len() {
            let items = build_rename_projection_items(
                graph,
                input_scope.columns.as_slice(),
                column_names.as_slice(),
                origin,
            )?;
            (
                items,
                input_scope
                    .renamed_preserving_types(column_names.as_slice())
                    .with_transparent_parent(input),
            )
        } else {
            let (items, cols) = build_to_df_preserving_hidden_items(
                graph,
                input_scope.columns.as_slice(),
                column_names.as_slice(),
                origin,
            )?;
            (
                items,
                ScopeInfo {
                    columns: cols,
                    transparent_parent: Some(input),
                },
            )
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, out_scope))
    }

    fn desugar_with_columns_renamed(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        renames: Vec<(SymbolId, SymbolId)>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let (items, cols) = build_with_columns_renamed_items(
            graph,
            input_scope.columns.as_slice(),
            renames.as_slice(),
            self.case_sensitive,
            origin,
        )?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((
            rewritten,
            ScopeInfo {
                columns: cols,
                transparent_parent: Some(input),
            },
        ))
    }

    fn desugar_drop(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        columns: Vec<ExpressionId>,
        mut drop_names: Vec<SymbolId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        collect_drop_column_expr_names(graph, columns.as_slice(), &mut drop_names);
        let (items, cols) = build_drop_items(
            graph,
            input_scope.columns.as_slice(),
            drop_names.as_slice(),
            self.case_sensitive,
            origin,
        )?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((
            rewritten,
            ScopeInfo {
                columns: cols,
                transparent_parent: Some(input),
            },
        ))
    }

    fn desugar_deduplicate(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        column_names: Vec<SymbolId>,
        all_columns_as_keys: bool,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        let (on_exprs, is_on) = if all_columns_as_keys || column_names.is_empty() {
            if input_scope.columns.is_empty() {
                (None, false)
            } else if scope_has_hidden_columns(&input_scope)
                && count_visible_columns(input_scope.columns.as_slice()) > 0
            {
                (
                    Some(build_visible_indexed_column_expr_list(
                        graph,
                        input_scope.columns.as_slice(),
                        origin,
                    )?),
                    true,
                )
            } else {
                (
                    Some(build_indexed_column_expr_list(
                        graph,
                        input_scope.columns.as_slice(),
                        origin,
                    )?),
                    true,
                )
            }
        } else {
            (
                Some(build_column_expr_list(
                    graph,
                    column_names.as_slice(),
                    origin,
                )?),
                true,
            )
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Distinct(Distinct {
                input: mapped_input,
                on_exprs,
            }),
            origin,
        ))?;
        let mut out_scope = input_scope;
        out_scope.transparent_parent = if is_on { Some(input) } else { None };
        Ok((rewritten, out_scope))
    }

    #[expect(clippy::too_many_arguments)]
    fn desugar_lateral_view(
        &self,
        graph: &mut PlanGraph,
        input: Option<RelationId>,
        function: Vec<SymbolId>,
        arguments: Vec<CallArgument>,
        table_alias: Vec<SymbolId>,
        column_aliases: Option<Vec<SymbolId>>,
        outer: bool,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let (mapped_input, input_scope) =
            self.resolve_lateral_view_input(graph, input, mapped, origin)?;
        let desugared_args = self.desugar_call_args(graph, arguments.as_slice(), &input_scope)?;
        let site = graph.allocate_site_id()?;
        let gen_expr = graph.add_expression(Expression::new(
            ExpressionKind::FunctionCall(FunctionCall {
                site,
                function: Deferred::Pending(FunctionSyntax::simple(function, false)),
                arguments: desugared_args,
                argument_constants: Vec::new(),
                is_distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: Vec::new(),
            }),
            origin,
        ))?;
        finish_lateral_view_generate(
            graph,
            mapped_input,
            input_scope,
            gen_expr,
            table_alias.as_slice(),
            column_aliases,
            outer,
            origin,
        )
    }

    fn resolve_lateral_view_input(
        &self,
        graph: &mut PlanGraph,
        input: Option<RelationId>,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        match input {
            Some(id) => Ok((
                require_mapped_relation(mapped, id, origin)?,
                require_scope(self.scopes.as_slice(), id, origin)?,
            )),
            None => {
                let empty = graph.add_relation_detached(Relation::new(
                    RelationKind::Empty(Empty {
                        produce_one_row: true,
                    }),
                    origin,
                ))?;
                Ok((empty, ScopeInfo::empty()))
            }
        }
    }

    fn desugar_table_sample(
        &self,
        graph: &mut PlanGraph,
        input: RelationId,
        method: TableSampleMethod,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), input, origin)?;
        match method {
            TableSampleMethod::Rows(expr) => {
                let fetch = self.desugar_expression(graph, expr, &input_scope)?;
                let rewritten = graph.add_relation_detached(Relation::new(
                    RelationKind::Limit(Limit {
                        input: mapped_input,
                        skip: None,
                        fetch: Some(fetch),
                        resolved_skip: None,
                        resolved_fetch: None,
                    }),
                    origin,
                ))?;
                Ok((rewritten, input_scope))
            }
            TableSampleMethod::Percent(_expr) => Err(PlanError::InvalidProjection { origin }),
            TableSampleMethod::Bucket {
                numerator: _,
                denominator,
            } => {
                if denominator == 0 {
                    return Err(PlanError::UnsupportedSyntax { origin });
                }
                Err(PlanError::UnsupportedSyntax { origin })
            }
        }
    }

    fn desugar_with_columns(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        aliases: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        if aliases.len() > 1 && can_batch_with_columns(graph, aliases, self.case_sensitive)? {
            return self.apply_batched_with_columns(
                graph,
                mapped_input,
                aliases,
                input_scope,
                origin,
            );
        }
        let mut current = mapped_input;
        let mut current_scope = input_scope.clone();
        for &alias_expr in aliases {
            let (next_rel, next_scope) =
                self.apply_single_with_column(graph, current, alias_expr, &current_scope, origin)?;
            current = next_rel;
            current_scope = next_scope;
        }
        Ok((current, current_scope))
    }

    fn apply_batched_with_columns(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        aliases: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let (mut items, mut next_cols) =
            build_initial_with_column_items(graph, input_scope, aliases.len(), origin)?;
        self.apply_batched_with_column_aliases(
            graph,
            aliases,
            input_scope,
            origin,
            &mut items,
            &mut next_cols,
        )?;
        let (input, items) =
            extract_partition_ops_from_project(graph, mapped_input, items, origin)?;
        let item_multi_aliases = vec![None; items.len()];
        let out_names = collect_scoped_column_names(next_cols.as_slice());
        let (input, items, final_names) = extract_generators_from_project(
            graph,
            input,
            items,
            item_multi_aliases,
            out_names,
            input_scope,
            self.case_sensitive,
            origin,
        )?;
        let (input, items) = extract_global_aggregates_from_project(graph, input, items, origin)?;
        let allow_stage_input_file = input.0 == mapped_input.0;
        let (input, items) = extract_windows_from_project(
            graph,
            input,
            items,
            input_scope,
            allow_stage_input_file,
            self.case_sensitive,
            origin,
        )?;
        let final_cols =
            build_final_with_column_scope(final_names.as_slice(), next_cols.as_slice());
        let next_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project { input, items }),
            origin,
        ))?;
        Ok((
            next_rel,
            ScopeInfo {
                columns: final_cols,
                transparent_parent: None,
            },
        ))
    }

    fn apply_batched_with_column_aliases(
        &self,
        graph: &mut PlanGraph,
        aliases: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
        items: &mut Vec<SelectItem>,
        next_cols: &mut Vec<ScopedColumn>,
    ) -> PlanResult<()> {
        let mut i = 0usize;
        while i < aliases.len() {
            let (inner, alias_opt, meta_opt) = unwrap_top_alias(graph, aliases[i])?;
            let Some(col_name) = alias_opt else {
                return Err(PlanError::InvalidProjection { origin });
            };
            let desugared = self.desugar_expression(graph, inner, input_scope)?;
            apply_batched_with_column_entry(
                graph,
                col_name,
                desugared,
                meta_opt,
                self.case_sensitive,
                items,
                next_cols,
            );
            i += 1;
        }
        Ok(())
    }

    fn apply_single_with_column(
        &self,
        graph: &mut PlanGraph,
        current: RelationId,
        alias_expr: ExpressionId,
        current_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let (inner, alias_opt, meta_opt) = unwrap_top_alias(graph, alias_expr)?;
        let Some(col_name) = alias_opt else {
            return Err(PlanError::InvalidProjection { origin });
        };
        let desugared = self.desugar_expression(graph, inner, current_scope)?;
        let (mut items, mut next_cols, replaced) = build_with_column_items(
            graph,
            current_scope.columns.as_slice(),
            col_name,
            desugared,
            &meta_opt,
            self.case_sensitive,
            origin,
        )?;
        if !replaced {
            items.push(SelectItem::Expression {
                expression: desugared,
                alias: Some(col_name),
                metadata: meta_opt,
            });
            next_cols.push(ScopedColumn::plain(col_name));
        }
        let (input, items) = extract_partition_ops_from_project(graph, current, items, origin)?;
        let item_multi_aliases = vec![None; items.len()];
        let out_names = collect_scoped_column_names(next_cols.as_slice());
        let (input, items, final_names) = extract_generators_from_project(
            graph,
            input,
            items,
            item_multi_aliases,
            out_names,
            current_scope,
            self.case_sensitive,
            origin,
        )?;
        let (input, items) = extract_global_aggregates_from_project(graph, input, items, origin)?;
        let (input, items) = extract_windows_from_project(
            graph,
            input,
            items,
            current_scope,
            false,
            self.case_sensitive,
            origin,
        )?;
        let final_cols =
            build_final_with_column_scope(final_names.as_slice(), next_cols.as_slice());
        let next_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project { input, items }),
            origin,
        ))?;
        Ok((
            next_rel,
            ScopeInfo {
                columns: final_cols,
                transparent_parent: None,
            },
        ))
    }

    fn desugar_to_schema(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        target_schema: &Schema,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mut items = Vec::with_capacity(target_schema.fields.len());
        let mut names = Vec::with_capacity(target_schema.fields.len());
        for field in &target_schema.fields {
            let col_expr = make_unresolved_col(graph, field.name, origin)?;
            let cast_expr = graph.add_expression(Expression::new(
                ExpressionKind::Cast(CastExpression {
                    expression: col_expr,
                    target_type: field.data_type,
                    naming: CastNaming::DataFrameProjectionItem,
                    is_try: false,
                }),
                origin,
            ))?;
            let metadata = if field.metadata.entries.is_empty() {
                None
            } else {
                Some(field.metadata.clone())
            };
            items.push(SelectItem::Expression {
                expression: cast_expr,
                alias: Some(field.name),
                metadata,
            });
            names.push(field.name);
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, ScopeInfo::from_names(names.as_slice())))
    }

    fn desugar_fill_na(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        columns: &[SymbolId],
        values: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        if values.is_empty() {
            return Ok((mapped_input, input_scope.clone()));
        }
        let coalesce_sym = graph.intern_symbol("coalesce")?;
        let (items, names) =
            self.build_fill_na_items(graph, coalesce_sym, columns, values, input_scope, origin)?;
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, ScopeInfo::from_names(names.as_slice())))
    }

    fn build_fill_na_items(
        &self,
        graph: &mut PlanGraph,
        coalesce_sym: SymbolId,
        columns: &[SymbolId],
        values: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(Vec<SelectItem>, Vec<SymbolId>)> {
        let mut items = Vec::with_capacity(input_scope.columns.len());
        let mut names = Vec::with_capacity(input_scope.columns.len());
        for col in &input_scope.columns {
            let item = self.build_fill_na_item(
                graph,
                coalesce_sym,
                col.name,
                columns,
                values,
                input_scope,
                origin,
            )?;
            items.push(item);
            names.push(col.name);
        }
        Ok((items, names))
    }

    fn build_fill_na_item(
        &self,
        graph: &mut PlanGraph,
        coalesce_sym: SymbolId,
        col_name: SymbolId,
        columns: &[SymbolId],
        values: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<SelectItem> {
        let col_expr = make_unresolved_col(graph, col_name, origin)?;
        let fill_val = find_fill_value(graph, col_name, columns, values, self.case_sensitive);
        let expr = match fill_val {
            Some(val_expr) => {
                let val_desugared = self.desugar_expression(graph, val_expr, input_scope)?;
                graph.build_system_call(
                    coalesce_sym,
                    vec![
                        CallArgument {
                            name: None,
                            expression: col_expr,
                        },
                        CallArgument {
                            name: None,
                            expression: val_desugared,
                        },
                    ],
                    false,
                    None,
                    None,
                    Vec::new(),
                    origin,
                )?
            }
            None => col_expr,
        };
        Ok(SelectItem::Expression {
            expression: expr,
            alias: Some(col_name),
            metadata: None,
        })
    }

    fn desugar_drop_na(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        columns: &[SymbolId],
        min_non_nulls: Option<u32>,
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mut target_cols = Vec::new();
        if columns.is_empty() {
            for col in &input_scope.columns {
                target_cols.push(col.name);
            }
        } else {
            for &col in columns {
                target_cols.push(col);
            }
        }
        if target_cols.is_empty() {
            return Ok((mapped_input, input_scope.clone()));
        }
        let threshold = min_non_nulls.unwrap_or(target_cols.len() as u32);
        let predicate = if threshold as usize >= target_cols.len() {
            build_all_not_null_predicate(graph, target_cols.as_slice(), origin)?
        } else if threshold <= 1 {
            build_any_not_null_predicate(graph, target_cols.as_slice(), origin)?
        } else {
            build_count_not_null_predicate(graph, target_cols.as_slice(), threshold, origin)?
        };
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: mapped_input,
                predicate,
            }),
            origin,
        ))?;
        Ok((rewritten, input_scope.clone()))
    }

    fn desugar_replace(
        &self,
        graph: &mut PlanGraph,
        mapped_input: RelationId,
        columns: &[SymbolId],
        replacements: &[sail_plan_core::graph::ValueReplacement],
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        if replacements.is_empty() {
            return Ok((mapped_input, input_scope.clone()));
        }
        let mut items = Vec::with_capacity(input_scope.columns.len());
        let mut names = Vec::with_capacity(input_scope.columns.len());
        for col in &input_scope.columns {
            let col_expr = make_unresolved_col(graph, col.name, origin)?;
            let apply = columns.is_empty()
                || contains_symbol(graph, columns, col.name, self.case_sensitive);
            let expr = if apply {
                build_replace_case(graph, col_expr, replacements, origin)?
            } else {
                col_expr
            };
            items.push(SelectItem::Expression {
                expression: expr,
                alias: Some(col.name),
                metadata: None,
            });
            names.push(col.name);
        }
        let rewritten = graph.add_relation_detached(Relation::new(
            RelationKind::Project(Project {
                input: mapped_input,
                items,
            }),
            origin,
        ))?;
        Ok((rewritten, ScopeInfo::from_names(names.as_slice())))
    }

    fn desugar_pivot(
        &self,
        graph: &mut PlanGraph,
        pivot: PivotSyntax,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let input_scope = require_scope(self.scopes.as_slice(), pivot.input, origin)?;
        let pivot_cols = self.desugar_expr_list(graph, pivot.columns.as_slice(), &input_scope)?;
        let agg_exprs = self.desugar_expr_list(graph, pivot.aggregate.as_slice(), &input_scope)?;
        let raw_grouping = match pivot.grouping {
            Some(g) => g,
            None => {
                let used = collect_pivot_referenced_columns(
                    graph,
                    pivot_cols.as_slice(),
                    agg_exprs.as_slice(),
                );
                infer_pivot_grouping_columns(
                    graph,
                    input_scope.columns.as_slice(),
                    used.as_slice(),
                    self.case_sensitive,
                    origin,
                )?
            }
        };
        let mut out_aggs = Vec::new();
        let mut out_agg_aliases = Vec::new();
        let mut agg_out_names = Vec::new();
        match pivot.resolved {
            Deferred::Ready(resolved) => {
                build_resolved_pivot_aggregates(
                    graph,
                    &resolved,
                    pivot_cols.as_slice(),
                    agg_exprs.as_slice(),
                    origin,
                    &mut out_aggs,
                    &mut out_agg_aliases,
                    &mut agg_out_names,
                )?;
            }
            Deferred::Pending(_) => {
                self.build_pivot_aggregates(
                    graph,
                    pivot.values.as_slice(),
                    pivot_cols.as_slice(),
                    agg_exprs.as_slice(),
                    &input_scope,
                    origin,
                    &mut out_aggs,
                    &mut out_agg_aliases,
                    &mut agg_out_names,
                )?;
            }
        }
        let grouping_unwrapped = unwrap_grouping_aliases(graph, raw_grouping.as_slice());
        let combined_aggs = build_pivot_aggregate_items(
            graph,
            raw_grouping.as_slice(),
            out_aggs.as_slice(),
            out_agg_aliases.as_slice(),
            origin,
        )?;
        let agg_aliases = vec![None; combined_aggs.len()];
        let synthetic_agg = Aggregate {
            input: pivot.input,
            grouping: grouping_unwrapped,
            aggregates: combined_aggs,
            aggregate_aliases: agg_aliases,
            having: None,
            with_grouping_expressions: false,
            mode: AggregateMode::Single,
            slot_mapping: None,
        };
        self.desugar_aggregate(graph, synthetic_agg, mapped, origin)
    }

    #[expect(clippy::too_many_arguments)]
    fn build_pivot_aggregates(
        &self,
        graph: &mut PlanGraph,
        values: &[sail_plan_core::graph::PivotValueSyntax],
        pivot_cols: &[ExpressionId],
        agg_exprs: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
        out_aggs: &mut Vec<ExpressionId>,
        out_agg_aliases: &mut Vec<Option<SymbolId>>,
        out_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        for value in values {
            self.build_single_pivot_value_aggs(
                graph,
                value,
                pivot_cols,
                agg_exprs,
                input_scope,
                origin,
                out_aggs,
                out_agg_aliases,
                out_names,
            )?;
        }
        Ok(())
    }

    #[expect(clippy::too_many_arguments)]
    fn build_single_pivot_value_aggs(
        &self,
        graph: &mut PlanGraph,
        value: &sail_plan_core::graph::PivotValueSyntax,
        pivot_cols: &[ExpressionId],
        agg_exprs: &[ExpressionId],
        input_scope: &ScopeInfo,
        origin: Origin,
        out_aggs: &mut Vec<ExpressionId>,
        out_agg_aliases: &mut Vec<Option<SymbolId>>,
        out_names: &mut Vec<SymbolId>,
    ) -> PlanResult<()> {
        let val_exprs = self.desugar_expr_list(graph, value.values.as_slice(), input_scope)?;
        let cond = build_pivot_match_condition(graph, pivot_cols, val_exprs.as_slice(), origin)?;
        append_filtered_pivot_aggs(
            graph,
            agg_exprs,
            val_exprs.as_slice(),
            cond,
            value.alias,
            origin,
            out_aggs,
            out_agg_aliases,
            out_names,
        )
    }

    fn desugar_unpivot(
        &self,
        graph: &mut PlanGraph,
        unpivot: UnpivotSyntax,
        mapped: &[Option<RelationId>],
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo)> {
        let mapped_input = require_mapped_relation(mapped, unpivot.input, origin)?;
        let input_scope = require_scope(self.scopes.as_slice(), unpivot.input, origin)?;
        let ids = match unpivot.ids {
            Some(ids) => self.desugar_expr_list(graph, ids.as_slice(), &input_scope)?,
            None => Vec::new(),
        };
        let values = match unpivot.values {
            Some(v) => v,
            None => return Err(PlanError::UnsupportedSyntax { origin }),
        };
        let n_val_cols = unpivot.value_column_names.len();
        let stack_call = self.build_unpivot_stack_call(
            graph,
            values.as_slice(),
            n_val_cols,
            &input_scope,
            origin,
        )?;
        build_unpivot_projection(
            graph,
            mapped_input,
            stack_call,
            ids.as_slice(),
            unpivot.variable_column_name,
            unpivot.value_column_names.as_slice(),
            unpivot.include_nulls,
            origin,
        )
    }

    fn build_unpivot_stack_call(
        &self,
        graph: &mut PlanGraph,
        values: &[sail_plan_core::graph::UnpivotValueSyntax],
        n_val_cols: usize,
        input_scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<ExpressionId> {
        let n_rows = values.len();
        let int32_type = graph.add_data_type(DataType::Int32)?;
        let utf8_type = graph.add_data_type(DataType::Utf8)?;
        let n_val = graph.add_value(Value::Int32(n_rows as i32))?;
        let n_expr = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int32_type,
                value: Some(n_val),
            }),
            origin,
        ))?;
        let mut stack_args = Vec::with_capacity(1 + n_rows * (1 + n_val_cols));
        stack_args.push(CallArgument {
            name: None,
            expression: n_expr,
        });
        self.append_unpivot_stack_args(
            graph,
            values,
            utf8_type,
            input_scope,
            origin,
            &mut stack_args,
        )?;
        let stack_sym = graph.intern_symbol("stack")?;
        graph.build_system_call(stack_sym, stack_args, false, None, None, Vec::new(), origin)
    }

    fn append_unpivot_stack_args(
        &self,
        graph: &mut PlanGraph,
        values: &[sail_plan_core::graph::UnpivotValueSyntax],
        utf8_type: DataTypeId,
        input_scope: &ScopeInfo,
        origin: Origin,
        stack_args: &mut Vec<CallArgument>,
    ) -> PlanResult<()> {
        for v in values {
            self.append_single_unpivot_value(graph, v, utf8_type, input_scope, origin, stack_args)?;
        }
        Ok(())
    }

    fn append_single_unpivot_value(
        &self,
        graph: &mut PlanGraph,
        v: &sail_plan_core::graph::UnpivotValueSyntax,
        utf8_type: DataTypeId,
        input_scope: &ScopeInfo,
        origin: Origin,
        stack_args: &mut Vec<CallArgument>,
    ) -> PlanResult<()> {
        let var_sym = match v.alias {
            Some(a) => a,
            None => match v.columns.first() {
                Some(&col_expr) => derive_expression_name(graph, col_expr, 0)?,
                None => graph.intern_symbol("var")?,
            },
        };
        let var_val = graph.add_value(Value::Utf8(var_sym))?;
        let var_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: utf8_type,
                value: Some(var_val),
            }),
            origin,
        ))?;
        stack_args.push(CallArgument {
            name: None,
            expression: var_lit,
        });
        let desugared_cols = self.desugar_expr_list(graph, v.columns.as_slice(), input_scope)?;
        for col in desugared_cols {
            stack_args.push(CallArgument {
                name: None,
                expression: col,
            });
        }
        Ok(())
    }

    fn desugar_expr_list(
        &self,
        graph: &mut PlanGraph,
        exprs: &[ExpressionId],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<ExpressionId>> {
        let mut out = Vec::with_capacity(exprs.len());
        for &expr in exprs {
            out.push(self.desugar_expression(graph, expr, scope)?);
        }
        Ok(out)
    }

    fn desugar_aggregate_list(
        &self,
        graph: &mut PlanGraph,
        exprs: &[ExpressionId],
        scope: &ScopeInfo,
        origin: Origin,
    ) -> PlanResult<DesugaredAggregateList> {
        let mut out_exprs = Vec::with_capacity(exprs.len());
        let mut out_aliases = Vec::with_capacity(exprs.len());
        let mut out_names = Vec::with_capacity(exprs.len());
        let empty_opts = WildcardOptions {
            ilike_pattern: None,
            exclude_columns: None,
            except_columns: None,
            replace_columns: None,
            rename_columns: None,
        };
        for (i, &expr) in exprs.iter().enumerate() {
            let (inner, alias, _) = unwrap_top_alias(graph, expr)?;
            if alias.is_none()
                && let Some(qualifier) = extract_wildcard_qualifier(graph, inner)
            {
                let mut expanded_items = Vec::new();
                let mut expanded_names = Vec::new();
                self.expand_wildcard(
                    graph,
                    qualifier.as_slice(),
                    None,
                    &empty_opts,
                    scope,
                    origin,
                    &mut expanded_items,
                    &mut expanded_names,
                )?;
                append_expanded_aggregate_items(
                    graph,
                    expanded_items.as_slice(),
                    expanded_names.as_slice(),
                    &mut out_exprs,
                    &mut out_aliases,
                    &mut out_names,
                )?;
            } else {
                let desugared = self.desugar_expression(graph, inner, scope)?;
                let name = match alias {
                    Some(a) => a,
                    None => derive_expression_name(graph, desugared, i)?,
                };
                out_exprs.push(desugared);
                out_aliases.push(alias);
                out_names.push(name);
            }
        }
        Ok((out_exprs, out_aliases, out_names))
    }

    fn desugar_window_items(
        &self,
        graph: &mut PlanGraph,
        items: &[WindowItem],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<WindowItem>> {
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(WindowItem {
                expression: self.desugar_expression(graph, item.expression, scope)?,
                alias: item.alias,
            });
        }
        Ok(out)
    }

    fn desugar_sort_orders_with_recovered(
        &self,
        graph: &mut PlanGraph,
        orders: &[SortOrderExpr],
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
    ) -> PlanResult<Vec<SortOrderExpr>> {
        let mut out = Vec::with_capacity(orders.len());
        for order in orders {
            out.push(SortOrderExpr {
                expression: self.desugar_expression_with_recovered(
                    graph,
                    order.expression,
                    scope,
                    recovered_start,
                )?,
                ascending: order.ascending,
                nulls_first: order.nulls_first,
                explicit_direction: order.explicit_direction,
                explicit_nulls: order.explicit_nulls,
            });
        }
        Ok(out)
    }

    fn desugar_value_rows(
        &self,
        graph: &mut PlanGraph,
        rows: &[Vec<ExpressionId>],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<Vec<ExpressionId>>> {
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(self.desugar_expr_list(graph, row.as_slice(), scope)?);
        }
        Ok(out)
    }

    fn desugar_join_keys(
        &self,
        graph: &mut PlanGraph,
        keys: &[JoinKeyPair],
        left_scope: &ScopeInfo,
        right_scope: &ScopeInfo,
    ) -> PlanResult<Vec<JoinKeyPair>> {
        let mut out = Vec::with_capacity(keys.len());
        for pair in keys {
            out.push(JoinKeyPair {
                left: self.desugar_expression(graph, pair.left, left_scope)?,
                right: self.desugar_expression(graph, pair.right, right_scope)?,
                null_safe: pair.null_safe,
            });
        }
        Ok(out)
    }

    fn desugar_call_args(
        &self,
        graph: &mut PlanGraph,
        args: &[CallArgument],
        scope: &ScopeInfo,
    ) -> PlanResult<Vec<CallArgument>> {
        let mut out = Vec::with_capacity(args.len());
        for arg in args {
            out.push(CallArgument {
                name: arg.name,
                expression: self.desugar_expression(graph, arg.expression, scope)?,
            });
        }
        Ok(out)
    }

    fn desugar_expression(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        scope: &ScopeInfo,
    ) -> PlanResult<ExpressionId> {
        self.desugar_expression_with_recovered(graph, root, scope, None)
    }

    fn desugar_expression_with_recovered(
        &self,
        graph: &mut PlanGraph,
        root: ExpressionId,
        scope: &ScopeInfo,
        recovered_start: Option<usize>,
    ) -> PlanResult<ExpressionId> {
        let mut rewriter = DesugarPlanExpressionRewriter {
            scope,
            mapped_rels: self.mapped_rels.as_slice(),
            case_sensitive: self.case_sensitive,
            recovered_start,
            outer_index_sentinel: self.outer_index_sentinel,
        };
        rewrite_expression(graph, root, true, &mut rewriter)
    }
}

struct DesugarPlanExpressionRewriter<'a> {
    scope: &'a ScopeInfo,
    mapped_rels: &'a [Option<RelationId>],
    case_sensitive: bool,
    recovered_start: Option<usize>,
    outer_index_sentinel: SymbolId,
}

fn find_unique_column_index_for_desugar(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    match_count: usize,
) -> Option<usize> {
    if match_count == 1 {
        return find_first_matching_column_in_scope(graph, scope, unresolved, case_sensitive);
    }
    if match_count > 1 {
        if let Some(idx) =
            find_same_origin_matching_column_in_scope(graph, scope, unresolved, case_sensitive)
        {
            return Some(idx);
        }
        if let Some(rec_start) = recovered_start {
            return find_unique_matching_column_in_prefix(
                graph,
                scope,
                rec_start,
                unresolved,
                case_sensitive,
            );
        }
    }
    None
}

fn is_qualified_missing_column(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    scope_has_matching_qualifier(
        graph,
        scope,
        unresolved.qualifier.as_slice(),
        case_sensitive,
    ) && !scope_has_column_with_name(graph, scope, unresolved.qualifier[0], case_sensitive)
        && scope_has_column_with_name(graph, scope, unresolved.name, case_sensitive)
        && !scope_has_dotted_column_name(
            graph,
            scope,
            unresolved.qualifier.as_slice(),
            unresolved.name,
            case_sensitive,
        )
}

fn desugar_column_expression(
    graph: &mut PlanGraph,
    scope: &ScopeInfo,
    column: ColumnReference,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let ColumnReference::Unresolved(mut unresolved) = column else {
        return graph.add_expression(Expression::new(ExpressionKind::Column(column), origin));
    };
    if unresolved.resolved_index.is_none() {
        let match_count =
            count_matching_columns_in_scope(graph, scope, &unresolved, case_sensitive);
        if let Some(idx) = find_unique_column_index_for_desugar(
            graph,
            scope,
            &unresolved,
            case_sensitive,
            recovered_start,
            match_count,
        ) {
            unresolved.resolved_index = Some(idx);
            unresolved.qualifier.clear();
        } else if match_count == 0 && !unresolved.qualifier.is_empty() {
            if let Some(extracted) = try_desugar_scoped_struct_path(
                graph,
                scope,
                &unresolved,
                case_sensitive,
                recovered_start,
                origin,
            )? {
                return Ok(extracted);
            }
            if is_qualified_missing_column(graph, scope, &unresolved, case_sensitive) {
                return Err(PlanError::UnresolvedColumn { origin });
            }
        }
    }
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
        origin,
    ))
}

impl ExpressionRewriter for DesugarPlanExpressionRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let saved_field = expression.field;
        let saved_props = expression.properties;
        match expression.kind {
            ExpressionKind::Column(column) => desugar_column_expression(
                graph,
                self.scope,
                column,
                self.case_sensitive,
                self.recovered_start,
                origin,
            ),
            ExpressionKind::UnresolvedTemporal { kind, value } => {
                desugar_temporal_literal(graph, kind, value, origin)
            }
            ExpressionKind::IdentifierClause { expression: child } => {
                let mapped_child = require_mapped_expression(mapped, child, origin)?;
                desugar_identifier_clause(
                    graph,
                    mapped_child,
                    self.scope,
                    self.case_sensitive,
                    origin,
                )
            }
            ExpressionKind::Unary {
                operator,
                expression: child,
            } => {
                let child = require_mapped_expression(mapped, child, origin)?;
                let operator = match operator {
                    UnaryOperator::IsUnknown => UnaryOperator::IsNull,
                    UnaryOperator::IsNotUnknown => UnaryOperator::IsNotNull,
                    other => other,
                };
                graph.add_expression(Expression::new(
                    ExpressionKind::Unary {
                        operator,
                        expression: child,
                    },
                    origin,
                ))
            }
            ExpressionKind::Alias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::MultiAlias(alias) => {
                require_mapped_expression(mapped, alias.expression, origin)
            }
            ExpressionKind::SortOrder(order) => {
                require_mapped_expression(mapped, order.expression, origin)
            }
            ExpressionKind::Between(between) => {
                let value = require_mapped_expression(mapped, between.expression, origin)?;
                let low = require_mapped_expression(mapped, between.low, origin)?;
                let high = require_mapped_expression(mapped, between.high, origin)?;
                let low_bound = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::GreaterThanOrEqual,
                        left: value,
                        right: low,
                    },
                    origin,
                ))?;
                let high_bound = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::LessThanOrEqual,
                        left: value,
                        right: high,
                    },
                    origin,
                ))?;
                let conjunction = graph.add_expression(Expression::new(
                    ExpressionKind::Binary {
                        operator: BinaryOperator::And,
                        left: low_bound,
                        right: high_bound,
                    },
                    origin,
                ))?;
                if between.negated {
                    graph.add_expression(Expression::new(
                        ExpressionKind::Unary {
                            operator: UnaryOperator::Not,
                            expression: conjunction,
                        },
                        origin,
                    ))
                } else {
                    Ok(conjunction)
                }
            }
            ExpressionKind::FunctionCall(call) => {
                let mut arguments =
                    remap_call_args_desugar(graph, call.arguments.as_slice(), mapped, origin)?;
                if is_count_function_syntax(graph, &call.function) {
                    let is_distinct =
                        call.is_distinct || is_function_syntax_distinct(&call.function);
                    if is_distinct {
                        expand_count_distinct_star_args(
                            graph,
                            &mut arguments,
                            self.scope,
                            self.recovered_start,
                            self.case_sensitive,
                            origin,
                        )?;
                    } else {
                        replace_count_star_args(graph, &mut arguments, origin)?;
                    }
                } else {
                    expand_function_call_wildcard_args(
                        graph,
                        &mut arguments,
                        self.scope,
                        self.recovered_start,
                        self.case_sensitive,
                        origin,
                    )?;
                }
                let (function, is_bound) = match call.function {
                    Deferred::Ready(id) => (Deferred::Ready(id), true),
                    Deferred::Pending(syntax) => (
                        Deferred::Pending(FunctionSyntax {
                            name: syntax.name,
                            inline_id: syntax.inline_id,
                            inline_is_aggregate: syntax.inline_is_aggregate,
                            is_distinct: syntax.is_distinct,
                            is_user_defined: syntax.is_user_defined,
                            is_internal: syntax.is_internal,
                            ignore_nulls: syntax.ignore_nulls,
                            filter: remap_mapped_opt_expr(syntax.filter, mapped, origin)?,
                            order_by: remap_mapped_sort_orders(
                                syntax.order_by.as_slice(),
                                mapped,
                                origin,
                            )?,
                            capabilities: syntax.capabilities,
                        }),
                        false,
                    ),
                };
                let (field, properties) = if is_bound {
                    match (saved_field, saved_props) {
                        (Deferred::Ready(f), Deferred::Ready(p)) => {
                            (Deferred::Ready(f), Deferred::Ready(p))
                        }
                        _ => (Deferred::Pending(()), Deferred::Pending(())),
                    }
                } else {
                    (Deferred::Pending(()), Deferred::Pending(()))
                };
                graph.add_expression(Expression {
                    kind: ExpressionKind::FunctionCall(FunctionCall {
                        site: call.site,
                        function,
                        arguments,
                        argument_constants: call.argument_constants,
                        is_distinct: call.is_distinct,
                        ignore_nulls: call.ignore_nulls,
                        filter: remap_mapped_opt_expr(call.filter, mapped, origin)?,
                        order_by: remap_mapped_sort_orders(
                            call.order_by.as_slice(),
                            mapped,
                            origin,
                        )?,
                    }),
                    field,
                    properties,
                    origin,
                })
            }
            ExpressionKind::Window(win) => {
                if matches!(win.spec, sail_plan_core::graph::WindowSpec::Named(_)) {
                    return Err(PlanError::UnresolvedColumn { origin });
                }
                rebuild_expression_with_mapped_children(
                    graph,
                    ExpressionKind::Window(win),
                    mapped,
                    origin,
                )
            }
            ExpressionKind::ScalarSubquery { subquery } => {
                let subquery = remap_desugar_subquery(self.mapped_rels, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.case_sensitive,
                );
                graph.add_expression(Expression::new(
                    ExpressionKind::ScalarSubquery { subquery },
                    origin,
                ))
            }
            ExpressionKind::Exists { subquery, negated } => {
                let subquery = remap_desugar_subquery(self.mapped_rels, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.case_sensitive,
                );
                graph.add_expression(Expression::new(
                    ExpressionKind::Exists { subquery, negated },
                    origin,
                ))
            }
            ExpressionKind::InSubquery {
                expression: lhs,
                subquery,
                negated,
            } => {
                let lhs = require_mapped_expression(mapped, lhs, origin)?;
                let subquery = remap_desugar_subquery(self.mapped_rels, subquery);
                tag_immediate_outer_columns_in_subquery(
                    graph,
                    subquery,
                    self.scope,
                    self.recovered_start,
                    self.outer_index_sentinel,
                    self.case_sensitive,
                );
                graph.add_expression(Expression::new(
                    ExpressionKind::InSubquery {
                        expression: lhs,
                        subquery,
                        negated,
                    },
                    origin,
                ))
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                let mapped_child = require_mapped_expression(mapped, child, origin)?;
                let mapped_ext = require_mapped_expression(mapped, extraction, origin)?;
                desugar_extract_value_with_recovered(
                    graph,
                    mapped_child,
                    mapped_ext,
                    self.scope,
                    self.case_sensitive,
                    self.recovered_start,
                    origin,
                )
            }
            other => rebuild_expression_preserving_bound_fn(
                graph,
                other,
                saved_field,
                saved_props,
                mapped,
                origin,
            ),
        }
    }
}

fn extract_top_alias_name(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => Some(alias.name),
        _ => None,
    }
}

fn remap_call_args_desugar(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(arguments.len());
    for arg in arguments {
        let name = match arg.name {
            Some(n) => Some(n),
            None => extract_top_alias_name(graph, arg.expression),
        };
        out.push(CallArgument {
            name,
            expression: require_mapped_expression(mapped, arg.expression, origin)?,
        });
    }
    Ok(out)
}

fn remap_inputs(
    mapped: &[Option<RelationId>],
    inputs: &[RelationId],
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut out = Vec::with_capacity(inputs.len());
    for &id in inputs {
        out.push(require_mapped_relation(mapped, id, origin)?);
    }
    Ok(out)
}

fn scope_from_relation_schema(
    graph: &PlanGraph,
    schema: &sail_plan_core::graph::RelationSchema,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(schema.attributes.len());
    for attr in &schema.attributes {
        columns.push(ScopedColumn {
            name: attr.field.name,
            qualifier: Vec::new(),
            plan_ids: Vec::new(),
            data_type: Some(attr.field.data_type),
            hidden_metadata: field_is_hidden_metadata(graph, &attr.field),
            hidden_using_key: false,
            origin: None,
        });
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn require_scope(
    scopes: &[Option<ScopeInfo>],
    id: RelationId,
    origin: Origin,
) -> PlanResult<ScopeInfo> {
    let Some(Some(scope)) = scopes.get(id.0 as usize) else {
        return Err(PlanError::InvalidIndex { origin });
    };
    Ok(scope.clone())
}

fn make_unresolved_col(
    graph: &mut PlanGraph,
    name: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: Vec::new(),
            name,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: None,
        })),
        origin,
    ))
}

fn make_indexed_unresolved_col(
    graph: &mut PlanGraph,
    name: SymbolId,
    index: usize,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: Vec::new(),
            name,
            plan_id: None,
            is_metadata_column: false,
            resolved_index: Some(index),
        })),
        origin,
    ))
}

fn build_indexed_column_expr_list(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        out.push(make_indexed_unresolved_col(graph, col.name, i, origin)?);
    }
    Ok(out)
}

fn build_column_expr_list(
    graph: &mut PlanGraph,
    names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(names.len());
    for &name in names {
        out.push(make_unresolved_col(graph, name, origin)?);
    }
    Ok(out)
}

fn build_rename_projection_items(
    graph: &mut PlanGraph,
    old_columns: &[ScopedColumn],
    new_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(old_columns.len());
    for (i, col) in old_columns.iter().enumerate() {
        let expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
        items.push(SelectItem::Expression {
            expression: expr,
            alias: Some(new_names[i]),
            metadata: None,
        });
    }
    Ok(items)
}

fn column_matches_target(
    graph: &PlanGraph,
    col: &ScopedColumn,
    qualifier: &[SymbolId],
    plan_id: Option<i64>,
    case_sensitive: bool,
) -> bool {
    if col.hidden_using_key && qualifier.is_empty() && plan_id.is_none() {
        return false;
    }
    if let Some(pid) = plan_id
        && !col.has_plan_id(pid)
    {
        return false;
    }
    if qualifier.is_empty() {
        return true;
    }
    qualifier_matches_suffix(graph, col.qualifier.as_slice(), qualifier, case_sensitive)
}

fn qualifier_matches_suffix(
    graph: &PlanGraph,
    col_qualifier: &[SymbolId],
    target_qualifier: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    if col_qualifier.len() < target_qualifier.len() {
        return false;
    }
    let offset = col_qualifier.len() - target_qualifier.len();
    for i in 0..target_qualifier.len() {
        if !graph.symbols().matches(
            col_qualifier[offset + i],
            target_qualifier[i],
            case_sensitive,
        ) {
            return false;
        }
    }
    true
}

fn scope_has_matching_qualifier(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    qualifier: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    for col in &scope.columns {
        if qualifier_matches_suffix(graph, col.qualifier.as_slice(), qualifier, case_sensitive) {
            return true;
        }
    }
    false
}

fn contains_symbol(
    graph: &PlanGraph,
    list: &[SymbolId],
    target: SymbolId,
    case_sensitive: bool,
) -> bool {
    for &sym in list {
        if graph.symbols().matches(sym, target, case_sensitive) {
            return true;
        }
    }
    false
}

fn is_column_excluded(
    graph: &PlanGraph,
    name: SymbolId,
    options: &WildcardOptions,
    case_sensitive: bool,
) -> bool {
    if let Some(cols) = &options.exclude_columns
        && contains_symbol(graph, cols.as_slice(), name, case_sensitive)
    {
        return true;
    }
    if let Some(cols) = &options.except_columns
        && contains_symbol(graph, cols.as_slice(), name, case_sensitive)
    {
        return true;
    }
    false
}

fn find_column_rename(
    graph: &PlanGraph,
    name: SymbolId,
    options: &WildcardOptions,
    case_sensitive: bool,
) -> Option<SymbolId> {
    let renames = options.rename_columns.as_ref()?;
    find_symbol_rename(graph, name, renames.as_slice(), case_sensitive)
}

fn find_symbol_rename(
    graph: &PlanGraph,
    name: SymbolId,
    renames: &[(SymbolId, SymbolId)],
    case_sensitive: bool,
) -> Option<SymbolId> {
    for &(old, new) in renames {
        if graph.symbols().matches(old, name, case_sensitive) {
            return Some(new);
        }
    }
    None
}

fn find_column_replace(
    graph: &PlanGraph,
    name: SymbolId,
    options: &WildcardOptions,
    case_sensitive: bool,
) -> Option<ExpressionId> {
    let replaces = options.replace_columns.as_ref()?;
    for replace in replaces {
        if graph
            .symbols()
            .matches(replace.column_name, name, case_sensitive)
        {
            return Some(replace.expression);
        }
    }
    None
}

fn matches_ilike_pattern(
    graph: &PlanGraph,
    col_name: SymbolId,
    pattern: SymbolId,
    origin: Origin,
) -> PlanResult<bool> {
    let text = graph.require_symbol(col_name, origin)?;
    let pat = graph.require_symbol(pattern, origin)?;
    Ok(wildcard_like_match(text.as_bytes(), pat.as_bytes()))
}

fn intern_value_col_names(graph: &mut PlanGraph, col_count: usize) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(col_count);
    for i in 0..col_count {
        names.push(intern_col_index(graph, i + 1)?);
    }
    Ok(names)
}

fn wildcard_like_match(text: &[u8], pattern: &[u8]) -> bool {
    wildcard_like_match_bounded(text, pattern, 0, 0, 64)
}

fn wildcard_like_match_bounded(
    text: &[u8],
    pattern: &[u8],
    ti: usize,
    pi: usize,
    fuel: u32,
) -> bool {
    if pi == pattern.len() {
        return ti == text.len();
    }
    if fuel == 0 {
        return false;
    }
    let p = pattern[pi];
    if p == b'%' {
        if wildcard_like_match_bounded(text, pattern, ti, pi + 1, fuel - 1) {
            return true;
        }
        if ti < text.len() {
            return wildcard_like_match_bounded(text, pattern, ti + 1, pi, fuel - 1);
        }
        return false;
    }
    if ti < text.len() && (p == b'_' || ascii_lower_byte(text[ti]) == ascii_lower_byte(p)) {
        wildcard_like_match_bounded(text, pattern, ti + 1, pi + 1, fuel - 1)
    } else {
        false
    }
}

#[expect(clippy::manual_range_contains)]
fn ascii_lower_byte(b: u8) -> u8 {
    if b >= b'A' && b <= b'Z' { b + 32 } else { b }
}

fn strip_regex_backticks(bytes: &[u8]) -> (&[u8], bool) {
    if bytes.len() >= 3 && bytes[0] == b'`' && bytes[bytes.len() - 1] == b'`' {
        return (&bytes[1..bytes.len() - 1], true);
    }
    let mut start = 0usize;
    while start < bytes.len() && bytes[start] == b'`' {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && bytes[end - 1] == b'`' {
        end -= 1;
    }
    (&bytes[start..end], false)
}

enum RegexAtom {
    Any,
    Byte(u8),
    Digit(bool),
    Word(bool),
    Space(bool),
    Class {
        negated: bool,
        ranges: Vec<(u8, u8)>,
    },
    AnchorStart,
    AnchorEnd,
}

#[derive(Clone, Copy)]
enum RegexQuant {
    One,
    ZeroOrMore,
    OneOrMore,
    ZeroOrOne,
}

struct RegexToken {
    atom: RegexAtom,
    quant: RegexQuant,
}

#[expect(clippy::manual_range_contains)]
fn is_regex_digit(b: u8) -> bool {
    b >= b'0' && b <= b'9'
}

#[expect(clippy::manual_range_contains)]
fn is_regex_word(b: u8) -> bool {
    (b >= b'a' && b <= b'z') || (b >= b'A' && b <= b'Z') || (b >= b'0' && b <= b'9') || b == b'_'
}

fn is_regex_space(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0B || b == 0x0C
}

fn decode_regex_escape_byte(b: u8) -> u8 {
    match b {
        b'n' => b'\n',
        b'r' => b'\r',
        b't' => b'\t',
        other => other,
    }
}

fn parse_regex_class(bytes: &[u8], start: usize) -> (RegexAtom, usize) {
    let mut i = start + 1;
    let mut negated = false;
    if i < bytes.len() && bytes[i] == b'^' {
        negated = true;
        i += 1;
    }
    let mut ranges: Vec<(u8, u8)> = Vec::new();
    let mut first = true;
    while i < bytes.len() && (first || bytes[i] != b']') {
        first = false;
        let lo = if bytes[i] == b'\\' && i + 1 < bytes.len() {
            let b = decode_regex_escape_byte(bytes[i + 1]);
            i += 2;
            b
        } else {
            let b = bytes[i];
            i += 1;
            b
        };
        if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] != b']' {
            i += 1;
            let hi = if bytes[i] == b'\\' && i + 1 < bytes.len() {
                let b = decode_regex_escape_byte(bytes[i + 1]);
                i += 2;
                b
            } else {
                let b = bytes[i];
                i += 1;
                b
            };
            ranges.push((lo, hi));
        } else {
            ranges.push((lo, lo));
        }
    }
    if i < bytes.len() && bytes[i] == b']' {
        i += 1;
    }
    (RegexAtom::Class { negated, ranges }, i)
}

fn select_item_expr(item: &SelectItem) -> Option<(ExpressionId, Option<SymbolId>)> {
    match item {
        SelectItem::Expression {
            expression, alias, ..
        } => Some((*expression, *alias)),
        SelectItem::Wildcard { .. } | SelectItem::Regex { .. } => None,
    }
}

fn append_expanded_aggregate_items(
    graph: &mut PlanGraph,
    expanded_items: &[SelectItem],
    expanded_names: &[SymbolId],
    out_exprs: &mut Vec<ExpressionId>,
    out_aliases: &mut Vec<Option<SymbolId>>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut k = 0usize;
    while k < expanded_items.len() {
        if let Some((expression, item_alias)) = select_item_expr(&expanded_items[k]) {
            let item_name = if k < expanded_names.len() {
                expanded_names[k]
            } else {
                derive_expression_name(graph, expression, out_exprs.len())?
            };
            out_exprs.push(expression);
            out_aliases.push(item_alias);
            out_names.push(item_name);
        }
        k += 1;
    }
    Ok(())
}

fn parse_regex_escape_atom(esc: u8) -> RegexAtom {
    match esc {
        b'd' => RegexAtom::Digit(false),
        b'D' => RegexAtom::Digit(true),
        b'w' => RegexAtom::Word(false),
        b'W' => RegexAtom::Word(true),
        b's' => RegexAtom::Space(false),
        b'S' => RegexAtom::Space(true),
        other => RegexAtom::Byte(decode_regex_escape_byte(other)),
    }
}

fn parse_regex_atom(bytes: &[u8], i: usize) -> (RegexAtom, usize) {
    let b = bytes[i];
    if b == b'^' {
        (RegexAtom::AnchorStart, i + 1)
    } else if b == b'$' {
        (RegexAtom::AnchorEnd, i + 1)
    } else if b == b'.' {
        (RegexAtom::Any, i + 1)
    } else if b == b'[' {
        parse_regex_class(bytes, i)
    } else if b == b'\\' && i + 1 < bytes.len() {
        (parse_regex_escape_atom(bytes[i + 1]), i + 2)
    } else {
        (RegexAtom::Byte(b), i + 1)
    }
}

fn parse_regex_quant(bytes: &[u8], i: usize) -> (RegexQuant, usize) {
    if i >= bytes.len() {
        return (RegexQuant::One, i);
    }
    match bytes[i] {
        b'*' => (RegexQuant::ZeroOrMore, i + 1),
        b'+' => (RegexQuant::OneOrMore, i + 1),
        b'?' => (RegexQuant::ZeroOrOne, i + 1),
        _ => (RegexQuant::One, i),
    }
}

fn parse_regex_branch(bytes: &[u8]) -> Vec<RegexToken> {
    let mut tokens: Vec<RegexToken> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let (atom, next_i) = parse_regex_atom(bytes, i);
        let (quant, end_i) = parse_regex_quant(bytes, next_i);
        i = end_i;
        tokens.push(RegexToken { atom, quant });
    }
    tokens
}

fn regex_class_contains(ranges: &[(u8, u8)], b: u8) -> bool {
    let mut i = 0usize;
    while i < ranges.len() {
        let (lo, hi) = ranges[i];
        if b >= lo && b <= hi {
            return true;
        }
        i += 1;
    }
    false
}

fn regex_atom_matches(atom: &RegexAtom, b: u8) -> bool {
    match atom {
        RegexAtom::Any => b != b'\n',
        RegexAtom::Byte(expected) => b == *expected,
        RegexAtom::Digit(neg) => is_regex_digit(b) != *neg,
        RegexAtom::Word(neg) => is_regex_word(b) != *neg,
        RegexAtom::Space(neg) => is_regex_space(b) != *neg,
        RegexAtom::Class { negated, ranges } => {
            regex_class_contains(ranges.as_slice(), b) != *negated
        }
        RegexAtom::AnchorStart | RegexAtom::AnchorEnd => false,
    }
}

fn regex_token_can_skip(token: &RegexToken, pos: usize, text_len: usize) -> bool {
    match &token.atom {
        RegexAtom::AnchorStart => pos == 0,
        RegexAtom::AnchorEnd => pos == text_len,
        _ => match token.quant {
            RegexQuant::ZeroOrMore | RegexQuant::ZeroOrOne => true,
            RegexQuant::One | RegexQuant::OneOrMore => false,
        },
    }
}

fn advance_regex_epsilon(tokens: &[RegexToken], states: &mut [bool], pos: usize, text_len: usize) {
    let mut s = 0usize;
    while s < tokens.len() {
        if states[s] && regex_token_can_skip(&tokens[s], pos, text_len) {
            states[s + 1] = true;
        }
        s += 1;
    }
}

fn match_regex_branch(text: &[u8], branch: &[u8]) -> bool {
    let tokens = parse_regex_branch(branch);
    let n = tokens.len();
    let mut states = vec![false; n + 1];
    states[0] = true;
    advance_regex_epsilon(tokens.as_slice(), states.as_mut_slice(), 0, text.len());
    let mut pos = 0usize;
    while pos < text.len() {
        let b = text[pos];
        let mut next = vec![false; n + 1];
        let mut s = 0usize;
        while s < n {
            if states[s] && regex_atom_matches(&tokens[s].atom, b) {
                match tokens[s].quant {
                    RegexQuant::One | RegexQuant::ZeroOrOne => {
                        next[s + 1] = true;
                    }
                    RegexQuant::ZeroOrMore => {
                        next[s] = true;
                    }
                    RegexQuant::OneOrMore => {
                        next[s] = true;
                        next[s + 1] = true;
                    }
                }
            }
            s += 1;
        }
        advance_regex_epsilon(tokens.as_slice(), next.as_mut_slice(), pos + 1, text.len());
        states = next;
        pos += 1;
    }
    states[n]
}

fn simple_regex_matches(tb: &[u8], pb: &[u8]) -> bool {
    let mut branch_start = 0usize;
    let mut in_class = false;
    let mut i = 0usize;
    while i < pb.len() {
        let b = pb[i];
        if b == b'\\' && i + 1 < pb.len() {
            i += 2;
            continue;
        }
        if b == b'[' && !in_class {
            in_class = true;
        } else if b == b']' && in_class {
            in_class = false;
        } else if b == b'|' && !in_class {
            if match_regex_branch(tb, &pb[branch_start..i]) {
                return true;
            }
            branch_start = i + 1;
        }
        i += 1;
    }
    match_regex_branch(tb, &pb[branch_start..pb.len()])
}

fn expand_regex_columns(
    graph: &mut PlanGraph,
    pattern_text: &str,
    plan_id: Option<i64>,
    columns: &[ScopedColumn],
    case_sensitive: bool,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for (idx, col) in columns.iter().enumerate() {
        expand_single_regex_column(
            graph,
            pattern_text,
            plan_id,
            col,
            idx,
            case_sensitive,
            origin,
            items,
            output_names,
        )?;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn expand_single_regex_column(
    graph: &mut PlanGraph,
    pattern_text: &str,
    plan_id: Option<i64>,
    col: &ScopedColumn,
    col_idx: usize,
    _case_sensitive: bool,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    if col.is_hidden() {
        return Ok(());
    }
    let (inner_pattern, is_quoted) = strip_regex_backticks(pattern_text.as_bytes());
    let effective_plan_id = if is_quoted { None } else { plan_id };
    if let Some(pid) = effective_plan_id
        && !col.has_plan_id(pid)
    {
        return Ok(());
    }
    let col_text = graph.require_symbol(col.name, origin)?;
    if simple_regex_matches(col_text.as_bytes(), inner_pattern) {
        let col_expr = make_indexed_unresolved_col(graph, col.name, col_idx, origin)?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: None,
            metadata: None,
        });
        output_names.push(col.name);
    }
    Ok(())
}

fn build_with_columns_renamed_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    renames: &[(SymbolId, SymbolId)],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(columns.len());
    let mut out_cols = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        let new_name = if col.is_hidden() {
            None
        } else {
            find_symbol_rename(graph, col.name, renames, case_sensitive)
        };
        let expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
        let out_col = match new_name {
            Some(renamed) => ScopedColumn {
                name: renamed,
                qualifier: Vec::new(),
                plan_ids: Vec::new(),
                data_type: col.data_type,
                hidden_metadata: false,
                hidden_using_key: false,
                origin: None,
            },
            None => col.clone(),
        };
        items.push(SelectItem::Expression {
            expression: expr,
            alias: new_name,
            metadata: None,
        });
        out_cols.push(out_col);
    }
    Ok((items, out_cols))
}

fn build_drop_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    drop_names: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::new();
    let mut out_cols = Vec::new();
    for (i, col) in columns.iter().enumerate() {
        if col.is_hidden() || !contains_symbol(graph, drop_names, col.name, case_sensitive) {
            let expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
            out_cols.push(col.clone());
        }
    }
    Ok((items, out_cols))
}

#[expect(clippy::too_many_arguments)]
fn push_with_column_item(
    graph: &mut PlanGraph,
    col: &ScopedColumn,
    col_index: usize,
    col_name: SymbolId,
    desugared: ExpressionId,
    meta_opt: &Option<Metadata>,
    case_sensitive: bool,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    next_cols: &mut Vec<ScopedColumn>,
    replaced: &mut bool,
) -> PlanResult<()> {
    if !col.is_hidden() && graph.symbols().matches(col.name, col_name, case_sensitive) {
        if !*replaced {
            items.push(SelectItem::Expression {
                expression: desugared,
                alias: Some(col_name),
                metadata: meta_opt.clone(),
            });
            next_cols.push(ScopedColumn::plain(col_name));
            *replaced = true;
        }
    } else {
        let c_expr = make_indexed_unresolved_col(graph, col.name, col_index, origin)?;
        items.push(SelectItem::Expression {
            expression: c_expr,
            alias: None,
            metadata: None,
        });
        next_cols.push(col.clone());
    }
    Ok(())
}

fn build_with_column_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    col_name: SymbolId,
    desugared: ExpressionId,
    meta_opt: &Option<Metadata>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>, bool)> {
    let mut items = Vec::with_capacity(columns.len() + 1);
    let mut next_cols = Vec::with_capacity(columns.len() + 1);
    let mut replaced = false;
    for (i, col) in columns.iter().enumerate() {
        push_with_column_item(
            graph,
            col,
            i,
            col_name,
            desugared,
            meta_opt,
            case_sensitive,
            origin,
            &mut items,
            &mut next_cols,
            &mut replaced,
        )?;
    }
    Ok((items, next_cols, replaced))
}

#[expect(clippy::too_many_arguments)]
fn append_filtered_pivot_aggs(
    graph: &mut PlanGraph,
    agg_exprs: &[ExpressionId],
    val_exprs: &[ExpressionId],
    cond: ExpressionId,
    alias: Option<SymbolId>,
    origin: Origin,
    out_aggs: &mut Vec<ExpressionId>,
    out_agg_aliases: &mut Vec<Option<SymbolId>>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for (agg_idx, &agg_expr) in agg_exprs.iter().enumerate() {
        let filtered = apply_pivot_filter_to_agg(graph, agg_expr, cond, origin)?;
        let name = match alias {
            Some(a) => a,
            None => format_pivot_value_name(
                graph,
                val_exprs,
                agg_expr,
                agg_exprs.len() > 1,
                out_names.len() + agg_idx,
                origin,
            )?,
        };
        out_aggs.push(filtered);
        out_agg_aliases.push(Some(name));
        out_names.push(name);
    }
    Ok(())
}

fn append_unpivot_id_items(
    graph: &mut PlanGraph,
    ids: &[ExpressionId],
    proj_items: &mut Vec<SelectItem>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for (i, &id_expr) in ids.iter().enumerate() {
        let name = derive_expression_name(graph, id_expr, i)?;
        proj_items.push(SelectItem::Expression {
            expression: id_expr,
            alias: None,
            metadata: None,
        });
        out_names.push(name);
    }
    Ok(())
}

fn append_unpivot_gen_items(
    graph: &mut PlanGraph,
    gen_col_names: &[SymbolId],
    origin: Origin,
    proj_items: &mut Vec<SelectItem>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for &col_name in gen_col_names {
        let col_expr = make_unresolved_col(graph, col_name, origin)?;
        proj_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(col_name),
            metadata: None,
        });
        out_names.push(col_name);
    }
    Ok(())
}

fn collect_drop_column_expr_names(
    graph: &PlanGraph,
    exprs: &[ExpressionId],
    drop_names: &mut Vec<SymbolId>,
) {
    for &id in exprs {
        if let Some(expr) = graph.expression(id)
            && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind
        {
            drop_names.push(u.name);
        }
    }
}

#[expect(clippy::manual_map)]
fn find_fill_value(
    graph: &PlanGraph,
    col_name: SymbolId,
    columns: &[SymbolId],
    values: &[ExpressionId],
    case_sensitive: bool,
) -> Option<ExpressionId> {
    if columns.is_empty() {
        return match values.first() {
            Some(&v) => Some(v),
            None => None,
        };
    }
    for (i, &col) in columns.iter().enumerate() {
        if graph.symbols().matches(col, col_name, case_sensitive) {
            return if i < values.len() {
                Some(values[i])
            } else {
                match values.first() {
                    Some(&v) => Some(v),
                    None => None,
                }
            };
        }
    }
    None
}

fn build_all_not_null_predicate(
    graph: &mut PlanGraph,
    cols: &[SymbolId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let first_col = make_unresolved_col(graph, cols[0], origin)?;
    let acc = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: first_col,
        },
        origin,
    ))?;
    extend_binary_not_null_predicate(graph, acc, &cols[1..], BinaryOperator::And, origin)
}

fn build_any_not_null_predicate(
    graph: &mut PlanGraph,
    cols: &[SymbolId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let first_col = make_unresolved_col(graph, cols[0], origin)?;
    let acc = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: first_col,
        },
        origin,
    ))?;
    extend_binary_not_null_predicate(graph, acc, &cols[1..], BinaryOperator::Or, origin)
}

fn extend_binary_not_null_predicate(
    graph: &mut PlanGraph,
    mut acc: ExpressionId,
    cols: &[SymbolId],
    operator: BinaryOperator,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    for &col in cols {
        acc = combine_not_null_term(graph, acc, col, operator, origin)?;
    }
    Ok(acc)
}

fn combine_not_null_term(
    graph: &mut PlanGraph,
    acc: ExpressionId,
    col: SymbolId,
    operator: BinaryOperator,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let c = make_unresolved_col(graph, col, origin)?;
    let nn = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: c,
        },
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator,
            left: acc,
            right: nn,
        },
        origin,
    ))
}

fn build_count_not_null_predicate(
    graph: &mut PlanGraph,
    cols: &[SymbolId],
    threshold: u32,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let int32_type = graph.add_data_type(DataType::Int32)?;
    let one_val = graph.add_value(Value::Int32(1))?;
    let zero_val = graph.add_value(Value::Int32(0))?;
    let thresh_val = graph.add_value(Value::Int32(threshold as i32))?;
    let one_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(one_val),
        }),
        origin,
    ))?;
    let zero_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(zero_val),
        }),
        origin,
    ))?;
    let thresh_lit = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int32_type,
            value: Some(thresh_val),
        }),
        origin,
    ))?;
    let sum = accumulate_not_null_count(graph, cols, zero_lit, one_lit, origin)?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThanOrEqual,
            left: sum,
            right: thresh_lit,
        },
        origin,
    ))
}

fn accumulate_not_null_count(
    graph: &mut PlanGraph,
    cols: &[SymbolId],
    zero_lit: ExpressionId,
    one_lit: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut sum = zero_lit;
    for &col in cols {
        sum = add_not_null_count_term(graph, sum, col, one_lit, zero_lit, origin)?;
    }
    Ok(sum)
}

fn add_not_null_count_term(
    graph: &mut PlanGraph,
    sum: ExpressionId,
    col: SymbolId,
    one_lit: ExpressionId,
    zero_lit: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let c = make_unresolved_col(graph, col, origin)?;
    let nn = graph.add_expression(Expression::new(
        ExpressionKind::Unary {
            operator: UnaryOperator::IsNotNull,
            expression: c,
        },
        origin,
    ))?;
    let term = graph.add_expression(Expression::new(
        ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(nn, one_lit)],
            else_expr: Some(zero_lit),
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::Add,
            left: sum,
            right: term,
        },
        origin,
    ))
}

fn build_replace_case(
    graph: &mut PlanGraph,
    col_expr: ExpressionId,
    replacements: &[sail_plan_core::graph::ValueReplacement],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut when_then = Vec::with_capacity(replacements.len());
    for r in replacements {
        let old_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(r.old_value),
            origin,
        ))?;
        let new_lit = graph.add_expression(Expression::new(
            ExpressionKind::Literal(r.new_value),
            origin,
        ))?;
        let cond = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::IsNotDistinctFrom,
                left: col_expr,
                right: old_lit,
            },
            origin,
        ))?;
        when_then.push((cond, new_lit));
    }
    graph.add_expression(Expression::new(
        ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then,
            else_expr: Some(col_expr),
        }),
        origin,
    ))
}

fn build_pivot_match_condition(
    graph: &mut PlanGraph,
    pivot_cols: &[ExpressionId],
    val_exprs: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if pivot_cols.is_empty() || pivot_cols.len() != val_exprs.len() {
        return Err(PlanError::InvalidArity { origin });
    }
    let cond = graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left: pivot_cols[0],
            right: val_exprs[0],
        },
        origin,
    ))?;
    extend_pivot_match_condition(graph, cond, &pivot_cols[1..], &val_exprs[1..], origin)
}

fn extend_pivot_match_condition(
    graph: &mut PlanGraph,
    mut cond: ExpressionId,
    pivot_cols: &[ExpressionId],
    val_exprs: &[ExpressionId],
    origin: Origin,
) -> PlanResult<ExpressionId> {
    for i in 0..pivot_cols.len() {
        cond = and_pivot_match_pair(graph, cond, pivot_cols[i], val_exprs[i], origin)?;
    }
    Ok(cond)
}

fn and_pivot_match_pair(
    graph: &mut PlanGraph,
    cond: ExpressionId,
    left: ExpressionId,
    right: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let next = graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::IsNotDistinctFrom,
            left,
            right,
        },
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::And,
            left: cond,
            right: next,
        },
        origin,
    ))
}

fn apply_pivot_filter_to_agg(
    graph: &mut PlanGraph,
    agg_expr: ExpressionId,
    cond: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let expr = graph.require_expression(agg_expr, origin)?.clone();
    match expr.kind {
        ExpressionKind::FunctionCall(mut call) => {
            call.site = graph.allocate_site_id()?;
            call.filter = Some(cond);
            if let Deferred::Pending(mut syntax) = call.function {
                syntax.filter = Some(cond);
                call.function = Deferred::Pending(syntax);
            }
            graph.add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
        }
        ExpressionKind::Literal(_) => {
            let first_sym = graph.intern_symbol("first")?;
            graph.build_system_call(
                first_sym,
                vec![CallArgument {
                    name: None,
                    expression: agg_expr,
                }],
                false,
                None,
                Some(cond),
                Vec::new(),
                origin,
            )
        }
        _ => Ok(agg_expr),
    }
}

fn unwrap_grouping_aliases(graph: &PlanGraph, grouping: &[ExpressionId]) -> Vec<ExpressionId> {
    let mut out = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        out.push(strip_top_alias_expr(graph, grouping[i]));
        i += 1;
    }
    out
}

fn build_pivot_aggregate_items(
    graph: &mut PlanGraph,
    grouping: &[ExpressionId],
    pivot_aggs: &[ExpressionId],
    pivot_aliases: &[Option<SymbolId>],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut items = Vec::with_capacity(grouping.len() + pivot_aggs.len());
    extend_expr_ids(&mut items, grouping);
    append_aliased_pivot_aggs(graph, pivot_aggs, pivot_aliases, origin, &mut items)?;
    Ok(items)
}

fn extend_expr_ids(out: &mut Vec<ExpressionId>, src: &[ExpressionId]) {
    let mut i = 0usize;
    while i < src.len() {
        out.push(src[i]);
        i += 1;
    }
}

fn append_aliased_pivot_aggs(
    graph: &mut PlanGraph,
    pivot_aggs: &[ExpressionId],
    pivot_aliases: &[Option<SymbolId>],
    origin: Origin,
    items: &mut Vec<ExpressionId>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < pivot_aggs.len() {
        let alias = if i < pivot_aliases.len() {
            pivot_aliases[i]
        } else {
            None
        };
        let expr = maybe_wrap_pivot_alias(graph, pivot_aggs[i], alias, origin)?;
        items.push(expr);
        i += 1;
    }
    Ok(())
}

fn maybe_wrap_pivot_alias(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    alias: Option<SymbolId>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match alias {
        Some(name) => graph.add_expression(Expression::new(
            ExpressionKind::Alias(sail_plan_core::graph::AliasSyntax {
                expression: expr_id,
                name,
                metadata: None,
            }),
            origin,
        )),
        None => Ok(expr_id),
    }
}

fn unwrap_alias_once(graph: &PlanGraph, expr_id: ExpressionId) -> Option<ExpressionId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => Some(alias.expression),
        _ => None,
    }
}

fn strip_top_alias_expr(graph: &PlanGraph, mut expr_id: ExpressionId) -> ExpressionId {
    let mut visited = 0usize;
    let max_hops = graph.expressions().len();
    let mut done = false;
    while visited < max_hops && !done {
        visited += 1;
        match unwrap_alias_once(graph, expr_id) {
            Some(inner) => expr_id = inner,
            None => done = true,
        }
    }
    expr_id
}

fn build_resolved_pivot_aggregates(
    graph: &mut PlanGraph,
    resolved: &ResolvedPivotData,
    pivot_cols: &[ExpressionId],
    agg_exprs: &[ExpressionId],
    origin: Origin,
    out_aggs: &mut Vec<ExpressionId>,
    out_agg_aliases: &mut Vec<Option<SymbolId>>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < resolved.values.len() {
        build_one_resolved_pivot_value(
            graph,
            &resolved.values[i],
            resolved.agg_names.as_slice(),
            resolved.uses_pivot_first,
            pivot_cols,
            agg_exprs,
            origin,
            out_aggs,
            out_agg_aliases,
            out_names,
        )?;
        i += 1;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn build_one_resolved_pivot_value(
    graph: &mut PlanGraph,
    value: &ResolvedPivotValue,
    agg_names: &[SymbolId],
    uses_pivot_first: bool,
    pivot_cols: &[ExpressionId],
    agg_exprs: &[ExpressionId],
    origin: Origin,
    out_aggs: &mut Vec<ExpressionId>,
    out_agg_aliases: &mut Vec<Option<SymbolId>>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let cond = build_resolved_pivot_condition(
        graph,
        pivot_cols,
        value.values.as_slice(),
        uses_pivot_first,
        origin,
    )?;
    let row_present = if uses_pivot_first {
        Some(build_pivot_row_present_expr(graph, cond, origin)?)
    } else {
        None
    };
    let force_ignore_nulls = !uses_pivot_first;
    append_resolved_pivot_aggs_for_value(
        graph,
        value.alias,
        agg_names,
        agg_exprs,
        cond,
        row_present,
        force_ignore_nulls,
        origin,
        out_aggs,
        out_agg_aliases,
        out_names,
    )
}

#[expect(clippy::too_many_arguments)]
fn append_resolved_pivot_aggs_for_value(
    graph: &mut PlanGraph,
    value_alias: SymbolId,
    agg_names: &[SymbolId],
    agg_exprs: &[ExpressionId],
    cond: ExpressionId,
    row_present: Option<ExpressionId>,
    force_ignore_nulls: bool,
    origin: Origin,
    out_aggs: &mut Vec<ExpressionId>,
    out_agg_aliases: &mut Vec<Option<SymbolId>>,
    out_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let single_aggregate = agg_exprs.len() == 1;
    let mut agg_idx = 0usize;
    while agg_idx < agg_exprs.len() {
        let raw_agg = strip_top_alias_expr(graph, agg_exprs[agg_idx]);
        let filtered = inject_pivot_filter_expr(graph, raw_agg, cond, force_ignore_nulls, origin)?;
        let guarded = wrap_pivot_row_present(graph, filtered, row_present, origin)?;
        let col_name = format_resolved_pivot_col_name(
            graph,
            value_alias,
            agg_names,
            agg_idx,
            single_aggregate,
            origin,
        )?;
        out_aggs.push(guarded);
        out_agg_aliases.push(Some(col_name));
        out_names.push(col_name);
        agg_idx += 1;
    }
    Ok(())
}

fn is_typed_value_nan(graph: &PlanGraph, tv: TypedValue) -> bool {
    let Some(val_id) = tv.value else {
        return false;
    };
    let Some(val) = graph.value(val_id) else {
        return false;
    };
    match *val {
        Value::Float32Bits(bits) => {
            (bits & 0x7f80_0000) == 0x7f80_0000 && (bits & 0x007f_ffff) != 0
        }
        Value::Float64Bits(bits) => {
            (bits & 0x7ff0_0000_0000_0000) == 0x7ff0_0000_0000_0000
                && (bits & 0x000f_ffff_ffff_ffff) != 0
        }
        Value::Float16Bits(bits) => {
            let exp = (bits >> 10) & 0x1f;
            let mant = bits & 0x03ff;
            exp == 0x1f && mant != 0
        }
        _ => false,
    }
}

fn build_resolved_pivot_pair_pred(
    graph: &mut PlanGraph,
    col_expr: ExpressionId,
    tv: TypedValue,
    uses_pivot_first: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if tv.value.is_none() {
        return graph.add_expression(Expression::new(
            ExpressionKind::Unary {
                operator: UnaryOperator::IsNull,
                expression: col_expr,
            },
            origin,
        ));
    }
    if is_typed_value_nan(graph, tv) {
        if uses_pivot_first {
            let bool_ty = graph.add_data_type(DataType::Boolean)?;
            let false_val = graph.add_value(Value::Boolean(false))?;
            return graph.add_expression(Expression::new(
                ExpressionKind::Literal(TypedValue {
                    data_type: bool_ty,
                    value: Some(false_val),
                }),
                origin,
            ));
        }
        let lit_expr =
            graph.add_expression(Expression::new(ExpressionKind::Literal(tv), origin))?;
        return graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::IsNotDistinctFrom,
                left: col_expr,
                right: lit_expr,
            },
            origin,
        ));
    }
    let lit_expr = graph.add_expression(Expression::new(ExpressionKind::Literal(tv), origin))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            left: col_expr,
            right: lit_expr,
        },
        origin,
    ))
}

fn build_resolved_pivot_condition(
    graph: &mut PlanGraph,
    pivot_cols: &[ExpressionId],
    values: &[TypedValue],
    uses_pivot_first: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if pivot_cols.is_empty() || pivot_cols.len() != values.len() {
        return Err(PlanError::InvalidArity { origin });
    }
    let initial =
        build_resolved_pivot_pair_pred(graph, pivot_cols[0], values[0], uses_pivot_first, origin)?;
    extend_resolved_pivot_condition(
        graph,
        initial,
        &pivot_cols[1..],
        &values[1..],
        uses_pivot_first,
        origin,
    )
}

fn extend_resolved_pivot_condition(
    graph: &mut PlanGraph,
    mut cond: ExpressionId,
    pivot_cols: &[ExpressionId],
    values: &[TypedValue],
    uses_pivot_first: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut j = 0usize;
    while j < pivot_cols.len() {
        let next = build_resolved_pivot_pair_pred(
            graph,
            pivot_cols[j],
            values[j],
            uses_pivot_first,
            origin,
        )?;
        cond = graph.add_expression(Expression::new(
            ExpressionKind::Binary {
                operator: BinaryOperator::And,
                left: cond,
                right: next,
            },
            origin,
        ))?;
        j += 1;
    }
    Ok(cond)
}

fn build_pivot_row_present_expr(
    graph: &mut PlanGraph,
    cond: ExpressionId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let int64_ty = graph.add_data_type(DataType::Int64)?;
    let one_val = graph.add_value(Value::Int64(1))?;
    let zero_val = graph.add_value(Value::Int64(0))?;
    let one_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_ty,
            value: Some(one_val),
        }),
        origin,
    ))?;
    let zero_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: int64_ty,
            value: Some(zero_val),
        }),
        origin,
    ))?;
    let count_sym = graph.intern_symbol("count")?;
    let count_call = graph.build_system_call(
        count_sym,
        vec![CallArgument {
            name: None,
            expression: one_expr,
        }],
        false,
        None,
        Some(cond),
        Vec::new(),
        origin,
    )?;
    graph.add_expression(Expression::new(
        ExpressionKind::Binary {
            operator: BinaryOperator::GreaterThan,
            left: count_call,
            right: zero_expr,
        },
        origin,
    ))
}

fn wrap_pivot_row_present(
    graph: &mut PlanGraph,
    filtered: ExpressionId,
    row_present: Option<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let Some(cond) = row_present else {
        return Ok(filtered);
    };
    let null_ty = graph.add_data_type(DataType::Null)?;
    let null_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: null_ty,
            value: None,
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::Case(CaseExpression {
            operand: None,
            when_then: vec![(cond, filtered)],
            else_expr: Some(null_expr),
        }),
        origin,
    ))
}

fn resolve_pivot_agg_name_text(
    graph: &PlanGraph,
    agg_names: &[SymbolId],
    agg_idx: usize,
    origin: Origin,
) -> PlanResult<String> {
    if agg_idx < agg_names.len() {
        graph.require_symbol_owned(agg_names[agg_idx], origin)
    } else {
        let mut s = String::from("_c");
        push_usize_decimal(&mut s, agg_idx);
        Ok(s)
    }
}

fn format_resolved_pivot_col_name(
    graph: &mut PlanGraph,
    value_alias: SymbolId,
    agg_names: &[SymbolId],
    agg_idx: usize,
    single_aggregate: bool,
    origin: Origin,
) -> PlanResult<SymbolId> {
    if single_aggregate {
        return Ok(value_alias);
    }
    let mut combined = graph.require_symbol_owned(value_alias, origin)?;
    let agg_text = resolve_pivot_agg_name_text(graph, agg_names, agg_idx, origin)?;
    #[expect(clippy::single_char_add_str)]
    combined.push_str("_");
    combined.push_str(agg_text.as_str());
    graph.intern_symbol_owned(combined)
}

fn is_first_or_last_call(graph: &PlanGraph, call: &FunctionCall) -> bool {
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    if syntax.name.len() != 1 {
        return false;
    }
    let Some(raw) = graph.symbols().get(syntax.name[0]) else {
        return false;
    };
    raw.eq_ignore_ascii_case("first")
        || raw.eq_ignore_ascii_case("first_value")
        || raw.eq_ignore_ascii_case("last")
        || raw.eq_ignore_ascii_case("last_value")
}

struct PivotFilterRewriter {
    cond: ExpressionId,
    force_ignore_nulls: bool,
}

impl ExpressionRewriter for PivotFilterRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(mut call) => {
                if is_aggregate_call(graph, id) {
                    let merged = match call.filter {
                        Some(existing) => graph.add_expression(Expression::new(
                            ExpressionKind::Binary {
                                operator: BinaryOperator::And,
                                left: existing,
                                right: self.cond,
                            },
                            origin,
                        ))?,
                        None => self.cond,
                    };
                    if self.force_ignore_nulls && is_first_or_last_call(graph, &call) {
                        if call.arguments.len() >= 2 {
                            let bool_ty = graph.add_data_type(DataType::Boolean)?;
                            let true_val = graph.add_value(Value::Boolean(true))?;
                            let true_expr = graph.add_expression(Expression::new(
                                ExpressionKind::Literal(TypedValue {
                                    data_type: bool_ty,
                                    value: Some(true_val),
                                }),
                                origin,
                            ))?;
                            call.arguments[1].expression = true_expr;
                        } else if call.ignore_nulls.is_none() {
                            call.ignore_nulls = Some(true);
                        }
                    }
                    call.site = graph.allocate_site_id()?;
                    call.filter = Some(merged);
                    if let Deferred::Pending(mut syntax) = call.function {
                        syntax.filter = Some(merged);
                        if self.force_ignore_nulls && call.ignore_nulls == Some(true) {
                            syntax.ignore_nulls = Some(true);
                        }
                        call.function = Deferred::Pending(syntax);
                    }
                    graph
                        .add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
                } else {
                    call.site = graph.allocate_site_id()?;
                    call.arguments =
                        remap_pivot_call_args(call.arguments.as_slice(), mapped, origin)?;
                    graph
                        .add_expression(Expression::new(ExpressionKind::FunctionCall(call), origin))
                }
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn remap_pivot_call_args(
    args: &[CallArgument],
    mapped: &[Option<ExpressionId>],
    origin: Origin,
) -> PlanResult<Vec<CallArgument>> {
    let mut out = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        out.push(CallArgument {
            name: args[i].name,
            expression: require_mapped_expression(mapped, args[i].expression, origin)?,
        });
        i += 1;
    }
    Ok(out)
}

fn is_literal_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    match graph.expression(expr_id) {
        Some(e) => matches!(e.kind, ExpressionKind::Literal(_)),
        None => false,
    }
}

fn inject_pivot_filter_expr(
    graph: &mut PlanGraph,
    agg_expr: ExpressionId,
    cond: ExpressionId,
    force_ignore_nulls: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    if is_literal_expr(graph, agg_expr) {
        let first_sym = graph.intern_symbol("first")?;
        return graph.build_system_call(
            first_sym,
            vec![CallArgument {
                name: None,
                expression: agg_expr,
            }],
            false,
            if force_ignore_nulls { Some(true) } else { None },
            Some(cond),
            Vec::new(),
            origin,
        );
    }
    let mut rewriter = PivotFilterRewriter {
        cond,
        force_ignore_nulls,
    };
    rewrite_expression(graph, agg_expr, false, &mut rewriter)
}

fn collect_pivot_referenced_columns(
    graph: &PlanGraph,
    pivot_cols: &[ExpressionId],
    agg_exprs: &[ExpressionId],
) -> Vec<SymbolId> {
    let mut used = Vec::new();
    let mut stack = Vec::with_capacity(pivot_cols.len() + agg_exprs.len());
    for &id in pivot_cols {
        stack.push(id);
    }
    for &id in agg_exprs {
        stack.push(id);
    }
    while let Some(id) = stack.pop() {
        let Some(expr) = graph.expression(id) else {
            continue;
        };
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                used.push(u.name);
            }
            ExpressionKind::Alias(a) => {
                stack.push(a.expression);
            }
            ExpressionKind::Cast(c) => {
                stack.push(c.expression);
            }
            ExpressionKind::GetStructField(g) => {
                stack.push(g.expression);
            }
            ExpressionKind::Unary { expression, .. } => {
                stack.push(*expression);
            }
            ExpressionKind::Binary { left, right, .. } => {
                stack.push(*left);
                stack.push(*right);
            }
            ExpressionKind::Case(c) => {
                if let Some(op) = c.operand {
                    stack.push(op);
                }
                for &(w, t) in &c.when_then {
                    stack.push(w);
                    stack.push(t);
                }
                if let Some(el) = c.else_expr {
                    stack.push(el);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                for arg in &call.arguments {
                    stack.push(arg.expression);
                }
                if let Some(f) = call.filter {
                    stack.push(f);
                }
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                stack.push(*child);
                stack.push(*extraction);
            }
            ExpressionKind::InList(il) => {
                stack.push(il.expression);
                for &item in &il.list {
                    stack.push(item);
                }
            }
            _ => {}
        }
    }
    used
}

fn infer_pivot_grouping_columns(
    graph: &mut PlanGraph,
    input_cols: &[ScopedColumn],
    used: &[SymbolId],
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut grouping = Vec::new();
    for (idx, col) in input_cols.iter().enumerate() {
        if !contains_symbol(graph, used, col.name, case_sensitive) {
            let expr = make_indexed_unresolved_col(graph, col.name, idx, origin)?;
            grouping.push(expr);
        }
    }
    Ok(grouping)
}

fn collect_scoped_column_names(cols: &[ScopedColumn]) -> Vec<SymbolId> {
    let mut out = Vec::with_capacity(cols.len());
    let mut i = 0usize;
    while i < cols.len() {
        out.push(cols[i].name);
        i += 1;
    }
    out
}

fn resolve_with_column_entry(
    name: SymbolId,
    index: usize,
    next_cols: &[ScopedColumn],
) -> ScopedColumn {
    if index < next_cols.len() && next_cols[index].name == name {
        next_cols[index].clone()
    } else {
        ScopedColumn::plain(name)
    }
}

fn build_final_with_column_scope(
    final_names: &[SymbolId],
    next_cols: &[ScopedColumn],
) -> Vec<ScopedColumn> {
    let mut out = Vec::with_capacity(final_names.len());
    let mut i = 0usize;
    while i < final_names.len() {
        out.push(resolve_with_column_entry(final_names[i], i, next_cols));
        i += 1;
    }
    out
}

fn compute_join_scope(
    graph: &PlanGraph,
    join_rel_id: RelationId,
    kind: JoinKind,
    condition: &Deferred<JoinCondition, JoinCriteriaSyntax>,
    left: &ScopeInfo,
    right: &ScopeInfo,
    case_sensitive: bool,
) -> ScopeInfo {
    match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::LeftMark => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti | JoinKind::RightMark => right.clone(),
        _ => match condition {
            Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                build_using_join_scope(graph, left, right, names.as_slice(), case_sensitive)
            }
            Deferred::Pending(JoinCriteriaSyntax::Natural) => {
                let common = find_natural_join_names(graph, left, right, case_sensitive);
                build_using_join_scope(graph, left, right, common.as_slice(), case_sensitive)
            }
            _ => left.concat_for_join(right, join_rel_id),
        },
    }
}

fn find_natural_join_names(
    graph: &PlanGraph,
    left: &ScopeInfo,
    right: &ScopeInfo,
    case_sensitive: bool,
) -> Vec<SymbolId> {
    let mut common = Vec::new();
    for lcol in &left.columns {
        if !lcol.is_hidden() && scope_contains_visible_name(graph, right, lcol.name, case_sensitive)
        {
            common.push(lcol.name);
        }
    }
    common
}

fn scope_contains_visible_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for col in &scope.columns {
        if !col.is_hidden() && graph.symbols().matches(col.name, name, case_sensitive) {
            return true;
        }
    }
    false
}

fn scope_contains_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for col in &scope.columns {
        if graph.symbols().matches(col.name, name, case_sensitive) {
            return true;
        }
    }
    false
}

fn build_using_join_scope(
    graph: &PlanGraph,
    left: &ScopeInfo,
    right: &ScopeInfo,
    using_names: &[SymbolId],
    case_sensitive: bool,
) -> ScopeInfo {
    let mut columns = Vec::new();
    for &u in using_names {
        columns.push(ScopedColumn::plain(u));
    }
    for col in &left.columns {
        if !contains_symbol(graph, using_names, col.name, case_sensitive) {
            columns.push(col.clone());
        }
    }
    for col in &right.columns {
        if !contains_symbol(graph, using_names, col.name, case_sensitive) {
            columns.push(col.clone());
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn merge_set_op_scope(
    graph: &PlanGraph,
    left: &ScopeInfo,
    right: &ScopeInfo,
    case_sensitive: bool,
) -> ScopeInfo {
    let mut out = left.clone();
    for col in &right.columns {
        if !scope_contains_name(graph, &out, col.name, case_sensitive) {
            out.columns.push(col.clone());
        }
    }
    out
}

fn is_generator_call(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    matches!(syntax.capabilities, Deferred::Ready(caps) if caps.is_generator)
}

fn is_outer_generator_call(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    matches!(syntax.capabilities, Deferred::Ready(caps) if caps.is_outer_generator)
}

fn generator_column_kind(graph: &PlanGraph, id: ExpressionId) -> u8 {
    match generator_output_shape(graph, id) {
        sail_plan_core::graph::GeneratorOutputShape::PosExplode => 1,
        sail_plan_core::graph::GeneratorOutputShape::VariantExplode => 2,
        sail_plan_core::graph::GeneratorOutputShape::TimeWindow => 3,
        sail_plan_core::graph::GeneratorOutputShape::JsonTuple => 4,
        sail_plan_core::graph::GeneratorOutputShape::None
        | sail_plan_core::graph::GeneratorOutputShape::SingleColumn
        | sail_plan_core::graph::GeneratorOutputShape::Inline
        | sail_plan_core::graph::GeneratorOutputShape::Stack => 0,
    }
}

fn generator_output_shape(
    graph: &PlanGraph,
    id: ExpressionId,
) -> sail_plan_core::graph::GeneratorOutputShape {
    let Some(expr) = graph.expression(id) else {
        return sail_plan_core::graph::GeneratorOutputShape::None;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return sail_plan_core::graph::GeneratorOutputShape::None;
    };
    match &call.function {
        Deferred::Pending(syntax) => match syntax.capabilities {
            Deferred::Ready(caps) => caps.generator_shape,
            Deferred::Pending(_) => sail_plan_core::graph::GeneratorOutputShape::None,
        },
        Deferred::Ready(fn_id) => match graph.resources().function(*fn_id) {
            Some(def) => def.options.generator_shape,
            None => sail_plan_core::graph::GeneratorOutputShape::None,
        },
    }
}

fn json_tuple_field_count(graph: &PlanGraph, id: ExpressionId) -> usize {
    let Some(expr) = graph.expression(id) else {
        return 1;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return 1;
    };
    if call.arguments.len() > 1 {
        call.arguments.len() - 1
    } else {
        1
    }
}

fn intern_json_tuple_column_names(
    graph: &mut PlanGraph,
    count: usize,
) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(count);
    let mut i = 0usize;
    while i < count {
        let mut s = alloc::string::String::from("c");
        push_usize_decimal(&mut s, i);
        names.push(graph.intern_symbol(s.as_str())?);
        i += 1;
    }
    Ok(names)
}

fn default_generator_column_names(
    graph: &mut PlanGraph,
    id: ExpressionId,
) -> PlanResult<Vec<SymbolId>> {
    match generator_column_kind(graph, id) {
        1 => {
            let pos = graph.intern_symbol("pos")?;
            let col = graph.intern_symbol("col")?;
            Ok(vec![pos, col])
        }
        2 => {
            let pos = graph.intern_symbol("pos")?;
            let key = graph.intern_symbol("key")?;
            let value = graph.intern_symbol("value")?;
            Ok(vec![pos, key, value])
        }
        3 => {
            let w = graph.intern_symbol("window")?;
            Ok(vec![w])
        }
        4 => {
            let count = json_tuple_field_count(graph, id);
            intern_json_tuple_column_names(graph, count)
        }
        _ => {
            let col = graph.intern_symbol("col")?;
            Ok(vec![col])
        }
    }
}

fn extract_item_multi_alias(graph: &PlanGraph, item: &SelectItem) -> Option<Vec<SymbolId>> {
    let SelectItem::Expression { expression, .. } = item else {
        return None;
    };
    let expr = graph.expression(*expression)?;
    match &expr.kind {
        ExpressionKind::MultiAlias(ma) if !ma.names.is_empty() => Some(ma.names.clone()),
        _ => None,
    }
}

struct ContainsGeneratorVisitor {
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ContainsGeneratorVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if is_generator_call(graph, id) {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expression_contains_generator(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsGeneratorVisitor { found: false };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

#[expect(clippy::single_char_add_str)]
fn intern_gen_column_name(
    graph: &mut PlanGraph,
    gen_idx: usize,
    col_idx: usize,
) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_gen_");
    push_usize_decimal(&mut name, gen_idx);
    name.push_str("_");
    push_usize_decimal(&mut name, col_idx);
    graph.intern_symbol_owned(name)
}

fn intern_gen_column_names(
    graph: &mut PlanGraph,
    gen_idx: usize,
    count: usize,
) -> PlanResult<Vec<SymbolId>> {
    let mut out = Vec::with_capacity(count);
    let mut c = 0;
    while c < count {
        out.push(intern_gen_column_name(graph, gen_idx, c)?);
        c += 1;
    }
    Ok(out)
}

fn generator_arg_data_type(
    graph: &PlanGraph,
    gen_expr: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let expr = graph.expression(gen_expr)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    if call.arguments.is_empty() {
        return None;
    }
    let arg_expr = graph.expression(call.arguments[0].expression)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &arg_expr.kind else {
        return None;
    };
    let mut found: Option<DataTypeId> = None;
    let mut matched = false;
    let mut i = 0;
    while i < input_scope.columns.len() && !matched {
        if graph
            .symbols()
            .matches(input_scope.columns[i].name, u.name, case_sensitive)
        {
            found = input_scope.columns[i].data_type;
            matched = true;
        }
        i += 1;
    }
    found
}

fn lookup_scope_column_data_type(
    graph: &PlanGraph,
    u: &UnresolvedColumn,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    if let Some(idx) = u.resolved_index
        && idx < input_scope.columns.len()
    {
        return input_scope.columns[idx].data_type;
    }
    let mut found: Option<DataTypeId> = None;
    let mut matched = false;
    let mut i = 0usize;
    while i < input_scope.columns.len() && !matched {
        if graph
            .symbols()
            .matches(input_scope.columns[i].name, u.name, case_sensitive)
        {
            found = input_scope.columns[i].data_type;
            matched = true;
        }
        i += 1;
    }
    found
}

fn expr_is_map_producing(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    let mut stack = vec![expr_id];
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(cur) = stack.pop() {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        let Some(expr) = graph.expression(cur) else {
            continue;
        };
        if let Some(field) = graph.expression_field(cur)
            && is_map_data_type(graph, Some(field.data_type))
        {
            return true;
        }
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                let dt = lookup_scope_column_data_type(graph, u, input_scope, case_sensitive);
                if is_map_data_type(graph, dt) {
                    return true;
                }
            }
            ExpressionKind::Cast(cast) => {
                if is_map_data_type(graph, Some(cast.target_type)) {
                    return true;
                }
            }
            ExpressionKind::Alias(alias_syntax) => {
                stack.push(alias_syntax.expression);
            }
            ExpressionKind::Case(case) => {
                let mut i = 0usize;
                while i < case.when_then.len() {
                    stack.push(case.when_then[i].1);
                    i += 1;
                }
                if let Some(e) = case.else_expr {
                    stack.push(e);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                if let Deferred::Pending(syntax) = &call.function
                    && let Deferred::Ready(caps) = syntax.capabilities
                {
                    if caps.produces_map {
                        return true;
                    }
                    if caps.preserves_child_map_shape {
                        let mut i = 0usize;
                        while i < call.arguments.len() {
                            stack.push(call.arguments[i].expression);
                            i += 1;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    false
}

fn generator_arg_is_map(
    graph: &PlanGraph,
    gen_expr: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    let Some(expr) = graph.expression(gen_expr) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.arguments.is_empty() {
        return false;
    }
    expr_is_map_producing(
        graph,
        call.arguments[0].expression,
        input_scope,
        case_sensitive,
    )
}

fn infer_generator_output_names(
    graph: &mut PlanGraph,
    gen_expr: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<Vec<SymbolId>> {
    let arg_dt = generator_arg_data_type(graph, gen_expr, input_scope, case_sensitive);
    let kind = generator_function_kind(graph, gen_expr);
    if kind == 3 {
        // inline / inline_outer: expand struct field names from List<Struct<...>>.
        if let Some(field_names) = inline_struct_field_names(graph, arg_dt) {
            return Ok(field_names);
        }
    }
    let is_map = is_map_data_type(graph, arg_dt)
        || generator_arg_is_map(graph, gen_expr, input_scope, case_sensitive);
    if kind == 1 {
        let pos = graph.intern_symbol("pos")?;
        if is_map {
            let key = graph.intern_symbol("key")?;
            let value = graph.intern_symbol("value")?;
            return Ok(vec![pos, key, value]);
        }
        let col = graph.intern_symbol("col")?;
        return Ok(vec![pos, col]);
    }
    if kind == 2 {
        let pos = graph.intern_symbol("pos")?;
        let key = graph.intern_symbol("key")?;
        let value = graph.intern_symbol("value")?;
        return Ok(vec![pos, key, value]);
    }
    if is_map {
        let key = graph.intern_symbol("key")?;
        let value = graph.intern_symbol("value")?;
        return Ok(vec![key, value]);
    }
    let col = graph.intern_symbol("col")?;
    Ok(vec![col])
}

fn generator_function_kind(graph: &PlanGraph, id: ExpressionId) -> u8 {
    match generator_output_shape(graph, id) {
        sail_plan_core::graph::GeneratorOutputShape::PosExplode => 1,
        sail_plan_core::graph::GeneratorOutputShape::VariantExplode => 2,
        sail_plan_core::graph::GeneratorOutputShape::Inline => 3,
        sail_plan_core::graph::GeneratorOutputShape::None
        | sail_plan_core::graph::GeneratorOutputShape::SingleColumn
        | sail_plan_core::graph::GeneratorOutputShape::Stack
        | sail_plan_core::graph::GeneratorOutputShape::TimeWindow
        | sail_plan_core::graph::GeneratorOutputShape::JsonTuple => 0,
    }
}

fn is_map_data_type(graph: &PlanGraph, dt: Option<DataTypeId>) -> bool {
    let Some(id) = dt else {
        return false;
    };
    matches!(graph.data_type(id), Some(DataType::Map { .. }))
}

fn collect_field_name_symbols(fields: &[Field]) -> Vec<SymbolId> {
    let mut names = Vec::with_capacity(fields.len());
    for f in fields {
        names.push(f.name);
    }
    names
}

fn list_element_data_type(dt: &DataType) -> Option<DataTypeId> {
    match dt {
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => Some(item.data_type),
        _ => None,
    }
}

fn inline_struct_field_names(graph: &PlanGraph, dt: Option<DataTypeId>) -> Option<Vec<SymbolId>> {
    let id = dt?;
    let elem_dt = list_element_data_type(graph.data_type(id)?)?;
    let fields = graph.data_type(elem_dt)?.as_struct_fields()?;
    if fields.is_empty() {
        return None;
    }
    Some(collect_field_name_symbols(fields))
}

struct ExtractNestedGeneratorRewriter {
    current_input: RelationId,
    gen_counter: usize,
    skip_root: Option<ExpressionId>,
}

impl ExpressionRewriter for ExtractNestedGeneratorRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        let rebuilt =
            rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)?;
        if Some(id) != self.skip_root && is_generator_call(graph, rebuilt) {
            let (next_input, gen_expr) =
                extract_partition_ops_from_single_expr(graph, self.current_input, rebuilt, origin)?;
            self.current_input = next_input;
            let gen_idx = self.gen_counter;
            self.gen_counter += 1;
            let synth = intern_gen_column_name(graph, gen_idx, 0)?;
            let is_outer = is_outer_generator_call(graph, gen_expr);
            let gen_rel = graph.add_relation_detached(Relation::new(
                RelationKind::Generate(Generate {
                    input: self.current_input,
                    generator: gen_expr,
                    outer: is_outer,
                    qualifier: None,
                    column_names: vec![synth],
                }),
                origin,
            ))?;
            self.current_input = gen_rel;
            return make_unresolved_col(graph, synth, origin);
        }
        Ok(rebuilt)
    }
}

fn extract_generators_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    multi_aliases: Vec<Option<Vec<SymbolId>>>,
    output_names: Vec<SymbolId>,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>, Vec<SymbolId>)> {
    let mut any_gen = false;
    for item in &items {
        if let SelectItem::Expression { expression, .. } = item
            && expression_contains_generator(graph, *expression)
        {
            any_gen = true;
        }
    }
    if !any_gen {
        return Ok((input, items, output_names));
    }
    let mut current_input = input;
    let mut gen_counter = 0usize;
    let mut final_items = Vec::new();
    let mut final_names = Vec::new();
    extract_generators_from_items_loop(
        graph,
        items.as_slice(),
        multi_aliases.as_slice(),
        output_names.as_slice(),
        input_scope,
        case_sensitive,
        origin,
        &mut current_input,
        &mut gen_counter,
        &mut final_items,
        &mut final_names,
    )?;
    Ok((current_input, final_items, final_names))
}

#[expect(clippy::too_many_arguments)]
fn extract_generators_from_items_loop(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    multi_aliases: &[Option<Vec<SymbolId>>],
    output_names: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
    current_input: &mut RelationId,
    gen_counter: &mut usize,
    final_items: &mut Vec<SelectItem>,
    final_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut i = 0;
    while i < items.len() {
        let multi = if i < multi_aliases.len() {
            multi_aliases[i].clone()
        } else {
            None
        };
        let out_name = if i < output_names.len() {
            output_names[i]
        } else {
            graph.intern_generated_column_name(i)?
        };
        let next_input = extract_generators_from_single_item(
            graph,
            &items[i],
            multi,
            out_name,
            input_scope,
            case_sensitive,
            origin,
            *current_input,
            gen_counter,
            final_items,
            final_names,
        )?;
        *current_input = next_input;
        i += 1;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn extract_generators_from_single_item(
    graph: &mut PlanGraph,
    item: &SelectItem,
    multi_alias: Option<Vec<SymbolId>>,
    out_name: SymbolId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
    mut current_input: RelationId,
    gen_counter: &mut usize,
    final_items: &mut Vec<SelectItem>,
    final_names: &mut Vec<SymbolId>,
) -> PlanResult<RelationId> {
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item
    else {
        final_items.push(item.clone());
        final_names.push(out_name);
        return Ok(current_input);
    };
    let expr = *expression;
    if !expression_contains_generator(graph, expr) {
        final_items.push(item.clone());
        final_names.push(out_name);
        return Ok(current_input);
    }
    let top_is_gen = is_generator_call(graph, expr);
    let skip_root = if top_is_gen { Some(expr) } else { None };
    let (rewritten, next_input) =
        rewrite_nested_generators(graph, expr, current_input, gen_counter, skip_root)?;
    current_input = next_input;
    if !top_is_gen {
        final_items.push(SelectItem::Expression {
            expression: rewritten,
            alias: *alias,
            metadata: metadata.clone(),
        });
        final_names.push(out_name);
        return Ok(current_input);
    }
    let col_names = resolve_generator_col_names(
        graph,
        multi_alias,
        *alias,
        rewritten,
        input_scope,
        case_sensitive,
    )?;
    let (current_input, rewritten) =
        extract_partition_ops_from_single_expr(graph, current_input, rewritten, origin)?;
    let gen_idx = *gen_counter;
    *gen_counter = gen_idx + 1;
    let internal_names = intern_gen_column_names(graph, gen_idx, col_names.len())?;
    let is_outer = is_outer_generator_call(graph, rewritten);
    let gen_rel = graph.add_relation_detached(Relation::new(
        RelationKind::Generate(Generate {
            input: current_input,
            generator: rewritten,
            outer: is_outer,
            qualifier: None,
            column_names: internal_names.clone(),
        }),
        origin,
    ))?;
    push_generated_alias_items(
        graph,
        internal_names.as_slice(),
        col_names.as_slice(),
        origin,
        final_items,
        final_names,
    )?;
    Ok(gen_rel)
}

fn push_generated_alias_items(
    graph: &mut PlanGraph,
    internal_names: &[SymbolId],
    col_names: &[SymbolId],
    origin: Origin,
    final_items: &mut Vec<SelectItem>,
    final_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut j = 0;
    while j < internal_names.len() && j < col_names.len() {
        let col_expr = make_unresolved_col(graph, internal_names[j], origin)?;
        final_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(col_names[j]),
            metadata: None,
        });
        final_names.push(col_names[j]);
        j += 1;
    }
    Ok(())
}

fn extract_windows_from_select_item(
    graph: &mut PlanGraph,
    item: SelectItem,
    window_items: &mut Vec<WindowItem>,
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            if expression_contains_window(graph, expression) {
                let rewritten_expr =
                    replace_windows_with_columns(graph, expression, window_items, origin)?;
                Ok(SelectItem::Expression {
                    expression: rewritten_expr,
                    alias,
                    metadata,
                })
            } else {
                Ok(SelectItem::Expression {
                    expression,
                    alias,
                    metadata,
                })
            }
        }
        other => Ok(other),
    }
}

fn extract_windows_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    stage_scope: &ScopeInfo,
    allow_stage_input_file: bool,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut window_items = Vec::new();
    let mut rewritten_items = Vec::with_capacity(items.len());
    let mut item_has_window = Vec::with_capacity(items.len());
    let mut win_dep_aliases: Vec<SymbolId> = Vec::new();
    for item in items {
        let (has_win, alias_opt) = classify_select_item_window_dep(
            graph,
            &item,
            win_dep_aliases.as_slice(),
            case_sensitive,
        );
        if has_win && let Some(alias_sym) = alias_opt {
            win_dep_aliases.push(alias_sym);
        }
        item_has_window.push(has_win);
        let rewritten = extract_windows_from_select_item(graph, item, &mut window_items, origin)?;
        rewritten_items.push(rewritten);
    }
    if window_items.is_empty() {
        Ok((input, rewritten_items))
    } else {
        let win_input = if allow_stage_input_file {
            stage_input_file_for_window_siblings(
                graph,
                input,
                stage_scope,
                &mut rewritten_items,
                item_has_window.as_slice(),
                origin,
            )?
        } else {
            input
        };
        let win_rel = graph.add_relation_detached(Relation::new(
            RelationKind::Window(WindowRelation {
                input: win_input,
                items: window_items,
            }),
            origin,
        ))?;
        Ok((win_rel, rewritten_items))
    }
}

fn classify_select_item_window_dep(
    graph: &PlanGraph,
    item: &SelectItem,
    win_dep_aliases: &[SymbolId],
    case_sensitive: bool,
) -> (bool, Option<SymbolId>) {
    let SelectItem::Expression {
        expression, alias, ..
    } = item
    else {
        return (false, None);
    };
    let has_win = expression_contains_window(graph, *expression)
        || expression_references_any_symbol(graph, *expression, win_dep_aliases, case_sensitive);
    (has_win, *alias)
}

struct ReferencesAnySymbolVisitor<'a> {
    targets: &'a [SymbolId],
    case_sensitive: bool,
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ReferencesAnySymbolVisitor<'_> {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind
            && u.qualifier.is_empty()
            && u.resolved_index.is_none()
            && symbol_in_slice(graph, self.targets, u.name, self.case_sensitive)
        {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expression_references_any_symbol(
    graph: &PlanGraph,
    root: ExpressionId,
    targets: &[SymbolId],
    case_sensitive: bool,
) -> bool {
    if targets.is_empty() {
        return false;
    }
    let mut visitor = ReferencesAnySymbolVisitor {
        targets,
        case_sensitive,
        found: false,
    };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn symbol_in_slice(
    graph: &PlanGraph,
    targets: &[SymbolId],
    sym: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut i = 0usize;
    while i < targets.len() {
        if graph.symbols().matches(targets[i], sym, case_sensitive) {
            return true;
        }
        i += 1;
    }
    false
}

#[expect(clippy::manual_map)]
fn extract_call_name_symbol(
    graph: &PlanGraph,
    func: &Deferred<sail_plan_core::graph::FunctionId, FunctionSyntax>,
) -> Option<SymbolId> {
    match func {
        Deferred::Pending(syntax) => {
            let n = syntax.name.len();
            if n == 0 {
                None
            } else {
                Some(syntax.name[n - 1])
            }
        }
        Deferred::Ready(fn_id) => match graph.resources().function(*fn_id) {
            Some(f) => Some(f.key.name),
            None => None,
        },
    }
}

fn is_zero_arg_input_file_call(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if !call.arguments.is_empty() {
        return false;
    }
    let Some(name_sym) = extract_call_name_symbol(graph, &call.function) else {
        return false;
    };
    let Some(name) = graph.symbols().get(name_sym) else {
        return false;
    };
    name.eq_ignore_ascii_case("input_file_name")
        || name.eq_ignore_ascii_case("input_file_block_start")
        || name.eq_ignore_ascii_case("input_file_block_length")
}

struct ContainsInputFileVisitor {
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ContainsInputFileVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if is_zero_arg_input_file_call(graph, id) {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expression_contains_input_file_call(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsInputFileVisitor { found: false };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

struct StageInputFileRewriter {
    base_len: usize,
    staged: Vec<(ExpressionId, SymbolId)>,
}

impl ExpressionRewriter for StageInputFileRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if is_zero_arg_input_file_call(graph, id) {
            let slot_idx = self.base_len + self.staged.len();
            let alias = intern_win_input_file_name(graph, self.staged.len())?;
            self.staged.push((id, alias));
            return make_indexed_unresolved_col(graph, alias, slot_idx, origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

fn intern_win_input_file_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_win_input_file_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn apply_batched_with_column_entry(
    graph: &PlanGraph,
    col_name: SymbolId,
    desugared: ExpressionId,
    meta_opt: Option<Metadata>,
    case_sensitive: bool,
    items: &mut Vec<SelectItem>,
    next_cols: &mut Vec<ScopedColumn>,
) {
    let mut replaced = false;
    let mut j = 0usize;
    while j < next_cols.len() {
        if graph
            .symbols()
            .matches(next_cols[j].name, col_name, case_sensitive)
        {
            items[j] = SelectItem::Expression {
                expression: desugared,
                alias: Some(col_name),
                metadata: meta_opt.clone(),
            };
            next_cols[j] = ScopedColumn::plain(col_name);
            replaced = true;
        }
        j += 1;
    }
    if !replaced {
        items.push(SelectItem::Expression {
            expression: desugared,
            alias: Some(col_name),
            metadata: meta_opt,
        });
        next_cols.push(ScopedColumn::plain(col_name));
    }
}

fn select_item_has_window_free_input_file(
    graph: &PlanGraph,
    item: &SelectItem,
    has_win: bool,
) -> bool {
    if has_win {
        return false;
    }
    match item {
        SelectItem::Expression { expression, .. } => {
            expression_contains_input_file_call(graph, *expression)
        }
        _ => false,
    }
}

fn rewrite_window_free_input_file_item(
    graph: &mut PlanGraph,
    item: &mut SelectItem,
    has_win: bool,
    rewriter: &mut StageInputFileRewriter,
) -> PlanResult<()> {
    if has_win {
        return Ok(());
    }
    let SelectItem::Expression {
        expression,
        alias,
        metadata,
    } = item.clone()
    else {
        return Ok(());
    };
    if expression_contains_input_file_call(graph, expression) {
        let replaced = rewrite_expression(graph, expression, true, rewriter)?;
        *item = SelectItem::Expression {
            expression: replaced,
            alias,
            metadata,
        };
    }
    Ok(())
}

fn build_initial_with_column_items(
    graph: &mut PlanGraph,
    input_scope: &ScopeInfo,
    extra_cap: usize,
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(input_scope.columns.len() + extra_cap);
    let mut next_cols = Vec::with_capacity(input_scope.columns.len() + extra_cap);
    let mut i = 0usize;
    while i < input_scope.columns.len() {
        let col = &input_scope.columns[i];
        if !col.hidden_metadata {
            let col_expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: col_expr,
                alias: None,
                metadata: None,
            });
            next_cols.push(col.clone());
        }
        i += 1;
    }
    Ok((items, next_cols))
}

fn any_window_free_input_file(
    graph: &PlanGraph,
    items: &[SelectItem],
    item_has_window: &[bool],
) -> bool {
    let mut needed = false;
    let mut i = 0usize;
    while i < items.len() && i < item_has_window.len() && !needed {
        if select_item_has_window_free_input_file(graph, &items[i], item_has_window[i]) {
            needed = true;
        }
        i += 1;
    }
    needed
}

fn rewrite_all_window_free_input_file_items(
    graph: &mut PlanGraph,
    items: &mut [SelectItem],
    item_has_window: &[bool],
    rewriter: &mut StageInputFileRewriter,
) -> PlanResult<()> {
    let mut idx = 0usize;
    while idx < items.len() && idx < item_has_window.len() {
        rewrite_window_free_input_file_item(
            graph,
            &mut items[idx],
            item_has_window[idx],
            rewriter,
        )?;
        idx += 1;
    }
    Ok(())
}

fn build_staged_passthrough_items(
    graph: &mut PlanGraph,
    input_scope: &ScopeInfo,
    extra_cap: usize,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut stage_items = Vec::with_capacity(input_scope.columns.len() + extra_cap);
    let mut c = 0usize;
    while c < input_scope.columns.len() {
        let col_expr = make_indexed_unresolved_col(graph, input_scope.columns[c].name, c, origin)?;
        stage_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: None,
            metadata: None,
        });
        c += 1;
    }
    Ok(stage_items)
}

fn append_staged_input_file_items(
    stage_items: &mut Vec<SelectItem>,
    staged: Vec<(ExpressionId, SymbolId)>,
) {
    for (call_expr, alias) in staged {
        stage_items.push(SelectItem::Expression {
            expression: call_expr,
            alias: Some(alias),
            metadata: None,
        });
    }
}

fn stage_input_file_for_window_siblings(
    graph: &mut PlanGraph,
    input: RelationId,
    input_scope: &ScopeInfo,
    items: &mut [SelectItem],
    item_has_window: &[bool],
    origin: Origin,
) -> PlanResult<RelationId> {
    if !any_window_free_input_file(graph, items, item_has_window) {
        return Ok(input);
    }
    let mut rewriter = StageInputFileRewriter {
        base_len: input_scope.columns.len(),
        staged: Vec::new(),
    };
    rewrite_all_window_free_input_file_items(graph, items, item_has_window, &mut rewriter)?;
    if rewriter.staged.is_empty() {
        return Ok(input);
    }
    let mut stage_items =
        build_staged_passthrough_items(graph, input_scope, rewriter.staged.len(), origin)?;
    append_staged_input_file_items(&mut stage_items, rewriter.staged);
    graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input,
            items: stage_items,
        }),
        origin,
    ))
}

fn can_batch_with_columns(
    graph: &PlanGraph,
    aliases: &[ExpressionId],
    case_sensitive: bool,
) -> PlanResult<bool> {
    let mut seen_names: Vec<SymbolId> = Vec::with_capacity(aliases.len());
    let mut i = 0usize;
    let mut ok = true;
    while i < aliases.len() && ok {
        let (inner, alias_opt, _) = unwrap_top_alias(graph, aliases[i])?;
        match alias_opt {
            Some(col_name) => {
                if symbol_in_slice(graph, seen_names.as_slice(), col_name, case_sensitive)
                    || expression_references_any_symbol(
                        graph,
                        inner,
                        seen_names.as_slice(),
                        case_sensitive,
                    )
                {
                    ok = false;
                } else {
                    seen_names.push(col_name);
                }
            }
            None => {
                ok = false;
            }
        }
        i += 1;
    }
    Ok(ok)
}

fn copy_symbol_prefix(qualifier: &[SymbolId], len: usize) -> Vec<SymbolId> {
    let mut out = Vec::with_capacity(len);
    let mut j = 0usize;
    while j < len {
        out.push(qualifier[j]);
        j += 1;
    }
    out
}

fn try_match_qualified_struct_root_at(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    u: &UnresolvedColumn,
    split: usize,
    case_sensitive: bool,
) -> Option<(usize, usize)> {
    let table_qual = copy_symbol_prefix(u.qualifier.as_slice(), split);
    let cand = UnresolvedColumn {
        qualifier: table_qual,
        name: u.qualifier[split],
        plan_id: u.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    if count_matching_columns_in_scope(graph, scope, &cand, case_sensitive) == 1
        && let Some(idx) = find_first_matching_column_in_scope(graph, scope, &cand, case_sensitive)
    {
        Some((idx, split + 1))
    } else {
        None
    }
}

fn find_qualified_struct_root(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    u: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<(usize, usize)> {
    if u.qualifier.len() < 2 {
        return None;
    }
    let mut matched_root: Option<(usize, usize)> = None;
    let mut split = u.qualifier.len() - 1;
    while split >= 1 && matched_root.is_none() {
        matched_root = try_match_qualified_struct_root_at(graph, scope, u, split, case_sensitive);
        split -= 1;
    }
    matched_root
}

fn find_scoped_struct_root(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    u: &UnresolvedColumn,
    case_sensitive: bool,
    recovered_start: Option<usize>,
) -> Option<(usize, usize)> {
    let next_field = if u.qualifier.len() >= 2 {
        u.qualifier[1]
    } else {
        u.name
    };
    if let Some((root_idx, field_start)) =
        find_qualified_struct_root(graph, scope, u, case_sensitive)
    {
        if let Some(rec_start) = recovered_start
            && root_idx < rec_start
            && field_start == 1
        {
            let status = match_struct_field(
                graph,
                scope.columns[root_idx].data_type,
                next_field,
                case_sensitive,
            );
            if matches!(
                status,
                StructFieldMatch::Missing | StructFieldMatch::Ambiguous
            ) && let Some(rec_idx) = find_recovered_extract_column(
                graph,
                scope,
                rec_start,
                u.qualifier[0],
                next_field,
                case_sensitive,
            ) {
                return Some((rec_idx, 1));
            }
        }
        return Some((root_idx, field_start));
    }
    let rec_start = recovered_start?;
    if let Some(rec_idx) = find_recovered_extract_column(
        graph,
        scope,
        rec_start,
        u.qualifier[0],
        next_field,
        case_sensitive,
    ) {
        return Some((rec_idx, 1));
    }
    let cand = UnresolvedColumn {
        qualifier: Vec::new(),
        name: u.qualifier[0],
        plan_id: u.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    if count_matching_columns_in_scope(graph, scope, &cand, case_sensitive) == 1
        && let Some(idx) = find_first_matching_column_in_scope(graph, scope, &cand, case_sensitive)
        && idx >= rec_start
    {
        Some((idx, 1))
    } else {
        None
    }
}

fn wrap_extract_value_suffix(
    graph: &mut PlanGraph,
    mut current: ExpressionId,
    qualifier: &[SymbolId],
    field_start: usize,
    leaf: SymbolId,
    utf8_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut f_idx = field_start;
    while f_idx < qualifier.len() {
        current = wrap_extract_value_symbol(graph, current, qualifier[f_idx], utf8_type, origin)?;
        f_idx += 1;
    }
    wrap_extract_value_symbol(graph, current, leaf, utf8_type, origin)
}

fn try_desugar_scoped_struct_path(
    graph: &mut PlanGraph,
    scope: &ScopeInfo,
    u: &UnresolvedColumn,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    origin: Origin,
) -> PlanResult<Option<ExpressionId>> {
    let Some((root_idx, field_start)) =
        find_scoped_struct_root(graph, scope, u, case_sensitive, recovered_start)
    else {
        return Ok(None);
    };
    let root_name = scope.columns[root_idx].name;
    let current = make_indexed_unresolved_col(graph, root_name, root_idx, origin)?;
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    let result = wrap_extract_value_suffix(
        graph,
        current,
        u.qualifier.as_slice(),
        field_start,
        u.name,
        utf8_type,
        origin,
    )?;
    Ok(Some(result))
}

fn wrap_extract_value_symbol(
    graph: &mut PlanGraph,
    child: ExpressionId,
    field_sym: SymbolId,
    utf8_type: DataTypeId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let val_id = graph.add_value(Value::Utf8(field_sym))?;
    let key_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: utf8_type,
            value: Some(val_id),
        }),
        origin,
    ))?;
    graph.add_expression(Expression::new(
        ExpressionKind::ExtractValue {
            child,
            extraction: key_expr,
        },
        origin,
    ))
}

struct ContainsWindowVisitor {
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ContainsWindowVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if matches!(expr.kind, ExpressionKind::Window(_)) {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expression_contains_window(graph: &PlanGraph, root: ExpressionId) -> bool {
    let mut visitor = ContainsWindowVisitor { found: false };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

struct ExtractWindowRewriter {
    window_items: Vec<WindowItem>,
    base_index: usize,
}

impl ExpressionRewriter for ExtractWindowRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Window(_) => {
                let win_alias =
                    intern_window_column_name(graph, self.base_index + self.window_items.len())?;
                self.window_items.push(WindowItem {
                    expression: id,
                    alias: win_alias,
                });
                make_unresolved_col(graph, win_alias, origin)
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn replace_windows_with_columns(
    graph: &mut PlanGraph,
    root: ExpressionId,
    window_items: &mut Vec<WindowItem>,
    _origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut rewriter = ExtractWindowRewriter {
        window_items: Vec::new(),
        base_index: window_items.len(),
    };
    let rewritten = rewrite_expression(graph, root, true, &mut rewriter)?;
    for item in rewriter.window_items {
        window_items.push(item);
    }
    Ok(rewritten)
}

fn intern_window_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_window_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn intern_col_index(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("col");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn decimal_digit_str(digit: usize) -> &'static str {
    match digit {
        0 => "0",
        1 => "1",
        2 => "2",
        3 => "3",
        4 => "4",
        5 => "5",
        6 => "6",
        7 => "7",
        8 => "8",
        _ => "9",
    }
}

#[expect(clippy::single_char_add_str)]
fn push_usize_decimal(target: &mut String, mut value: usize) {
    if value == 0 {
        target.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push(value % 10);
        value /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

fn collect_derived_names(
    graph: &mut PlanGraph,
    exprs: &[ExpressionId],
    names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    for (i, &expr) in exprs.iter().enumerate() {
        names.push(derive_expression_name(graph, expr, i)?);
    }
    Ok(())
}

fn unwrap_top_alias(
    graph: &PlanGraph,
    start: ExpressionId,
) -> PlanResult<(ExpressionId, Option<SymbolId>, Option<Metadata>)> {
    let mut current = start;
    let mut alias = None;
    let mut metadata = None;
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = current.0 as usize;
        if idx >= visited.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        if visited[idx] {
            return Err(PlanError::CycleDetected {
                origin: Origin::none(),
            });
        }
        visited[idx] = true;
        match step_top_alias(graph, current)? {
            Some((next, name, next_metadata)) => {
                if alias.is_none() {
                    alias = Some(name);
                }
                if metadata.is_none() {
                    metadata = next_metadata;
                }
                current = next;
            }
            None => return Ok((current, alias, metadata)),
        }
    }
}

fn step_top_alias(
    graph: &PlanGraph,
    id: ExpressionId,
) -> PlanResult<Option<(ExpressionId, SymbolId, Option<Metadata>)>> {
    let expression = graph.require_expression(id, Origin::none())?;
    match &expression.kind {
        ExpressionKind::Alias(alias) => {
            Ok(Some((alias.expression, alias.name, alias.metadata.clone())))
        }
        ExpressionKind::MultiAlias(alias) => {
            if alias.names.is_empty() {
                Ok(None)
            } else {
                Ok(Some((
                    alias.expression,
                    alias.names[0],
                    alias.metadata.clone(),
                )))
            }
        }
        _ => Ok(None),
    }
}

fn find_field_dt_in_slice(
    graph: &PlanGraph,
    fields: &[Field],
    field_name: SymbolId,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let mut next_dt: Option<DataTypeId> = None;
    for f in fields {
        if next_dt.is_none() && graph.symbols().matches(f.name, field_name, case_sensitive) {
            next_dt = Some(f.data_type);
        }
    }
    next_dt
}

fn lookup_struct_field_dt(
    graph: &PlanGraph,
    struct_dt: DataTypeId,
    field_name: SymbolId,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let Some(DataType::Struct { fields }) = graph.data_type(struct_dt) else {
        return None;
    };
    find_field_dt_in_slice(graph, fields.as_slice(), field_name, case_sensitive)
}

fn find_struct_wildcard_fields(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    plan_id: Option<i64>,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<Vec<SymbolId>> {
    if qualifier.is_empty() {
        return None;
    }
    let col_name = qualifier[0];
    let mut found_dt: Option<DataTypeId> = None;
    let mut matched = false;
    let mut c = 0;
    while c < input_scope.columns.len() && !matched {
        let col = &input_scope.columns[c];
        let pid_ok = match plan_id {
            Some(pid) => col.has_plan_id(pid),
            None => true,
        };
        if pid_ok && graph.symbols().matches(col.name, col_name, case_sensitive) {
            found_dt = col.data_type;
            matched = true;
        }
        c += 1;
    }
    let mut current_opt = found_dt;
    let mut i = 1;
    while i < qualifier.len() {
        if let Some(dt) = current_opt {
            current_opt = lookup_struct_field_dt(graph, dt, qualifier[i], case_sensitive);
        }
        i += 1;
    }
    let current_dt = current_opt?;
    let Some(DataType::Struct { fields }) = graph.data_type(current_dt) else {
        return None;
    };
    Some(collect_field_name_symbols(fields.as_slice()))
}

fn expand_struct_wildcard(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    plan_id: Option<i64>,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
    items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<bool> {
    let Some(field_names) =
        find_struct_wildcard_fields(graph, qualifier, plan_id, input_scope, case_sensitive)
    else {
        return Ok(false);
    };
    for &field_name in &field_names {
        let col_expr = graph.add_expression(Expression::new(
            ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: qualifier.to_vec(),
                name: field_name,
                plan_id,
                is_metadata_column: false,
                resolved_index: None,
            })),
            origin,
        ))?;
        items.push(SelectItem::Expression {
            expression: col_expr,
            alias: None,
            metadata: None,
        });
        output_names.push(field_name);
    }
    Ok(true)
}

#[expect(clippy::manual_map)]
fn format_desugar_literal_name(graph: &PlanGraph, tv: TypedValue) -> Option<String> {
    let val_id = tv.value?;
    let val = graph.value(val_id)?;
    match val {
        Value::Boolean(b) => Some(String::from(if *b { "true" } else { "false" })),
        Value::Int8(v) => Some(format_i64_str(*v as i64)),
        Value::Int16(v) => Some(format_i64_str(*v as i64)),
        Value::Int32(v) => Some(format_i64_str(*v as i64)),
        Value::Int64(v) => Some(format_i64_str(*v)),
        Value::UInt8(v) => Some(format_u64_str(*v as u64)),
        Value::UInt16(v) => Some(format_u64_str(*v as u64)),
        Value::UInt32(v) => Some(format_u64_str(*v as u64)),
        Value::UInt64(v) => Some(format_u64_str(*v)),
        Value::Utf8(sym) => match graph.symbols().get(*sym) {
            Some(s) => Some(String::from(s)),
            None => None,
        },
        _ => None,
    }
}

#[expect(clippy::single_char_add_str)]
fn format_i64_str(value: i64) -> String {
    let mut s = String::new();
    if value < 0 {
        s.push_str("-");
        push_u64_decimal_str(&mut s, value.unsigned_abs());
    } else {
        push_u64_decimal_str(&mut s, value as u64);
    }
    s
}

fn format_u64_str(value: u64) -> String {
    let mut s = String::new();
    push_u64_decimal_str(&mut s, value);
    s
}

#[expect(clippy::single_char_add_str)]
fn push_u64_decimal_str(target: &mut String, mut value: u64) {
    if value == 0 {
        target.push_str("0");
        return;
    }
    let mut digits = Vec::new();
    while value > 0 {
        digits.push((value % 10) as usize);
        value /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        target.push_str(decimal_digit_str(digits[i]));
    }
}

fn derive_expression_name(
    graph: &mut PlanGraph,
    id: ExpressionId,
    position: usize,
) -> PlanResult<SymbolId> {
    if let Some(expression) = graph.expression(id) {
        match &expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
                return Ok(unresolved.name);
            }
            ExpressionKind::ExtractValue { extraction, .. } => {
                if let Some(key_sym) = extract_utf8_literal_symbol(graph, *extraction) {
                    return Ok(key_sym);
                }
            }
            ExpressionKind::Literal(tv) => {
                if let Some(lit_str) = format_desugar_literal_name(graph, *tv) {
                    return graph.intern_symbol_owned(lit_str);
                }
            }
            ExpressionKind::FunctionCall(call) => {
                if let Some(call_str) = format_desugar_call_name(graph, call) {
                    return graph.intern_symbol_owned(call_str);
                }
            }
            _ => {}
        }
    }
    graph.intern_generated_column_name(position)
}

fn is_desugar_call_distinct(call: &FunctionCall) -> bool {
    if call.is_distinct {
        return true;
    }
    match &call.function {
        Deferred::Pending(syntax) => syntax.is_distinct,
        Deferred::Ready(_) => false,
    }
}

#[expect(clippy::single_char_add_str)]
fn build_desugar_call_prefix(fn_name: &str, is_distinct: bool) -> String {
    if is_distinct {
        if fn_name.eq_ignore_ascii_case("count") {
            return String::from("count(DISTINCT ");
        }
        let mut out = String::from(fn_name);
        out.push_str("(DISTINCT ");
        return out;
    }
    let mut out = String::from(fn_name);
    out.push_str("(");
    out
}

#[expect(clippy::single_char_add_str)]
fn format_desugar_call_name(graph: &PlanGraph, call: &FunctionCall) -> Option<String> {
    let is_distinct = is_desugar_call_distinct(call);
    let Deferred::Pending(syntax) = &call.function else {
        return None;
    };
    let fn_name = if syntax.name.len() == 1 {
        graph.symbols().get(syntax.name[0])?
    } else {
        return None;
    };
    let mut out = build_desugar_call_prefix(fn_name, is_distinct);
    let ok = append_desugar_call_args(graph, call.arguments.as_slice(), &mut out);
    if !ok {
        return None;
    }
    out.push_str(")");
    Some(out)
}

fn append_desugar_call_args(
    graph: &PlanGraph,
    arguments: &[CallArgument],
    out: &mut String,
) -> bool {
    let mut ok = true;
    let mut i = 0;
    while i < arguments.len() && ok {
        let sep = if i > 0 { ", " } else { "" };
        out.push_str(sep);
        ok = append_desugar_arg_name(graph, arguments[i].expression, out);
        i += 1;
    }
    ok
}

fn append_desugar_arg_name(graph: &PlanGraph, expr_id: ExpressionId, out: &mut String) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => match graph.symbols().get(u.name)
        {
            Some(col_name) => {
                out.push_str(col_name);
                true
            }
            None => false,
        },
        ExpressionKind::Literal(tv) => match format_desugar_literal_name(graph, *tv) {
            Some(lit_str) => {
                out.push_str(lit_str.as_str());
                true
            }
            None => false,
        },
        _ => false,
    }
}

fn is_aggregate_call(graph: &PlanGraph, id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(id) else {
        return false;
    };
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return false;
    };
    if call.is_distinct || call.filter.is_some() || !call.order_by.is_empty() {
        return true;
    }
    let Deferred::Pending(syntax) = &call.function else {
        return false;
    };
    if syntax.inline_id.is_some() {
        return syntax.inline_is_aggregate;
    }
    if syntax.is_distinct || syntax.filter.is_some() || !syntax.order_by.is_empty() {
        return true;
    }
    matches!(syntax.capabilities, Deferred::Ready(caps) if caps.is_aggregate)
}

fn all_bare_aggregate_calls(graph: &PlanGraph, exprs: &[ExpressionId]) -> bool {
    for &expr in exprs {
        if !is_aggregate_call(graph, expr) {
            return false;
        }
    }
    true
}

fn extract_bare_unresolved_name(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if !u.qualifier.is_empty() || u.resolved_index.is_some() || u.plan_id.is_some() {
        return None;
    }
    Some(u.name)
}

fn has_matching_scope_or_alias(
    symbols: &sail_plan_core::graph::SymbolTable,
    input_scope: &ScopeInfo,
    explicit_aliases: &[Option<SymbolId>],
    name: SymbolId,
    case_sensitive: bool,
    group_by_aliases: bool,
) -> bool {
    let mut found = false;
    for col in &input_scope.columns {
        if symbols.matches(col.name, name, case_sensitive) {
            found = true;
        }
    }
    if group_by_aliases {
        for alias_opt in explicit_aliases {
            if let Some(alias) = *alias_opt
                && symbols.matches(alias, name, case_sensitive)
            {
                found = true;
            }
        }
    }
    found
}

fn is_group_by_all_keyword(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    input_scope: &ScopeInfo,
    explicit_aliases: &[Option<SymbolId>],
    case_sensitive: bool,
    group_by_aliases: bool,
) -> PlanResult<bool> {
    let Some(name) = extract_bare_unresolved_name(graph, expr_id) else {
        return Ok(false);
    };
    let all_sym = graph.intern_symbol("all")?;
    if !graph.symbols().matches(name, all_sym, false) {
        return Ok(false);
    }
    Ok(!has_matching_scope_or_alias(
        graph.symbols(),
        input_scope,
        explicit_aliases,
        name,
        case_sensitive,
        group_by_aliases,
    ))
}

fn scope_has_column_name(
    symbols: &sail_plan_core::graph::SymbolTable,
    input_scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    for col in &input_scope.columns {
        if symbols.matches(col.name, name, case_sensitive) {
            found = true;
        }
    }
    found
}

fn symbol_list_contains(
    symbols: &sail_plan_core::graph::SymbolTable,
    list: &[SymbolId],
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    for &item in list {
        if symbols.matches(item, name, case_sensitive) {
            found = true;
        }
    }
    found
}

fn first_qualifier_or_name(qualifier: &[SymbolId], name: SymbolId) -> SymbolId {
    if qualifier.is_empty() {
        name
    } else {
        qualifier[0]
    }
}

fn unresolved_matches_alias_list(
    graph: &PlanGraph,
    expr: &Expression,
    aliases: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)) => {
            if unresolved.is_metadata_column || unresolved.resolved_index.is_some() {
                false
            } else {
                let target_sym =
                    first_qualifier_or_name(unresolved.qualifier.as_slice(), unresolved.name);
                !scope_has_column_name(graph.symbols(), input_scope, target_sym, case_sensitive)
                    && symbol_list_contains(graph.symbols(), aliases, target_sym, case_sensitive)
            }
        }
        _ => false,
    }
}

fn expression_references_alias_list(
    graph: &PlanGraph,
    root: ExpressionId,
    aliases: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> bool {
    if aliases.is_empty() {
        return false;
    }
    struct AliasRefVisitor<'a> {
        aliases: &'a [SymbolId],
        input_scope: &'a ScopeInfo,
        case_sensitive: bool,
        found: bool,
    }
    impl ExpressionVisitor for AliasRefVisitor<'_> {
        fn visit(
            &mut self,
            graph: &PlanGraph,
            _id: ExpressionId,
            expr: &Expression,
        ) -> PlanResult<WalkControl> {
            if unresolved_matches_alias_list(
                graph,
                expr,
                self.aliases,
                self.input_scope,
                self.case_sensitive,
            ) {
                self.found = true;
                Ok(WalkControl::Stop)
            } else {
                Ok(WalkControl::Continue)
            }
        }
    }
    let mut visitor = AliasRefVisitor {
        aliases,
        input_scope,
        case_sensitive,
        found: false,
    };
    let _ = walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn push_optional_alias(alias: Option<SymbolId>, out: &mut Vec<SymbolId>) {
    if let Some(sym) = alias {
        out.push(sym);
    }
}

fn collect_non_aggregate_grouping_exprs(
    graph: &PlanGraph,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Vec<ExpressionId> {
    let mut out = Vec::new();
    let mut agg_derived_aliases = Vec::new();
    let mut i = 0usize;
    while i < aggregates.len() {
        let expr = aggregates[i];
        let is_agg = expression_contains_aggregate(graph, expr)
            || expression_references_alias_list(
                graph,
                expr,
                agg_derived_aliases.as_slice(),
                input_scope,
                case_sensitive,
            );
        if is_agg {
            if i < explicit_aliases.len() {
                push_optional_alias(explicit_aliases[i], &mut agg_derived_aliases);
            }
        } else {
            out.push(expr);
        }
        i += 1;
    }
    out
}

struct CollectWindowFunctionIdsVisitor {
    result: Vec<ExpressionId>,
}

impl sail_plan_core::rewrite::ExpressionVisitor for CollectWindowFunctionIdsVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if let ExpressionKind::Window(win) = &expr.kind {
            self.result.push(win.function);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn collect_window_function_ids(graph: &PlanGraph, root: ExpressionId) -> Vec<ExpressionId> {
    let mut visitor = CollectWindowFunctionIdsVisitor { result: Vec::new() };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.result
}

fn contains_expression_id(ids: &[ExpressionId], target: ExpressionId) -> bool {
    let mut i = 0;
    while i < ids.len() {
        if ids[i].0 == target.0 {
            return true;
        }
        i += 1;
    }
    false
}

struct ContainsAggregateVisitor<'a> {
    window_fns: &'a [ExpressionId],
    found: bool,
}

impl sail_plan_core::rewrite::ExpressionVisitor for ContainsAggregateVisitor<'_> {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        _expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        if !contains_expression_id(self.window_fns, id) && is_aggregate_call(graph, id) {
            self.found = true;
            return Ok(sail_plan_core::rewrite::WalkControl::Stop);
        }
        Ok(sail_plan_core::rewrite::WalkControl::Continue)
    }
}

fn expression_contains_aggregate(graph: &PlanGraph, root: ExpressionId) -> bool {
    let window_fns = collect_window_function_ids(graph, root);
    let mut visitor = ContainsAggregateVisitor {
        window_fns: window_fns.as_slice(),
        found: false,
    };
    let _ = sail_plan_core::rewrite::walk_expression_unique(graph, root, &mut visitor);
    visitor.found
}

fn intern_agg_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_agg_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

struct ExtractAggregateRewriter {
    pure_aggs: Vec<ExpressionId>,
    pure_aliases: Vec<Option<SymbolId>>,
    base_index: usize,
    window_fn_ids: Vec<ExpressionId>,
}

impl ExpressionRewriter for ExtractAggregateRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        if !contains_expression_id(self.window_fn_ids.as_slice(), id)
            && is_aggregate_call(graph, id)
        {
            let agg_alias = intern_agg_column_name(graph, self.base_index + self.pure_aggs.len())?;
            self.pure_aggs.push(id);
            self.pure_aliases.push(Some(agg_alias));
            return make_unresolved_col(graph, agg_alias, origin);
        }
        if let ExpressionKind::Column(ColumnReference::Unresolved(mut u)) = expression.kind {
            u.resolved_index = None;
            return graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(u)),
                origin,
            ));
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

fn replace_aggregates_with_columns(
    graph: &mut PlanGraph,
    root: ExpressionId,
    pure_aggs: &mut Vec<ExpressionId>,
    pure_aliases: &mut Vec<Option<SymbolId>>,
    _origin: Origin,
) -> PlanResult<ExpressionId> {
    let window_fn_ids = collect_window_function_ids(graph, root);
    let mut rewriter = ExtractAggregateRewriter {
        pure_aggs: Vec::new(),
        pure_aliases: Vec::new(),
        base_index: pure_aggs.len(),
        window_fn_ids,
    };
    let rewritten = rewrite_expression(graph, root, true, &mut rewriter)?;
    for agg in rewriter.pure_aggs {
        pure_aggs.push(agg);
    }
    for alias in rewriter.pure_aliases {
        pure_aliases.push(alias);
    }
    Ok(rewritten)
}

fn extract_single_expr_alias(graph: &PlanGraph, id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(id)?;
    match &expr.kind {
        ExpressionKind::Alias(alias) => Some(alias.name),
        _ => None,
    }
}

fn extract_grouping_explicit_aliases(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
) -> Vec<Option<SymbolId>> {
    let mut aliases = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        let alias = extract_single_expr_alias(graph, grouping[i]);
        aliases.push(alias);
        i += 1;
    }
    aliases
}

fn has_any_grouping_alias(aliases: &[Option<SymbolId>]) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < aliases.len() && !found {
        if aliases[i].is_some() {
            found = true;
        }
        i += 1;
    }
    found
}

#[expect(clippy::too_many_arguments)]
fn desugar_aggregate_bare(
    graph: &mut PlanGraph,
    input: RelationId,
    grouping: Vec<ExpressionId>,
    flat_grouping: Vec<ExpressionId>,
    aggregates: Vec<ExpressionId>,
    explicit_aliases: Vec<Option<SymbolId>>,
    agg_names: Vec<SymbolId>,
    mode: AggregateMode,
    input_scope: &ScopeInfo,
    include_grouping_in_scope: bool,
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let mut grouping_names = Vec::new();
    collect_derived_names(graph, flat_grouping.as_slice(), &mut grouping_names)?;
    let agg_scope = build_aggregate_output_scope(
        graph,
        flat_grouping.as_slice(),
        grouping_names.as_slice(),
        agg_names.as_slice(),
        input_scope,
        include_grouping_in_scope,
    );
    let agg_id = graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(Aggregate {
            input,
            grouping,
            aggregates,
            aggregate_aliases: explicit_aliases,
            having: None,
            with_grouping_expressions: true,
            mode,
            slot_mapping: None,
        }),
        origin,
    ))?;
    Ok((agg_id, agg_scope))
}

fn finish_mixed_aggregate_projection(
    graph: &mut PlanGraph,
    filtered: RelationId,
    proj_items: Vec<SelectItem>,
    output_names: Vec<SymbolId>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>, Vec<SymbolId>)> {
    let empty_scope = ScopeInfo::empty();
    let (windowed, proj_items) = extract_windows_from_project(
        graph,
        filtered,
        proj_items,
        &empty_scope,
        false,
        case_sensitive,
        origin,
    )?;
    let (windowed, proj_items, output_names) = extract_generators_from_project(
        graph,
        windowed,
        proj_items,
        Vec::new(),
        output_names,
        &empty_scope,
        case_sensitive,
        origin,
    )?;
    let (windowed, proj_items) =
        extract_partition_ops_from_project(graph, windowed, proj_items, origin)?;
    Ok((windowed, proj_items, output_names))
}

fn desugar_stat_binary_agg(
    graph: &mut PlanGraph,
    input: RelationId,
    left_column: SymbolId,
    right_column: SymbolId,
    fn_name: &str,
    mapped: &[Option<RelationId>],
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let mapped_input = require_mapped_relation(mapped, input, origin)?;
    let left = make_unresolved_col(graph, left_column, origin)?;
    let right = make_unresolved_col(graph, right_column, origin)?;
    let fn_sym = graph.intern_symbol(fn_name)?;
    let call = graph.build_system_call(
        fn_sym,
        vec![
            CallArgument {
                name: None,
                expression: left,
            },
            CallArgument {
                name: None,
                expression: right,
            },
        ],
        false,
        None,
        None,
        Vec::new(),
        origin,
    )?;
    let agg = graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(Aggregate {
            input: mapped_input,
            grouping: Vec::new(),
            aggregates: vec![call],
            aggregate_aliases: vec![Some(fn_sym)],
            having: None,
            with_grouping_expressions: false,
            mode: AggregateMode::Single,
            slot_mapping: None,
        }),
        origin,
    ))?;
    Ok((agg, ScopeInfo::from_names(&[fn_sym])))
}

fn resolve_lateral_view_col_names(
    graph: &mut PlanGraph,
    gen_expr: ExpressionId,
    column_aliases: Option<Vec<SymbolId>>,
) -> PlanResult<Vec<SymbolId>> {
    match column_aliases {
        Some(cols) if !cols.is_empty() => Ok(cols),
        _ => default_generator_column_names(graph, gen_expr),
    }
}

fn append_lateral_view_scope_columns(
    input_scope: &ScopeInfo,
    qualifier: Option<SymbolId>,
    col_names: &[SymbolId],
) -> ScopeInfo {
    let mut out_scope = input_scope.clone();
    let qual_vec = match qualifier {
        Some(q) => vec![q],
        None => Vec::new(),
    };
    for &col in col_names {
        out_scope.columns.push(ScopedColumn {
            name: col,
            qualifier: qual_vec.clone(),
            plan_ids: Vec::new(),
            data_type: None,
            hidden_metadata: false,
            hidden_using_key: false,
            origin: None,
        });
    }
    out_scope
}

fn finish_lateral_view_generate(
    graph: &mut PlanGraph,
    mapped_input: RelationId,
    input_scope: ScopeInfo,
    gen_expr: ExpressionId,
    table_alias: &[SymbolId],
    column_aliases: Option<Vec<SymbolId>>,
    outer: bool,
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let qualifier = if table_alias.is_empty() {
        None
    } else {
        Some(table_alias[table_alias.len() - 1])
    };
    let col_names = resolve_lateral_view_col_names(graph, gen_expr, column_aliases)?;
    let (gen_input, gen_expr, extra_part_cols) =
        extract_partition_ops_from_expr(graph, mapped_input, gen_expr, origin)?;
    let out_scope =
        append_lateral_view_scope_columns(&input_scope, qualifier, col_names.as_slice());
    let is_outer = outer || is_outer_generator_call(graph, gen_expr);
    let generated = graph.add_relation_detached(Relation::new(
        RelationKind::Generate(Generate {
            input: gen_input,
            generator: gen_expr,
            outer: is_outer,
            qualifier,
            column_names: col_names.clone(),
        }),
        origin,
    ))?;
    let rewritten = if extra_part_cols > 0 {
        trim_generate_partition_op_cols(
            graph,
            generated,
            input_scope.columns.as_slice(),
            extra_part_cols,
            col_names.as_slice(),
            origin,
        )?
    } else {
        generated
    };
    Ok((rewritten, out_scope))
}

fn build_unpivot_projection(
    graph: &mut PlanGraph,
    mapped_input: RelationId,
    stack_call: ExpressionId,
    ids: &[ExpressionId],
    variable_column_name: SymbolId,
    value_column_names: &[SymbolId],
    include_nulls: bool,
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    let mut gen_col_names = Vec::with_capacity(1 + value_column_names.len());
    gen_col_names.push(variable_column_name);
    for &name in value_column_names {
        gen_col_names.push(name);
    }
    let gen_rel = graph.add_relation_detached(Relation::new(
        RelationKind::Generate(Generate {
            input: mapped_input,
            generator: stack_call,
            outer: false,
            qualifier: None,
            column_names: gen_col_names.clone(),
        }),
        origin,
    ))?;
    let after_filter = if !include_nulls && !value_column_names.is_empty() {
        let pred = build_any_not_null_predicate(graph, value_column_names, origin)?;
        graph.add_relation_detached(Relation::new(
            RelationKind::Filter(Filter {
                input: gen_rel,
                predicate: pred,
            }),
            origin,
        ))?
    } else {
        gen_rel
    };
    let mut proj_items = Vec::with_capacity(ids.len() + gen_col_names.len());
    let mut out_names = Vec::with_capacity(ids.len() + gen_col_names.len());
    append_unpivot_id_items(graph, ids, &mut proj_items, &mut out_names)?;
    append_unpivot_gen_items(
        graph,
        gen_col_names.as_slice(),
        origin,
        &mut proj_items,
        &mut out_names,
    )?;
    let rewritten = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: after_filter,
            items: proj_items,
        }),
        origin,
    ))?;
    Ok((rewritten, ScopeInfo::from_names(out_names.as_slice())))
}

fn append_grouping_passthrough_items(
    graph: &mut PlanGraph,
    grouping: &[ExpressionId],
    grouping_aliases: &[Option<SymbolId>],
    origin: Origin,
    proj_items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let use_aliases = grouping_aliases.len() == grouping.len();
    let mut i = 0usize;
    while i < grouping.len() {
        let g = grouping[i];
        let explicit_alias = if use_aliases {
            grouping_aliases[i]
        } else {
            None
        };
        let name = match explicit_alias {
            Some(a) => a,
            None => derive_expression_name(graph, g, i)?,
        };
        let col = make_indexed_unresolved_col(graph, name, i, origin)?;
        proj_items.push(SelectItem::Expression {
            expression: col,
            alias: Some(name),
            metadata: None,
        });
        output_names.push(name);
        i += 1;
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn extract_mixed_aggregate_items(
    graph: &mut PlanGraph,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    agg_names: &[SymbolId],
    flat_grouping: &[ExpressionId],
    case_sensitive: bool,
    origin: Origin,
    pure_aggs: &mut Vec<ExpressionId>,
    pure_aliases: &mut Vec<Option<SymbolId>>,
    proj_items: &mut Vec<SelectItem>,
    output_names: &mut Vec<SymbolId>,
) -> PlanResult<()> {
    let mut i = 0;
    while i < aggregates.len() {
        let expr = aggregates[i];
        let explicit = if i < explicit_aliases.len() {
            explicit_aliases[i]
        } else {
            None
        };
        let fallback_name = if i < agg_names.len() {
            agg_names[i]
        } else {
            graph.intern_generated_column_name(i)?
        };
        let has_agg = expression_contains_aggregate(graph, expr);
        let rewritten =
            replace_aggregates_with_columns(graph, expr, pure_aggs, pure_aliases, origin)?;
        let rewritten = replace_grouping_exprs_with_indexed_cols(
            graph,
            rewritten,
            flat_grouping,
            case_sensitive,
            origin,
        )?;
        let item_alias = match explicit {
            Some(a) => Some(a),
            None => {
                if has_agg {
                    Some(fallback_name)
                } else {
                    None
                }
            }
        };
        proj_items.push(SelectItem::Expression {
            expression: rewritten,
            alias: item_alias,
            metadata: None,
        });
        output_names.push(fallback_name);
        i += 1;
    }
    Ok(())
}

fn extract_global_aggregates_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut has_agg = false;
    for item in &items {
        if let SelectItem::Expression { expression, .. } = item
            && expression_contains_aggregate(graph, *expression)
        {
            has_agg = true;
        }
    }
    if !has_agg {
        return Ok((input, items));
    }
    let mut pure_aggs = Vec::new();
    let mut pure_aliases = Vec::new();
    let mut rewritten_items = Vec::with_capacity(items.len());
    extract_global_agg_items_loop(
        graph,
        items,
        &mut pure_aggs,
        &mut pure_aliases,
        &mut rewritten_items,
        origin,
    )?;
    let agg_rel = graph.add_relation_detached(Relation::new(
        RelationKind::Aggregate(Aggregate {
            input,
            grouping: Vec::new(),
            aggregates: pure_aggs,
            aggregate_aliases: pure_aliases,
            having: None,
            with_grouping_expressions: false,
            mode: AggregateMode::Single,
            slot_mapping: None,
        }),
        origin,
    ))?;
    Ok((agg_rel, rewritten_items))
}

#[expect(clippy::explicit_counter_loop)]
fn extract_global_agg_items_loop(
    graph: &mut PlanGraph,
    items: Vec<SelectItem>,
    pure_aggs: &mut Vec<ExpressionId>,
    pure_aliases: &mut Vec<Option<SymbolId>>,
    rewritten_items: &mut Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<()> {
    let mut idx = 0usize;
    for item in items {
        let rewritten =
            extract_global_agg_from_select_item(graph, item, idx, pure_aggs, pure_aliases, origin)?;
        rewritten_items.push(rewritten);
        idx += 1;
    }
    Ok(())
}

fn extract_global_agg_from_select_item(
    graph: &mut PlanGraph,
    item: SelectItem,
    position: usize,
    pure_aggs: &mut Vec<ExpressionId>,
    pure_aliases: &mut Vec<Option<SymbolId>>,
    origin: Origin,
) -> PlanResult<SelectItem> {
    match item {
        SelectItem::Expression {
            expression,
            alias,
            metadata,
        } => {
            let before_aggs = pure_aggs.len();
            let rewritten = replace_aggregates_with_columns(
                graph,
                expression,
                pure_aggs,
                pure_aliases,
                origin,
            )?;
            let out_alias = match alias {
                Some(a) => Some(a),
                None => {
                    if pure_aggs.len() > before_aggs {
                        Some(derive_expression_name(graph, expression, position)?)
                    } else {
                        None
                    }
                }
            };
            Ok(SelectItem::Expression {
                expression: rewritten,
                alias: out_alias,
                metadata,
            })
        }
        other => Ok(other),
    }
}

fn stamp_default_column_origins(scope: &mut ScopeInfo, rel_id: RelationId) {
    let mut i = 0usize;
    while i < scope.columns.len() {
        if scope.columns[i].origin.is_none() {
            scope.columns[i].origin = Some((rel_id, i as u32));
        }
        i += 1;
    }
}

fn column_origin_matches(origin: Option<(RelationId, u32)>, target: (RelationId, u32)) -> bool {
    match origin {
        Some((rel_id, pos)) => rel_id.0 == target.0.0 && pos == target.1,
        None => false,
    }
}

fn scope_has_origin(columns: &[ScopedColumn], target: (RelationId, u32)) -> bool {
    let mut i = 0usize;
    let mut found = false;
    while i < columns.len() && !found {
        if column_origin_matches(columns[i].origin, target) {
            found = true;
        }
        i += 1;
    }
    found
}

fn find_first_origin_index(columns: &[ScopedColumn], target: (RelationId, u32)) -> usize {
    for (i, col) in columns.iter().enumerate() {
        if column_origin_matches(col.origin, target) {
            return i;
        }
    }
    0
}

fn find_same_origin_matching_column_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let mut first_idx: Option<usize> = None;
    let mut expected_origin: Option<(RelationId, u32)> = None;
    let mut all_same = true;
    let mut i = 0usize;
    while i < scope.columns.len() && all_same {
        let col = &scope.columns[i];
        if column_matches_target(
            graph,
            col,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
            .symbols()
            .matches(col.name, unresolved.name, case_sensitive)
        {
            match (expected_origin, col.origin) {
                (None, Some(orig)) => {
                    first_idx = Some(i);
                    expected_origin = Some(orig);
                }
                (Some(exp), Some(orig)) if exp == orig => {}
                _ => {
                    all_same = false;
                }
            }
        }
        i += 1;
    }
    if all_same { first_idx } else { None }
}

fn extract_dotted_unresolved_leaf(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if u.qualifier.is_empty() {
        None
    } else {
        Some(u.name)
    }
}

fn is_extract_value_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    matches!(
        graph.expression(expr_id),
        Some(expr) if matches!(expr.kind, ExpressionKind::ExtractValue { .. })
    )
}

fn count_matching_columns_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> usize {
    let mut count = 0usize;
    for col in &scope.columns {
        if column_matches_target(
            graph,
            col,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
            .symbols()
            .matches(col.name, unresolved.name, case_sensitive)
        {
            count += 1;
        }
    }
    count
}

fn find_unique_matching_column_in_prefix(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    prefix_len: usize,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found: Option<usize> = None;
    let mut count = 0usize;
    let mut i = 0usize;
    while i < prefix_len && i < scope.columns.len() {
        let col = &scope.columns[i];
        if column_matches_target(
            graph,
            col,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
            .symbols()
            .matches(col.name, unresolved.name, case_sensitive)
        {
            count += 1;
            if count == 1 {
                found = Some(i);
            }
        }
        i += 1;
    }
    if count == 1 { found } else { None }
}

fn find_first_matching_column_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> Option<usize> {
    for (i, col) in scope.columns.iter().enumerate() {
        if column_matches_target(
            graph,
            col,
            unresolved.qualifier.as_slice(),
            unresolved.plan_id,
            case_sensitive,
        ) && graph
            .symbols()
            .matches(col.name, unresolved.name, case_sensitive)
        {
            return Some(i);
        }
    }
    None
}

fn unresolved_col_resolves_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    unresolved: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    if count_matching_columns_in_scope(graph, scope, unresolved, case_sensitive) > 0 {
        return true;
    }
    if !unresolved.qualifier.is_empty() {
        let root_name = unresolved.qualifier[0];
        let mut found = false;
        let mut i = 0;
        while i < scope.columns.len() && !found {
            let col = &scope.columns[i];
            let pid_ok = match unresolved.plan_id {
                Some(pid) => col.has_plan_id(pid),
                None => true,
            };
            if pid_ok && graph.symbols().matches(col.name, root_name, case_sensitive) {
                found = true;
            }
            i += 1;
        }
        return found;
    }
    false
}

fn build_passthrough_items_by_index(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    count: usize,
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(count);
    let mut i = 0;
    while i < count && i < columns.len() {
        let expr = make_indexed_unresolved_col(graph, columns[i].name, i, origin)?;
        items.push(SelectItem::Expression {
            expression: expr,
            alias: None,
            metadata: None,
        });
        i += 1;
    }
    Ok(items)
}

fn fill_scope_types_from_schema(
    scope: &mut ScopeInfo,
    schema: &sail_plan_core::graph::RelationSchema,
) {
    let mut i = 0usize;
    while i < scope.columns.len() && i < schema.attributes.len() {
        if scope.columns[i].data_type.is_none() {
            scope.columns[i].data_type = Some(schema.attributes[i].field.data_type);
        }
        i += 1;
    }
}

fn build_placeholder_map_type(graph: &mut PlanGraph) -> PlanResult<DataTypeId> {
    let null_type = graph.add_data_type(DataType::Null)?;
    let entry_name = graph.intern_symbol("entries")?;
    let key_name = graph.intern_symbol("key")?;
    let val_name = graph.intern_symbol("value")?;
    graph.add_data_type(DataType::Map {
        entry_name,
        key: Field::new(key_name, null_type, false),
        value: Field::new(val_name, null_type, true),
        keys_sorted: false,
    })
}

fn build_project_output_scope(
    graph: &mut PlanGraph,
    items: &[SelectItem],
    output_names: &[SymbolId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<ScopeInfo> {
    let mut columns = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        let out_name = if i < output_names.len() {
            output_names[i]
        } else {
            continue;
        };
        let (preserved, has_alias, expr_data_type) = match item {
            SelectItem::Expression {
                expression, alias, ..
            } => {
                let shape_dt = infer_struct_shape_data_type(graph, *expression)?;
                let dt = match shape_dt {
                    Some(dt) => Some(dt),
                    None => {
                        if expr_is_map_producing(graph, *expression, input_scope, case_sensitive) {
                            Some(build_placeholder_map_type(graph)?)
                        } else {
                            None
                        }
                    }
                };
                (
                    extract_passthrough_scoped_column(graph, *expression, input_scope),
                    alias.is_some(),
                    dt,
                )
            }
            _ => (None, false, None),
        };
        match preserved {
            Some(mut col) => {
                col.hidden_metadata = false;
                col.hidden_using_key = false;
                if col.data_type.is_none() {
                    col.data_type = expr_data_type;
                }
                if has_alias {
                    col.name = out_name;
                    col.qualifier = Vec::new();
                    col.plan_ids = Vec::new();
                    col.origin = None;
                }
                columns.push(col);
            }
            None => {
                let mut col = ScopedColumn::plain(out_name);
                col.data_type = expr_data_type;
                columns.push(col);
            }
        }
    }
    Ok(ScopeInfo {
        columns,
        transparent_parent: None,
    })
}

fn extract_expression_ready_data_type(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<DataTypeId> {
    let field = graph.expression_field(expr_id)?;
    Some(field.data_type)
}

fn resolve_struct_arg_field_name(
    graph: &mut PlanGraph,
    arg: &CallArgument,
    index: usize,
) -> PlanResult<SymbolId> {
    match arg.name {
        Some(sym) => Ok(sym),
        None => derive_expression_name(graph, arg.expression, index),
    }
}

fn collect_struct_call_field_names(
    graph: &mut PlanGraph,
    args: &[CallArgument],
) -> PlanResult<Vec<SymbolId>> {
    let mut names = Vec::with_capacity(args.len());
    let mut i = 0usize;
    while i < args.len() {
        let name = resolve_struct_arg_field_name(graph, &args[i], i)?;
        names.push(name);
        i += 1;
    }
    Ok(names)
}

#[expect(clippy::manual_is_multiple_of)]
fn collect_named_struct_field_names(
    graph: &PlanGraph,
    args: &[CallArgument],
) -> Option<Vec<SymbolId>> {
    if args.is_empty() || args.len() % 2 != 0 {
        return None;
    }
    let mut names = Vec::with_capacity(args.len() / 2);
    let mut i = 0usize;
    let mut ok = true;
    while i < args.len() && ok {
        match extract_utf8_literal_symbol(graph, args[i].expression) {
            Some(sym) => names.push(sym),
            None => ok = false,
        }
        i += 2;
    }
    if ok { Some(names) } else { None }
}

fn build_placeholder_struct_type(
    graph: &mut PlanGraph,
    field_names: &[SymbolId],
) -> PlanResult<DataTypeId> {
    let null_type = graph.add_data_type(DataType::Null)?;
    let mut fields = Vec::with_capacity(field_names.len());
    for &name in field_names {
        fields.push(Field::new(name, null_type, true));
    }
    graph.add_data_type(DataType::Struct { fields })
}

fn extract_expr_call_name_symbol(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::FunctionCall(call) = &expr.kind else {
        return None;
    };
    extract_call_name_symbol(graph, &call.function)
}

fn extract_literal_or_cast_data_type(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<DataTypeId> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Literal(lit) => Some(lit.data_type),
        ExpressionKind::Cast(cast) => Some(cast.target_type),
        _ => None,
    }
}

fn extract_function_call_arguments(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<Vec<CallArgument>> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::FunctionCall(call) => Some(call.arguments.clone()),
        _ => None,
    }
}

fn classify_struct_constructor(graph: &PlanGraph, expr_id: ExpressionId) -> Option<bool> {
    let call_name_sym = extract_expr_call_name_symbol(graph, expr_id)?;
    let call_name = graph.symbols().get(call_name_sym)?;
    if call_name.eq_ignore_ascii_case("struct") {
        Some(true)
    } else if call_name.eq_ignore_ascii_case("named_struct") {
        Some(false)
    } else {
        None
    }
}

fn infer_direct_struct_data_type(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(dt) = extract_expression_ready_data_type(graph, expr_id) {
        return Ok(Some(dt));
    }
    if let Some(dt) = extract_literal_or_cast_data_type(graph, expr_id) {
        return Ok(Some(dt));
    }
    let Some(is_struct) = classify_struct_constructor(graph, expr_id) else {
        return Ok(None);
    };
    let Some(args) = extract_function_call_arguments(graph, expr_id) else {
        return Ok(None);
    };
    if is_struct {
        let names = collect_struct_call_field_names(graph, args.as_slice())?;
        let dt = build_placeholder_struct_type(graph, names.as_slice())?;
        Ok(Some(dt))
    } else {
        match collect_named_struct_field_names(graph, args.as_slice()) {
            Some(names) => {
                let dt = build_placeholder_struct_type(graph, names.as_slice())?;
                Ok(Some(dt))
            }
            None => Ok(None),
        }
    }
}

fn infer_struct_shape_data_type(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
) -> PlanResult<Option<DataTypeId>> {
    if let Some(dt) = infer_direct_struct_data_type(graph, expr_id)? {
        return Ok(Some(dt));
    }
    let Some(call_name_sym) = extract_expr_call_name_symbol(graph, expr_id) else {
        return Ok(None);
    };
    let Some(call_name) = graph.symbols().get(call_name_sym) else {
        return Ok(None);
    };
    if !call_name.eq_ignore_ascii_case("array") {
        return Ok(None);
    }
    let first_arg = match graph.expression(expr_id) {
        Some(expr) => match &expr.kind {
            ExpressionKind::FunctionCall(call) if !call.arguments.is_empty() => {
                call.arguments[0].expression
            }
            _ => return Ok(None),
        },
        None => return Ok(None),
    };
    let Some(elem_dt) = infer_direct_struct_data_type(graph, first_arg)? else {
        return Ok(None);
    };
    let item_sym = graph.intern_symbol("item")?;
    let list_dt = graph.add_data_type(DataType::List {
        item: Field::new(item_sym, elem_dt, true),
    })?;
    Ok(Some(list_dt))
}

fn extract_passthrough_scoped_column(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    input_scope: &ScopeInfo,
) -> Option<ScopedColumn> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if let Some(idx) = u.resolved_index
        && idx < input_scope.columns.len()
    {
        return Some(input_scope.columns[idx].clone());
    }
    None
}

struct RecoveredColumn {
    depth: usize,
    source_index: usize,
    col: ScopedColumn,
}

impl DesugarPlanRelationRewriter {
    #[expect(clippy::too_many_arguments)]
    fn recover_missing_inputs(
        &self,
        graph: &mut PlanGraph,
        input_pre: RelationId,
        mapped_input: RelationId,
        input_scope: &ScopeInfo,
        raw_exprs: &[ExpressionId],
        mapped: &[Option<RelationId>],
        allow_shadowed_extract_recovery: bool,
        origin: Origin,
    ) -> PlanResult<(RelationId, ScopeInfo, bool)> {
        if input_scope.transparent_parent.is_none() {
            return Ok((mapped_input, input_scope.clone(), false));
        }
        // Build the chain of transparent pre-desugar relations starting at `input_pre`.
        let mut chain_pre = Vec::new();
        let mut cur = Some(input_pre);
        let mut visited = vec![false; self.scopes.len()];
        while let Some(rel_id) = cur {
            let idx = rel_id.0 as usize;
            if idx < visited.len() {
                if visited[idx] {
                    break;
                }
                visited[idx] = true;
            }
            chain_pre.push(rel_id);
            if idx < self.scopes.len()
                && let Some(ref sc) = self.scopes[idx]
            {
                cur = sc.transparent_parent;
            } else {
                cur = None;
            }
        }
        if chain_pre.len() <= 1 {
            return Ok((mapped_input, input_scope.clone(), false));
        }
        let raw_cols = collect_raw_unresolved_columns(graph, raw_exprs);
        let extract_paths = collect_extract_field_paths(graph, raw_exprs);
        let mut recoveries: Vec<RecoveredColumn> = Vec::new();
        for (u, path) in &extract_paths {
            if u.resolved_index.is_some()
                || unresolved_col_resolves_in_scope(graph, input_scope, u, self.case_sensitive)
                || is_zero_arg_literal_function_col(graph, u)
            {
                continue;
            }
            if let Some((depth, col_idx, col)) = self.find_extract_path_column_in_ancestors(
                graph,
                chain_pre.as_slice(),
                u,
                path.as_slice(),
            ) && !has_recovery(&recoveries, depth, col_idx)
            {
                recoveries.push(RecoveredColumn {
                    depth,
                    source_index: col_idx,
                    col,
                });
            }
        }
        for u in &raw_cols {
            if u.resolved_index.is_some()
                || unresolved_col_resolves_in_scope(graph, input_scope, u, self.case_sensitive)
                || is_zero_arg_literal_function_col(graph, u)
                || has_extract_path_for_column(
                    graph,
                    extract_paths.as_slice(),
                    u,
                    self.case_sensitive,
                )
            {
                continue;
            }
            if let Some((depth, col_idx, col)) =
                self.find_column_in_ancestors(graph, chain_pre.as_slice(), u)
                && !has_recovery(&recoveries, depth, col_idx)
            {
                recoveries.push(RecoveredColumn {
                    depth,
                    source_index: col_idx,
                    col,
                });
            }
        }
        if allow_shadowed_extract_recovery {
            let extract_refs = collect_extract_field_refs(graph, raw_exprs);
            self.collect_shadowed_extract_recoveries(
                graph,
                input_scope,
                chain_pre.as_slice(),
                extract_refs.as_slice(),
                &mut recoveries,
            );
        }
        if recoveries.is_empty() {
            return Ok((mapped_input, input_scope.clone(), false));
        }
        let mut max_depth = 0usize;
        for r in &recoveries {
            if r.depth > max_depth {
                max_depth = r.depth;
            }
        }
        // Collect post-desugar mapped relation IDs along the chain.
        let chain_mapped = collect_mapped_chain(mapped, chain_pre.as_slice(), max_depth, origin)?;
        let Some(rebuilt) = rebuild_transparent_chain_with_recoveries(
            graph,
            chain_mapped.as_slice(),
            recoveries.as_slice(),
            origin,
        )?
        else {
            return Ok((mapped_input, input_scope.clone(), false));
        };
        let mut extended_scope = input_scope.clone();
        for r in &recoveries {
            extended_scope.columns.push(r.col.clone());
        }
        Ok((rebuilt, extended_scope, true))
    }

    fn collect_shadowed_extract_recoveries(
        &self,
        graph: &PlanGraph,
        input_scope: &ScopeInfo,
        chain_pre: &[RelationId],
        extract_refs: &[(UnresolvedColumn, SymbolId)],
        recoveries: &mut Vec<RecoveredColumn>,
    ) {
        for (u, field_sym) in extract_refs {
            if u.resolved_index.is_some() {
                continue;
            }
            let match_count =
                count_matching_columns_in_scope(graph, input_scope, u, self.case_sensitive);
            let needs_recovery = if match_count > 1 {
                true
            } else if match_count == 1 {
                match find_first_matching_column_in_scope(
                    graph,
                    input_scope,
                    u,
                    self.case_sensitive,
                ) {
                    Some(col_idx) => matches!(
                        match_struct_field(
                            graph,
                            input_scope.columns[col_idx].data_type,
                            *field_sym,
                            self.case_sensitive,
                        ),
                        StructFieldMatch::Missing | StructFieldMatch::Ambiguous
                    ),
                    None => false,
                }
            } else {
                false
            };
            if needs_recovery
                && let Some((depth, anc_idx, col)) =
                    self.find_extract_column_in_ancestors(graph, chain_pre, u, *field_sym)
                && !has_recovery(recoveries.as_slice(), depth, anc_idx)
            {
                recoveries.push(RecoveredColumn {
                    depth,
                    source_index: anc_idx,
                    col,
                });
            }
        }
    }

    fn find_extract_path_column_in_ancestors(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        u: &UnresolvedColumn,
        path: &[SymbolId],
    ) -> Option<(usize, usize, ScopedColumn)> {
        let mut found: Option<(usize, usize, ScopedColumn)> = None;
        let mut d = 1usize;
        while d < chain_pre.len() && found.is_none() {
            let idx = chain_pre[d].0 as usize;
            if idx < self.scopes.len()
                && let Some(ref sc) = self.scopes[idx]
                && count_matching_columns_in_scope(graph, sc, u, self.case_sensitive) == 1
                && let Some(col_idx) =
                    find_first_matching_column_in_scope(graph, sc, u, self.case_sensitive)
                && matches!(
                    match_struct_field_path(
                        graph,
                        sc.columns[col_idx].data_type,
                        path,
                        self.case_sensitive,
                    ),
                    StructFieldMatch::Unique
                )
            {
                found = Some((d, col_idx, sc.columns[col_idx].clone()));
            }
            d += 1;
        }
        found
    }

    fn find_extract_column_in_ancestors(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        u: &UnresolvedColumn,
        field_sym: SymbolId,
    ) -> Option<(usize, usize, ScopedColumn)> {
        let mut found: Option<(usize, usize, ScopedColumn)> = None;
        let mut d = 1usize;
        while d < chain_pre.len() && found.is_none() {
            let idx = chain_pre[d].0 as usize;
            if idx < self.scopes.len()
                && let Some(ref sc) = self.scopes[idx]
                && count_matching_columns_in_scope(graph, sc, u, self.case_sensitive) == 1
                && let Some(col_idx) =
                    find_first_matching_column_in_scope(graph, sc, u, self.case_sensitive)
                && matches!(
                    match_struct_field(
                        graph,
                        sc.columns[col_idx].data_type,
                        field_sym,
                        self.case_sensitive,
                    ),
                    StructFieldMatch::Unique
                )
            {
                found = Some((d, col_idx, sc.columns[col_idx].clone()));
            }
            d += 1;
        }
        found
    }

    fn find_column_in_ancestors(
        &self,
        graph: &PlanGraph,
        chain_pre: &[RelationId],
        u: &UnresolvedColumn,
    ) -> Option<(usize, usize, ScopedColumn)> {
        let mut found: Option<(usize, usize, ScopedColumn)> = None;
        let mut d = 1usize;
        while d < chain_pre.len() && found.is_none() {
            let idx = chain_pre[d].0 as usize;
            if idx < self.scopes.len()
                && let Some(ref sc) = self.scopes[idx]
            {
                found = find_column_or_struct_root_in_scope(graph, sc, u, d, self.case_sensitive);
            }
            d += 1;
        }
        found
    }
}

enum StructFieldMatch {
    Unknown,
    Missing,
    Unique,
    Ambiguous,
}

fn count_matching_struct_fields(
    symbols: &sail_plan_core::graph::SymbolTable,
    fields: &[Field],
    field_sym: SymbolId,
    case_sensitive: bool,
) -> usize {
    let mut count = 0usize;
    for field in fields {
        if symbols.matches(field.name, field_sym, case_sensitive) {
            count += 1;
        }
    }
    count
}

fn match_struct_field(
    graph: &PlanGraph,
    data_type: Option<DataTypeId>,
    field_sym: SymbolId,
    case_sensitive: bool,
) -> StructFieldMatch {
    let Some(dt_id) = data_type else {
        return StructFieldMatch::Unknown;
    };
    let Some(dt) = graph.data_type(dt_id) else {
        return StructFieldMatch::Unknown;
    };
    let struct_dt_id = match dt {
        DataType::Struct { .. } => dt_id,
        DataType::List { item }
        | DataType::LargeList { item }
        | DataType::FixedSizeList { item, .. } => item.data_type,
        _ => return StructFieldMatch::Missing,
    };
    let Some(DataType::Struct { fields }) = graph.data_type(struct_dt_id) else {
        return StructFieldMatch::Missing;
    };
    let count = count_matching_struct_fields(
        graph.symbols(),
        fields.as_slice(),
        field_sym,
        case_sensitive,
    );
    if count == 0 {
        StructFieldMatch::Missing
    } else if count == 1 {
        StructFieldMatch::Unique
    } else {
        StructFieldMatch::Ambiguous
    }
}

enum StructFieldStep {
    Next(DataTypeId),
    Done(StructFieldMatch),
}

fn find_matching_struct_field_type(
    symbols: &sail_plan_core::graph::SymbolTable,
    fields: &[Field],
    field_sym: SymbolId,
    case_sensitive: bool,
) -> Option<DataTypeId> {
    let mut next_dt: Option<DataTypeId> = None;
    for field in fields {
        if symbols.matches(field.name, field_sym, case_sensitive) {
            next_dt = Some(field.data_type);
        }
    }
    next_dt
}

fn step_struct_field_path(
    graph: &PlanGraph,
    cur_dt: Option<DataTypeId>,
    field_sym: SymbolId,
    case_sensitive: bool,
) -> StructFieldStep {
    let Some(dt_id) = cur_dt else {
        return StructFieldStep::Done(StructFieldMatch::Unknown);
    };
    let Some(dt) = graph.data_type(dt_id) else {
        return StructFieldStep::Done(StructFieldMatch::Unknown);
    };
    let struct_dt_id = if dt.as_struct_fields().is_some() {
        dt_id
    } else if let Some(item) = dt.as_list_item() {
        item.data_type
    } else if let Some(item) = dt.as_large_list_item() {
        item.data_type
    } else if let Some((item, _)) = dt.as_fixed_size_list() {
        item.data_type
    } else {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    };
    let Some(struct_dt) = graph.data_type(struct_dt_id) else {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    };
    let Some(fields) = struct_dt.as_struct_fields() else {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    };
    let count = count_matching_struct_fields(graph.symbols(), fields, field_sym, case_sensitive);
    if count == 0 {
        return StructFieldStep::Done(StructFieldMatch::Missing);
    }
    if count > 1 {
        return StructFieldStep::Done(StructFieldMatch::Ambiguous);
    }
    match find_matching_struct_field_type(graph.symbols(), fields, field_sym, case_sensitive) {
        Some(next_dt) => StructFieldStep::Next(next_dt),
        None => StructFieldStep::Done(StructFieldMatch::Missing),
    }
}

fn match_struct_field_path(
    graph: &PlanGraph,
    data_type: Option<DataTypeId>,
    path: &[SymbolId],
    case_sensitive: bool,
) -> StructFieldMatch {
    let mut cur_dt = data_type;
    let mut result = StructFieldMatch::Unique;
    let mut done = false;
    let mut step = 0usize;
    while step < path.len() && !done {
        match step_struct_field_path(graph, cur_dt, path[step], case_sensitive) {
            StructFieldStep::Next(next_dt) => {
                cur_dt = Some(next_dt);
            }
            StructFieldStep::Done(status) => {
                result = status;
                done = true;
            }
        }
        step += 1;
    }
    result
}

fn is_zero_arg_literal_function_col(graph: &PlanGraph, u: &UnresolvedColumn) -> bool {
    if !u.qualifier.is_empty() || u.plan_id.is_some() || u.is_metadata_column {
        return false;
    }
    let Some(text) = graph.symbols().get(u.name) else {
        return false;
    };
    text.eq_ignore_ascii_case("user")
        || text.eq_ignore_ascii_case("session_user")
        || text.eq_ignore_ascii_case("current_user")
        || text.eq_ignore_ascii_case("current_date")
        || text.eq_ignore_ascii_case("current_timestamp")
        || text.eq_ignore_ascii_case("current_catalog")
        || text.eq_ignore_ascii_case("current_database")
        || text.eq_ignore_ascii_case("current_schema")
}

fn unwrap_extract_path_chain(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(UnresolvedColumn, Vec<SymbolId>)> {
    let mut rev_path: Vec<SymbolId> = Vec::new();
    let mut cur = expr_id;
    let mut visited = vec![false; graph.expressions().len()];
    loop {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            return None;
        }
        visited[idx] = true;
        let expr = graph.expression(cur)?;
        match &expr.kind {
            ExpressionKind::Alias(alias) => {
                cur = alias.expression;
            }
            ExpressionKind::ExtractValue { child, extraction } => {
                let field_sym = extract_utf8_literal_symbol(graph, *extraction)?;
                rev_path.push(field_sym);
                cur = *child;
            }
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                if rev_path.is_empty() {
                    return None;
                }
                let mut path = Vec::with_capacity(rev_path.len());
                let mut k = rev_path.len();
                while k > 0 {
                    k -= 1;
                    path.push(rev_path[k]);
                }
                return Some((u.clone(), path));
            }
            _ => return None,
        }
    }
}

struct CollectExtractFieldPathsVisitor {
    out: Vec<(UnresolvedColumn, Vec<SymbolId>)>,
}

impl sail_plan_core::rewrite::ExpressionVisitor for CollectExtractFieldPathsVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        match &expr.kind {
            ExpressionKind::ExtractValue { .. } => {
                if let Some((u, path)) = unwrap_extract_path_chain(graph, id) {
                    self.out.push((u, path));
                    Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
                } else {
                    Ok(sail_plan_core::rewrite::WalkControl::Continue)
                }
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
            }
            _ => Ok(sail_plan_core::rewrite::WalkControl::Continue),
        }
    }
}

fn collect_extract_field_paths(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<(UnresolvedColumn, Vec<SymbolId>)> {
    let mut visitor = CollectExtractFieldPathsVisitor { out: Vec::new() };
    let _ = sail_plan_core::rewrite::walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

fn has_extract_path_for_column(
    graph: &PlanGraph,
    extract_paths: &[(UnresolvedColumn, Vec<SymbolId>)],
    u: &UnresolvedColumn,
    case_sensitive: bool,
) -> bool {
    for (eu, _) in extract_paths {
        if eu.qualifier.len() == u.qualifier.len()
            && eu.plan_id == u.plan_id
            && graph.symbols().matches(eu.name, u.name, case_sensitive)
        {
            return true;
        }
    }
    false
}

fn extract_qualified_root_and_field(u: &UnresolvedColumn) -> Option<(UnresolvedColumn, SymbolId)> {
    if u.qualifier.is_empty() || u.resolved_index.is_some() {
        return None;
    }
    let root_col = UnresolvedColumn {
        qualifier: Vec::new(),
        name: u.qualifier[0],
        plan_id: u.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    let field_sym = if u.qualifier.len() >= 2 {
        u.qualifier[1]
    } else {
        u.name
    };
    Some((root_col, field_sym))
}

struct CollectExtractFieldRefsVisitor {
    out: Vec<(UnresolvedColumn, SymbolId)>,
}

impl sail_plan_core::rewrite::ExpressionVisitor for CollectExtractFieldRefsVisitor {
    fn visit(
        &mut self,
        graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        match &expr.kind {
            ExpressionKind::ExtractValue { child, extraction } => {
                if let Some(field_sym) = extract_utf8_literal_symbol(graph, *extraction)
                    && let Some(child_expr) = graph.expression(*child)
                    && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &child_expr.kind
                {
                    self.out.push((u.clone(), field_sym));
                }
                Ok(sail_plan_core::rewrite::WalkControl::Continue)
            }
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                if let Some(pair) = extract_qualified_root_and_field(u) {
                    self.out.push(pair);
                }
                Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
            }
            _ => Ok(sail_plan_core::rewrite::WalkControl::Continue),
        }
    }
}

fn collect_extract_field_refs(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<(UnresolvedColumn, SymbolId)> {
    let mut visitor = CollectExtractFieldRefsVisitor { out: Vec::new() };
    let _ = sail_plan_core::rewrite::walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

fn find_recovered_extract_column(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    rec_start: usize,
    col_name: SymbolId,
    field_sym: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found = None;
    let mut i = rec_start;
    while i < scope.columns.len() && found.is_none() {
        let col = &scope.columns[i];
        if graph.symbols().matches(col.name, col_name, case_sensitive)
            && matches!(
                match_struct_field(graph, col.data_type, field_sym, case_sensitive),
                StructFieldMatch::Unique
            )
        {
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn desugar_extract_value_with_recovered(
    graph: &mut PlanGraph,
    mapped_child: ExpressionId,
    mapped_ext: ExpressionId,
    scope: &ScopeInfo,
    case_sensitive: bool,
    recovered_start: Option<usize>,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let mut final_child = mapped_child;
    if let Some(rec_start) = recovered_start
        && let Some(field_sym) = extract_utf8_literal_symbol(graph, mapped_ext)
        && let Some(child_expr) = graph.expression(mapped_child)
        && let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &child_expr.kind
    {
        let needs_recovered = match u.resolved_index {
            Some(idx) => {
                if idx < rec_start && idx < scope.columns.len() {
                    matches!(
                        match_struct_field(
                            graph,
                            scope.columns[idx].data_type,
                            field_sym,
                            case_sensitive,
                        ),
                        StructFieldMatch::Missing | StructFieldMatch::Ambiguous
                    )
                } else {
                    false
                }
            }
            None => true,
        };
        if needs_recovered
            && let Some(rec_idx) = find_recovered_extract_column(
                graph,
                scope,
                rec_start,
                u.name,
                field_sym,
                case_sensitive,
            )
        {
            let rec_name = scope.columns[rec_idx].name;
            final_child = make_indexed_unresolved_col(graph, rec_name, rec_idx, origin)?;
        }
    }
    graph.add_expression(Expression::new(
        ExpressionKind::ExtractValue {
            child: final_child,
            extraction: mapped_ext,
        },
        origin,
    ))
}

fn find_column_or_struct_root_in_scope(
    graph: &PlanGraph,
    sc: &ScopeInfo,
    u: &UnresolvedColumn,
    depth: usize,
    case_sensitive: bool,
) -> Option<(usize, usize, ScopedColumn)> {
    if count_matching_columns_in_scope(graph, sc, u, case_sensitive) == 1
        && let Some(col_idx) = find_first_matching_column_in_scope(graph, sc, u, case_sensitive)
    {
        return Some((depth, col_idx, sc.columns[col_idx].clone()));
    }
    if u.qualifier.is_empty() {
        return None;
    }
    if u.qualifier.len() >= 2 {
        let qual_root_u = UnresolvedColumn {
            qualifier: vec![u.qualifier[0]],
            name: u.qualifier[1],
            plan_id: u.plan_id,
            is_metadata_column: false,
            resolved_index: None,
        };
        if count_matching_columns_in_scope(graph, sc, &qual_root_u, case_sensitive) == 1
            && let Some(col_idx) =
                find_first_matching_column_in_scope(graph, sc, &qual_root_u, case_sensitive)
        {
            let next_field = if u.qualifier.len() >= 3 {
                u.qualifier[2]
            } else {
                u.name
            };
            if !matches!(
                match_struct_field(
                    graph,
                    sc.columns[col_idx].data_type,
                    next_field,
                    case_sensitive,
                ),
                StructFieldMatch::Missing
            ) {
                return Some((depth, col_idx, sc.columns[col_idx].clone()));
            }
        }
    }
    let root_u = UnresolvedColumn {
        qualifier: Vec::new(),
        name: u.qualifier[0],
        plan_id: u.plan_id,
        is_metadata_column: false,
        resolved_index: None,
    };
    if count_matching_columns_in_scope(graph, sc, &root_u, case_sensitive) == 1
        && let Some(col_idx) =
            find_first_matching_column_in_scope(graph, sc, &root_u, case_sensitive)
    {
        let next_field = if u.qualifier.len() >= 2 {
            u.qualifier[1]
        } else {
            u.name
        };
        if matches!(
            match_struct_field(
                graph,
                sc.columns[col_idx].data_type,
                next_field,
                case_sensitive,
            ),
            StructFieldMatch::Unknown | StructFieldMatch::Unique
        ) {
            return Some((depth, col_idx, sc.columns[col_idx].clone()));
        }
    }
    None
}

fn has_recovery(recoveries: &[RecoveredColumn], depth: usize, source_index: usize) -> bool {
    for r in recoveries {
        if r.depth == depth && r.source_index == source_index {
            return true;
        }
    }
    false
}

struct CollectRawUnresolvedColumnsVisitor {
    out: Vec<UnresolvedColumn>,
}

impl sail_plan_core::rewrite::ExpressionVisitor for CollectRawUnresolvedColumnsVisitor {
    fn visit(
        &mut self,
        _graph: &PlanGraph,
        _id: ExpressionId,
        expr: &Expression,
    ) -> PlanResult<sail_plan_core::rewrite::WalkControl> {
        match &expr.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
                self.out.push(u.clone());
                Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
            }
            ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => {
                Ok(sail_plan_core::rewrite::WalkControl::SkipChildren)
            }
            _ => Ok(sail_plan_core::rewrite::WalkControl::Continue),
        }
    }
}

fn collect_raw_unresolved_columns(
    graph: &PlanGraph,
    roots: &[ExpressionId],
) -> Vec<UnresolvedColumn> {
    let mut visitor = CollectRawUnresolvedColumnsVisitor { out: Vec::new() };
    let _ = sail_plan_core::rewrite::walk_expressions_unique(graph, roots, &mut visitor);
    visitor.out
}

fn unary_transparent_input(graph: &PlanGraph, rel_id: RelationId) -> Option<RelationId> {
    let rel = graph.relation(rel_id)?;
    match &rel.kind {
        RelationKind::Project(p) => Some(p.input),
        RelationKind::Filter(f) => Some(f.input),
        RelationKind::Sort(s) => Some(s.input),
        RelationKind::Limit(l) => Some(l.input),
        RelationKind::Distinct(d) => {
            if d.on_exprs.is_some() {
                Some(d.input)
            } else {
                None
            }
        }
        RelationKind::Repartition(r) => Some(r.input),
        RelationKind::Window(w) => Some(w.input),
        RelationKind::Generate(g) => Some(g.input),
        RelationKind::MonotonicId(m) => Some(m.input),
        RelationKind::SparkPartitionId(sp) => Some(sp.input),
        RelationKind::SeededRandom(sr) => Some(sr.input),
        _ => None,
    }
}

fn collect_actual_post_chain(
    graph: &PlanGraph,
    start: RelationId,
    target_leaf: RelationId,
) -> Option<Vec<RelationId>> {
    let mut chain = Vec::new();
    let mut cur = start;
    let mut visited = vec![false; graph.relations().len()];
    let mut reached = false;
    let mut stuck = false;
    while !reached && !stuck {
        let idx = cur.0 as usize;
        if idx >= visited.len() || visited[idx] {
            stuck = true;
        } else {
            visited[idx] = true;
            chain.push(cur);
            if cur == target_leaf {
                reached = true;
            } else if let Some(next) = unary_transparent_input(graph, cur) {
                cur = next;
            } else {
                stuck = true;
            }
        }
    }
    if reached { Some(chain) } else { None }
}

fn find_relation_in_chain(chain: &[RelationId], target: RelationId) -> Option<usize> {
    let mut found = None;
    let mut i = 0usize;
    while i < chain.len() && found.is_none() {
        if chain[i] == target {
            found = Some(i);
        }
        i += 1;
    }
    found
}

fn count_projects_above_leaf(graph: &PlanGraph, chain: &[RelationId], from_idx: usize) -> usize {
    let mut count = 0usize;
    let mut i = from_idx;
    while i + 1 < chain.len() {
        if let Some(rel) = graph.relation(chain[i])
            && matches!(rel.kind, RelationKind::Project(_))
        {
            count += 1;
        }
        i += 1;
    }
    count
}

fn find_kth_project_from_bottom(
    graph: &PlanGraph,
    chain: &[RelationId],
    target_k: usize,
) -> Option<usize> {
    if target_k == 0 || chain.len() < 2 {
        return None;
    }
    let mut seen = 0usize;
    let mut found = None;
    let mut i = chain.len() - 1;
    while i > 0 && found.is_none() {
        i -= 1;
        if let Some(rel) = graph.relation(chain[i])
            && matches!(rel.kind, RelationKind::Project(_))
        {
            seen += 1;
            if seen == target_k {
                found = Some(i);
            }
        }
    }
    found
}

fn map_single_recovery_depth(
    graph: &PlanGraph,
    chain_mapped: &[RelationId],
    actual_chain: &[RelationId],
    orig_depth: usize,
) -> Option<usize> {
    if orig_depth >= chain_mapped.len() {
        return None;
    }
    let target_rel = chain_mapped[orig_depth];
    match find_relation_in_chain(actual_chain, target_rel) {
        Some(pos) => Some(pos),
        None => {
            let k = count_projects_above_leaf(graph, chain_mapped, orig_depth);
            find_kth_project_from_bottom(graph, actual_chain, k)
        }
    }
}

fn map_recoveries_to_actual_chain(
    graph: &PlanGraph,
    chain_mapped: &[RelationId],
    actual_chain: &[RelationId],
    recoveries: &[RecoveredColumn],
) -> Option<Vec<usize>> {
    let mut mapped_depths = Vec::with_capacity(recoveries.len());
    let mut ok = true;
    let mut i = 0usize;
    while i < recoveries.len() && ok {
        match map_single_recovery_depth(graph, chain_mapped, actual_chain, recoveries[i].depth) {
            Some(pos) => mapped_depths.push(pos),
            None => ok = false,
        }
        i += 1;
    }
    if ok { Some(mapped_depths) } else { None }
}

fn select_recovery_work_chain(
    graph: &PlanGraph,
    chain_mapped: &[RelationId],
    recoveries: &[RecoveredColumn],
) -> (Vec<RelationId>, Vec<usize>) {
    let max_depth = chain_mapped.len() - 1;
    if let Some(actual) = collect_actual_post_chain(graph, chain_mapped[0], chain_mapped[max_depth])
        && let Some(depths) =
            map_recoveries_to_actual_chain(graph, chain_mapped, actual.as_slice(), recoveries)
    {
        return (actual, depths);
    }
    let mut depths = Vec::with_capacity(recoveries.len());
    let mut i = 0usize;
    while i < recoveries.len() {
        depths.push(recoveries[i].depth);
        i += 1;
    }
    (chain_mapped.to_vec(), depths)
}

fn activate_recoveries_at_depth(
    recoveries: &[RecoveredColumn],
    start_depths: &[usize],
    depth: usize,
    cur_positions: &mut [Option<usize>],
) {
    let mut k = 0usize;
    while k < recoveries.len() && k < start_depths.len() && k < cur_positions.len() {
        if start_depths[k] == depth {
            cur_positions[k] = Some(recoveries[k].source_index);
        }
        k += 1;
    }
}

fn rebuild_transparent_chain_with_recoveries(
    graph: &mut PlanGraph,
    chain_mapped: &[RelationId],
    recoveries: &[RecoveredColumn],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let (work_chain, start_depths) = select_recovery_work_chain(graph, chain_mapped, recoveries);
    let leaf_idx = work_chain.len() - 1;
    let mut current = work_chain[leaf_idx];
    let mut cur_positions: Vec<Option<usize>> = vec![None; recoveries.len()];
    activate_recoveries_at_depth(
        recoveries,
        start_depths.as_slice(),
        leaf_idx,
        cur_positions.as_mut_slice(),
    );
    let mut d = leaf_idx;
    while d > 0 {
        d -= 1;
        let step_rel = work_chain[d];
        let child_rel = work_chain[d + 1];
        if step_rel != child_rel {
            let Some(next) = rebuild_single_transparent_step(
                graph,
                step_rel,
                current,
                recoveries,
                &mut cur_positions,
                origin,
            )?
            else {
                return Ok(None);
            };
            current = next;
        }
        activate_recoveries_at_depth(
            recoveries,
            start_depths.as_slice(),
            d,
            cur_positions.as_mut_slice(),
        );
    }
    Ok(Some(current))
}

fn rebuild_single_transparent_step(
    graph: &mut PlanGraph,
    step_rel: RelationId,
    new_input: RelationId,
    recoveries: &[RecoveredColumn],
    cur_positions: &mut [Option<usize>],
    origin: Origin,
) -> PlanResult<Option<RelationId>> {
    let rel = graph.require_relation(step_rel, origin)?.clone();
    match rel.kind {
        RelationKind::Project(mut proj) => {
            proj.input = new_input;
            append_recovered_project_items(graph, &mut proj, recoveries, cur_positions, origin)?;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Project(proj), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Filter(mut f) => {
            f.input = new_input;
            let rebuilt =
                graph.add_relation_detached(Relation::new(RelationKind::Filter(f), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Sort(mut s) => {
            s.input = new_input;
            let rebuilt =
                graph.add_relation_detached(Relation::new(RelationKind::Sort(s), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Limit(mut l) => {
            l.input = new_input;
            let rebuilt =
                graph.add_relation_detached(Relation::new(RelationKind::Limit(l), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Distinct(mut dist) => {
            if dist.on_exprs.is_none() {
                return Ok(None);
            }
            dist.input = new_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Distinct(dist), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Repartition(mut rep) => {
            rep.input = new_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Repartition(rep), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Window(mut win) => {
            win.input = new_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::Window(win), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::Generate(mut gen_node) => {
            gen_node.input = new_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::Generate(gen_node),
                rel.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::MonotonicId(mut m) => {
            m.input = new_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::MonotonicId(m), rel.origin))?;
            Ok(Some(rebuilt))
        }
        RelationKind::SparkPartitionId(mut sp) => {
            sp.input = new_input;
            let rebuilt = graph.add_relation_detached(Relation::new(
                RelationKind::SparkPartitionId(sp),
                rel.origin,
            ))?;
            Ok(Some(rebuilt))
        }
        RelationKind::SeededRandom(mut sr) => {
            sr.input = new_input;
            let rebuilt = graph
                .add_relation_detached(Relation::new(RelationKind::SeededRandom(sr), rel.origin))?;
            Ok(Some(rebuilt))
        }
        _ => Ok(None),
    }
}

fn intern_recovered_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_recovered_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol(name.as_str())
}

fn is_ascii_ws(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' || b == 0x0c
}

#[expect(clippy::manual_range_contains)]
fn is_ascii_dig(b: u8) -> bool {
    b >= b'0' && b <= b'9'
}

fn temporal_literal_has_explicit_tz(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let mut start = 0usize;
    while start < bytes.len() && is_ascii_ws(bytes[start]) {
        start += 1;
    }
    let mut end = bytes.len();
    while end > start && is_ascii_ws(bytes[end - 1]) {
        end -= 1;
    }
    if end <= start {
        return false;
    }
    let last = bytes[end - 1];
    if last == b'Z' || last == b'z' {
        return true;
    }
    let mut found = false;
    let mut i = end;
    while i > start {
        i -= 1;
        let b = bytes[i];
        if b == b'+' || b == b'-' {
            found = i >= start + 11;
            break;
        }
        if !is_ascii_dig(b) && b != b':' {
            break;
        }
    }
    found
}

fn symbol_has_explicit_tz(graph: &PlanGraph, value: SymbolId) -> bool {
    match graph.symbols().get(value) {
        Some(raw) => temporal_literal_has_explicit_tz(raw),
        None => false,
    }
}

fn desugar_temporal_literal(
    graph: &mut PlanGraph,
    kind: TemporalLiteralKind,
    value: SymbolId,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let utf8_type = graph.add_data_type(DataType::Utf8)?;
    let str_val = graph.add_value(Value::Utf8(value))?;
    let lit_expr = graph.add_expression(Expression::new(
        ExpressionKind::Literal(TypedValue {
            data_type: utf8_type,
            value: Some(str_val),
        }),
        origin,
    ))?;
    let target_dt = match kind {
        TemporalLiteralKind::Date => DataType::Date32,
        TemporalLiteralKind::Time => DataType::Time64 {
            unit: TimeUnit::Microsecond,
        },
        TemporalLiteralKind::TimestampNtz => DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            zone: TimestampZone::None,
        },
        TemporalLiteralKind::TimestampLtz => {
            let tz_str = graph.context().semantic.session_timezone.clone();
            let tz = graph.intern_symbol(tz_str.as_str())?;
            DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                zone: TimestampZone::Named(tz),
            }
        }
        TemporalLiteralKind::TimestampDefault => {
            let has_tz = symbol_has_explicit_tz(graph, value);
            if graph.context().semantic.default_timestamp_type_ntz && !has_tz {
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: TimestampZone::None,
                }
            } else {
                let tz_str = graph.context().semantic.session_timezone.clone();
                let tz = graph.intern_symbol(tz_str.as_str())?;
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: TimestampZone::Named(tz),
                }
            }
        }
    };
    let target_type = graph.add_data_type(target_dt)?;
    graph.add_expression(Expression::new(
        ExpressionKind::Cast(CastExpression {
            expression: lit_expr,
            target_type,
            naming: CastNaming::Cast,
            is_try: false,
        }),
        origin,
    ))
}

fn desugar_identifier_clause(
    graph: &mut PlanGraph,
    child: ExpressionId,
    scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    let raw_sym = extract_utf8_literal_symbol(graph, child);
    let Some(sym) = raw_sym else {
        return Err(PlanError::UnsupportedSyntax { origin });
    };
    let text = String::from(graph.require_symbol(sym, origin)?);
    let parts = split_identifier_parts(text.as_str());
    if parts.is_empty() {
        return Err(PlanError::InvalidProjection { origin });
    }
    let mut sym_parts = intern_identifier_parts(graph, parts.as_slice())?;
    let Some(name) = sym_parts.pop() else {
        return Err(PlanError::InvalidProjection { origin });
    };
    let mut unresolved = UnresolvedColumn {
        qualifier: sym_parts,
        name,
        plan_id: None,
        is_metadata_column: false,
        resolved_index: None,
    };
    if count_matching_columns_in_scope(graph, scope, &unresolved, case_sensitive) == 1
        && let Some(idx) =
            find_first_matching_column_in_scope(graph, scope, &unresolved, case_sensitive)
    {
        unresolved.resolved_index = Some(idx);
        unresolved.qualifier.clear();
    }
    graph.add_expression(Expression::new(
        ExpressionKind::Column(ColumnReference::Unresolved(unresolved)),
        origin,
    ))
}

fn extract_utf8_literal_symbol(graph: &PlanGraph, expr_id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(expr_id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let val_id = tv.value?;
    let val = graph.value(val_id)?;
    match val {
        Value::Utf8(sym) => Some(*sym),
        _ => None,
    }
}

fn ascii_printable_str(b: u8) -> &'static str {
    match b {
        b' ' => " ",
        b'!' => "!",
        b'#' => "#",
        b'$' => "$",
        b'%' => "%",
        b'&' => "&",
        b'\'' => "'",
        b'(' => "(",
        b')' => ")",
        b'*' => "*",
        b'+' => "+",
        b',' => ",",
        b'-' => "-",
        b'.' => ".",
        b'/' => "/",
        b'0' => "0",
        b'1' => "1",
        b'2' => "2",
        b'3' => "3",
        b'4' => "4",
        b'5' => "5",
        b'6' => "6",
        b'7' => "7",
        b'8' => "8",
        b'9' => "9",
        b':' => ":",
        b';' => ";",
        b'<' => "<",
        b'=' => "=",
        b'>' => ">",
        b'?' => "?",
        b'@' => "@",
        b'A' => "A",
        b'B' => "B",
        b'C' => "C",
        b'D' => "D",
        b'E' => "E",
        b'F' => "F",
        b'G' => "G",
        b'H' => "H",
        b'I' => "I",
        b'J' => "J",
        b'K' => "K",
        b'L' => "L",
        b'M' => "M",
        b'N' => "N",
        b'O' => "O",
        b'P' => "P",
        b'Q' => "Q",
        b'R' => "R",
        b'S' => "S",
        b'T' => "T",
        b'U' => "U",
        b'V' => "V",
        b'W' => "W",
        b'X' => "X",
        b'Y' => "Y",
        b'Z' => "Z",
        b'[' => "[",
        b'\\' => "\\",
        b']' => "]",
        b'^' => "^",
        b'_' => "_",
        b'`' => "`",
        b'a' => "a",
        b'b' => "b",
        b'c' => "c",
        b'd' => "d",
        b'e' => "e",
        b'f' => "f",
        b'g' => "g",
        b'h' => "h",
        b'i' => "i",
        b'j' => "j",
        b'k' => "k",
        b'l' => "l",
        b'm' => "m",
        b'n' => "n",
        b'o' => "o",
        b'p' => "p",
        b'q' => "q",
        b'r' => "r",
        b's' => "s",
        b't' => "t",
        b'u' => "u",
        b'v' => "v",
        b'w' => "w",
        b'x' => "x",
        b'y' => "y",
        b'z' => "z",
        b'{' => "{",
        b'|' => "|",
        b'}' => "}",
        b'~' => "~",
        _ => "",
    }
}

#[expect(
    clippy::single_char_add_str,
    clippy::manual_range_contains,
    clippy::needless_as_bytes,
    clippy::redundant_as_str
)]
fn split_identifier_parts(text: &str) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut has_special = false;
    let mut k = 0;
    while k < bytes.len() {
        if bytes[k] == b'.' || bytes[k] == b'`' {
            has_special = true;
        }
        k += 1;
    }
    if !has_special {
        if bytes.is_empty() {
            return Vec::new();
        }
        return vec![String::from(text)];
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_backticks = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'`' {
            if in_backticks && i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                current.push_str("`");
                i += 2;
                continue;
            }
            in_backticks = !in_backticks;
            i += 1;
            continue;
        }
        if b == b'.' && !in_backticks {
            parts.push(current);
            current = String::new();
            i += 1;
            continue;
        }
        if b >= 0x20 && b <= 0x7E {
            current.push_str(ascii_printable_str(b));
        }
        i += 1;
    }
    if !current.as_str().as_bytes().is_empty() || !parts.is_empty() {
        parts.push(current);
    }
    parts
}

fn scan_identifier_has_path_chars(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'/' || bytes[i] == b':' {
            return true;
        }
        i += 1;
    }
    false
}

fn split_scan_qualifier(
    graph: &mut PlanGraph,
    identifier: SymbolId,
    origin: Origin,
) -> PlanResult<Vec<SymbolId>> {
    let text = String::from(graph.require_symbol(identifier, origin)?);
    if scan_identifier_has_path_chars(text.as_str()) {
        return Ok(vec![identifier]);
    }
    let parts = split_identifier_parts(text.as_str());
    if parts.len() <= 1 {
        return Ok(vec![identifier]);
    }
    intern_identifier_parts(graph, parts.as_slice())
}

fn is_outer_index_sentinel_qualifier(qualifier: &[SymbolId], sentinel: SymbolId) -> bool {
    qualifier.len() == 1 && qualifier[0] == sentinel
}

fn inspect_immediate_subquery_expr(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    expr_stack: &mut Vec<ExpressionId>,
    sentinel: SymbolId,
) -> Option<UnresolvedColumn> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::Column(ColumnReference::Unresolved(u)) => {
            if u.resolved_index.is_none()
                && (!u.qualifier.is_empty() || u.plan_id.is_some())
                && !is_outer_index_sentinel_qualifier(u.qualifier.as_slice(), sentinel)
            {
                Some(u.clone())
            } else {
                None
            }
        }
        ExpressionKind::ScalarSubquery { .. } | ExpressionKind::Exists { .. } => None,
        ExpressionKind::InSubquery { expression, .. } => {
            expr_stack.push(*expression);
            None
        }
        _ => {
            expr.push_children(expr_stack);
            None
        }
    }
}

fn collect_immediate_subquery_exprs(graph: &PlanGraph, subquery: RelationId) -> Vec<ExpressionId> {
    let mut rel_stack = vec![subquery];
    let mut expr_stack = Vec::new();
    let mut visited = vec![false; graph.relations().len()];
    while let Some(rel_id) = rel_stack.pop() {
        let idx = rel_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        if let Some(rel) = graph.relation(rel_id) {
            rel.kind.push_inputs(&mut rel_stack);
            rel.kind.push_root_expressions(&mut expr_stack);
        }
    }
    expr_stack
}

fn tag_single_immediate_outer_column(
    graph: &mut PlanGraph,
    expr_id: ExpressionId,
    expr_stack: &mut Vec<ExpressionId>,
    outer_scope: &ScopeInfo,
    visible_len: usize,
    sentinel: SymbolId,
    case_sensitive: bool,
) {
    let Some(u) = inspect_immediate_subquery_expr(graph, expr_id, expr_stack, sentinel) else {
        return;
    };
    let Some(outer_idx) =
        find_unique_matching_column_in_prefix(graph, outer_scope, visible_len, &u, case_sensitive)
    else {
        return;
    };
    if let Some(slot) = graph.expression_mut(expr_id) {
        slot.kind = ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
            qualifier: vec![sentinel],
            name: u.name,
            plan_id: Some(outer_idx as i64),
            is_metadata_column: u.is_metadata_column,
            resolved_index: None,
        }));
    }
}

fn tag_immediate_outer_columns_in_subquery(
    graph: &mut PlanGraph,
    subquery: RelationId,
    outer_scope: &ScopeInfo,
    recovered_start: Option<usize>,
    sentinel: SymbolId,
    case_sensitive: bool,
) {
    let visible_len = match recovered_start {
        Some(n) => n,
        None => outer_scope.columns.len(),
    };
    if visible_len == 0 {
        return;
    }
    let mut expr_stack = collect_immediate_subquery_exprs(graph, subquery);
    let mut visited = vec![false; graph.expressions().len()];
    while let Some(expr_id) = expr_stack.pop() {
        let idx = expr_id.0 as usize;
        if idx >= visited.len() || visited[idx] {
            continue;
        }
        visited[idx] = true;
        tag_single_immediate_outer_column(
            graph,
            expr_id,
            &mut expr_stack,
            outer_scope,
            visible_len,
            sentinel,
            case_sensitive,
        );
    }
}

#[derive(Clone, Copy, PartialEq)]
#[cfg_attr(not(lean), derive(Eq))]
enum PartitionOpKind {
    SparkPartitionId,
    MonotonicId,
}

fn find_existing_partition_op(
    ops: &[(PartitionOpKind, SymbolId)],
    kind: PartitionOpKind,
) -> Option<SymbolId> {
    let mut i = 0usize;
    while i < ops.len() {
        if ops[i].0 == kind {
            return Some(ops[i].1);
        }
        i += 1;
    }
    None
}

struct ExtractPartitionOpsRewriter {
    ops: Vec<(PartitionOpKind, SymbolId)>,
    reuse_existing: bool,
}

impl ExpressionRewriter for ExtractPartitionOpsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(ref call) if call.arguments.is_empty() => {
                if let Some(kind) = classify_partition_op_call(graph, call) {
                    if self.reuse_existing
                        && let Some(existing) =
                            find_existing_partition_op(self.ops.as_slice(), kind)
                    {
                        return make_unresolved_col(graph, existing, origin);
                    }
                    let col_name = intern_partition_op_column_name(graph, self.ops.len())?;
                    self.ops.push((kind, col_name));
                    return make_unresolved_col(graph, col_name, origin);
                }
                rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

struct ReplaceExistingPartitionOpsRewriter<'a> {
    ops: &'a [(PartitionOpKind, SymbolId)],
}

impl ExpressionRewriter for ReplaceExistingPartitionOpsRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(ref call) if call.arguments.is_empty() => {
                if let Some(kind) = classify_partition_op_call(graph, call)
                    && let Some(existing) = find_existing_partition_op(self.ops, kind)
                {
                    return make_unresolved_col(graph, existing, origin);
                }
                rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn replace_existing_partition_ops(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    ops: &[(PartitionOpKind, SymbolId)],
) -> PlanResult<ExpressionId> {
    if ops.is_empty() {
        return Ok(expr);
    }
    let mut rewriter = ReplaceExistingPartitionOpsRewriter { ops };
    rewrite_expression(graph, expr, false, &mut rewriter)
}

fn classify_partition_op_call(graph: &PlanGraph, call: &FunctionCall) -> Option<PartitionOpKind> {
    let Deferred::Pending(ref syntax) = call.function else {
        return None;
    };
    if syntax.name.len() != 1 {
        return None;
    }
    let name = graph.symbols().get(syntax.name[0])?;
    if name.eq_ignore_ascii_case("spark_partition_id") {
        Some(PartitionOpKind::SparkPartitionId)
    } else if name.eq_ignore_ascii_case("monotonically_increasing_id") {
        Some(PartitionOpKind::MonotonicId)
    } else {
        None
    }
}

fn intern_partition_op_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_part_op_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol(name.as_str())
}

fn extract_partition_ops_from_expr(
    graph: &mut PlanGraph,
    mut input: RelationId,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId, usize)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let rewritten = rewrite_expression(graph, expr, false, &mut rewriter)?;
    let count = rewriter.ops.len();
    for (kind, col_name) in rewriter.ops {
        input = wrap_partition_op_relation(graph, input, kind, col_name, origin)?;
    }
    Ok((input, rewritten, count))
}

fn extract_partition_ops_from_expr_list(
    graph: &mut PlanGraph,
    input: RelationId,
    exprs: Vec<ExpressionId>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<ExpressionId>, usize)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: true,
    };
    let out_exprs = rewrite_expr_list_partition_ops(graph, exprs, &mut rewriter)?;
    let count = rewriter.ops.len();
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_exprs, count))
}

fn trim_generate_partition_op_cols(
    graph: &mut PlanGraph,
    generated: RelationId,
    input_columns: &[ScopedColumn],
    extra_part_cols: usize,
    gen_col_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<RelationId> {
    let orig_len = input_columns.len();
    let mut restore_items =
        build_passthrough_items_by_index(graph, input_columns, orig_len, origin)?;
    let gen_start = orig_len + extra_part_cols;
    let mut offset = 0usize;
    while offset < gen_col_names.len() {
        let col_name = gen_col_names[offset];
        let col_expr = make_indexed_unresolved_col(graph, col_name, gen_start + offset, origin)?;
        restore_items.push(SelectItem::Expression {
            expression: col_expr,
            alias: Some(col_name),
            metadata: None,
        });
        offset += 1;
    }
    graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project {
            input: generated,
            items: restore_items,
        }),
        origin,
    ))
}

fn rewrite_expr_list_partition_ops(
    graph: &mut PlanGraph,
    exprs: Vec<ExpressionId>,
    rewriter: &mut ExtractPartitionOpsRewriter,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        out.push(rewrite_expression(graph, expr, false, rewriter)?);
    }
    Ok(out)
}

type ExtractedAggregatePartitionOps = (
    RelationId,
    Vec<ExpressionId>,
    Vec<ExpressionId>,
    Vec<(PartitionOpKind, SymbolId)>,
);

fn extract_partition_ops_from_aggregate(
    graph: &mut PlanGraph,
    input: RelationId,
    grouping: Vec<ExpressionId>,
    aggregates: Vec<ExpressionId>,
    origin: Origin,
) -> PlanResult<ExtractedAggregatePartitionOps> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: true,
    };
    let out_grouping = rewrite_expr_list_partition_ops(graph, grouping, &mut rewriter)?;
    let out_aggs = rewrite_expr_list_partition_ops(graph, aggregates, &mut rewriter)?;
    let extracted_ops = rewriter.ops.clone();
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_grouping, out_aggs, extracted_ops))
}

fn is_window_generator_call(_graph: &PlanGraph, call: &FunctionCall) -> bool {
    if call.arguments.len() < 2 || call.arguments.len() > 4 {
        return false;
    }
    let Deferred::Pending(ref syntax) = call.function else {
        return false;
    };
    matches!(
        syntax.capabilities,
        Deferred::Ready(caps) if caps.generator_shape == sail_plan_core::graph::GeneratorOutputShape::TimeWindow
    )
}

fn intern_window_gen_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    if index == 0 {
        graph.intern_symbol("window")
    } else {
        let mut name = String::from("__sail_window_");
        push_usize_decimal(&mut name, index);
        graph.intern_symbol(name.as_str())
    }
}

fn find_matching_window_generator(
    graph: &PlanGraph,
    windows: &[(ExpressionId, SymbolId)],
    candidate: ExpressionId,
    case_sensitive: bool,
) -> Option<SymbolId> {
    let mut found: Option<SymbolId> = None;
    let mut i = 0usize;
    while i < windows.len() && found.is_none() {
        if desugar_exprs_equal(graph, windows[i].0, candidate, case_sensitive) {
            found = Some(windows[i].1);
        }
        i += 1;
    }
    found
}

struct ExtractWindowGeneratorsRewriter {
    windows: Vec<(ExpressionId, SymbolId)>,
    case_sensitive: bool,
}

impl ExpressionRewriter for ExtractWindowGeneratorsRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(ref call) if is_window_generator_call(graph, call) => {
                let rebuilt = rebuild_expression_with_mapped_children(
                    graph,
                    expression.kind,
                    mapped,
                    origin,
                )?;
                let col_name = match find_matching_window_generator(
                    graph,
                    self.windows.as_slice(),
                    rebuilt,
                    self.case_sensitive,
                ) {
                    Some(existing) => existing,
                    None => {
                        let name = intern_window_gen_column_name(graph, self.windows.len())?;
                        self.windows.push((rebuilt, name));
                        name
                    }
                };
                make_unresolved_col(graph, col_name, origin)
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn rewrite_expr_list_window_generators(
    graph: &mut PlanGraph,
    exprs: Vec<ExpressionId>,
    rewriter: &mut ExtractWindowGeneratorsRewriter,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        out.push(rewrite_expression(graph, expr, false, rewriter)?);
    }
    Ok(out)
}

#[expect(clippy::type_complexity)]
fn extract_window_generators_from_aggregate(
    graph: &mut PlanGraph,
    mut input: RelationId,
    grouping: Vec<ExpressionId>,
    aggregates: Vec<ExpressionId>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(
    RelationId,
    Vec<ExpressionId>,
    Vec<ExpressionId>,
    Vec<(ExpressionId, SymbolId)>,
)> {
    let mut rewriter = ExtractWindowGeneratorsRewriter {
        windows: Vec::new(),
        case_sensitive,
    };
    let out_grouping = rewrite_expr_list_window_generators(graph, grouping, &mut rewriter)?;
    let out_aggs = rewrite_expr_list_window_generators(graph, aggregates, &mut rewriter)?;
    let mut i = 0usize;
    while i < rewriter.windows.len() {
        let (gen_expr, col_name) = rewriter.windows[i];
        input = graph.add_relation_detached(Relation::new(
            RelationKind::Generate(Generate {
                input,
                generator: gen_expr,
                outer: false,
                qualifier: None,
                column_names: vec![col_name],
            }),
            origin,
        ))?;
        i += 1;
    }
    Ok((input, out_grouping, out_aggs, rewriter.windows))
}

struct ReplaceExistingWindowGenRewriter<'a> {
    windows: &'a [(ExpressionId, SymbolId)],
    case_sensitive: bool,
}

impl ExpressionRewriter for ReplaceExistingWindowGenRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::FunctionCall(ref call) if is_window_generator_call(graph, call) => {
                let rebuilt = rebuild_expression_with_mapped_children(
                    graph,
                    expression.kind,
                    mapped,
                    origin,
                )?;
                if let Some(existing) = find_matching_window_generator(
                    graph,
                    self.windows,
                    rebuilt,
                    self.case_sensitive,
                ) {
                    make_unresolved_col(graph, existing, origin)
                } else {
                    Ok(rebuilt)
                }
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn rewrite_having_window_generators(
    graph: &mut PlanGraph,
    having: ExpressionId,
    windows: &[(ExpressionId, SymbolId)],
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    if windows.is_empty() {
        return Ok(having);
    }
    let mut rewriter = ReplaceExistingWindowGenRewriter {
        windows,
        case_sensitive,
    };
    rewrite_expression(graph, having, false, &mut rewriter)
}

fn extract_desugar_positive_ordinal(graph: &PlanGraph, id: ExpressionId) -> Option<usize> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return None;
    };
    let val = graph.value(tv.value?)?;
    match *val {
        Value::Int8(n) if n > 0 => Some(n as usize),
        Value::Int16(n) if n > 0 => Some(n as usize),
        Value::Int32(n) if n > 0 => Some(n as usize),
        Value::Int64(n) if n > 0 => Some(n as usize),
        _ => None,
    }
}

fn extract_desugar_unqualified_col(graph: &PlanGraph, id: ExpressionId) -> Option<SymbolId> {
    let expr = graph.expression(id)?;
    let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &expr.kind else {
        return None;
    };
    if !u.qualifier.is_empty() || u.resolved_index.is_some() || u.plan_id.is_some() {
        return None;
    }
    Some(u.name)
}

fn scope_has_unqualified_col(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < scope.columns.len() && !found {
        if graph
            .symbols()
            .matches(scope.columns[i].name, name, case_sensitive)
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn explicit_alias_matches(
    graph: &PlanGraph,
    slot: Option<SymbolId>,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    match slot {
        Some(alias) => graph.symbols().matches(alias, name, case_sensitive),
        None => false,
    }
}

fn find_explicit_alias_index(
    graph: &PlanGraph,
    explicit_aliases: &[Option<SymbolId>],
    name: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut found: Option<usize> = None;
    let mut i = 0usize;
    while i < explicit_aliases.len() && found.is_none() {
        if explicit_alias_matches(graph, explicit_aliases[i], name, case_sensitive) {
            found = Some(i);
        }
        i += 1;
    }
    found
}

#[derive(Clone, Copy)]
struct GroupingExpandOptions {
    case_sensitive: bool,
    group_by_aliases: bool,
    group_by_ordinal: bool,
}

fn expand_grouping_atom(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    opts: GroupingExpandOptions,
) -> ExpressionId {
    if opts.group_by_ordinal
        && let Some(ord) = extract_desugar_positive_ordinal(graph, expr_id)
    {
        let idx = ord - 1;
        if idx < aggregates.len() && !expression_contains_aggregate(graph, aggregates[idx]) {
            return aggregates[idx];
        }
    }
    if !opts.group_by_aliases {
        return expr_id;
    }
    let Some(col_sym) = extract_desugar_unqualified_col(graph, expr_id) else {
        return expr_id;
    };
    if scope_has_unqualified_col(graph, input_scope, col_sym, opts.case_sensitive) {
        return expr_id;
    }
    let Some(idx) =
        find_explicit_alias_index(graph, explicit_aliases, col_sym, opts.case_sensitive)
    else {
        return expr_id;
    };
    if idx < aggregates.len() && !expression_contains_aggregate(graph, aggregates[idx]) {
        aggregates[idx]
    } else {
        expr_id
    }
}

fn expand_grouping_atom_list(
    graph: &PlanGraph,
    items: &[ExpressionId],
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    opts: GroupingExpandOptions,
) -> Vec<ExpressionId> {
    let mut out = Vec::with_capacity(items.len());
    let mut i = 0usize;
    while i < items.len() {
        out.push(expand_grouping_atom(
            graph,
            items[i],
            aggregates,
            explicit_aliases,
            input_scope,
            opts,
        ));
        i += 1;
    }
    out
}

fn expand_grouping_sets_list(
    graph: &PlanGraph,
    sets: &[Vec<ExpressionId>],
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    opts: GroupingExpandOptions,
) -> Vec<Vec<ExpressionId>> {
    let mut new_sets = Vec::with_capacity(sets.len());
    let mut s = 0usize;
    while s < sets.len() {
        new_sets.push(expand_grouping_atom_list(
            graph,
            sets[s].as_slice(),
            aggregates,
            explicit_aliases,
            input_scope,
            opts,
        ));
        s += 1;
    }
    new_sets
}

fn expand_single_grouping_entry(
    graph: &mut PlanGraph,
    g: ExpressionId,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    opts: GroupingExpandOptions,
    origin: Origin,
) -> PlanResult<ExpressionId> {
    match crate::analysis::helpers::grouping_set_clone(graph, g) {
        Some(GroupingSetExpr::Rollup(items)) => {
            let new_items = expand_grouping_atom_list(
                graph,
                items.as_slice(),
                aggregates,
                explicit_aliases,
                input_scope,
                opts,
            );
            graph.add_expression(Expression::new(
                ExpressionKind::GroupingSet(GroupingSetExpr::Rollup(new_items)),
                origin,
            ))
        }
        Some(GroupingSetExpr::Cube(items)) => {
            let new_items = expand_grouping_atom_list(
                graph,
                items.as_slice(),
                aggregates,
                explicit_aliases,
                input_scope,
                opts,
            );
            graph.add_expression(Expression::new(
                ExpressionKind::GroupingSet(GroupingSetExpr::Cube(new_items)),
                origin,
            ))
        }
        Some(GroupingSetExpr::GroupingSets(sets)) => {
            let new_sets = expand_grouping_sets_list(
                graph,
                sets.as_slice(),
                aggregates,
                explicit_aliases,
                input_scope,
                opts,
            );
            graph.add_expression(Expression::new(
                ExpressionKind::GroupingSet(GroupingSetExpr::GroupingSets(new_sets)),
                origin,
            ))
        }
        None => Ok(expand_grouping_atom(
            graph,
            g,
            aggregates,
            explicit_aliases,
            input_scope,
            opts,
        )),
    }
}

fn expand_grouping_ordinals_and_aliases(
    graph: &mut PlanGraph,
    grouping: Vec<ExpressionId>,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    input_scope: &ScopeInfo,
    opts: GroupingExpandOptions,
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::with_capacity(grouping.len());
    let mut i = 0usize;
    while i < grouping.len() {
        let expanded = expand_single_grouping_entry(
            graph,
            grouping[i],
            aggregates,
            explicit_aliases,
            input_scope,
            opts,
            origin,
        )?;
        out.push(expanded);
        i += 1;
    }
    Ok(out)
}

fn flat_grouping_has_unqualified_col(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    let mut found = false;
    let mut i = 0usize;
    while i < flat_grouping.len() && !found {
        if let Some(g_sym) = extract_desugar_unqualified_col(graph, flat_grouping[i])
            && graph.symbols().matches(g_sym, name, case_sensitive)
        {
            found = true;
        }
        i += 1;
    }
    found
}

fn resolve_having_alias_target(
    graph: &PlanGraph,
    col_sym: SymbolId,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    flat_grouping: &[ExpressionId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> Option<ExpressionId> {
    if flat_grouping_has_unqualified_col(graph, flat_grouping, col_sym, case_sensitive) {
        return None;
    }
    let idx = find_explicit_alias_index(graph, explicit_aliases, col_sym, case_sensitive)?;
    if idx >= aggregates.len() {
        return None;
    }
    let target = aggregates[idx];
    if !scope_has_unqualified_col(graph, input_scope, col_sym, case_sensitive)
        || expression_contains_aggregate(graph, target)
    {
        Some(target)
    } else {
        None
    }
}

struct SubstituteHavingAliasesRewriter<'a> {
    aggregates: &'a [ExpressionId],
    explicit_aliases: &'a [Option<SymbolId>],
    flat_grouping: &'a [ExpressionId],
    input_scope: &'a ScopeInfo,
    case_sensitive: bool,
}

impl ExpressionRewriter for SubstituteHavingAliasesRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(ref u))
                if u.qualifier.is_empty() && u.resolved_index.is_none() && u.plan_id.is_none() =>
            {
                if let Some(target) = resolve_having_alias_target(
                    graph,
                    u.name,
                    self.aggregates,
                    self.explicit_aliases,
                    self.flat_grouping,
                    self.input_scope,
                    self.case_sensitive,
                ) {
                    Ok(target)
                } else {
                    rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
                }
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn substitute_having_select_aliases(
    graph: &mut PlanGraph,
    having: ExpressionId,
    aggregates: &[ExpressionId],
    explicit_aliases: &[Option<SymbolId>],
    flat_grouping: &[ExpressionId],
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<ExpressionId> {
    let mut rewriter = SubstituteHavingAliasesRewriter {
        aggregates,
        explicit_aliases,
        flat_grouping,
        input_scope,
        case_sensitive,
    };
    rewrite_expression(graph, having, false, &mut rewriter)
}

fn extract_partition_ops_from_sort_orders(
    graph: &mut PlanGraph,
    input: RelationId,
    orders: Vec<SortOrderExpr>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SortOrderExpr>, usize)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let mut out_orders = Vec::with_capacity(orders.len());
    for o in orders {
        let expression = rewrite_expression(graph, o.expression, false, &mut rewriter)?;
        out_orders.push(SortOrderExpr {
            expression,
            ascending: o.ascending,
            nulls_first: o.nulls_first,
            explicit_direction: o.explicit_direction,
            explicit_nulls: o.explicit_nulls,
        });
    }
    let count = rewriter.ops.len();
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_orders, count))
}

fn intern_sort_agg_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_sort_agg_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn orders_contain_aggregate(graph: &PlanGraph, orders: &[SortOrderExpr]) -> bool {
    let mut i = 0usize;
    while i < orders.len() {
        if expression_contains_aggregate(graph, orders[i].expression) {
            return true;
        }
        i += 1;
    }
    false
}

#[expect(clippy::explicit_counter_loop)]
fn rename_sort_sub_aggs(
    graph: &mut PlanGraph,
    mut expr: ExpressionId,
    sub_aggs: Vec<ExpressionId>,
    new_aggs: &mut Vec<ExpressionId>,
    new_aliases: &mut Vec<SymbolId>,
) -> PlanResult<ExpressionId> {
    let mut k = 0usize;
    for agg_expr in sub_aggs {
        let old_sym = intern_agg_column_name(graph, k)?;
        let new_sym = intern_sort_agg_column_name(graph, new_aggs.len())?;
        expr = rename_unresolved_col_symbol(graph, expr, old_sym, new_sym)?;
        new_aggs.push(agg_expr);
        new_aliases.push(new_sym);
        k += 1;
    }
    Ok(expr)
}

fn rewrite_sort_order_aggs(
    graph: &mut PlanGraph,
    orders: Vec<SortOrderExpr>,
    new_aggs: &mut Vec<ExpressionId>,
    new_aliases: &mut Vec<SymbolId>,
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpr>> {
    let mut out_orders = Vec::with_capacity(orders.len());
    for o in orders {
        if expression_contains_aggregate(graph, o.expression) {
            let mut sub_aggs = Vec::new();
            let mut sub_aliases = Vec::new();
            let rewritten = replace_aggregates_with_columns(
                graph,
                o.expression,
                &mut sub_aggs,
                &mut sub_aliases,
                origin,
            )?;
            let expr_with_sort_names =
                rename_sort_sub_aggs(graph, rewritten, sub_aggs, new_aggs, new_aliases)?;
            out_orders.push(SortOrderExpr {
                expression: expr_with_sort_names,
                ascending: o.ascending,
                nulls_first: o.nulls_first,
                explicit_direction: o.explicit_direction,
                explicit_nulls: o.explicit_nulls,
            });
        } else {
            out_orders.push(o);
        }
    }
    Ok(out_orders)
}

#[expect(clippy::explicit_counter_loop)]
fn append_sort_agg_to_aggregate(
    agg: &mut Aggregate,
    new_aggs: Vec<ExpressionId>,
    new_aliases: &[SymbolId],
) {
    let mut i = 0usize;
    for agg_expr in new_aggs {
        agg.aggregates.push(agg_expr);
        let alias_opt = if i < new_aliases.len() {
            Some(new_aliases[i])
        } else {
            None
        };
        agg.aggregate_aliases.push(alias_opt);
        i += 1;
    }
}

fn append_sort_agg_project_items(
    graph: &mut PlanGraph,
    proj: &mut Project,
    new_aliases: &[SymbolId],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < new_aliases.len() {
        let sym = new_aliases[i];
        let col = make_unresolved_col(graph, sym, origin)?;
        proj.items.push(SelectItem::Expression {
            expression: col,
            alias: Some(sym),
            metadata: None,
        });
        i += 1;
    }
    Ok(())
}

fn intern_sort_grp_column_name(graph: &mut PlanGraph, index: usize) -> PlanResult<SymbolId> {
    let mut name = String::from("__sail_sort_grp_");
    push_usize_decimal(&mut name, index);
    graph.intern_symbol_owned(name)
}

fn flatten_desugar_grouping(
    graph: &PlanGraph,
    grouping: &[ExpressionId],
    case_sensitive: bool,
) -> Vec<ExpressionId> {
    let pairs = crate::analysis::helpers::flatten_grouping_expressions(
        graph,
        grouping,
        sail_plan_core::graph::ExprComparePolicy::UnresolvedSyntax { case_sensitive },
    );
    let mut out = Vec::with_capacity(pairs.len());
    let mut i = 0usize;
    while i < pairs.len() {
        out.push(pairs[i].0);
        i += 1;
    }
    out
}

fn find_matching_grouping_index(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    candidate: ExpressionId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut i = 0usize;
    while i < flat_grouping.len() {
        if desugar_exprs_equal(graph, flat_grouping[i], candidate, case_sensitive) {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn desugar_exprs_equal(
    graph: &PlanGraph,
    left: ExpressionId,
    right: ExpressionId,
    case_sensitive: bool,
) -> bool {
    sail_plan_core::graph::exprs_equal_syntax(graph, left, right, case_sensitive)
}

struct ReplaceGroupingExprRewriter<'a> {
    flat_grouping: &'a [ExpressionId],
    case_sensitive: bool,
}

impl ExpressionRewriter for ReplaceGroupingExprRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        if let Some(g_idx) =
            find_matching_grouping_index(graph, self.flat_grouping, id, self.case_sensitive)
        {
            let name = derive_expression_name(graph, self.flat_grouping[g_idx], g_idx)?;
            return make_indexed_unresolved_col(graph, name, g_idx, expression.origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, expression.origin)
    }
}

fn replace_grouping_exprs_with_indexed_cols(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    flat_grouping: &[ExpressionId],
    case_sensitive: bool,
    _origin: Origin,
) -> PlanResult<ExpressionId> {
    if flat_grouping.is_empty() {
        return Ok(expr);
    }
    let mut rewriter = ReplaceGroupingExprRewriter {
        flat_grouping,
        case_sensitive,
    };
    rewrite_expression(graph, expr, false, &mut rewriter)
}

struct ReplaceSortGroupingExprRewriter<'a> {
    flat_grouping: &'a [ExpressionId],
    work_scope: &'a ScopeInfo,
    case_sensitive: bool,
    added_groups: Vec<(usize, SymbolId)>,
}

impl ReplaceSortGroupingExprRewriter<'_> {
    fn is_resolved_in_work_scope(&self, graph: &PlanGraph, kind: &ExpressionKind) -> bool {
        if let Some(u) = kind.as_unresolved_column() {
            unresolved_col_resolves_in_scope(graph, self.work_scope, u, self.case_sensitive)
        } else {
            false
        }
    }
}

impl ExpressionRewriter for ReplaceSortGroupingExprRewriter<'_> {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        // If `id` is a column that already resolves in the visible `Project` scope, keep it.
        if self.is_resolved_in_work_scope(graph, &expression.kind) {
            return rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin);
        }
        if let Some(g_idx) =
            find_matching_grouping_index(graph, self.flat_grouping, id, self.case_sensitive)
        {
            let sym = find_or_add_sort_grp(graph, &mut self.added_groups, g_idx)?;
            return make_unresolved_col(graph, sym, origin);
        }
        rebuild_expression_with_mapped_children(graph, expression.kind, mapped, origin)
    }
}

fn find_or_add_sort_grp(
    graph: &mut PlanGraph,
    added_groups: &mut Vec<(usize, SymbolId)>,
    g_idx: usize,
) -> PlanResult<SymbolId> {
    let mut i = 0usize;
    while i < added_groups.len() {
        if added_groups[i].0 == g_idx {
            return Ok(added_groups[i].1);
        }
        i += 1;
    }
    let sym = intern_sort_grp_column_name(graph, added_groups.len())?;
    added_groups.push((g_idx, sym));
    Ok(sym)
}

fn append_sort_grp_project_items(
    graph: &mut PlanGraph,
    proj: &mut Project,
    flat_grouping: &[ExpressionId],
    added_groups: &[(usize, SymbolId)],
    origin: Origin,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < added_groups.len() {
        let (g_idx, sym) = added_groups[i];
        let name = derive_expression_name(graph, flat_grouping[g_idx], g_idx)?;
        let col = make_indexed_unresolved_col(graph, name, g_idx, origin)?;
        proj.items.push(SelectItem::Expression {
            expression: col,
            alias: Some(sym),
            metadata: None,
        });
        i += 1;
    }
    Ok(())
}

type SortOrderGroupingRewrite = (Vec<SortOrderExpr>, Vec<(usize, SymbolId)>);

fn rewrite_sort_orders_with_grouping(
    graph: &mut PlanGraph,
    orders: Vec<SortOrderExpr>,
    flat_grouping: &[ExpressionId],
    work_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<SortOrderGroupingRewrite> {
    let mut rewriter = ReplaceSortGroupingExprRewriter {
        flat_grouping,
        work_scope,
        case_sensitive,
        added_groups: Vec::new(),
    };
    let mut out_orders = Vec::with_capacity(orders.len());
    for o in orders {
        let rewritten = rewrite_expression(graph, o.expression, false, &mut rewriter)?;
        out_orders.push(SortOrderExpr {
            expression: rewritten,
            ascending: o.ascending,
            nulls_first: o.nulls_first,
            explicit_direction: o.explicit_direction,
            explicit_nulls: o.explicit_nulls,
        });
    }
    Ok((out_orders, rewriter.added_groups))
}

type AggregateStack = (
    Option<(Project, Origin)>,
    Option<(WindowRelation, Origin)>,
    Option<(Filter, Origin)>,
    RelationId,
);

fn unwrap_aggregate_stack(graph: &PlanGraph, work_input: RelationId) -> Option<AggregateStack> {
    let mut cur = work_input;
    let mut opt_project = None;
    let mut opt_window = None;
    let mut opt_filter = None;

    if let Some(rel) = graph.relation(cur)
        && let RelationKind::Project(proj) = &rel.kind
    {
        opt_project = Some((proj.clone(), rel.origin));
        cur = proj.input;
    }
    if let Some(rel) = graph.relation(cur)
        && let RelationKind::Window(win) = &rel.kind
    {
        opt_window = Some((win.clone(), rel.origin));
        cur = win.input;
    }
    if let Some(rel) = graph.relation(cur)
        && let RelationKind::Filter(flt) = &rel.kind
    {
        opt_filter = Some((*flt, rel.origin));
        cur = flt.input;
    }
    if let Some(rel) = graph.relation(cur)
        && matches!(rel.kind, RelationKind::Aggregate(_))
    {
        Some((opt_project, opt_window, opt_filter, cur))
    } else {
        None
    }
}

fn flatten_agg_grouping_if_visible(
    graph: &PlanGraph,
    agg: &Aggregate,
    case_sensitive: bool,
) -> Vec<ExpressionId> {
    if agg.with_grouping_expressions {
        flatten_desugar_grouping(graph, agg.grouping.as_slice(), case_sensitive)
    } else {
        Vec::new()
    }
}

fn rewrite_sort_orders_aggs_if_present(
    graph: &mut PlanGraph,
    orders: Vec<SortOrderExpr>,
    new_aggs: &mut Vec<ExpressionId>,
    new_aliases: &mut Vec<SymbolId>,
    origin: Origin,
) -> PlanResult<Vec<SortOrderExpr>> {
    if orders_contain_aggregate(graph, orders.as_slice()) {
        rewrite_sort_order_aggs(graph, orders, new_aggs, new_aliases, origin)
    } else {
        Ok(orders)
    }
}

type SortOrderRewrite = (Vec<SortOrderExpr>, Vec<(usize, SymbolId)>);

fn rewrite_sort_orders_grouping_if_projected(
    graph: &mut PlanGraph,
    has_project: bool,
    orders: Vec<SortOrderExpr>,
    flat_grouping: &[ExpressionId],
    work_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<SortOrderRewrite> {
    if has_project && !flat_grouping.is_empty() {
        rewrite_sort_orders_with_grouping(graph, orders, flat_grouping, work_scope, case_sensitive)
    } else {
        Ok((orders, Vec::new()))
    }
}

fn rebuild_sort_aggregate_base(
    graph: &mut PlanGraph,
    agg_id: RelationId,
    mut agg: Aggregate,
    agg_origin: Origin,
    new_aggs: Vec<ExpressionId>,
    new_aliases: &[SymbolId],
) -> PlanResult<RelationId> {
    if new_aggs.is_empty() {
        return Ok(agg_id);
    }
    append_sort_agg_to_aggregate(&mut agg, new_aggs, new_aliases);
    graph.add_relation_detached(Relation::new(RelationKind::Aggregate(agg), agg_origin))
}

fn wrap_sort_optional_filter(
    graph: &mut PlanGraph,
    cur_id: RelationId,
    opt_filter: Option<(Filter, Origin)>,
) -> PlanResult<RelationId> {
    let Some((mut flt, flt_origin)) = opt_filter else {
        return Ok(cur_id);
    };
    flt.input = cur_id;
    graph.add_relation_detached(Relation::new(RelationKind::Filter(flt), flt_origin))
}

fn wrap_sort_optional_window(
    graph: &mut PlanGraph,
    cur_id: RelationId,
    opt_window: Option<(WindowRelation, Origin)>,
) -> PlanResult<RelationId> {
    let Some((mut win, win_origin)) = opt_window else {
        return Ok(cur_id);
    };
    win.input = cur_id;
    graph.add_relation_detached(Relation::new(RelationKind::Window(win), win_origin))
}

fn wrap_sort_optional_project(
    graph: &mut PlanGraph,
    cur_id: RelationId,
    opt_project: Option<(Project, Origin)>,
    new_aliases: &[SymbolId],
    flat_grouping: &[ExpressionId],
    added_groups: &[(usize, SymbolId)],
    origin: Origin,
) -> PlanResult<RelationId> {
    let Some((mut proj, proj_origin)) = opt_project else {
        return Ok(cur_id);
    };
    proj.input = cur_id;
    append_sort_agg_project_items(graph, &mut proj, new_aliases, origin)?;
    append_sort_grp_project_items(graph, &mut proj, flat_grouping, added_groups, origin)?;
    graph.add_relation_detached(Relation::new(RelationKind::Project(proj), proj_origin))
}

fn resolve_sort_over_aggregate(
    graph: &mut PlanGraph,
    work_input: RelationId,
    orders: Vec<SortOrderExpr>,
    work_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SortOrderExpr>, usize)> {
    let Some((opt_project, opt_window, opt_filter, agg_id)) =
        unwrap_aggregate_stack(graph, work_input)
    else {
        return Ok((work_input, orders, 0));
    };
    let Some(agg_rel) = graph.relation(agg_id).cloned() else {
        return Ok((work_input, orders, 0));
    };
    let RelationKind::Aggregate(agg) = agg_rel.kind else {
        return Ok((work_input, orders, 0));
    };
    let flat_grouping = flatten_agg_grouping_if_visible(graph, &agg, case_sensitive);

    // 1. Push any aggregate calls in `ORDER BY` into `agg.aggregates`.
    let mut new_aggs: Vec<ExpressionId> = Vec::new();
    let mut new_aliases: Vec<SymbolId> = Vec::new();
    let orders = rewrite_sort_orders_aggs_if_present(
        graph,
        orders,
        &mut new_aggs,
        &mut new_aliases,
        origin,
    )?;

    // 2. If there is a `Project` over `Aggregate`, recover any grouping expressions
    //    referenced in `ORDER BY` that are not visible in `work_scope`.
    let (orders, added_groups) = rewrite_sort_orders_grouping_if_projected(
        graph,
        opt_project.is_some(),
        orders,
        flat_grouping.as_slice(),
        work_scope,
        case_sensitive,
    )?;

    let total_added = new_aggs.len() + added_groups.len();
    if total_added == 0 {
        return Ok((work_input, orders, 0));
    }

    let cur_id = rebuild_sort_aggregate_base(
        graph,
        agg_id,
        agg,
        agg_rel.origin,
        new_aggs,
        new_aliases.as_slice(),
    )?;
    let cur_id = wrap_sort_optional_filter(graph, cur_id, opt_filter)?;
    let cur_id = wrap_sort_optional_window(graph, cur_id, opt_window)?;
    let cur_id = wrap_sort_optional_project(
        graph,
        cur_id,
        opt_project,
        new_aliases.as_slice(),
        flat_grouping.as_slice(),
        added_groups.as_slice(),
        origin,
    )?;
    Ok((cur_id, orders, total_added))
}

struct RenameUnresolvedColRewriter {
    from: SymbolId,
    to: SymbolId,
}

impl ExpressionRewriter for RenameUnresolvedColRewriter {
    fn rewrite(
        &mut self,
        graph: &mut PlanGraph,
        _id: ExpressionId,
        expression: Expression,
        mapped: &[Option<ExpressionId>],
    ) -> PlanResult<ExpressionId> {
        let origin = expression.origin;
        match expression.kind {
            ExpressionKind::Column(ColumnReference::Unresolved(mut col)) => {
                if col.qualifier.is_empty() && col.name == self.from {
                    col.name = self.to;
                }
                graph.add_expression(Expression::new(
                    ExpressionKind::Column(ColumnReference::Unresolved(col)),
                    origin,
                ))
            }
            other => rebuild_expression_with_mapped_children(graph, other, mapped, origin),
        }
    }
}

fn rename_unresolved_col_symbol(
    graph: &mut PlanGraph,
    root: ExpressionId,
    from: SymbolId,
    to: SymbolId,
) -> PlanResult<ExpressionId> {
    let mut rewriter = RenameUnresolvedColRewriter { from, to };
    rewrite_expression(graph, root, false, &mut rewriter)
}

fn extract_partition_ops_from_single_expr(
    graph: &mut PlanGraph,
    input: RelationId,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let rewritten = rewrite_expression(graph, expr, false, &mut rewriter)?;
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, rewritten))
}

fn extract_partition_ops_from_project(
    graph: &mut PlanGraph,
    input: RelationId,
    items: Vec<SelectItem>,
    origin: Origin,
) -> PlanResult<(RelationId, Vec<SelectItem>)> {
    let mut rewriter = ExtractPartitionOpsRewriter {
        ops: Vec::new(),
        reuse_existing: false,
    };
    let out_items = rewrite_project_partition_ops(graph, items, &mut rewriter)?;
    let input = wrap_partition_op_list(graph, input, rewriter.ops, origin)?;
    Ok((input, out_items))
}

#[expect(clippy::explicit_counter_loop)]
fn rewrite_project_partition_ops(
    graph: &mut PlanGraph,
    items: Vec<SelectItem>,
    rewriter: &mut ExtractPartitionOpsRewriter,
) -> PlanResult<Vec<SelectItem>> {
    let mut out_items = Vec::with_capacity(items.len());
    let mut idx = 0usize;
    for item in items {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let before_ops = rewriter.ops.len();
                let rewritten = rewrite_expression(graph, expression, false, rewriter)?;
                let out_alias = match alias {
                    Some(a) => Some(a),
                    None => {
                        if rewriter.ops.len() > before_ops {
                            Some(derive_expression_name(graph, expression, idx)?)
                        } else {
                            None
                        }
                    }
                };
                out_items.push(SelectItem::Expression {
                    expression: rewritten,
                    alias: out_alias,
                    metadata,
                });
            }
            other => out_items.push(other),
        }
        idx += 1;
    }
    Ok(out_items)
}

fn wrap_partition_op_list(
    graph: &mut PlanGraph,
    mut input: RelationId,
    ops: Vec<(PartitionOpKind, SymbolId)>,
    origin: Origin,
) -> PlanResult<RelationId> {
    for (kind, col_name) in ops {
        input = wrap_partition_op_relation(graph, input, kind, col_name, origin)?;
    }
    Ok(input)
}

fn collect_mapped_chain(
    mapped: &[Option<RelationId>],
    chain_pre: &[RelationId],
    max_depth: usize,
    origin: Origin,
) -> PlanResult<Vec<RelationId>> {
    let mut chain_mapped = Vec::with_capacity(max_depth + 1);
    let mut d = 0usize;
    while d <= max_depth {
        let m = require_mapped_relation(mapped, chain_pre[d], origin)?;
        chain_mapped.push(m);
        d += 1;
    }
    Ok(chain_mapped)
}

fn copy_opt_usize(slice: &[Option<usize>], idx: usize) -> Option<usize> {
    if idx < slice.len() { slice[idx] } else { None }
}

fn append_recovered_project_items(
    graph: &mut PlanGraph,
    proj: &mut Project,
    recoveries: &[RecoveredColumn],
    cur_positions: &mut [Option<usize>],
    origin: Origin,
) -> PlanResult<()> {
    let limit = if recoveries.len() < cur_positions.len() {
        recoveries.len()
    } else {
        cur_positions.len()
    };
    let mut i = 0;
    while i < limit {
        let pos_opt = copy_opt_usize(cur_positions, i);
        if let Some(pos) = pos_opt {
            let new_pos = proj.items.len();
            let col_expr = make_indexed_unresolved_col(graph, recoveries[i].col.name, pos, origin)?;
            let hidden_alias = intern_recovered_column_name(graph, new_pos)?;
            proj.items.push(SelectItem::Expression {
                expression: col_expr,
                alias: Some(hidden_alias),
                metadata: None,
            });
            cur_positions[i] = Some(new_pos);
        }
        i += 1;
    }
    Ok(())
}

fn intern_identifier_parts(graph: &mut PlanGraph, parts: &[String]) -> PlanResult<Vec<SymbolId>> {
    let mut sym_parts = Vec::with_capacity(parts.len());
    for part in parts {
        sym_parts.push(graph.intern_symbol(part.as_str())?);
    }
    Ok(sym_parts)
}

fn wrap_partition_op_relation(
    graph: &mut PlanGraph,
    input: RelationId,
    kind: PartitionOpKind,
    column_name: SymbolId,
    origin: Origin,
) -> PlanResult<RelationId> {
    match kind {
        PartitionOpKind::SparkPartitionId => graph.add_relation_detached(Relation::new(
            RelationKind::SparkPartitionId(sail_plan_core::graph::SparkPartitionId {
                input,
                column_name,
            }),
            origin,
        )),
        PartitionOpKind::MonotonicId => graph.add_relation_detached(Relation::new(
            RelationKind::MonotonicId(sail_plan_core::graph::MonotonicId { input, column_name }),
            origin,
        )),
    }
}

#[expect(
    clippy::single_char_add_str,
    clippy::needless_as_bytes,
    clippy::redundant_as_str
)]
fn format_pivot_value_name(
    graph: &mut PlanGraph,
    val_exprs: &[ExpressionId],
    agg_expr: ExpressionId,
    include_agg_suffix: bool,
    fallback_idx: usize,
    origin: Origin,
) -> PlanResult<SymbolId> {
    let mut out = String::new();
    for (i, &val_id) in val_exprs.iter().enumerate() {
        if i > 0 {
            out.push_str("_");
        }
        append_pivot_literal_text(graph, val_id, &mut out);
    }
    if out.as_str().as_bytes().is_empty() {
        return graph.intern_generated_column_name(fallback_idx);
    }
    if include_agg_suffix {
        let agg_name = derive_expression_name(graph, agg_expr, fallback_idx)?;
        let agg_text = String::from(graph.require_symbol(agg_name, origin)?);
        out.push_str("_");
        out.push_str(agg_text.as_str());
    }
    graph.intern_symbol(out.as_str())
}

fn append_pivot_literal_text(graph: &PlanGraph, expr_id: ExpressionId, out: &mut String) {
    let Some(expr) = graph.expression(expr_id) else {
        return;
    };
    let ExpressionKind::Literal(tv) = &expr.kind else {
        return;
    };
    let Some(val_id) = tv.value else {
        out.push_str("null");
        return;
    };
    let Some(val) = graph.value(val_id) else {
        return;
    };
    match val {
        Value::Utf8(sym) => {
            if let Some(s) = graph.symbols().get(*sym) {
                out.push_str(s);
            }
        }
        Value::Boolean(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int8(n) => push_i64_decimal(out, *n as i64),
        Value::Int16(n) => push_i64_decimal(out, *n as i64),
        Value::Int32(n) => push_i64_decimal(out, *n as i64),
        Value::Int64(n) => push_i64_decimal(out, *n),
        Value::UInt8(n) => push_u64_decimal(out, *n as u64),
        Value::UInt16(n) => push_u64_decimal(out, *n as u64),
        Value::UInt32(n) => push_u64_decimal(out, *n as u64),
        Value::UInt64(n) => push_u64_decimal(out, *n),
        _ => {}
    }
}

#[expect(clippy::single_char_add_str)]
fn push_i64_decimal(out: &mut String, n: i64) {
    if n < 0 {
        out.push_str("-");
        let mag = n.wrapping_neg() as u64;
        push_u64_decimal(out, mag);
    } else {
        push_u64_decimal(out, n as u64);
    }
}

#[expect(clippy::single_char_add_str)]
fn push_u64_decimal(out: &mut String, mut n: u64) {
    if n == 0 {
        out.push_str("0");
        return;
    }
    let mut digits: Vec<usize> = Vec::new();
    while n > 0 {
        digits.push((n % 10) as usize);
        n /= 10;
    }
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        out.push_str(decimal_digit_str(digits[i]));
    }
}

fn remap_desugar_subquery(mapped: &[Option<RelationId>], id: RelationId) -> RelationId {
    match mapped.get(id.0 as usize) {
        Some(Some(remapped)) => *remapped,
        _ => id,
    }
}

fn extract_windows_from_filter_expr(
    graph: &mut PlanGraph,
    input: RelationId,
    expr: ExpressionId,
    origin: Origin,
) -> PlanResult<(RelationId, ExpressionId, usize)> {
    if !expression_contains_window(graph, expr) {
        return Ok((input, expr, 0));
    }
    let mut window_items = Vec::new();
    let rewritten = replace_windows_with_columns(graph, expr, &mut window_items, origin)?;
    let count = window_items.len();
    if count == 0 {
        return Ok((input, rewritten, 0));
    }
    let win_rel = graph.add_relation_detached(Relation::new(
        RelationKind::Window(WindowRelation {
            input,
            items: window_items,
        }),
        origin,
    ))?;
    Ok((win_rel, rewritten, count))
}

fn is_count_function_syntax(
    graph: &PlanGraph,
    function: &Deferred<sail_plan_core::graph::FunctionId, FunctionSyntax>,
) -> bool {
    let Deferred::Pending(syntax) = function else {
        return false;
    };
    if syntax.name.len() != 1 {
        return false;
    }
    match graph.symbols().get(syntax.name[0]) {
        Some(name) => name.eq_ignore_ascii_case("count"),
        None => false,
    }
}

fn is_empty_wildcard_expr(graph: &PlanGraph, expr_id: ExpressionId) -> bool {
    let Some(expr) = graph.expression(expr_id) else {
        return false;
    };
    match &expr.kind {
        ExpressionKind::Wildcard { qualifier } => qualifier.is_empty(),
        _ => false,
    }
}

fn is_function_syntax_distinct(
    func: &Deferred<sail_plan_core::graph::FunctionId, FunctionSyntax>,
) -> bool {
    match func {
        Deferred::Pending(syntax) => syntax.is_distinct,
        Deferred::Ready(_) => false,
    }
}

fn extract_wildcard_qualifier(graph: &PlanGraph, id: ExpressionId) -> Option<Vec<SymbolId>> {
    let expr = graph.expression(id)?;
    match &expr.kind {
        ExpressionKind::Wildcard { qualifier } => Some(qualifier.clone()),
        _ => None,
    }
}

fn expand_count_distinct_star_args(
    graph: &mut PlanGraph,
    arguments: &mut Vec<CallArgument>,
    scope: &ScopeInfo,
    recovered_start: Option<usize>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<()> {
    if arguments.len() != 1 {
        return Ok(());
    }
    let Some(qualifier) = extract_wildcard_qualifier(graph, arguments[0].expression) else {
        return Ok(());
    };
    let visible_len = match recovered_start {
        Some(limit) if limit < scope.columns.len() => limit,
        _ => scope.columns.len(),
    };
    let mut expanded: Vec<CallArgument> = Vec::new();
    let mut i = 0usize;
    while i < visible_len {
        let col = &scope.columns[i];
        if !col.hidden_metadata
            && column_matches_target(graph, col, qualifier.as_slice(), None, case_sensitive)
        {
            let col_expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: col.name,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: Some(i),
                })),
                origin,
            ))?;
            expanded.push(CallArgument {
                name: None,
                expression: col_expr,
            });
        }
        i += 1;
    }
    if !expanded.is_empty() {
        *arguments = expanded;
    }
    Ok(())
}

fn append_visible_scope_wildcard_call_args(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    scope: &ScopeInfo,
    visible_len: usize,
    case_sensitive: bool,
    origin: Origin,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    let before = out.len();
    let mut i = 0usize;
    while i < visible_len {
        let col = &scope.columns[i];
        if !col.hidden_metadata
            && column_matches_target(graph, col, qualifier, None, case_sensitive)
        {
            let col_expr = graph.add_expression(Expression::new(
                ExpressionKind::Column(ColumnReference::Unresolved(UnresolvedColumn {
                    qualifier: Vec::new(),
                    name: col.name,
                    plan_id: None,
                    is_metadata_column: false,
                    resolved_index: Some(i),
                })),
                origin,
            ))?;
            out.push(CallArgument {
                name: None,
                expression: col_expr,
            });
        }
        i += 1;
    }
    Ok(out.len() > before)
}

fn append_visible_struct_wildcard_call_args(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    scope: &ScopeInfo,
    visible_len: usize,
    recovered_start: Option<usize>,
    case_sensitive: bool,
    origin: Origin,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    if qualifier.is_empty() {
        return Ok(false);
    }
    let visible_scope = ScopeInfo {
        columns: scope.columns[..visible_len].to_vec(),
        transparent_parent: None,
    };
    let Some(field_names) =
        find_struct_wildcard_fields(graph, qualifier, None, &visible_scope, case_sensitive)
    else {
        return Ok(false);
    };
    let before = out.len();
    let mut j = 0usize;
    while j < field_names.len() {
        let field_name = field_names[j];
        let expr = desugar_column_expression(
            graph,
            &visible_scope,
            ColumnReference::Unresolved(UnresolvedColumn {
                qualifier: qualifier.to_vec(),
                name: field_name,
                plan_id: None,
                is_metadata_column: false,
                resolved_index: None,
            }),
            case_sensitive,
            recovered_start,
            origin,
        )?;
        out.push(CallArgument {
            name: None,
            expression: expr,
        });
        j += 1;
    }
    Ok(out.len() > before)
}

fn append_visible_wildcard_call_args(
    graph: &mut PlanGraph,
    qualifier: &[SymbolId],
    scope: &ScopeInfo,
    visible_len: usize,
    recovered_start: Option<usize>,
    case_sensitive: bool,
    origin: Origin,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    let matched_scope = append_visible_scope_wildcard_call_args(
        graph,
        qualifier,
        scope,
        visible_len,
        case_sensitive,
        origin,
        out,
    )?;
    if matched_scope {
        Ok(true)
    } else {
        append_visible_struct_wildcard_call_args(
            graph,
            qualifier,
            scope,
            visible_len,
            recovered_start,
            case_sensitive,
            origin,
            out,
        )
    }
}

fn call_args_have_wildcard_or_regex(graph: &PlanGraph, arguments: &[CallArgument]) -> bool {
    let mut i = 0usize;
    while i < arguments.len() {
        if let Some(expr) = graph.expression(arguments[i].expression)
            && matches!(
                expr.kind,
                ExpressionKind::Wildcard { .. } | ExpressionKind::UnresolvedRegex { .. }
            )
        {
            return true;
        }
        i += 1;
    }
    false
}

fn extract_unresolved_regex(
    graph: &PlanGraph,
    expr_id: ExpressionId,
) -> Option<(SymbolId, Option<i64>)> {
    let expr = graph.expression(expr_id)?;
    match &expr.kind {
        ExpressionKind::UnresolvedRegex { pattern, plan_id } => Some((*pattern, *plan_id)),
        _ => None,
    }
}

fn try_append_visible_regex_call_arg(
    graph: &mut PlanGraph,
    pattern_text: &str,
    plan_id: Option<i64>,
    col: &ScopedColumn,
    col_idx: usize,
    origin: Origin,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    if col.is_hidden() {
        return Ok(false);
    }
    let (inner_pattern, is_quoted) = strip_regex_backticks(pattern_text.as_bytes());
    let effective_plan_id = if is_quoted { None } else { plan_id };
    let pid_ok = match effective_plan_id {
        Some(pid) => col.has_plan_id(pid),
        None => true,
    };
    if !pid_ok {
        return Ok(false);
    }
    let col_text = graph.require_symbol(col.name, origin)?;
    if !simple_regex_matches(col_text.as_bytes(), inner_pattern) {
        return Ok(false);
    }
    let col_expr = make_indexed_unresolved_col(graph, col.name, col_idx, origin)?;
    out.push(CallArgument {
        name: None,
        expression: col_expr,
    });
    Ok(true)
}

fn append_visible_regex_call_args(
    graph: &mut PlanGraph,
    pattern: SymbolId,
    plan_id: Option<i64>,
    scope: &ScopeInfo,
    visible_len: usize,
    origin: Origin,
    out: &mut Vec<CallArgument>,
) -> PlanResult<bool> {
    let pattern_text = String::from(graph.require_symbol(pattern, origin)?);
    let mut matched = false;
    let mut i = 0usize;
    while i < visible_len {
        let added = try_append_visible_regex_call_arg(
            graph,
            pattern_text.as_str(),
            plan_id,
            &scope.columns[i],
            i,
            origin,
            out,
        )?;
        if added {
            matched = true;
        }
        i += 1;
    }
    Ok(matched)
}

fn expand_function_call_wildcard_args(
    graph: &mut PlanGraph,
    arguments: &mut Vec<CallArgument>,
    scope: &ScopeInfo,
    recovered_start: Option<usize>,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<()> {
    if !call_args_have_wildcard_or_regex(graph, arguments.as_slice()) {
        return Ok(());
    }
    let visible_len = match recovered_start {
        Some(limit) if limit < scope.columns.len() => limit,
        _ => scope.columns.len(),
    };
    let mut expanded: Vec<CallArgument> = Vec::with_capacity(arguments.len());
    let mut i = 0usize;
    while i < arguments.len() {
        let arg = &arguments[i];
        if let Some(qualifier) = extract_wildcard_qualifier(graph, arg.expression) {
            let matched = append_visible_wildcard_call_args(
                graph,
                qualifier.as_slice(),
                scope,
                visible_len,
                recovered_start,
                case_sensitive,
                origin,
                &mut expanded,
            )?;
            if !matched {
                expanded.push(arg.clone());
            }
        } else if let Some((pattern, plan_id)) = extract_unresolved_regex(graph, arg.expression) {
            let matched = append_visible_regex_call_args(
                graph,
                pattern,
                plan_id,
                scope,
                visible_len,
                origin,
                &mut expanded,
            )?;
            if !matched {
                expanded.push(arg.clone());
            }
        } else {
            expanded.push(arg.clone());
        }
        i += 1;
    }
    *arguments = expanded;
    Ok(())
}

fn replace_count_star_args(
    graph: &mut PlanGraph,
    arguments: &mut [CallArgument],
    origin: Origin,
) -> PlanResult<()> {
    if arguments.len() != 1 {
        return Ok(());
    }
    if is_empty_wildcard_expr(graph, arguments[0].expression) {
        let int64_type = graph.add_data_type(DataType::Int64)?;
        let one_val = graph.add_value(Value::Int64(1))?;
        let one_expr = graph.add_expression(Expression::new(
            ExpressionKind::Literal(TypedValue {
                data_type: int64_type,
                value: Some(one_val),
            }),
            origin,
        ))?;
        arguments[0].expression = one_expr;
    }
    Ok(())
}

fn rewrite_nested_generators(
    graph: &mut PlanGraph,
    expr: ExpressionId,
    current_input: RelationId,
    gen_counter: &mut usize,
    skip_root: Option<ExpressionId>,
) -> PlanResult<(ExpressionId, RelationId)> {
    let mut rewriter = ExtractNestedGeneratorRewriter {
        current_input,
        gen_counter: *gen_counter,
        skip_root,
    };
    let rewritten = rewrite_expression(graph, expr, true, &mut rewriter)?;
    *gen_counter = rewriter.gen_counter;
    Ok((rewritten, rewriter.current_input))
}

fn resolve_generator_col_names(
    graph: &mut PlanGraph,
    multi_alias: Option<Vec<SymbolId>>,
    alias: Option<SymbolId>,
    rewritten: ExpressionId,
    input_scope: &ScopeInfo,
    case_sensitive: bool,
) -> PlanResult<Vec<SymbolId>> {
    match multi_alias {
        Some(names) => Ok(names),
        None => match alias {
            Some(a) => Ok(vec![a]),
            None => infer_generator_output_names(graph, rewritten, input_scope, case_sensitive),
        },
    }
}

fn scope_has_hidden_columns(scope: &ScopeInfo) -> bool {
    for col in &scope.columns {
        if col.is_hidden() {
            return true;
        }
    }
    false
}

fn scope_has_hidden_metadata(scope: &ScopeInfo) -> bool {
    for col in &scope.columns {
        if col.hidden_metadata {
            return true;
        }
    }
    false
}

fn count_visible_columns(columns: &[ScopedColumn]) -> usize {
    let mut count = 0usize;
    for col in columns {
        if !col.is_hidden() {
            count += 1;
        }
    }
    count
}

fn build_visible_indexed_column_expr_list(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<Vec<ExpressionId>> {
    let mut out = Vec::new();
    for (i, col) in columns.iter().enumerate() {
        if !col.is_hidden() {
            out.push(make_indexed_unresolved_col(graph, col.name, i, origin)?);
        }
    }
    Ok(out)
}

fn build_to_df_preserving_hidden_items(
    graph: &mut PlanGraph,
    old_columns: &[ScopedColumn],
    new_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<(Vec<SelectItem>, Vec<ScopedColumn>)> {
    let mut items = Vec::with_capacity(old_columns.len());
    let mut cols = Vec::with_capacity(old_columns.len());
    let mut next_name = 0usize;
    for (i, col) in old_columns.iter().enumerate() {
        let expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
        if !col.is_hidden() && next_name < new_names.len() {
            let renamed = new_names[next_name];
            next_name += 1;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: Some(renamed),
                metadata: None,
            });
            let mut out = ScopedColumn::plain(renamed);
            out.data_type = col.data_type;
            cols.push(out);
        } else {
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
            cols.push(col.clone());
        }
    }
    Ok((items, cols))
}

fn build_visible_rename_projection_items(
    graph: &mut PlanGraph,
    old_columns: &[ScopedColumn],
    new_names: &[SymbolId],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::with_capacity(new_names.len());
    let mut next_name = 0usize;
    for (i, col) in old_columns.iter().enumerate() {
        if !col.is_hidden() && next_name < new_names.len() {
            let expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: Some(new_names[next_name]),
                metadata: None,
            });
            next_name += 1;
        }
    }
    Ok(items)
}

fn renamed_visible_scope(input_scope: &ScopeInfo, new_names: &[SymbolId]) -> ScopeInfo {
    let mut columns = Vec::with_capacity(new_names.len());
    let mut next_name = 0usize;
    for col in &input_scope.columns {
        if !col.is_hidden() && next_name < new_names.len() {
            let mut out = ScopedColumn::plain(new_names[next_name]);
            out.data_type = col.data_type;
            columns.push(out);
            next_name += 1;
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn build_visible_projection_items(
    graph: &mut PlanGraph,
    columns: &[ScopedColumn],
    origin: Origin,
) -> PlanResult<Vec<SelectItem>> {
    let mut items = Vec::new();
    for (i, col) in columns.iter().enumerate() {
        if !col.is_hidden() {
            let expr = make_indexed_unresolved_col(graph, col.name, i, origin)?;
            items.push(SelectItem::Expression {
                expression: expr,
                alias: None,
                metadata: None,
            });
        }
    }
    Ok(items)
}

fn filter_visible_scope(scope: ScopeInfo) -> ScopeInfo {
    let mut columns = Vec::new();
    for col in scope.columns {
        if !col.is_hidden() {
            columns.push(col);
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

fn strip_hidden_columns_from_relation(
    graph: &mut PlanGraph,
    rel: RelationId,
    scope: ScopeInfo,
    origin: Origin,
) -> PlanResult<(RelationId, ScopeInfo)> {
    if !scope_has_hidden_columns(&scope) {
        return Ok((rel, scope));
    }
    let items = build_visible_projection_items(graph, scope.columns.as_slice(), origin)?;
    let projected = graph.add_relation_detached(Relation::new(
        RelationKind::Project(Project { input: rel, items }),
        origin,
    ))?;
    Ok((projected, filter_visible_scope(scope)))
}

fn contains_relation_id(list: &[RelationId], target: RelationId) -> bool {
    for &id in list {
        if id == target {
            return true;
        }
    }
    false
}

fn collect_plan_root_relations(graph: &PlanGraph) -> Vec<RelationId> {
    match graph.root() {
        sail_plan_core::graph::PlanRoot::Relation(rel) => vec![rel],
        sail_plan_core::graph::PlanRoot::Command(_) => {
            let reachable = graph.reachable_commands();
            let mut out = Vec::new();
            for (i, cmd) in graph.commands().iter().enumerate() {
                if i < reachable.len() && reachable[i] {
                    cmd.push_input_relations(&mut out);
                }
            }
            out
        }
    }
}

fn shadow_hidden_metadata_by_aliases(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    aliases: &[SymbolId],
    case_sensitive: bool,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(scope.columns.len());
    for col in &scope.columns {
        if col.hidden_metadata && contains_symbol(graph, aliases, col.name, case_sensitive) {
            let mut shadowed = col.clone();
            // Keep slot count aligned with the input schema while preventing name matches.
            shadowed.hidden_using_key = true;
            shadowed.qualifier = Vec::new();
            shadowed.plan_ids = Vec::new();
            columns.push(shadowed);
        } else {
            columns.push(col.clone());
        }
    }
    ScopeInfo {
        columns,
        transparent_parent: scope.transparent_parent,
    }
}

fn extract_item_explicit_alias(graph: &PlanGraph, item: &SelectItem) -> Option<SymbolId> {
    let SelectItem::Expression {
        expression, alias, ..
    } = item
    else {
        return None;
    };
    if let Some(a) = alias {
        return Some(*a);
    }
    let expr = graph.expression(*expression)?;
    match &expr.kind {
        ExpressionKind::Alias(a) => Some(a.name),
        _ => None,
    }
}

fn scope_has_column_with_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    for col in &scope.columns {
        if graph.symbols().matches(col.name, name, case_sensitive) {
            return true;
        }
    }
    false
}

fn push_item_multi_aliases(
    item_multi_aliases: &mut Vec<Option<Vec<SymbolId>>>,
    multi_alias: Option<Vec<SymbolId>>,
    added: usize,
) {
    let mut k = 0usize;
    while k < added {
        if k == 0 {
            item_multi_aliases.push(multi_alias.clone());
        } else {
            item_multi_aliases.push(None);
        }
        k += 1;
    }
}

fn build_dotted_column_name(
    graph: &PlanGraph,
    qualifier: &[SymbolId],
    name: SymbolId,
) -> Option<String> {
    let ns = graph.symbols().get(name)?;
    let mut dotted = String::new();
    let mut ok = true;
    for &q in qualifier {
        match graph.symbols().get(q) {
            Some(qs) => {
                dotted.push_str(qs);
                #[expect(clippy::single_char_add_str)]
                dotted.push_str(".");
            }
            None => {
                ok = false;
            }
        }
    }
    if !ok {
        return None;
    }
    dotted.push_str(ns);
    Some(dotted)
}

fn scope_contains_str_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    target: &str,
    case_sensitive: bool,
) -> bool {
    for col in &scope.columns {
        if let Some(cs) = graph.symbols().get(col.name) {
            let matched = if case_sensitive {
                cs == target
            } else {
                cs.eq_ignore_ascii_case(target)
            };
            if matched {
                return true;
            }
        }
    }
    false
}

fn scope_has_dotted_column_name(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    qualifier: &[SymbolId],
    name: SymbolId,
    case_sensitive: bool,
) -> bool {
    match build_dotted_column_name(graph, qualifier, name) {
        Some(dotted) => scope_contains_str_name(graph, scope, dotted.as_str(), case_sensitive),
        None => false,
    }
}

fn dedup_symbol_list(graph: &PlanGraph, names: &[SymbolId], case_sensitive: bool) -> Vec<SymbolId> {
    let mut out = Vec::new();
    for &n in names {
        if !contains_symbol(graph, out.as_slice(), n, case_sensitive) {
            out.push(n);
        }
    }
    out
}

fn scoped_columns_same_origin(
    graph: &PlanGraph,
    a: &ScopedColumn,
    b: &ScopedColumn,
    case_sensitive: bool,
) -> bool {
    if a.qualifier.len() != b.qualifier.len() {
        return false;
    }
    if !a.qualifier.is_empty()
        && !qualifier_matches_suffix(
            graph,
            a.qualifier.as_slice(),
            b.qualifier.as_slice(),
            case_sensitive,
        )
    {
        return false;
    }
    if a.plan_ids.len() != b.plan_ids.len() {
        return false;
    }
    let mut i = 0usize;
    while i < a.plan_ids.len() {
        if a.plan_ids[i] != b.plan_ids[i] {
            return false;
        }
        i += 1;
    }
    true
}

fn find_first_visible_using_key_index(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
) -> Option<usize> {
    let mut i = 0usize;
    while i < scope.columns.len() {
        let col = &scope.columns[i];
        if !col.is_hidden() && graph.symbols().matches(col.name, name, case_sensitive) {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn has_conflicting_using_key_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    first_idx: usize,
    case_sensitive: bool,
) -> bool {
    let first_col = &scope.columns[first_idx];
    let mut i = first_idx + 1;
    while i < scope.columns.len() {
        let col = &scope.columns[i];
        if !col.is_hidden()
            && graph.symbols().matches(col.name, name, case_sensitive)
            && !scoped_columns_same_origin(graph, first_col, col, case_sensitive)
        {
            return true;
        }
        i += 1;
    }
    false
}

fn find_using_key_index_in_scope(
    graph: &PlanGraph,
    scope: &ScopeInfo,
    name: SymbolId,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<usize> {
    let Some(first_idx) = find_first_visible_using_key_index(graph, scope, name, case_sensitive)
    else {
        return Err(PlanError::UnresolvedColumn { origin });
    };
    if has_conflicting_using_key_in_scope(graph, scope, name, first_idx, case_sensitive) {
        return Err(PlanError::AmbiguousColumn { origin });
    }
    Ok(first_idx)
}

fn resolve_using_key_indices(
    graph: &PlanGraph,
    using_names: &[SymbolId],
    left_scope: &ScopeInfo,
    right_scope: &ScopeInfo,
    case_sensitive: bool,
    origin: Origin,
) -> PlanResult<(Vec<usize>, Vec<usize>)> {
    let mut left_indices = Vec::with_capacity(using_names.len());
    let mut right_indices = Vec::with_capacity(using_names.len());
    for &name in using_names {
        let l_idx = find_using_key_index_in_scope(graph, left_scope, name, case_sensitive, origin)?;
        let r_idx =
            find_using_key_index_in_scope(graph, right_scope, name, case_sensitive, origin)?;
        left_indices.push(l_idx);
        right_indices.push(r_idx);
    }
    Ok((left_indices, right_indices))
}

fn build_using_equi_keys(
    graph: &mut PlanGraph,
    left_key_indices: &[usize],
    right_key_indices: &[usize],
    left_scope: &ScopeInfo,
    right_scope: &ScopeInfo,
    origin: Origin,
) -> PlanResult<Vec<JoinKeyPair>> {
    let mut equi_keys = Vec::with_capacity(left_key_indices.len());
    let mut i = 0usize;
    while i < left_key_indices.len() {
        let l_idx = left_key_indices[i];
        let r_idx = right_key_indices[i];
        let l_expr =
            make_indexed_unresolved_col(graph, left_scope.columns[l_idx].name, l_idx, origin)?;
        let r_expr =
            make_indexed_unresolved_col(graph, right_scope.columns[r_idx].name, r_idx, origin)?;
        equi_keys.push(JoinKeyPair {
            left: l_expr,
            right: r_expr,
            null_safe: false,
        });
        i += 1;
    }
    Ok(equi_keys)
}

#[expect(clippy::too_many_arguments)]
fn build_single_using_merged_key(
    graph: &mut PlanGraph,
    kind: JoinKind,
    coalesce_sym: SymbolId,
    name: SymbolId,
    l_idx: usize,
    r_idx: usize,
    left_col: &ScopedColumn,
    right_col: &ScopedColumn,
    left_len: usize,
    origin: Origin,
) -> PlanResult<(SelectItem, ScopedColumn)> {
    match kind {
        JoinKind::RightOuter => {
            let expr =
                make_indexed_unresolved_col(graph, right_col.name, left_len + r_idx, origin)?;
            let mut col = ScopedColumn::plain(right_col.name);
            col.data_type = right_col.data_type;
            Ok((
                SelectItem::Expression {
                    expression: expr,
                    alias: Some(right_col.name),
                    metadata: None,
                },
                col,
            ))
        }
        JoinKind::FullOuter => {
            let l_expr = make_indexed_unresolved_col(graph, left_col.name, l_idx, origin)?;
            let r_expr =
                make_indexed_unresolved_col(graph, right_col.name, left_len + r_idx, origin)?;
            let coal = graph.build_system_call(
                coalesce_sym,
                vec![
                    CallArgument {
                        name: None,
                        expression: l_expr,
                    },
                    CallArgument {
                        name: None,
                        expression: r_expr,
                    },
                ],
                false,
                None,
                None,
                Vec::new(),
                origin,
            )?;
            let mut col = ScopedColumn::plain(name);
            col.data_type = left_col.data_type;
            Ok((
                SelectItem::Expression {
                    expression: coal,
                    alias: Some(name),
                    metadata: None,
                },
                col,
            ))
        }
        _ => {
            let expr = make_indexed_unresolved_col(graph, left_col.name, l_idx, origin)?;
            let mut col = ScopedColumn::plain(left_col.name);
            col.data_type = left_col.data_type;
            Ok((
                SelectItem::Expression {
                    expression: expr,
                    alias: Some(left_col.name),
                    metadata: None,
                },
                col,
            ))
        }
    }
}

#[expect(clippy::too_many_arguments)]
fn append_using_merged_key_items(
    graph: &mut PlanGraph,
    kind: JoinKind,
    coalesce_sym: SymbolId,
    using_names: &[SymbolId],
    left_key_indices: &[usize],
    right_key_indices: &[usize],
    left_scope: &ScopeInfo,
    right_scope: &ScopeInfo,
    left_len: usize,
    origin: Origin,
    proj_items: &mut Vec<SelectItem>,
    out_cols: &mut Vec<ScopedColumn>,
) -> PlanResult<()> {
    let mut i = 0usize;
    while i < using_names.len() {
        let l_idx = left_key_indices[i];
        let r_idx = right_key_indices[i];
        let (item, col) = build_single_using_merged_key(
            graph,
            kind,
            coalesce_sym,
            using_names[i],
            l_idx,
            r_idx,
            &left_scope.columns[l_idx],
            &right_scope.columns[r_idx],
            left_len,
            origin,
        )?;
        proj_items.push(item);
        out_cols.push(col);
        i += 1;
    }
    Ok(())
}

fn contains_usize(slice: &[usize], target: usize) -> bool {
    for &v in slice {
        if v == target {
            return true;
        }
    }
    false
}

#[expect(clippy::too_many_arguments)]
fn append_single_using_side_item(
    graph: &mut PlanGraph,
    col: &ScopedColumn,
    col_index: usize,
    index_offset: usize,
    using_names: &[SymbolId],
    key_indices: &[usize],
    case_sensitive: bool,
    origin: Origin,
    proj_items: &mut Vec<SelectItem>,
    out_cols: &mut Vec<ScopedColumn>,
) -> PlanResult<()> {
    let is_primary_key = contains_usize(key_indices, col_index);
    let is_duplicate_key = !is_primary_key
        && !col.is_hidden()
        && contains_symbol(graph, using_names, col.name, case_sensitive);
    if is_duplicate_key {
        return Ok(());
    }
    let expr = make_indexed_unresolved_col(graph, col.name, index_offset + col_index, origin)?;
    proj_items.push(SelectItem::Expression {
        expression: expr,
        alias: None,
        metadata: None,
    });
    let mut next_col = col.clone();
    if is_primary_key {
        next_col.hidden_using_key = true;
    }
    out_cols.push(next_col);
    Ok(())
}

#[expect(clippy::too_many_arguments)]
fn append_using_side_items(
    graph: &mut PlanGraph,
    side_cols: &[ScopedColumn],
    index_offset: usize,
    using_names: &[SymbolId],
    key_indices: &[usize],
    case_sensitive: bool,
    origin: Origin,
    proj_items: &mut Vec<SelectItem>,
    out_cols: &mut Vec<ScopedColumn>,
) -> PlanResult<()> {
    for (i, col) in side_cols.iter().enumerate() {
        append_single_using_side_item(
            graph,
            col,
            i,
            index_offset,
            using_names,
            key_indices,
            case_sensitive,
            origin,
            proj_items,
            out_cols,
        )?;
    }
    Ok(())
}

fn has_any_grouping_set_expr(graph: &PlanGraph, grouping: &[ExpressionId]) -> bool {
    for &id in grouping {
        if let Some(expr) = graph.expression(id)
            && matches!(expr.kind, ExpressionKind::GroupingSet(_))
        {
            return true;
        }
    }
    false
}

fn build_grouping_scoped_column(
    graph: &PlanGraph,
    expr_id: ExpressionId,
    out_name: SymbolId,
    input_scope: &ScopeInfo,
    preserve_plan_ids: bool,
) -> ScopedColumn {
    if let Some(mut col) = extract_passthrough_scoped_column(graph, expr_id, input_scope) {
        col.hidden_metadata = false;
        col.hidden_using_key = false;
        if !preserve_plan_ids {
            col.plan_ids = Vec::new();
        }
        col
    } else {
        ScopedColumn::plain(out_name)
    }
}

fn build_aggregate_output_scope(
    graph: &PlanGraph,
    flat_grouping: &[ExpressionId],
    grouping_names: &[SymbolId],
    agg_names: &[SymbolId],
    input_scope: &ScopeInfo,
    preserve_plan_ids: bool,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(grouping_names.len() + agg_names.len());
    let mut i = 0usize;
    while i < grouping_names.len() {
        let col = if i < flat_grouping.len() {
            build_grouping_scoped_column(
                graph,
                flat_grouping[i],
                grouping_names[i],
                input_scope,
                preserve_plan_ids,
            )
        } else {
            ScopedColumn::plain(grouping_names[i])
        };
        columns.push(col);
        i += 1;
    }
    for &name in agg_names {
        columns.push(ScopedColumn::plain(name));
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

#[expect(clippy::too_many_arguments)]
fn resolve_mixed_aggregate_output_column(
    graph: &PlanGraph,
    index: usize,
    with_grouping_expressions: bool,
    flat_grouping: &[ExpressionId],
    grouping_aliases: &[Option<SymbolId>],
    proj_items: &[SelectItem],
    out_name: SymbolId,
    input_scope: &ScopeInfo,
    preserve_plan_ids: bool,
) -> ScopedColumn {
    if with_grouping_expressions && index < flat_grouping.len() {
        let has_alias = index < grouping_aliases.len() && grouping_aliases[index].is_some();
        if has_alias {
            return ScopedColumn::plain(out_name);
        }
        return build_grouping_scoped_column(
            graph,
            flat_grouping[index],
            out_name,
            input_scope,
            preserve_plan_ids,
        );
    }
    if index >= proj_items.len() {
        return ScopedColumn::plain(out_name);
    }
    let SelectItem::Expression {
        expression,
        alias: None,
        ..
    } = &proj_items[index]
    else {
        return ScopedColumn::plain(out_name);
    };
    let Some(e) = graph.expression(*expression) else {
        return ScopedColumn::plain(out_name);
    };
    if let ExpressionKind::Column(ColumnReference::Unresolved(u)) = &e.kind
        && let Some(g_idx) = u.resolved_index
        && g_idx < flat_grouping.len()
    {
        return build_grouping_scoped_column(
            graph,
            flat_grouping[g_idx],
            out_name,
            input_scope,
            preserve_plan_ids,
        );
    }
    ScopedColumn::plain(out_name)
}

fn build_mixed_aggregate_output_scope(
    graph: &PlanGraph,
    with_grouping_expressions: bool,
    flat_grouping: &[ExpressionId],
    grouping_aliases: &[Option<SymbolId>],
    proj_items: &[SelectItem],
    output_names: &[SymbolId],
    input_scope: &ScopeInfo,
    preserve_plan_ids: bool,
) -> ScopeInfo {
    let mut columns = Vec::with_capacity(output_names.len());
    let mut i = 0usize;
    while i < output_names.len() {
        columns.push(resolve_mixed_aggregate_output_column(
            graph,
            i,
            with_grouping_expressions,
            flat_grouping,
            grouping_aliases,
            proj_items,
            output_names[i],
            input_scope,
            preserve_plan_ids,
        ));
        i += 1;
    }
    ScopeInfo {
        columns,
        transparent_parent: None,
    }
}

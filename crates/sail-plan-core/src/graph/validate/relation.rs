// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::deferred::Deferred;
use crate::graph::expression::{SelectItem, WildcardOptions, WildcardReplaceColumn, WindowSpec};
use crate::graph::id::{DataTypeId, ExpressionId, RelationId, SymbolId};
use crate::graph::relation::{
    Aggregate, JoinCriteriaSyntax, PivotValueSyntax, PushedFilter, Relation, RelationKind,
    ResolvedPivotData, ResolvedPivotValue, SampleFraction, SnapshotSelector, SourceOption,
    SourceSyntax, SurfaceRelationOp, TableSampleMethod, UnpivotValueSyntax, ValueReplacement,
    WindowItem,
};
use crate::graph::value::TypedValue;

impl PlanGraph {
    pub(crate) fn are_all_relations_valid(&self) -> bool {
        for (i, relation) in self.relations.iter().enumerate() {
            if !self.are_relation_edges_valid(relation, i) {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_relation_edges_valid(
        &self,
        relation: &Relation,
        max_relation_rank: usize,
    ) -> bool {
        if let Deferred::Ready(schema) = &relation.schema
            && !self.is_valid_relation_schema(schema)
        {
            return false;
        }
        let mut inputs = Vec::new();
        relation.kind.push_inputs(&mut inputs);
        if !Self::are_relations_below(inputs.as_slice(), max_relation_rank) {
            return false;
        }
        let mut root_expressions = Vec::new();
        relation.kind.push_root_expressions(&mut root_expressions);
        if !self.are_expression_ids_in_bounds(root_expressions.as_slice()) {
            return false;
        }
        match &relation.kind {
            RelationKind::Scan(scan) => {
                let source_id = match &scan.source {
                    Deferred::Ready(source_id) => {
                        if self.resources.source(*source_id).is_none() {
                            return false;
                        }
                        Some(*source_id)
                    }
                    Deferred::Pending(syntax) => {
                        if !self.is_valid_source_syntax(syntax) {
                            return false;
                        }
                        None
                    }
                };
                let snapshot_valid = match &scan.snapshot {
                    Deferred::Ready(Some(snapshot_id)) => match source_id {
                        Some(source_id) => {
                            self.resources.snapshot(source_id, *snapshot_id).is_some()
                        }
                        None => false,
                    },
                    Deferred::Ready(None) => true,
                    Deferred::Pending(SnapshotSelector::BranchOrTag(symbol)) => {
                        self.symbols.contains(*symbol)
                    }
                    Deferred::Pending(SnapshotSelector::VersionExpression(id))
                    | Deferred::Pending(SnapshotSelector::TimestampExpression(id)) => {
                        (id.0 as usize) < self.expressions.len()
                    }
                    Deferred::Pending(_) => true,
                };
                let read_valid = match &scan.read {
                    Deferred::Ready(read) => {
                        self.are_pushed_filters_in_bounds(read.pushed_filters.as_slice())
                    }
                    Deferred::Pending(_) => true,
                };
                snapshot_valid && read_valid
            }
            RelationKind::Project(project) => self.are_select_items_valid(project.items.as_slice()),
            RelationKind::Join(join) => match &join.condition {
                Deferred::Pending(JoinCriteriaSyntax::Using(names)) => {
                    self.are_symbols_valid(names.as_slice())
                }
                _ => true,
            },
            RelationKind::Window(window) => self.are_window_items_valid(window.items.as_slice()),
            RelationKind::LocalRelation(local) => self.symbols.contains(local.binding_id),
            RelationKind::Generate(generate) => {
                let qualifier_valid = match generate.qualifier {
                    Some(symbol) => self.symbols.contains(symbol),
                    None => true,
                };
                qualifier_valid && self.are_symbols_valid(generate.column_names.as_slice())
            }
            RelationKind::MonotonicId(node) => self.symbols.contains(node.column_name),
            RelationKind::SparkPartitionId(node) => self.symbols.contains(node.column_name),
            RelationKind::SeededRandom(node) => {
                let mut i = 0usize;
                while i < node.columns.len() {
                    if !self.symbols.contains(node.columns[i].name) {
                        return false;
                    }
                    i += 1;
                }
                true
            }
            RelationKind::SchemaPivot(node) => {
                self.are_symbols_valid(node.names.as_slice())
                    && self.are_symbols_valid(node.values.as_slice())
            }
            RelationKind::Extension(extension) => self.symbols.contains(extension.kind),
            RelationKind::SharedCteRef(cte) => self.symbols.contains(cte.name),
            RelationKind::SubqueryAlias(alias) => {
                self.symbols.contains(alias.alias)
                    && self.are_symbols_valid(alias.qualifier.as_slice())
                    && self.are_symbols_valid(alias.columns.as_slice())
            }
            RelationKind::WithCtes(with_ctes) => {
                self.are_cte_names_valid(with_ctes.ctes.as_slice())
            }
            RelationKind::WithParameters(parameters) => {
                self.are_named_parameter_names_valid(parameters.named.as_slice())
            }
            RelationKind::NamedWindows(windows) => {
                self.are_named_windows_valid(windows.windows.as_slice())
            }
            RelationKind::Hint(hint) => self.symbols.contains(hint.name),
            RelationKind::SurfaceOp(op) => self.is_valid_surface_op(op),
            RelationKind::Aggregate(aggregate) => {
                self.are_optional_symbols_valid(aggregate.aggregate_aliases.as_slice())
                    && self.is_valid_aggregate_slot_mapping(aggregate)
            }
            RelationKind::PartitionedTopK(top_k) => match top_k.emit_rank_column {
                Some(name) => self.symbols.contains(name),
                None => true,
            },
            RelationKind::Filter(_)
            | RelationKind::Sort(_)
            | RelationKind::Limit(_)
            | RelationKind::LocalLimit(_)
            | RelationKind::Distinct(_)
            | RelationKind::SetOperation(_)
            | RelationKind::Values(_)
            | RelationKind::Range(_)
            | RelationKind::Empty(_)
            | RelationKind::LateralJoin(_)
            | RelationKind::Repartition(_)
            | RelationKind::Buffer(_)
            | RelationKind::Cooperative(_)
            | RelationKind::OutputRequirement(_)
            | RelationKind::Sample(_)
            | RelationKind::Tail(_)
            | RelationKind::ExchangeWrite(_)
            | RelationKind::ExchangeRead(_)
            | RelationKind::FragmentInput(_)
            | RelationKind::WithRelations(_)
            | RelationKind::PlanIdScope(_) => true,
        }
    }

    fn is_valid_aggregate_slot_mapping(&self, aggregate: &Aggregate) -> bool {
        let Some(mapping) = &aggregate.slot_mapping else {
            return true;
        };
        if mapping.grouping_function_argument_slots.len() != aggregate.aggregates.len() {
            return false;
        }
        let num_groups = mapping.flat_group_expressions.len();
        are_grouping_masks_valid(mapping.grouping_set_masks.as_slice(), num_groups)
            && are_grouping_function_slots_valid(
                mapping.grouping_function_argument_slots.as_slice(),
                num_groups,
            )
    }

    fn are_relations_below(relations: &[RelationId], max_relation_rank: usize) -> bool {
        for &id in relations {
            if (id.0 as usize) >= max_relation_rank {
                return false;
            }
        }
        true
    }

    fn are_window_items_valid(&self, items: &[WindowItem]) -> bool {
        for item in items {
            if !self.symbols.contains(item.alias) {
                return false;
            }
        }
        true
    }

    fn are_cte_names_valid(&self, ctes: &[(SymbolId, RelationId)]) -> bool {
        for &(name, _) in ctes {
            if !self.symbols.contains(name) {
                return false;
            }
        }
        true
    }

    fn are_named_parameter_names_valid(&self, named: &[(SymbolId, ExpressionId)]) -> bool {
        for &(name, _) in named {
            if !self.symbols.contains(name) {
                return false;
            }
        }
        true
    }

    fn are_named_windows_valid(&self, windows: &[(SymbolId, WindowSpec)]) -> bool {
        for (name, spec) in windows {
            if !self.symbols.contains(*name)
                || !self.is_valid_window_spec(spec, self.expressions.len())
            {
                return false;
            }
        }
        true
    }

    pub(crate) fn are_symbol_pairs_valid(&self, pairs: &[(SymbolId, SymbolId)]) -> bool {
        for &(left, right) in pairs {
            if !self.symbols.contains(left) || !self.symbols.contains(right) {
                return false;
            }
        }
        true
    }

    fn are_replacements_valid(&self, replacements: &[ValueReplacement]) -> bool {
        for replacement in replacements {
            if !self.is_valid_typed_value(&replacement.old_value)
                || !self.is_valid_typed_value(&replacement.new_value)
            {
                return false;
            }
        }
        true
    }

    fn are_pivot_values_valid(&self, values: &[PivotValueSyntax]) -> bool {
        for value in values {
            if let Some(alias) = value.alias
                && !self.symbols.contains(alias)
            {
                return false;
            }
        }
        true
    }

    fn are_typed_values_valid(&self, values: &[TypedValue]) -> bool {
        for typed_value in values {
            if !self.is_valid_typed_value(typed_value) {
                return false;
            }
        }
        true
    }

    fn is_valid_resolved_pivot_values(&self, values: &[ResolvedPivotValue]) -> bool {
        for value in values {
            if !self.symbols.contains(value.alias)
                || !self.are_typed_values_valid(value.values.as_slice())
            {
                return false;
            }
        }
        true
    }

    fn are_data_type_ids_valid(&self, types: &[DataTypeId]) -> bool {
        for &data_type in types {
            if (data_type.0 as usize) >= self.data_types.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_resolved_pivot_data(&self, data: &ResolvedPivotData) -> bool {
        self.are_data_type_ids_valid(data.pivot_col_types.as_slice())
            && self.are_symbols_valid(data.aggregate_names.as_slice())
            && self.is_valid_resolved_pivot_values(data.values.as_slice())
    }

    fn are_unpivot_values_valid(&self, values: &[UnpivotValueSyntax]) -> bool {
        for value in values {
            if let Some(alias) = value.alias
                && !self.symbols.contains(alias)
            {
                return false;
            }
        }
        true
    }

    fn are_sample_fractions_valid(&self, fractions: &[SampleFraction]) -> bool {
        for fraction in fractions {
            if !self.is_valid_typed_value(&fraction.stratum) {
                return false;
            }
        }
        true
    }

    fn are_wildcard_replaces_valid(&self, replaces: &[WildcardReplaceColumn]) -> bool {
        for replace in replaces {
            if !self.symbols.contains(replace.column_name)
                || (replace.expression.0 as usize) >= self.expressions.len()
            {
                return false;
            }
        }
        true
    }

    fn is_valid_surface_op(&self, op: &SurfaceRelationOp) -> bool {
        match op {
            SurfaceRelationOp::ToDf { column_names, .. }
            | SurfaceRelationOp::FillNa {
                columns: column_names,
                ..
            }
            | SurfaceRelationOp::DropNa {
                columns: column_names,
                ..
            }
            | SurfaceRelationOp::Deduplicate { column_names, .. } => {
                self.are_symbols_valid(column_names.as_slice())
            }
            SurfaceRelationOp::StatSummary {
                statistics,
                resolved,
                ..
            } => {
                let resolved_ok = match resolved {
                    Deferred::Pending(_) => true,
                    Deferred::Ready(columns) => {
                        let mut ok = true;
                        let mut i = 0usize;
                        while i < columns.len() {
                            if !self.symbols.contains(columns[i].0)
                                || self.data_type(columns[i].1).is_none()
                            {
                                ok = false;
                                break;
                            }
                            i += 1;
                        }
                        ok
                    }
                };
                self.are_symbols_valid(statistics.as_slice()) && resolved_ok
            }
            SurfaceRelationOp::StatDescribe {
                columns, resolved, ..
            } => {
                let resolved_ok = match resolved {
                    Deferred::Pending(_) => true,
                    Deferred::Ready(resolved_columns) => {
                        let mut ok = true;
                        let mut i = 0usize;
                        while i < resolved_columns.len() {
                            if !self.symbols.contains(resolved_columns[i].0)
                                || self.data_type(resolved_columns[i].1).is_none()
                            {
                                ok = false;
                                break;
                            }
                            i += 1;
                        }
                        ok
                    }
                };
                self.are_symbols_valid(columns.as_slice()) && resolved_ok
            }
            SurfaceRelationOp::WithColumnsRenamed { renames, .. } => {
                self.are_symbol_pairs_valid(renames.as_slice())
            }
            SurfaceRelationOp::Drop { column_names, .. } => {
                self.are_symbols_valid(column_names.as_slice())
            }
            SurfaceRelationOp::ToSchema { target_schema, .. } => {
                self.is_valid_schema(target_schema)
            }
            SurfaceRelationOp::Replace {
                columns,
                replacements,
                ..
            } => {
                self.are_symbols_valid(columns.as_slice())
                    && self.are_replacements_valid(replacements.as_slice())
            }
            SurfaceRelationOp::Pivot(pivot) => {
                if !self.are_pivot_values_valid(pivot.values.as_slice()) {
                    return false;
                }
                match &pivot.resolved {
                    Deferred::Pending(_) => true,
                    Deferred::Ready(data) => self.is_valid_resolved_pivot_data(data),
                }
            }
            SurfaceRelationOp::Unpivot(unpivot) => {
                let values_valid = match &unpivot.values {
                    Some(values) => self.are_unpivot_values_valid(values.as_slice()),
                    None => true,
                };
                self.symbols.contains(unpivot.variable_column_name)
                    && self.are_symbols_valid(unpivot.value_column_names.as_slice())
                    && values_valid
            }
            SurfaceRelationOp::StatCrosstab {
                left_column,
                right_column,
                resolved,
                ..
            } => {
                let resolved_ok = match resolved {
                    Deferred::Pending(_) => true,
                    Deferred::Ready(values) => self.are_symbols_valid(values.as_slice()),
                };
                self.symbols.contains(*left_column)
                    && self.symbols.contains(*right_column)
                    && resolved_ok
            }
            SurfaceRelationOp::StatCov {
                left_column,
                right_column,
                ..
            } => self.symbols.contains(*left_column) && self.symbols.contains(*right_column),
            SurfaceRelationOp::StatCorr {
                left_column,
                right_column,
                method,
                ..
            } => {
                self.symbols.contains(*left_column)
                    && self.symbols.contains(*right_column)
                    && self.symbols.contains(*method)
            }
            SurfaceRelationOp::StatSampleBy { fractions, .. } => {
                self.are_sample_fractions_valid(fractions.as_slice())
            }
            SurfaceRelationOp::MissingInputBoundary { .. } => true,
            SurfaceRelationOp::LateralView {
                generator,
                table_alias,
                column_aliases,
                ..
            } => {
                let columns_valid = match column_aliases {
                    Some(columns) => self.are_symbols_valid(columns.as_slice()),
                    None => true,
                };
                (generator.0 as usize) < self.expressions.len()
                    && self.are_symbols_valid(table_alias.as_slice())
                    && columns_valid
            }
            SurfaceRelationOp::WithColumns { .. }
            | SurfaceRelationOp::TableSample {
                method: TableSampleMethod::Bucket { .. },
                ..
            }
            | SurfaceRelationOp::TableSample { .. } => true,
        }
    }

    fn are_pushed_filters_in_bounds(&self, filters: &[PushedFilter]) -> bool {
        for filter in filters {
            if (filter.expression.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_wildcard_options(&self, options: &WildcardOptions) -> bool {
        let ilike_valid = match options.ilike_pattern {
            Some(pattern) => self.symbols.contains(pattern),
            None => true,
        };
        let exclude_valid = match &options.exclude_columns {
            Some(columns) => self.are_symbols_valid(columns.as_slice()),
            None => true,
        };
        let except_valid = match &options.except_columns {
            Some(columns) => self.are_symbols_valid(columns.as_slice()),
            None => true,
        };
        let replace_valid = match &options.replace_columns {
            Some(replaces) => self.are_wildcard_replaces_valid(replaces.as_slice()),
            None => true,
        };
        let rename_valid = match &options.rename_columns {
            Some(renames) => self.are_symbol_pairs_valid(renames.as_slice()),
            None => true,
        };
        ilike_valid && exclude_valid && except_valid && replace_valid && rename_valid
    }

    fn is_valid_select_item(&self, item: &SelectItem) -> bool {
        match item {
            SelectItem::Expression {
                expression,
                alias,
                metadata,
            } => {
                let expression_valid = (expression.0 as usize) < self.expressions.len();
                let alias_valid = match alias {
                    Some(alias) => self.symbols.contains(*alias),
                    None => true,
                };
                let metadata_valid = match metadata {
                    Some(metadata) => self.is_valid_metadata(metadata),
                    None => true,
                };
                expression_valid && alias_valid && metadata_valid
            }
            SelectItem::Wildcard {
                qualifier, options, ..
            } => {
                self.are_symbols_valid(qualifier.as_slice())
                    && self.is_valid_wildcard_options(options)
            }
            SelectItem::Regex { pattern, .. } => self.symbols.contains(*pattern),
        }
    }

    fn are_select_items_valid(&self, items: &[SelectItem]) -> bool {
        for item in items {
            if !self.is_valid_select_item(item) {
                return false;
            }
        }
        true
    }

    fn are_expression_ids_in_bounds(&self, expressions: &[ExpressionId]) -> bool {
        for &expression_id in expressions {
            if (expression_id.0 as usize) >= self.expressions.len() {
                return false;
            }
        }
        true
    }

    fn is_valid_source_syntax(&self, syntax: &SourceSyntax) -> bool {
        match syntax {
            SourceSyntax::NamedTable { name, options } => {
                !name.is_empty()
                    && self.are_symbols_valid(name.as_slice())
                    && self.are_source_options_valid(options.as_slice())
            }
            SourceSyntax::DataSource {
                format,
                schema,
                paths,
                options,
                predicates,
                ..
            } => {
                let format_valid = match format {
                    Some(format) => self.symbols.contains(*format),
                    None => true,
                };
                let schema_valid = match schema {
                    Some(schema) => self.is_valid_schema(schema),
                    None => true,
                };
                format_valid
                    && schema_valid
                    && self.are_symbols_valid(paths.as_slice())
                    && self.are_source_options_valid(options.as_slice())
                    && self.are_expression_ids_in_bounds(predicates.as_slice())
            }
            SourceSyntax::TableFunction {
                name,
                arguments,
                options,
                ..
            } => {
                !name.is_empty()
                    && self.are_symbols_valid(name.as_slice())
                    && self.are_call_arguments_valid(arguments.as_slice(), self.expressions.len())
                    && self.are_source_options_valid(options.as_slice())
            }
            SourceSyntax::DynamicTable {
                name_expression,
                options,
            } => {
                (name_expression.0 as usize) < self.expressions.len()
                    && self.are_source_options_valid(options.as_slice())
            }
        }
    }

    fn are_source_options_valid(&self, options: &[SourceOption]) -> bool {
        for option in options {
            if !self.symbols.contains(option.key) || !self.symbols.contains(option.value) {
                return false;
            }
        }
        true
    }
}

fn are_grouping_masks_valid(masks: &[Vec<bool>], num_groups: usize) -> bool {
    let mut i = 0usize;
    while i < masks.len() {
        if masks[i].len() != num_groups {
            return false;
        }
        i += 1;
    }
    true
}

fn are_slot_indices_in_bounds(slots: &[u32], num_groups: usize) -> bool {
    let mut i = 0usize;
    while i < slots.len() {
        if (slots[i] as usize) >= num_groups {
            return false;
        }
        i += 1;
    }
    true
}

fn are_grouping_function_slots_valid(
    function_slots: &[Option<Vec<u32>>],
    num_groups: usize,
) -> bool {
    let mut i = 0usize;
    while i < function_slots.len() {
        if let Some(slots) = &function_slots[i]
            && !are_slot_indices_in_bounds(slots.as_slice(), num_groups)
        {
            return false;
        }
        i += 1;
    }
    true
}

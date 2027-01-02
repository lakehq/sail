// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::{
    CommandOption, ObjectName, are_options_valid, is_name_valid, is_optional_name_valid,
    is_optional_symbol_valid, is_relation_valid, is_symbol_valid, map_relation,
};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

/// View column name and optional comment for `CreateView` and `CreateTemporaryView`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ViewColumnDefinition {
    pub name: SymbolId,
    pub comment: Option<SymbolId>,
}

/// `ALTER VIEW` operation variants.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AlterViewOperation {
    RenameView { name: ObjectName },
    Unknown,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListViews {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateView {
    pub view: ObjectName,
    pub definition_sql: SymbolId,
    pub input: RelationId,
    pub columns: Option<Vec<ViewColumnDefinition>>,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<SymbolId>,
    pub properties: Vec<CommandOption>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DropView {
    pub view: ObjectName,
    pub if_exists: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AlterView {
    pub view: ObjectName,
    pub if_exists: bool,
    pub operation: AlterViewOperation,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateTemporaryView {
    pub view: SymbolId,
    pub is_global: bool,
    pub input: RelationId,
    pub columns: Option<Vec<ViewColumnDefinition>>,
    pub if_not_exists: bool,
    pub replace: bool,
    pub comment: Option<SymbolId>,
    pub properties: Vec<CommandOption>,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DropTemporaryView {
    pub view: SymbolId,
    pub is_global: bool,
    pub if_exists: bool,
}

fn are_view_columns_valid(graph: &PlanGraph, cols: &Option<Vec<ViewColumnDefinition>>) -> bool {
    let Some(cols) = cols else {
        return true;
    };
    let mut valid = true;
    let mut i = 0usize;
    while i < cols.len() && valid {
        valid = is_symbol_valid(graph, cols[i].name)
            && is_optional_symbol_valid(graph, cols[i].comment);
        i += 1;
    }
    valid
}

impl ListViews {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl CreateView {
    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            view: self.view.clone(),
            definition_sql: self.definition_sql,
            input: map_relation(relation_map, self.input, origin)?,
            columns: self.columns.clone(),
            if_not_exists: self.if_not_exists,
            replace: self.replace,
            comment: self.comment,
            properties: self.properties.clone(),
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.view)
            && is_symbol_valid(graph, self.definition_sql)
            && is_relation_valid(graph, self.input)
            && are_view_columns_valid(graph, &self.columns)
            && is_optional_symbol_valid(graph, self.comment)
            && are_options_valid(graph, self.properties.as_slice())
    }
}

impl DropView {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.view)
    }
}

impl AlterView {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        if !is_name_valid(graph, &self.view) {
            return false;
        }
        match &self.operation {
            AlterViewOperation::RenameView { name } => is_name_valid(graph, name),
            AlterViewOperation::Unknown => true,
        }
    }
}

impl CreateTemporaryView {
    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            view: self.view,
            is_global: self.is_global,
            input: map_relation(relation_map, self.input, origin)?,
            columns: self.columns.clone(),
            if_not_exists: self.if_not_exists,
            replace: self.replace,
            comment: self.comment,
            properties: self.properties.clone(),
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_symbol_valid(graph, self.view)
            && is_relation_valid(graph, self.input)
            && are_view_columns_valid(graph, &self.columns)
            && is_optional_symbol_valid(graph, self.comment)
            && are_options_valid(graph, self.properties.as_slice())
    }
}

impl DropTemporaryView {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_symbol_valid(graph, self.view)
    }
}

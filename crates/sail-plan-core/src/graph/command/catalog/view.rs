// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::{
    CommandOption, ObjectName, map_rel, name_ok, opt_name_ok, opt_sym_ok, options_ok, rel_ok,
    sym_ok,
};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

/// View column name and optional comment for `CreateView` and `CreateTemporaryView`.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ViewColumnDef {
    pub name: SymbolId,
    pub comment: Option<SymbolId>,
}

/// `ALTER VIEW` operation variants.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AlterViewOp {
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
    pub columns: Option<Vec<ViewColumnDef>>,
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
    pub operation: AlterViewOp,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateTemporaryView {
    pub view: SymbolId,
    pub is_global: bool,
    pub input: RelationId,
    pub columns: Option<Vec<ViewColumnDef>>,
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

fn view_cols_ok(graph: &PlanGraph, cols: &Option<Vec<ViewColumnDef>>) -> bool {
    let Some(cols) = cols else {
        return true;
    };
    let mut valid = true;
    let mut i = 0usize;
    while i < cols.len() && valid {
        valid = sym_ok(graph, cols[i].name) && opt_sym_ok(graph, cols[i].comment);
        i += 1;
    }
    valid
}

impl ListViews {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_name_ok(graph, &self.database) && opt_sym_ok(graph, self.pattern)
    }
}

impl CreateView {
    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            view: self.view.clone(),
            definition_sql: self.definition_sql,
            input: map_rel(relation_map, self.input, origin)?,
            columns: self.columns.clone(),
            if_not_exists: self.if_not_exists,
            replace: self.replace,
            comment: self.comment,
            properties: self.properties.clone(),
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.view)
            && sym_ok(graph, self.definition_sql)
            && rel_ok(graph, self.input)
            && view_cols_ok(graph, &self.columns)
            && opt_sym_ok(graph, self.comment)
            && options_ok(graph, self.properties.as_slice())
    }
}

impl DropView {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.view)
    }
}

impl AlterView {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        if !name_ok(graph, &self.view) {
            return false;
        }
        match &self.operation {
            AlterViewOp::RenameView { name } => name_ok(graph, name),
            AlterViewOp::Unknown => true,
        }
    }
}

impl CreateTemporaryView {
    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        Ok(Self {
            view: self.view,
            is_global: self.is_global,
            input: map_rel(relation_map, self.input, origin)?,
            columns: self.columns.clone(),
            if_not_exists: self.if_not_exists,
            replace: self.replace,
            comment: self.comment,
            properties: self.properties.clone(),
        })
    }

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        sym_ok(graph, self.view)
            && rel_ok(graph, self.input)
            && view_cols_ok(graph, &self.columns)
            && opt_sym_ok(graph, self.comment)
            && options_ok(graph, self.properties.as_slice())
    }
}

impl DropTemporaryView {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        sym_ok(graph, self.view)
    }
}

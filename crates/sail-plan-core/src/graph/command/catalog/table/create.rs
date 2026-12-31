// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::catalog::table::definition::TableDefinition;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::write::WriteInput;
use crate::graph::command::{ObjectName, is_name_valid};
use crate::graph::id::RelationId;
use crate::graph::origin::Origin;

/// Creation policy for table lifecycle commands (`CreateTable`, `CloneTable`).
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CreateTableMode {
    Create,
    CreateIfNotExists,
    Replace,
    CreateOrReplace,
}

impl CreateTableMode {
    pub const fn is_replace(&self) -> bool {
        matches!(
            self,
            CreateTableMode::Replace | CreateTableMode::CreateOrReplace
        )
    }
}

/// Source table identity for `CREATE TABLE ... LIKE`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct TableLike {
    pub source: ObjectName,
}

/// Initial contents specification for `CreateTable`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TableContents {
    Empty,
    Like(TableLike),
    Query(WriteInput),
}

/// Consolidated table creation and replacement command covering `CREATE TABLE`,
/// `CREATE TABLE LIKE`, `CREATE/REPLACE TABLE AS SELECT`, and DataFrame `writeTo` table creation.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateTable {
    pub name: ObjectName,
    pub definition: TableDefinition,
    pub mode: CreateTableMode,
    pub contents: TableContents,
    /// When `true`, the caller expects an empty result schema (for example DataFrame `writeTo` or
    /// `saveAsTable`) rather than a catalog status or provider count row.
    pub empty_result: bool,
    /// When `true`, a two-part `<format>.<path>` name that resolves to a registered data source
    /// format rewrites to a path-targeted `WriteCommand::Insert`.
    pub allow_format_path_write: bool,
}

impl CreateTable {
    pub fn declared_effects(&self) -> Option<CommandEffects> {
        if self.allow_format_path_write {
            return None;
        }
        match &self.contents {
            TableContents::Query(_) => Some(CommandEffects::catalog_and_data()),
            TableContents::Empty | TableContents::Like(_) => Some(CommandEffects::catalog_only()),
        }
    }

    pub(crate) fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        if let TableContents::Query(input) = &self.contents {
            out.push(input.relation);
        }
    }

    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        let contents = match &self.contents {
            TableContents::Empty => TableContents::Empty,
            TableContents::Like(like) => TableContents::Like(like.clone()),
            TableContents::Query(input) => {
                TableContents::Query(input.remap_relations(relation_map, origin)?)
            }
        };
        Ok(Self {
            name: self.name.clone(),
            definition: self.definition.clone(),
            mode: self.mode,
            contents,
            empty_result: self.empty_result,
            allow_format_path_write: self.allow_format_path_write,
        })
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        let contents_ok = match &self.contents {
            TableContents::Empty => true,
            TableContents::Like(like) => is_name_valid(graph, &like.source),
            TableContents::Query(input) => input.is_valid(graph),
        };
        is_name_valid(graph, &self.name) && self.definition.is_valid(graph) && contents_ok
    }
}

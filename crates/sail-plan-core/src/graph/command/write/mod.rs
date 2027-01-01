// SPDX-License-Identifier: Apache-2.0

mod assignment;
mod delete;
mod input;
mod insert;
mod load;
mod merge;
mod ops;
mod partition;
mod target;
mod truncate;
mod update;

pub use crate::graph::command::write::assignment::Assignment;
pub use crate::graph::command::write::delete::Delete;
pub use crate::graph::command::write::input::{ColumnMapping, WriteInput, WriteOptions};
pub use crate::graph::command::write::insert::{
    Insert, InsertMode, ReplaceOn, ReplaceUsing, ReplaceWhere, WriteExistencePolicy, WriteSaveMode,
};
pub use crate::graph::command::write::load::Load;
pub use crate::graph::command::write::merge::{
    Merge, MergeActionKind, MergeClause, MergeClauseKind,
};
pub use crate::graph::command::write::partition::{PartitionItem, PartitionSpec};
pub(crate) use crate::graph::command::write::partition::{
    apply_partition_scoped_expressions, are_partition_items_valid, map_partition_items,
    push_partition_scoped_expressions,
};
pub use crate::graph::command::write::target::{
    PathTarget, SinkTarget, TargetRelation, WriteTarget,
};
pub use crate::graph::command::write::truncate::Truncate;
pub use crate::graph::command::write::update::Update;

/// Consolidated family of commands modifying stored data.
#[expect(
    clippy::large_enum_variant,
    reason = "direct payload ownership avoids unnecessary heap indirection in no_std graphs"
)]
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum WriteCommand {
    Insert(Insert),
    Delete(Delete),
    Update(Update),
    Merge(Merge),
    Truncate(Truncate),
    Load(Load),
}

// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::write::WriteOptions;
use crate::graph::command::{
    ObjectName, are_symbols_valid, is_name_valid, is_optional_symbol_valid, is_relation_valid,
    is_symbol_valid, map_relation,
};
use crate::graph::id::{RelationId, SymbolId};
use crate::graph::origin::Origin;

/// Output mode for a streaming query.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum OutputMode {
    Append,
    Complete,
    Update,
}

/// Sink destination for `StartStream`.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum StreamingSink {
    Default,
    Path(SymbolId),
    Table(ObjectName),
}

/// Start a streaming query writing into a sink.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct StartStream {
    pub input: RelationId,
    pub sink: StreamingSink,
    pub format: SymbolId,
    pub output_mode: Option<OutputMode>,
    pub query_name: Option<SymbolId>,
    pub options: WriteOptions,
    pub partitioning_columns: Vec<SymbolId>,
    pub clustering_columns: Vec<SymbolId>,
    pub has_foreach_writer: bool,
    pub has_foreach_batch: bool,
}

/// Commands managing streaming query lifecycle.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum StreamingCommand {
    Start(StartStream),
}

impl StreamingCommand {
    pub fn declared_effects(&self) -> CommandEffects {
        match self {
            StreamingCommand::Start(_) => CommandEffects::session_and_data(),
        }
    }

    pub fn push_input_relations(&self, out: &mut Vec<RelationId>) {
        match self {
            StreamingCommand::Start(cmd) => out.push(cmd.input),
        }
    }

    pub(crate) fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            StreamingCommand::Start(cmd) => Ok(StreamingCommand::Start(StartStream {
                input: map_relation(relation_map, cmd.input, origin)?,
                sink: cmd.sink.clone(),
                format: cmd.format,
                output_mode: cmd.output_mode,
                query_name: cmd.query_name,
                options: cmd.options.clone(),
                partitioning_columns: cmd.partitioning_columns.clone(),
                clustering_columns: cmd.clustering_columns.clone(),
                has_foreach_writer: cmd.has_foreach_writer,
                has_foreach_batch: cmd.has_foreach_batch,
            })),
        }
    }

    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            StreamingCommand::Start(cmd) => {
                let sink_ok = match &cmd.sink {
                    StreamingSink::Default => true,
                    StreamingSink::Path(p) => is_symbol_valid(graph, *p),
                    StreamingSink::Table(t) => is_name_valid(graph, t),
                };
                is_relation_valid(graph, cmd.input)
                    && sink_ok
                    && is_symbol_valid(graph, cmd.format)
                    && is_optional_symbol_valid(graph, cmd.query_name)
                    && cmd.options.is_valid(graph)
                    && are_symbols_valid(graph, cmd.partitioning_columns.as_slice())
                    && are_symbols_valid(graph, cmd.clustering_columns.as_slice())
            }
        }
    }
}

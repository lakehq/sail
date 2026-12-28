// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::PlanResult;
use crate::graph::PlanGraph;
use crate::graph::command::effect::CommandEffects;
use crate::graph::command::write::input::WriteOptions;
use crate::graph::command::{ObjectName, map_rel, name_ok, opt_sym_ok, rel_ok, sym_ok, syms_ok};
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

    pub fn remap_relations(
        &self,
        relation_map: Option<&[Option<RelationId>]>,
        origin: Origin,
    ) -> PlanResult<Self> {
        match self {
            StreamingCommand::Start(cmd) => Ok(StreamingCommand::Start(StartStream {
                input: map_rel(relation_map, cmd.input, origin)?,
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

    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        match self {
            StreamingCommand::Start(cmd) => {
                let sink_ok = match &cmd.sink {
                    StreamingSink::Default => true,
                    StreamingSink::Path(p) => sym_ok(graph, *p),
                    StreamingSink::Table(t) => name_ok(graph, t),
                };
                rel_ok(graph, cmd.input)
                    && sink_ok
                    && sym_ok(graph, cmd.format)
                    && opt_sym_ok(graph, cmd.query_name)
                    && cmd.options.is_valid(graph)
                    && syms_ok(graph, cmd.partitioning_columns.as_slice())
                    && syms_ok(graph, cmd.clustering_columns.as_slice())
            }
        }
    }
}

// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CommandKind, OutputMode, StartStream, StreamingCommand, StreamingSink, WriteOptions,
};

use crate::error::PlanServiceResult;
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_streaming_command(
        &mut self,
        ws: &spec::WriteStream,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        let origin = self.origins.record("WriteStream", plan_id);
        let input = self.translate_query(&ws.input)?;
        let format = self.intern(&ws.format)?;
        let options = self.intern_command_options(&ws.options)?;
        let mut partitioning_columns = Vec::with_capacity(ws.partitioning_column_names.len());
        for c in &ws.partitioning_column_names {
            partitioning_columns.push(self.intern(c.as_ref())?);
        }
        let query_name = if ws.query_name.is_empty() {
            None
        } else {
            Some(self.intern(&ws.query_name)?)
        };
        let mut clustering_columns = Vec::with_capacity(ws.clustering_column_names.len());
        for c in &ws.clustering_column_names {
            clustering_columns.push(self.intern(c.as_ref())?);
        }
        let sink = match &ws.sink_destination {
            Some(spec::WriteStreamSinkDestination::Path { path }) => {
                StreamingSink::Path(self.intern(path)?)
            }
            Some(spec::WriteStreamSinkDestination::Table { table }) => {
                StreamingSink::Table(self.intern_name(table)?)
            }
            None => StreamingSink::Default,
        };
        let output_mode = ws.options.iter().rev().find_map(|(k, v)| {
            if k.eq_ignore_ascii_case("outputMode") {
                match v.to_ascii_lowercase().as_str() {
                    "append" => Some(OutputMode::Append),
                    "complete" => Some(OutputMode::Complete),
                    "update" => Some(OutputMode::Update),
                    _ => None,
                }
            } else {
                None
            }
        });
        self.set_root_site_command(
            CommandKind::Streaming(StreamingCommand::Start(StartStream {
                input,
                sink,
                format,
                output_mode,
                query_name,
                options: WriteOptions {
                    options,
                    provider: Some(format),
                    ..WriteOptions::default()
                },
                partitioning_columns,
                clustering_columns,
                has_foreach_writer: ws.foreach_writer.is_some(),
                has_foreach_batch: ws.foreach_batch.is_some(),
            })),
            origin,
        )
    }
}

// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CommandKind, DisplayCommand, Explain, HtmlString, PlanRoot, Relation, RelationId, RelationKind,
    ShowString, WithRelations,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::command::helpers::translate_explain_mode;
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    /// Exhaustively translates every `spec::CommandNode` variant into a portable `PlanGraph`
    /// command representation organized by semantic family.
    pub(crate) fn translate_command_exhaustive(
        &mut self,
        command: &spec::CommandPlan,
    ) -> PlanServiceResult<()> {
        let plan_id = command.plan_id;
        match &command.node {
            // --- Display, Explain, and Wrapper ---
            spec::CommandNode::ShowString(show) => {
                let origin = self.origins.record("ShowString", plan_id);
                let input = self.translate_query(&show.input)?;
                self.set_root_command(
                    CommandKind::Display(DisplayCommand::ShowString(ShowString {
                        input,
                        num_rows: show.num_rows as u32,
                        truncate: show.truncate as u32,
                        vertical: show.vertical,
                    })),
                    origin,
                )
            }
            spec::CommandNode::HtmlString(html) => {
                let origin = self.origins.record("HtmlString", plan_id);
                let input = self.translate_query(&html.input)?;
                self.set_root_command(
                    CommandKind::Display(DisplayCommand::HtmlString(HtmlString {
                        input,
                        num_rows: html.num_rows as u32,
                        truncate: html.truncate as u32,
                    })),
                    origin,
                )
            }
            spec::CommandNode::Explain { mode, input } => {
                let origin = self.origins.record("Explain", plan_id);
                let target = match input.as_ref() {
                    spec::Plan::Query(q) => PlanRoot::Relation(self.translate_query(q)?),
                    spec::Plan::Command(c) => {
                        self.translate_command_exhaustive(c)?;
                        self.graph.root()
                    }
                };
                self.set_root_command(
                    CommandKind::Explain(Explain {
                        mode: translate_explain_mode(mode),
                        target,
                    }),
                    origin,
                )
            }
            spec::CommandNode::WithRelations { root, references } => {
                self.translate_with_relations_command(root, references, plan_id)
            }

            // --- Write Commands ---
            spec::CommandNode::Delete { .. }
            | spec::CommandNode::Update { .. }
            | spec::CommandNode::MergeInto(_)
            | spec::CommandNode::Write(_)
            | spec::CommandNode::WriteTo(_)
            | spec::CommandNode::InsertInto { .. }
            | spec::CommandNode::InsertOverwriteDirectory { .. }
            | spec::CommandNode::TruncateTable { .. }
            | spec::CommandNode::LoadData { .. } => {
                self.translate_write_command(&command.node, plan_id)
            }

            // --- Session Commands ---
            spec::CommandNode::CurrentCatalog
            | spec::CommandNode::SetCurrentCatalog { .. }
            | spec::CommandNode::CurrentDatabase
            | spec::CommandNode::SetCurrentDatabase { .. }
            | spec::CommandNode::SetCurrentNamespace { .. }
            | spec::CommandNode::SetVariable { .. }
            | spec::CommandNode::ResetVariable { .. }
            | spec::CommandNode::RemoteCheckpoint { .. } => {
                self.translate_session_command(&command.node, plan_id)
            }

            // --- Catalog Commands ---
            spec::CommandNode::ListCatalogs { .. }
            | spec::CommandNode::CreateCatalog { .. }
            | spec::CommandNode::DescribeCatalog { .. }
            | spec::CommandNode::CommentOnCatalog { .. }
            | spec::CommandNode::ListDatabases { .. }
            | spec::CommandNode::GetDatabase { .. }
            | spec::CommandNode::DatabaseExists { .. }
            | spec::CommandNode::CreateDatabase { .. }
            | spec::CommandNode::AlterDatabase { .. }
            | spec::CommandNode::DropDatabase { .. }
            | spec::CommandNode::DescribeDatabase { .. }
            | spec::CommandNode::CommentOnDatabase { .. }
            | spec::CommandNode::ShowTables { .. }
            | spec::CommandNode::ShowTableExtended { .. }
            | spec::CommandNode::ListTables { .. }
            | spec::CommandNode::GetTable { .. }
            | spec::CommandNode::TableExists { .. }
            | spec::CommandNode::ListColumns { .. }
            | spec::CommandNode::ShowPartitions { .. }
            | spec::CommandNode::ShowTableProperties { .. }
            | spec::CommandNode::ShowCreateTable { .. }
            | spec::CommandNode::DescribeTable { .. }
            | spec::CommandNode::DescribeQuery { .. }
            | spec::CommandNode::CreateTable { .. }
            | spec::CommandNode::CreateTableAsSelect { .. }
            | spec::CommandNode::CreateTableLike { .. }
            | spec::CommandNode::CloneTable { .. }
            | spec::CommandNode::ConvertToDelta { .. }
            | spec::CommandNode::DropTable { .. }
            | spec::CommandNode::AlterTable { .. }
            | spec::CommandNode::CommentOnTable { .. }
            | spec::CommandNode::CommentOnColumn { .. }
            | spec::CommandNode::ListViews { .. }
            | spec::CommandNode::CreateView { .. }
            | spec::CommandNode::DropView { .. }
            | spec::CommandNode::AlterView { .. }
            | spec::CommandNode::CreateTemporaryView { .. }
            | spec::CommandNode::DropTemporaryView { .. }
            | spec::CommandNode::ShowFunctions { .. }
            | spec::CommandNode::ListFunctions { .. }
            | spec::CommandNode::GetFunction { .. }
            | spec::CommandNode::FunctionExists { .. }
            | spec::CommandNode::DescribeFunction { .. }
            | spec::CommandNode::RegisterFunction(_)
            | spec::CommandNode::RegisterTableFunction(_)
            | spec::CommandNode::RefreshFunction { .. }
            | spec::CommandNode::DropFunction { .. } => {
                self.translate_catalog_command(&command.node, plan_id)
            }

            // --- Streaming Commands ---
            spec::CommandNode::WriteStream(ws) => self.translate_streaming_command(ws, plan_id),

            // --- Procedure Commands ---
            spec::CommandNode::CallProcedure { .. }
            | spec::CommandNode::CallTableProcedure { .. } => {
                self.translate_procedure_command(&command.node, plan_id)
            }

            // --- Cache Commands ---
            spec::CommandNode::IsCached { .. }
            | spec::CommandNode::CacheTable { .. }
            | spec::CommandNode::UncacheTable { .. }
            | spec::CommandNode::ClearCache => self.translate_cache_command(&command.node, plan_id),

            // --- Maintenance Commands ---
            spec::CommandNode::RecoverPartitions { .. }
            | spec::CommandNode::RefreshTable { .. }
            | spec::CommandNode::RefreshByPath { .. }
            | spec::CommandNode::AnalyzeTable { .. }
            | spec::CommandNode::AnalyzeTables { .. } => {
                self.translate_maintenance_command(&command.node, plan_id)
            }
        }
    }

    fn translate_with_relations_command(
        &mut self,
        root: &spec::CommandPlan,
        references: &[spec::QueryPlan],
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        if references.is_empty() {
            return self.translate_command_exhaustive(root);
        }
        if let spec::CommandNode::CreateTemporaryView {
            view,
            is_global,
            definition,
        } = &root.node
        {
            let mut wrapped_def = definition.clone();
            wrapped_def.input = Box::new(spec::QueryPlan::new(spec::QueryNode::WithRelations {
                root: wrapped_def.input,
                references: references.to_vec(),
            }));
            let rewritten = spec::CommandPlan::new(spec::CommandNode::CreateTemporaryView {
                view: view.clone(),
                is_global: *is_global,
                definition: wrapped_def,
            });
            return self.translate_command_exhaustive(&rewritten);
        }
        if let spec::CommandNode::MergeInto(merge) = &root.node {
            let mut wrapped = merge.clone();
            wrapped.source = match wrapped.source {
                spec::MergeSource::Query { input, alias } => spec::MergeSource::Query {
                    input: Box::new(spec::QueryPlan::new(spec::QueryNode::WithRelations {
                        root: input,
                        references: references.to_vec(),
                    })),
                    alias,
                },
                spec::MergeSource::Table { name, alias } => {
                    let read = spec::QueryPlan::new(spec::QueryNode::Read {
                        read_type: spec::ReadType::NamedTable(Box::new(spec::ReadNamedTable {
                            name,
                            temporal: None,
                            sample: None,
                            options: Vec::new(),
                        })),
                        is_streaming: false,
                    });
                    spec::MergeSource::Query {
                        input: Box::new(spec::QueryPlan::new(spec::QueryNode::WithRelations {
                            root: Box::new(read),
                            references: references.to_vec(),
                        })),
                        alias,
                    }
                }
            };
            let rewritten = spec::CommandPlan::new(spec::CommandNode::MergeInto(wrapped));
            return self.translate_command_exhaustive(&rewritten);
        }
        let origin = self.origins.record("CommandWithRelations", plan_id);
        let mut ref_relations = Vec::with_capacity(references.len());
        for r in references {
            ref_relations.push((r.plan_id, self.translate_query(r)?));
        }
        self.translate_command_exhaustive(root)?;
        if let PlanRoot::Command(cmd_id) = self.graph.root()
            && let Some(cmd) = self.graph.command(cmd_id).cloned()
        {
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            if !inputs.is_empty() {
                let relation_count = self.graph.relations().len();
                let mut relation_map: Vec<Option<RelationId>> = (0..relation_count)
                    .map(|i| Some(RelationId(i as u32)))
                    .collect();
                for inp in inputs {
                    let wrapped = self.add_relation(Relation::new(
                        RelationKind::WithRelations(WithRelations {
                            root: inp,
                            references: ref_relations.clone(),
                        }),
                        origin,
                    ))?;
                    if let Some(slot) = relation_map.get_mut(inp.0 as usize) {
                        *slot = Some(wrapped);
                    }
                }
                let remapped = cmd
                    .remap_relations(&relation_map)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                if let Some(cmd_mut) = self.graph.command_mut(cmd_id) {
                    *cmd_mut = remapped;
                }
            }
        }
        Ok(())
    }
}

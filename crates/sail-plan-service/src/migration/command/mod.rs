// SPDX-License-Identifier: Apache-2.0

mod cache;
mod catalog;
mod maintenance;
mod procedure;
mod session;
mod streaming;
mod write;

use sail_common::spec;
use sail_plan_core::graph::{
    Command, CommandKind, CommandOption, DataTypeId, DisplayCommand, Explain, ExplainMode,
    HtmlString, Metadata, MetadataEntry, ObjectName, Origin, PartitionItem, PlanRoot, Relation,
    RelationKind, ShowString, SymbolId, WithRelations,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

pub(crate) fn translate_explain_mode(mode: &spec::ExplainMode) -> ExplainMode {
    match mode {
        spec::ExplainMode::Unspecified => ExplainMode::Unspecified,
        spec::ExplainMode::Simple => ExplainMode::Simple,
        spec::ExplainMode::Analyze => ExplainMode::Analyze,
        spec::ExplainMode::Verbose => ExplainMode::Verbose,
        spec::ExplainMode::Extended => ExplainMode::Extended,
        spec::ExplainMode::Codegen => ExplainMode::Codegen,
        spec::ExplainMode::Cost => ExplainMode::Cost,
        spec::ExplainMode::Formatted => ExplainMode::Formatted,
    }
}

impl SpecTranslator<'_> {
    pub(super) fn intern_name(&mut self, name: &spec::ObjectName) -> PlanServiceResult<ObjectName> {
        Ok(ObjectName::new(self.intern_object_name(name)?))
    }

    pub(super) fn intern_opt_name(
        &mut self,
        name: Option<&spec::ObjectName>,
    ) -> PlanServiceResult<Option<ObjectName>> {
        name.map(|n| self.intern_name(n)).transpose()
    }

    pub(super) fn intern_opt_str(
        &mut self,
        value: Option<&str>,
    ) -> PlanServiceResult<Option<SymbolId>> {
        value.map(|s| self.intern(s)).transpose()
    }

    pub(super) fn intern_command_options(
        &mut self,
        pairs: &[(String, String)],
    ) -> PlanServiceResult<Vec<CommandOption>> {
        let mut out = Vec::with_capacity(pairs.len());
        for (k, v) in pairs {
            out.push(CommandOption {
                key: self.intern(k)?,
                value: self.intern(v)?,
            });
        }
        Ok(out)
    }

    pub(super) fn translate_partition_items(
        &mut self,
        items: &[(spec::Identifier, Option<spec::Expr>)],
        plan_id: Option<i64>,
    ) -> PlanServiceResult<Vec<PartitionItem>> {
        let mut out = Vec::with_capacity(items.len());
        for (col, val) in items {
            let column = self.intern(col.as_ref())?;
            let value = val
                .as_ref()
                .map(|e| self.translate_expression(e, plan_id))
                .transpose()?;
            out.push(PartitionItem { column, value });
        }
        Ok(out)
    }

    pub(super) fn add_arrow_data_type(
        &mut self,
        arrow_dt: &arrow_schema::DataType,
    ) -> PlanServiceResult<DataTypeId> {
        let mut tmp_syms = sail_plan_core::graph::SymbolTable::new();
        let mut tmp_dts = Vec::new();
        let tmp_id =
            sail_plan_backend::arrow::data_type_from_arrow(&mut tmp_syms, &mut tmp_dts, arrow_dt)?;
        let mut sym_map = Vec::with_capacity(tmp_syms.len());
        for i in 0..tmp_syms.len() {
            let text = tmp_syms
                .get(SymbolId(i as u32))
                .ok_or_else(|| PlanServiceError::InvalidInput("missing symbol".to_string()))?;
            sym_map.push(self.intern(text)?);
        }
        let mut dt_map = Vec::with_capacity(tmp_dts.len());
        for dt in &tmp_dts {
            let remapped = remap_portable_data_type(dt, &sym_map, &dt_map)?;
            dt_map.push(self.add_data_type(remapped)?);
        }
        dt_map
            .get(tmp_id.0 as usize)
            .copied()
            .ok_or_else(|| PlanServiceError::InvalidInput("invalid data type id".to_string()))
    }

    pub(super) fn resolve_spec_field_type_and_meta(
        &mut self,
        col_name: &str,
        data_type: &spec::DataType,
        nullable: bool,
        extra_metadata: &[(String, String)],
    ) -> PlanServiceResult<(DataTypeId, Metadata)> {
        let resolver = self.data_type_resolver();
        let spec_field = spec::Field {
            name: col_name.to_string(),
            data_type: data_type.clone(),
            nullable,
            metadata: extra_metadata.to_vec(),
        };
        let resolved = resolver.resolve_field(&spec_field)?;
        let arrow_field = resolved.as_ref();
        let dt_id = self.add_arrow_data_type(arrow_field.data_type())?;
        let mut entries = Vec::with_capacity(arrow_field.metadata().len());
        let mut sorted: Vec<(&String, &String)> = arrow_field.metadata().iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (k, v) in sorted {
            entries.push(MetadataEntry {
                key: self.intern(k)?,
                value: self.intern(v)?,
            });
        }
        Ok((dt_id, Metadata { entries }))
    }

    pub(super) fn set_root_command(
        &mut self,
        kind: CommandKind,
        origin: Origin,
    ) -> PlanServiceResult<()> {
        let cmd_id = self
            .graph
            .add_command(Command::new(kind, origin))
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        self.graph
            .set_command_root(cmd_id)
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        Ok(())
    }

    pub(super) fn set_root_site_command(
        &mut self,
        kind: CommandKind,
        origin: Origin,
    ) -> PlanServiceResult<()> {
        let site = self.alloc_site()?;
        let cmd_id = self
            .graph
            .add_command(Command::with_site(kind, site, origin))
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        self.graph
            .set_command_root(cmd_id)
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        Ok(())
    }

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
        let mut ref_rels = Vec::with_capacity(references.len());
        for r in references {
            ref_rels.push((r.plan_id, self.translate_query(r)?));
        }
        self.translate_command_exhaustive(root)?;
        if let PlanRoot::Command(cmd_id) = self.graph.root()
            && let Some(cmd) = self.graph.command(cmd_id).cloned()
        {
            let mut inputs = Vec::new();
            cmd.push_input_relations(&mut inputs);
            if !inputs.is_empty() {
                let rel_count = self.graph.relations().len();
                let mut rel_map: Vec<Option<sail_plan_core::graph::RelationId>> = (0..rel_count)
                    .map(|i| Some(sail_plan_core::graph::RelationId(i as u32)))
                    .collect();
                for inp in inputs {
                    let wrapped = self.add_relation(Relation::new(
                        RelationKind::WithRelations(WithRelations {
                            root: inp,
                            references: ref_rels.clone(),
                        }),
                        origin,
                    ))?;
                    if let Some(slot) = rel_map.get_mut(inp.0 as usize) {
                        *slot = Some(wrapped);
                    }
                }
                let remapped = cmd
                    .remap_relations(&rel_map)
                    .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
                if let Some(cmd_mut) = self.graph.command_mut(cmd_id) {
                    *cmd_mut = remapped;
                }
            }
        }
        Ok(())
    }
}

fn remap_portable_meta(meta: &Metadata, sym_map: &[SymbolId]) -> PlanServiceResult<Metadata> {
    let mut entries = Vec::with_capacity(meta.entries.len());
    for entry in &meta.entries {
        let key = sym_map
            .get(entry.key.0 as usize)
            .copied()
            .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol id".to_string()))?;
        let value = sym_map
            .get(entry.value.0 as usize)
            .copied()
            .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol id".to_string()))?;
        entries.push(MetadataEntry { key, value });
    }
    Ok(Metadata { entries })
}

fn remap_portable_field(
    field: &sail_plan_core::graph::Field,
    sym_map: &[SymbolId],
    dt_map: &[DataTypeId],
) -> PlanServiceResult<sail_plan_core::graph::Field> {
    let name = sym_map
        .get(field.name.0 as usize)
        .copied()
        .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol id".to_string()))?;
    let data_type = dt_map
        .get(field.data_type.0 as usize)
        .copied()
        .ok_or_else(|| PlanServiceError::InvalidInput("invalid data type id".to_string()))?;
    let metadata = remap_portable_meta(&field.metadata, sym_map)?;
    Ok(sail_plan_core::graph::Field {
        name,
        data_type,
        nullable: field.nullable,
        metadata,
    })
}

fn remap_portable_data_type(
    dt: &sail_plan_core::graph::DataType,
    sym_map: &[SymbolId],
    dt_map: &[DataTypeId],
) -> PlanServiceResult<sail_plan_core::graph::DataType> {
    use sail_plan_core::graph::{DataType, TimestampZone, UnionField};
    match dt {
        DataType::Timestamp { unit, zone } => {
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => {
                    TimestampZone::Named(sym_map.get(sym.0 as usize).copied().ok_or_else(|| {
                        PlanServiceError::InvalidInput("invalid symbol".to_string())
                    })?)
                }
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::List { item } => Ok(DataType::List {
            item: remap_portable_field(item, sym_map, dt_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_portable_field(item, sym_map, dt_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_portable_field(item, sym_map, dt_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(remap_portable_field(f, sym_map, dt_map)?);
            }
            Ok(DataType::Struct { fields: out })
        }
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: sym_map
                .get(entry_name.0 as usize)
                .copied()
                .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol".to_string()))?,
            key: remap_portable_field(key, sym_map, dt_map)?,
            value: remap_portable_field(value, sym_map, dt_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(UnionField {
                    tag: f.tag,
                    field: remap_portable_field(&f.field, sym_map, dt_map)?,
                });
            }
            Ok(DataType::Union {
                fields: out,
                mode: *mode,
            })
        }
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: dt_map.get(key.0 as usize).copied().ok_or_else(|| {
                PlanServiceError::InvalidInput("invalid data type id".to_string())
            })?,
            value: dt_map.get(value.0 as usize).copied().ok_or_else(|| {
                PlanServiceError::InvalidInput("invalid data type id".to_string())
            })?,
        }),
        other => Ok(other.clone()),
    }
}

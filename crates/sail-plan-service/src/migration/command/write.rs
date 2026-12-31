// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CatalogCommand, ColumnMapping, ColumnPath, CommandKind, CreateTable, CreateTableMode, Delete,
    Insert, InsertMode, Load, Merge, MergeActionKind, MergeClause, MergeClauseKind,
    PartitionColumn, PartitionSpec, PathTarget, Relation, RelationKind, ReplaceOn, ReplaceUsing,
    ReplaceWhere, SinkTarget, SubqueryAlias, TableContents, TableDefinition, TableFileFormat,
    TargetRelation, Truncate, Update, WriteCommand, WriteExistencePolicy, WriteInput, WriteOptions,
    WriteSaveMode, WriteTarget,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_write_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::Delete {
                table,
                table_alias,
                condition,
            } => {
                let origin = self.origins.record("Delete", plan_id);
                let name = self.intern_name(table)?;
                let alias = self.intern_optional_string(table_alias.as_ref().map(AsRef::as_ref))?;
                let relation =
                    self.translate_write_named_table(table, table_alias.as_ref(), origin)?;
                let cond_expr = condition
                    .as_ref()
                    .map(|c| self.translate_expression(&c.expr, plan_id))
                    .transpose()?;
                let cond_source = self
                    .intern_optional_string(condition.as_ref().and_then(|c| c.source.as_deref()))?;
                self.set_root_site_command(
                    CommandKind::Write(WriteCommand::Delete(Delete {
                        target: TargetRelation {
                            name,
                            alias,
                            relation,
                        },
                        condition: cond_expr,
                        condition_source: cond_source,
                    })),
                    origin,
                )
            }
            spec::CommandNode::Update {
                table,
                table_alias,
                assignments,
                condition,
            } => {
                let origin = self.origins.record("Update", plan_id);
                let name = self.intern_name(table)?;
                let alias = self.intern_optional_string(table_alias.as_ref().map(AsRef::as_ref))?;
                let relation =
                    self.translate_write_named_table(table, table_alias.as_ref(), origin)?;
                let cond_expr = condition
                    .as_ref()
                    .map(|c| self.translate_expression(&c.expr, plan_id))
                    .transpose()?;
                let cond_source = self
                    .intern_optional_string(condition.as_ref().and_then(|c| c.source.as_deref()))?;
                let assignments = self.translate_assignments(assignments, plan_id)?;
                self.set_root_site_command(
                    CommandKind::Write(WriteCommand::Update(Update {
                        target: TargetRelation {
                            name,
                            alias,
                            relation,
                        },
                        condition: cond_expr,
                        condition_source: cond_source,
                        assignments,
                    })),
                    origin,
                )
            }
            spec::CommandNode::MergeInto(merge) => self.translate_merge_command(merge, plan_id),
            spec::CommandNode::Write(write) => self.translate_dataframe_write(write, plan_id),
            spec::CommandNode::WriteTo(write_to) => self.translate_write_to(write_to, plan_id),
            spec::CommandNode::InsertInto {
                input,
                table,
                mode,
                partition,
                if_not_exists,
            } => self.translate_insert_into(input, table, mode, partition, *if_not_exists, plan_id),
            spec::CommandNode::InsertOverwriteDirectory {
                input,
                local,
                location,
                file_format,
                row_format,
                options,
            } => {
                let origin = self.origins.record("InsertOverwriteDirectory", plan_id);
                let relation = self.translate_query(input)?;
                let location = self.intern_optional_string(location.as_deref())?;
                let file_format = self.translate_table_file_format(file_format.as_ref())?;
                let row_format = self.translate_table_row_format(row_format.as_ref())?;
                let options = self.intern_command_options(options)?;
                self.set_root_site_command(
                    CommandKind::Write(WriteCommand::Insert(Insert {
                        target: WriteTarget::Path(PathTarget {
                            location,
                            provider: None,
                            local: *local,
                            file_format,
                            row_format,
                            is_directory_insert: true,
                        }),
                        input: WriteInput {
                            relation,
                            mapping: ColumnMapping::ByPosition,
                            options: WriteOptions {
                                options,
                                ..WriteOptions::default()
                            },
                        },
                        mode: InsertMode::Overwrite,
                        partition: PartitionSpec::default(),
                        existence: WriteExistencePolicy::CreateIfAbsent,
                        is_sql_insert: true,
                        resolve_format_path: false,
                    })),
                    origin,
                )
            }
            spec::CommandNode::TruncateTable { table, partition } => {
                let origin = self.origins.record("TruncateTable", plan_id);
                let table = self.intern_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_site_command(
                    CommandKind::Write(WriteCommand::Truncate(Truncate { table, partition })),
                    origin,
                )
            }
            spec::CommandNode::LoadData {
                local,
                location,
                table,
                overwrite,
                partition,
            } => {
                let origin = self.origins.record("LoadData", plan_id);
                let location = self.intern(location)?;
                let target = self.intern_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_site_command(
                    CommandKind::Write(WriteCommand::Load(Load {
                        local: *local,
                        location,
                        target,
                        overwrite: *overwrite,
                        partition,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in write translation".to_string(),
            )),
        }
    }

    fn translate_merge_command(
        &mut self,
        merge: &spec::MergeInto,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        let origin = self.origins.record("MergeInto", plan_id);
        let name = self.intern_name(&merge.target)?;
        let alias = self.intern_optional_string(merge.target_alias.as_ref().map(AsRef::as_ref))?;
        let relation =
            self.translate_write_named_table(&merge.target, merge.target_alias.as_ref(), origin)?;
        let (source, source_alias) = match &merge.source {
            spec::MergeSource::Table { name, alias } => {
                let relation = self.translate_write_named_table(name, alias.as_ref(), origin)?;
                let sa = self.intern_optional_string(alias.as_ref().map(AsRef::as_ref))?;
                (relation, sa)
            }
            spec::MergeSource::Query { input, alias } => {
                let q = self.translate_query(input)?;
                let effective_alias = alias.as_ref().map(AsRef::as_ref).or_else(|| {
                    if let spec::QueryNode::SubqueryAlias { alias: inner, .. } = &input.node {
                        Some(inner.as_ref())
                    } else {
                        None
                    }
                });
                let sa = self.intern_optional_string(effective_alias)?;
                let relation = if let Some(alias_id) = alias {
                    let alias_sym = self.intern(alias_id.as_ref())?;
                    self.add_relation(Relation::new(
                        RelationKind::SubqueryAlias(SubqueryAlias {
                            input: q,
                            alias: alias_sym,
                            qualifier: Vec::new(),
                            columns: Vec::new(),
                        }),
                        origin,
                    ))?
                } else {
                    q
                };
                (relation, sa)
            }
        };
        let condition = self.translate_expression(&merge.on_condition.expr, plan_id)?;
        let condition_source = self.intern_optional_string(merge.on_condition.source.as_deref())?;
        let mut clauses = Vec::with_capacity(merge.clauses.len());
        for clause in &merge.clauses {
            let translated = match clause {
                spec::MergeClause::Matched(c) => {
                    let cond = c
                        .condition
                        .as_ref()
                        .map(|cond| self.translate_expression(&cond.expr, plan_id))
                        .transpose()?;
                    let cond_src = self.intern_optional_string(
                        c.condition.as_ref().and_then(|x| x.source.as_deref()),
                    )?;
                    let action = match &c.action {
                        spec::MergeMatchedAction::Delete => MergeActionKind::Delete,
                        spec::MergeMatchedAction::UpdateAll => MergeActionKind::UpdateAll,
                        spec::MergeMatchedAction::UpdateSet(assignments) => {
                            MergeActionKind::UpdateSet(
                                self.translate_assignments(assignments, plan_id)?,
                            )
                        }
                    };
                    MergeClause {
                        kind: MergeClauseKind::Matched,
                        condition: cond,
                        condition_source: cond_src,
                        action,
                    }
                }
                spec::MergeClause::NotMatchedByTarget(c) => {
                    let cond = c
                        .condition
                        .as_ref()
                        .map(|cond| self.translate_expression(&cond.expr, plan_id))
                        .transpose()?;
                    let cond_src = self.intern_optional_string(
                        c.condition.as_ref().and_then(|x| x.source.as_deref()),
                    )?;
                    let action = match &c.action {
                        spec::MergeNotMatchedByTargetAction::InsertAll => {
                            MergeActionKind::InsertAll
                        }
                        spec::MergeNotMatchedByTargetAction::InsertColumns { columns, values } => {
                            let mut col_paths = Vec::with_capacity(columns.len());
                            for col in columns {
                                col_paths.push(ColumnPath::new(self.intern_object_name(col)?));
                            }
                            let mut val_exprs = Vec::with_capacity(values.len());
                            for val in values {
                                val_exprs.push(self.translate_expression(val, plan_id)?);
                            }
                            MergeActionKind::InsertColumns {
                                columns: col_paths,
                                values: val_exprs,
                            }
                        }
                    };
                    MergeClause {
                        kind: MergeClauseKind::NotMatchedByTarget,
                        condition: cond,
                        condition_source: cond_src,
                        action,
                    }
                }
                spec::MergeClause::NotMatchedBySource(c) => {
                    let cond = c
                        .condition
                        .as_ref()
                        .map(|cond| self.translate_expression(&cond.expr, plan_id))
                        .transpose()?;
                    let cond_src = self.intern_optional_string(
                        c.condition.as_ref().and_then(|x| x.source.as_deref()),
                    )?;
                    let action = match &c.action {
                        spec::MergeNotMatchedBySourceAction::Delete => MergeActionKind::Delete,
                        spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                            MergeActionKind::UpdateSet(
                                self.translate_assignments(assignments, plan_id)?,
                            )
                        }
                    };
                    MergeClause {
                        kind: MergeClauseKind::NotMatchedBySource,
                        condition: cond,
                        condition_source: cond_src,
                        action,
                    }
                }
            };
            clauses.push(translated);
        }
        self.set_root_site_command(
            CommandKind::Write(WriteCommand::Merge(Merge {
                target: TargetRelation {
                    name,
                    alias,
                    relation,
                },
                source,
                source_alias,
                condition,
                condition_source,
                clauses,
                schema_evolution: merge.with_schema_evolution,
                target_schema_binding: None,
            })),
            origin,
        )
    }

    fn translate_dataframe_write(
        &mut self,
        write: &spec::Write,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        let origin = self.origins.record("Write", plan_id);
        let relation = self.translate_query(&write.input)?;
        let provider = self.intern_optional_string(write.source.as_deref())?;
        let sort_columns = self.translate_write_sort_columns(&write.sort_columns)?;
        let mut partitioning_columns = Vec::with_capacity(write.partitioning_columns.len());
        for p in &write.partitioning_columns {
            partitioning_columns.push(self.translate_partition_transform(p)?);
        }
        let mut clustering_columns = Vec::with_capacity(write.clustering_columns.len());
        for c in &write.clustering_columns {
            clustering_columns.push(self.intern(c.as_ref())?);
        }
        let bucket_by = self.translate_bucket_by(write.bucket_by.as_ref())?;
        let options = self.intern_command_options(&write.options)?;
        let write_options = WriteOptions {
            options,
            sort_columns,
            partitioning_columns,
            clustering_columns,
            bucket_by,
            table_properties: Vec::new(),
            provider,
        };
        let save_mode = write.mode.as_ref().map(|m| match m {
            spec::SaveMode::Append => WriteSaveMode::Append,
            spec::SaveMode::Overwrite => WriteSaveMode::Overwrite,
            spec::SaveMode::ErrorIfExists => WriteSaveMode::ErrorIfExists,
            spec::SaveMode::IgnoreIfExists => WriteSaveMode::IgnoreIfExists,
        });
        let (target, mapping, mode, existence, resolve_format_path) = match &write.save_type {
            spec::SaveType::Path(p) => {
                let (mode, existence) = match save_mode {
                    None => (InsertMode::Append, WriteExistencePolicy::Default),
                    Some(WriteSaveMode::Append) => {
                        (InsertMode::Append, WriteExistencePolicy::CreateIfAbsent)
                    }
                    Some(WriteSaveMode::Overwrite) => {
                        (InsertMode::Overwrite, WriteExistencePolicy::CreateIfAbsent)
                    }
                    Some(WriteSaveMode::ErrorIfExists) => {
                        (InsertMode::Append, WriteExistencePolicy::ErrorIfExists)
                    }
                    Some(WriteSaveMode::IgnoreIfExists) => {
                        (InsertMode::Append, WriteExistencePolicy::IgnoreIfExists)
                    }
                };
                (
                    WriteTarget::Path(PathTarget {
                        location: Some(self.intern(p)?),
                        provider,
                        local: false,
                        file_format: None,
                        row_format: None,
                        is_directory_insert: false,
                    }),
                    ColumnMapping::ByPosition,
                    mode,
                    existence,
                    false,
                )
            }
            spec::SaveType::Sink => {
                let (mode, existence) = match save_mode {
                    None => (InsertMode::Append, WriteExistencePolicy::Default),
                    Some(WriteSaveMode::Append) => {
                        (InsertMode::Append, WriteExistencePolicy::CreateIfAbsent)
                    }
                    Some(WriteSaveMode::Overwrite) => {
                        (InsertMode::Overwrite, WriteExistencePolicy::CreateIfAbsent)
                    }
                    Some(WriteSaveMode::ErrorIfExists) => {
                        (InsertMode::Append, WriteExistencePolicy::ErrorIfExists)
                    }
                    Some(WriteSaveMode::IgnoreIfExists) => {
                        (InsertMode::Append, WriteExistencePolicy::IgnoreIfExists)
                    }
                };
                (
                    WriteTarget::Sink(SinkTarget { provider }),
                    ColumnMapping::ByPosition,
                    mode,
                    existence,
                    false,
                )
            }
            spec::SaveType::Table { table, save_method } => {
                let name = self.intern_name(table)?;
                match save_method {
                    spec::TableSaveMethod::InsertInto => {
                        let mode = match save_mode {
                            Some(WriteSaveMode::Overwrite) => InsertMode::Overwrite,
                            _ => InsertMode::Append,
                        };
                        (
                            WriteTarget::Table(name),
                            ColumnMapping::ByPosition,
                            mode,
                            WriteExistencePolicy::RequireExisting,
                            true,
                        )
                    }
                    spec::TableSaveMethod::SaveAsTable => {
                        let mode = match save_mode {
                            Some(WriteSaveMode::Overwrite) => InsertMode::Overwrite,
                            _ => InsertMode::Append,
                        };
                        (
                            WriteTarget::Table(name),
                            ColumnMapping::ByName,
                            mode,
                            WriteExistencePolicy::TableSave { save_mode },
                            true,
                        )
                    }
                }
            }
        };
        self.set_root_site_command(
            CommandKind::Write(WriteCommand::Insert(Insert {
                target,
                input: WriteInput {
                    relation,
                    mapping,
                    options: write_options,
                },
                mode,
                partition: PartitionSpec::default(),
                existence,
                is_sql_insert: false,
                resolve_format_path,
            })),
            origin,
        )
    }

    fn translate_write_to(
        &mut self,
        write_to: &spec::WriteTo,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        let origin = self.origins.record("WriteTo", plan_id);
        let relation = self.translate_query(&write_to.input)?;
        let provider = self.intern_optional_string(write_to.provider.as_deref())?;
        let name = self.intern_name(&write_to.table)?;
        let mut partitioning_columns = Vec::with_capacity(write_to.partitioning_columns.len());
        for p in &write_to.partitioning_columns {
            partitioning_columns.push(self.translate_partition_transform(p)?);
        }
        let mut clustering_columns = Vec::with_capacity(write_to.clustering_columns.len());
        for c in &write_to.clustering_columns {
            clustering_columns.push(self.intern(c.as_ref())?);
        }
        let options = self.intern_command_options(&write_to.options)?;
        let table_properties = self.intern_command_options(&write_to.table_properties)?;
        let write_input = WriteInput {
            relation,
            mapping: ColumnMapping::ByName,
            options: WriteOptions {
                options: options.clone(),
                sort_columns: Vec::new(),
                partitioning_columns: partitioning_columns.clone(),
                clustering_columns: clustering_columns.clone(),
                bucket_by: None,
                table_properties: table_properties.clone(),
                provider,
            },
        };
        match &write_to.mode {
            spec::WriteToMode::Create
            | spec::WriteToMode::Replace
            | spec::WriteToMode::CreateOrReplace => {
                let mode = match &write_to.mode {
                    spec::WriteToMode::Create => CreateTableMode::Create,
                    spec::WriteToMode::Replace => CreateTableMode::Replace,
                    spec::WriteToMode::CreateOrReplace => CreateTableMode::CreateOrReplace,
                    _ => unreachable!(),
                };
                let definition = TableDefinition {
                    file_format: provider.map(|format| TableFileFormat::General { format }),
                    partition_by: partitioning_columns
                        .into_iter()
                        .map(PartitionColumn::Transform)
                        .collect(),
                    cluster_by: if clustering_columns.is_empty() {
                        None
                    } else {
                        Some(
                            clustering_columns
                                .into_iter()
                                .map(|c| ColumnPath::new(vec![c]))
                                .collect(),
                        )
                    },
                    options,
                    properties: table_properties,
                    ..TableDefinition::default()
                };
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                        name,
                        definition,
                        mode,
                        contents: TableContents::Query(write_input),
                        empty_result: true,
                        allow_format_path_write: true,
                    })),
                    origin,
                )
            }
            spec::WriteToMode::Append => self.set_root_site_command(
                CommandKind::Write(WriteCommand::Insert(Insert {
                    target: WriteTarget::Table(name),
                    input: write_input,
                    mode: InsertMode::Append,
                    partition: PartitionSpec::default(),
                    existence: WriteExistencePolicy::RequireExisting,
                    is_sql_insert: false,
                    resolve_format_path: true,
                })),
                origin,
            ),
            spec::WriteToMode::OverwritePartitions => self.set_root_site_command(
                CommandKind::Write(WriteCommand::Insert(Insert {
                    target: WriteTarget::Table(name),
                    input: write_input,
                    mode: InsertMode::OverwritePartitions,
                    partition: PartitionSpec::default(),
                    existence: WriteExistencePolicy::RequireExisting,
                    is_sql_insert: false,
                    resolve_format_path: true,
                })),
                origin,
            ),
            spec::WriteToMode::Overwrite { condition } => {
                let condition = self.translate_expression(condition, plan_id)?;
                self.set_root_site_command(
                    CommandKind::Write(WriteCommand::Insert(Insert {
                        target: WriteTarget::Table(name),
                        input: write_input,
                        mode: InsertMode::ReplaceWhere(ReplaceWhere {
                            condition,
                            condition_source: None,
                        }),
                        partition: PartitionSpec::default(),
                        existence: WriteExistencePolicy::RequireExisting,
                        is_sql_insert: false,
                        resolve_format_path: true,
                    })),
                    origin,
                )
            }
        }
    }

    fn translate_insert_into(
        &mut self,
        input: &spec::QueryPlan,
        table: &spec::ObjectName,
        mode: &spec::InsertMode,
        partition: &[(spec::Identifier, Option<spec::Expr>)],
        if_not_exists: bool,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        let origin = self.origins.record("InsertInto", plan_id);
        let relation = self.translate_query(input)?;
        let table = self.intern_name(table)?;
        let (mapping, insert_mode) = match mode {
            spec::InsertMode::InsertByPosition { overwrite } => (
                ColumnMapping::ByPosition,
                if *overwrite {
                    InsertMode::Overwrite
                } else {
                    InsertMode::Append
                },
            ),
            spec::InsertMode::InsertByName { overwrite } => (
                ColumnMapping::ByName,
                if *overwrite {
                    InsertMode::Overwrite
                } else {
                    InsertMode::Append
                },
            ),
            spec::InsertMode::InsertByColumns { columns, overwrite } => {
                let mut cols = Vec::with_capacity(columns.len());
                for c in columns {
                    cols.push(self.intern(c.as_ref())?);
                }
                (
                    ColumnMapping::ByColumns(cols),
                    if *overwrite {
                        InsertMode::Overwrite
                    } else {
                        InsertMode::Append
                    },
                )
            }
            spec::InsertMode::Replace { condition } => (
                ColumnMapping::ByPosition,
                InsertMode::ReplaceWhere(ReplaceWhere {
                    condition: self.translate_expression(&condition.expr, plan_id)?,
                    condition_source: self.intern_optional_string(condition.source.as_deref())?,
                }),
            ),
            spec::InsertMode::ReplaceOn {
                condition,
                target_alias,
                by_name,
            } => (
                if *by_name {
                    ColumnMapping::ByName
                } else {
                    ColumnMapping::ByPosition
                },
                InsertMode::ReplaceOn(ReplaceOn {
                    condition: self.translate_expression(&condition.expr, plan_id)?,
                    condition_source: self.intern_optional_string(condition.source.as_deref())?,
                    target_alias: self
                        .intern_optional_string(target_alias.as_ref().map(AsRef::as_ref))?,
                }),
            ),
            spec::InsertMode::ReplaceUsing { columns, by_name } => {
                let mut cols = Vec::with_capacity(columns.len());
                for c in columns {
                    cols.push(self.intern(c.as_ref())?);
                }
                (
                    if *by_name {
                        ColumnMapping::ByName
                    } else {
                        ColumnMapping::ByPosition
                    },
                    InsertMode::ReplaceUsing(ReplaceUsing { columns: cols }),
                )
            }
        };
        let items = self.translate_partition_items(partition, plan_id)?;
        self.set_root_site_command(
            CommandKind::Write(WriteCommand::Insert(Insert {
                target: WriteTarget::Table(table),
                input: WriteInput {
                    relation,
                    mapping,
                    options: WriteOptions::default(),
                },
                mode: insert_mode,
                partition: PartitionSpec {
                    items,
                    if_not_exists,
                },
                existence: WriteExistencePolicy::RequireExisting,
                is_sql_insert: true,
                resolve_format_path: true,
            })),
            origin,
        )
    }
}

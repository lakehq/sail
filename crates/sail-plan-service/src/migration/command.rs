// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use sail_common::spec;
use sail_plan_core::graph::{
    AlterTableOpCmd, AlterViewOpCmd, BucketByCmd, CatalogCommand, ColumnChangeCmd,
    ColumnPositionCmd, Command, CommandKind, CommandOption, CommandPartitionItem, CommandSortOrder,
    CommandTemporal, CreateTableModeCmd, DataTypeId, DmlCommand, ExplainModeCmd, InsertModeCmd,
    LakehouseTargetCmd, MaintenanceCommand, MergeActionKind, MergeClause, MergeClauseKind,
    Metadata, MetadataEntry, Origin, PartitionColumnCmd, PartitionTransformCmd, PlanRoot,
    ProcedureCommand, Relation, RelationKind, SaveModeCmd, SaveTypeCmd, SessionCommand,
    SnapshotReferenceCreateModeCmd, SnapshotReferenceOpCmd, SnapshotReferenceTypeCmd,
    StorageLevelCmd, SubqueryAlias, SymbolId, TableColumnDefCmd, TableColumnIdentityCmd,
    TableConstraintCmd, TableDefinitionCmd, TableFileFormatCmd, TableRowFormatCmd,
    TableSaveMethodCmd, ViewColumnDefCmd, WithRelations, WriteCommand, WriteSortColumn,
    WriteStreamSinkCmd, WriteToModeCmd,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::{
    SpecTranslator, convert_host_inline_udf, convert_host_table_udf,
};
use crate::operation::HostFunctionRegistration;

pub(crate) fn convert_explain_mode(mode: &spec::ExplainMode) -> ExplainModeCmd {
    match mode {
        spec::ExplainMode::Unspecified => ExplainModeCmd::Unspecified,
        spec::ExplainMode::Simple => ExplainModeCmd::Simple,
        spec::ExplainMode::Analyze => ExplainModeCmd::Analyze,
        spec::ExplainMode::Verbose => ExplainModeCmd::Verbose,
        spec::ExplainMode::Extended => ExplainModeCmd::Extended,
        spec::ExplainMode::Codegen => ExplainModeCmd::Codegen,
        spec::ExplainMode::Cost => ExplainModeCmd::Cost,
        spec::ExplainMode::Formatted => ExplainModeCmd::Formatted,
    }
}

impl SpecTranslator<'_> {
    fn intern_opt_object_name(
        &mut self,
        name: Option<&spec::ObjectName>,
    ) -> PlanServiceResult<Option<Vec<SymbolId>>> {
        name.map(|n| self.intern_object_name(n)).transpose()
    }

    fn intern_opt_str(&mut self, value: Option<&str>) -> PlanServiceResult<Option<SymbolId>> {
        value.map(|s| self.intern(s)).transpose()
    }

    fn intern_command_options(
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

    fn translate_partition_items(
        &mut self,
        items: &[(spec::Identifier, Option<spec::Expr>)],
        plan_id: Option<i64>,
    ) -> PlanServiceResult<Vec<CommandPartitionItem>> {
        let mut out = Vec::with_capacity(items.len());
        for (col, val) in items {
            let column = self.intern(col.as_ref())?;
            let value = val
                .as_ref()
                .map(|e| self.translate_expression(e, plan_id))
                .transpose()?;
            out.push(CommandPartitionItem { column, value });
        }
        Ok(out)
    }

    fn translate_partition_transform(
        &mut self,
        expr: &spec::Expr,
    ) -> PlanServiceResult<PartitionTransformCmd> {
        fn extract_col(e: &spec::Expr) -> Option<&spec::ObjectName> {
            match e {
                spec::Expr::UnresolvedAttribute { name, .. } if !name.parts().is_empty() => {
                    Some(name)
                }
                _ => None,
            }
        }
        fn extract_u32(e: &spec::Expr) -> Option<u32> {
            match e {
                spec::Expr::Literal(spec::Literal::Int32 { value: Some(v) }) if *v > 0 => {
                    u32::try_from(*v).ok()
                }
                spec::Expr::Literal(spec::Literal::Int64 { value: Some(v) }) if *v > 0 => {
                    u32::try_from(*v).ok()
                }
                _ => None,
            }
        }
        match expr {
            spec::Expr::UnresolvedAttribute { name, .. } if !name.parts().is_empty() => Ok(
                PartitionTransformCmd::Identity(self.intern_object_name(name)?),
            ),
            spec::Expr::UnresolvedFunction(func) => {
                let fn_name = func
                    .function_name
                    .parts()
                    .last()
                    .map(|p| p.as_ref().to_ascii_lowercase())
                    .unwrap_or_default();
                match fn_name.as_str() {
                    "year" | "years" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransformCmd::Year(self.intern_object_name(col)?));
                        }
                    }
                    "month" | "months" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransformCmd::Month(self.intern_object_name(col)?));
                        }
                    }
                    "day" | "days" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransformCmd::Day(self.intern_object_name(col)?));
                        }
                    }
                    "hour" | "hours" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransformCmd::Hour(self.intern_object_name(col)?));
                        }
                    }
                    "bucket" => {
                        if let (Some(n), Some(col)) = (
                            func.arguments.first().and_then(extract_u32),
                            func.arguments.get(1).and_then(extract_col),
                        ) {
                            return Ok(PartitionTransformCmd::Bucket {
                                num_buckets: n,
                                column: self.intern_object_name(col)?,
                            });
                        }
                    }
                    "truncate" => {
                        if let (Some(col), Some(w)) = (
                            func.arguments.first().and_then(extract_col),
                            func.arguments.get(1).and_then(extract_u32),
                        ) {
                            return Ok(PartitionTransformCmd::Truncate {
                                width: w,
                                column: self.intern_object_name(col)?,
                            });
                        }
                        if let (Some(w), Some(col)) = (
                            func.arguments.first().and_then(extract_u32),
                            func.arguments.get(1).and_then(extract_col),
                        ) {
                            return Ok(PartitionTransformCmd::Truncate {
                                width: w,
                                column: self.intern_object_name(col)?,
                            });
                        }
                    }
                    _ => {}
                }
                let raw = self.intern(&format!("{expr:?}"))?;
                Ok(PartitionTransformCmd::Unsupported { name: raw })
            }
            _ => {
                let raw = self.intern(&format!("{expr:?}"))?;
                Ok(PartitionTransformCmd::Unsupported { name: raw })
            }
        }
    }

    fn add_arrow_data_type(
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

    fn resolve_spec_field_type_and_meta(
        &mut self,
        col_name: &str,
        data_type: &spec::DataType,
        nullable: bool,
        extra_metadata: &[(String, String)],
    ) -> PlanServiceResult<(DataTypeId, Metadata)> {
        let resolver = sail_common_datafusion::data_type::DataTypeResolver {
            session_timezone: Arc::from("UTC"),
            default_timestamp_ltz: true,
            use_large_var_types: false,
        };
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

    fn translate_table_column_def(
        &mut self,
        col: &spec::TableColumnDefinition,
    ) -> PlanServiceResult<TableColumnDefCmd> {
        let name = self.intern(&col.name)?;
        let (data_type, metadata) =
            self.resolve_spec_field_type_and_meta(&col.name, &col.data_type, col.nullable, &[])?;
        let comment = self.intern_opt_str(col.comment.as_deref())?;
        let default_sql = self.intern_opt_str(col.default.as_deref())?;
        let generated_always_as = self.intern_opt_str(col.generated_always_as.as_deref())?;
        let identity = col.identity.as_ref().map(|id| TableColumnIdentityCmd {
            start: id.start,
            step: id.step,
            allow_explicit_insert: id.allow_explicit_insert,
        });
        Ok(TableColumnDefCmd {
            name,
            data_type,
            metadata,
            nullable: col.nullable,
            comment,
            default_sql,
            generated_always_as,
            identity,
        })
    }

    fn translate_write_sort_columns(
        &mut self,
        sort_orders: &[spec::SortOrder],
    ) -> PlanServiceResult<Vec<WriteSortColumn>> {
        let mut out = Vec::with_capacity(sort_orders.len());
        for order in sort_orders {
            let column = match &*order.child {
                spec::Expr::UnresolvedAttribute { name, .. } if !name.parts().is_empty() => {
                    self.intern_object_name(name)?
                }
                other => vec![self.intern(&format!("{other:?}"))?],
            };
            let ascending = !matches!(order.direction, spec::SortDirection::Descending);
            let nulls_first = match order.null_ordering {
                spec::NullOrdering::NullsFirst => true,
                spec::NullOrdering::NullsLast => false,
                spec::NullOrdering::Unspecified => ascending,
            };
            out.push(WriteSortColumn {
                column,
                ascending,
                nulls_first,
            });
        }
        Ok(out)
    }

    fn translate_table_file_format(
        &mut self,
        format: Option<&spec::TableFileFormat>,
    ) -> PlanServiceResult<Option<TableFileFormatCmd>> {
        match format {
            Some(spec::TableFileFormat::General { format }) => {
                Ok(Some(TableFileFormatCmd::General {
                    format: self.intern(format)?,
                }))
            }
            Some(spec::TableFileFormat::Table {
                input_format,
                output_format,
            }) => Ok(Some(TableFileFormatCmd::Table {
                input_format: self.intern(input_format)?,
                output_format: self.intern(output_format)?,
            })),
            None => Ok(None),
        }
    }

    fn translate_table_row_format(
        &mut self,
        format: Option<&spec::TableRowFormat>,
    ) -> PlanServiceResult<Option<TableRowFormatCmd>> {
        match format {
            Some(spec::TableRowFormat::Serde { name, properties }) => {
                Ok(Some(TableRowFormatCmd::Serde {
                    name: self.intern(name)?,
                    properties: self.intern_command_options(properties)?,
                }))
            }
            Some(spec::TableRowFormat::Delimited {
                fields_terminated_by,
                fields_escaped_by,
                collection_items_terminated_by,
                map_keys_terminated_by,
                lines_terminated_by,
                null_defined_as,
            }) => Ok(Some(TableRowFormatCmd::Delimited {
                fields_terminated_by: self.intern_opt_str(fields_terminated_by.as_deref())?,
                fields_escaped_by: self.intern_opt_str(fields_escaped_by.as_deref())?,
                collection_items_terminated_by: self
                    .intern_opt_str(collection_items_terminated_by.as_deref())?,
                map_keys_terminated_by: self.intern_opt_str(map_keys_terminated_by.as_deref())?,
                lines_terminated_by: self.intern_opt_str(lines_terminated_by.as_deref())?,
                null_defined_as: self.intern_opt_str(null_defined_as.as_deref())?,
            })),
            None => Ok(None),
        }
    }

    fn translate_bucket_by(
        &mut self,
        bucket_by: Option<&spec::SaveBucketBy>,
    ) -> PlanServiceResult<Option<BucketByCmd>> {
        let Some(b) = bucket_by else {
            return Ok(None);
        };
        let mut bucket_column_names = Vec::with_capacity(b.bucket_column_names.len());
        for col in &b.bucket_column_names {
            bucket_column_names.push(self.intern(col.as_ref())?);
        }
        Ok(Some(BucketByCmd {
            bucket_column_names,
            num_buckets: b.num_buckets as u32,
        }))
    }

    fn translate_table_definition(
        &mut self,
        def: &spec::TableDefinition,
    ) -> PlanServiceResult<TableDefinitionCmd> {
        let mut columns = Vec::with_capacity(def.columns.len());
        for col in &def.columns {
            columns.push(self.translate_table_column_def(col)?);
        }
        let comment = self.intern_opt_str(def.comment.as_deref())?;
        let mut constraints = Vec::with_capacity(def.constraints.len());
        for c in &def.constraints {
            match c {
                spec::TableConstraint::Unique { name, columns } => {
                    let mut cols = Vec::with_capacity(columns.len());
                    for col in columns {
                        cols.push(self.intern(col.as_ref())?);
                    }
                    constraints.push(TableConstraintCmd::Unique {
                        name: self.intern_opt_str(name.as_ref().map(AsRef::as_ref))?,
                        columns: cols,
                    });
                }
                spec::TableConstraint::PrimaryKey { name, columns } => {
                    let mut cols = Vec::with_capacity(columns.len());
                    for col in columns {
                        cols.push(self.intern(col.as_ref())?);
                    }
                    constraints.push(TableConstraintCmd::PrimaryKey {
                        name: self.intern_opt_str(name.as_ref().map(AsRef::as_ref))?,
                        columns: cols,
                    });
                }
            }
        }
        let location = self.intern_opt_str(def.location.as_deref())?;
        let file_format = self.translate_table_file_format(def.file_format.as_ref())?;
        let row_format = self.translate_table_row_format(def.row_format.as_ref())?;
        let mut partition_by = Vec::with_capacity(def.partition_by.len());
        for p in &def.partition_by {
            match p {
                spec::PartitionColumn::Expression(e) => {
                    partition_by.push(PartitionColumnCmd::Transform(
                        self.translate_partition_transform(e)?,
                    ));
                }
                spec::PartitionColumn::Definition(c) => {
                    partition_by.push(PartitionColumnCmd::Definition(
                        self.translate_table_column_def(c)?,
                    ));
                }
            }
        }
        let sort_by = self.translate_write_sort_columns(&def.sort_by)?;
        let bucket_by = self.translate_bucket_by(def.bucket_by.as_ref())?;
        let cluster_by = def
            .cluster_by
            .as_ref()
            .map(|cols| {
                cols.iter()
                    .map(|c| self.intern_object_name(c))
                    .collect::<PlanServiceResult<Vec<_>>>()
            })
            .transpose()?;
        let mode = match def.mode {
            spec::CreateTableMode::Create => CreateTableModeCmd::Create,
            spec::CreateTableMode::CreateIfNotExists => CreateTableModeCmd::CreateIfNotExists,
            spec::CreateTableMode::Replace => CreateTableModeCmd::Replace,
            spec::CreateTableMode::CreateOrReplace => CreateTableModeCmd::CreateOrReplace,
        };
        let options = self.intern_command_options(&def.options)?;
        let properties = self.intern_command_options(&def.properties)?;
        Ok(TableDefinitionCmd {
            external: def.external,
            columns,
            comment,
            constraints,
            location,
            file_format,
            row_format,
            partition_by,
            sort_by,
            bucket_by,
            cluster_by,
            mode,
            options,
            properties,
        })
    }

    fn translate_view_columns(
        &mut self,
        cols: Option<&[spec::ViewColumnDefinition]>,
    ) -> PlanServiceResult<Option<Vec<ViewColumnDefCmd>>> {
        let Some(cols) = cols else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(cols.len());
        for col in cols {
            out.push(ViewColumnDefCmd {
                name: self.intern(&col.name)?,
                comment: self.intern_opt_str(col.comment.as_deref())?,
            });
        }
        Ok(Some(out))
    }

    fn translate_column_position(
        &mut self,
        pos: &spec::ColumnPosition,
    ) -> PlanServiceResult<ColumnPositionCmd> {
        match pos {
            spec::ColumnPosition::First => Ok(ColumnPositionCmd::First),
            spec::ColumnPosition::After(name) => Ok(ColumnPositionCmd::After(self.intern(name)?)),
        }
    }

    fn translate_column_change(
        &mut self,
        change: &spec::ColumnChange,
    ) -> PlanServiceResult<ColumnChangeCmd> {
        let intern_path = |this: &mut Self, path: &[String]| -> PlanServiceResult<Vec<SymbolId>> {
            let mut out = Vec::with_capacity(path.len());
            for p in path {
                out.push(this.intern(p)?);
            }
            Ok(out)
        };
        match change {
            spec::ColumnChange::Add {
                path,
                data_type,
                metadata,
                nullable,
                comment,
                default,
                position,
            } => {
                let col_name = path.last().map(String::as_str).unwrap_or("");
                let extra_meta: Vec<(String, String)> = metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let (dt_id, meta) = self.resolve_spec_field_type_and_meta(
                    col_name,
                    data_type,
                    *nullable,
                    &extra_meta,
                )?;
                let pos = position
                    .as_ref()
                    .map(|p| self.translate_column_position(p))
                    .transpose()?;
                Ok(ColumnChangeCmd::Add {
                    path: intern_path(self, path)?,
                    data_type: dt_id,
                    metadata: meta,
                    nullable: *nullable,
                    comment: self.intern_opt_str(comment.as_deref())?,
                    default_sql: self.intern_opt_str(default.as_deref())?,
                    position: pos,
                })
            }
            spec::ColumnChange::Rename { path, name } => Ok(ColumnChangeCmd::Rename {
                path: intern_path(self, path)?,
                new_name: self.intern(name)?,
            }),
            spec::ColumnChange::Comment { path, comment } => Ok(ColumnChangeCmd::UpdateComment {
                path: intern_path(self, path)?,
                comment: self.intern_opt_str(comment.as_deref())?,
            }),
            spec::ColumnChange::Nullability { path, nullable } => {
                Ok(ColumnChangeCmd::UpdateNullability {
                    path: intern_path(self, path)?,
                    nullable: *nullable,
                })
            }
            spec::ColumnChange::Position { path, position } => {
                let pos = self.translate_column_position(position)?;
                Ok(ColumnChangeCmd::UpdatePosition {
                    path: intern_path(self, path)?,
                    position: pos,
                })
            }
            spec::ColumnChange::Drop { path, if_exists } => Ok(ColumnChangeCmd::Drop {
                path: intern_path(self, path)?,
                if_exists: *if_exists,
            }),
        }
    }

    fn translate_alter_table_op(
        &mut self,
        op: &spec::AlterTableOperation,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<AlterTableOpCmd> {
        match op {
            spec::AlterTableOperation::AlterSnapshotReference { operation } => {
                let mapped = match operation {
                    spec::SnapshotReferenceOperation::Create {
                        name,
                        kind,
                        mode,
                        snapshot_id,
                        max_ref_age_ms,
                        min_snapshots_to_keep,
                        max_snapshot_age_ms,
                    } => SnapshotReferenceOpCmd::Create {
                        name: self.intern(name)?,
                        reference_type: match kind {
                            spec::SnapshotReferenceType::Branch => SnapshotReferenceTypeCmd::Branch,
                            spec::SnapshotReferenceType::Tag => SnapshotReferenceTypeCmd::Tag,
                        },
                        mode: match mode {
                            spec::SnapshotReferenceCreateMode::Create => {
                                SnapshotReferenceCreateModeCmd::Create
                            }
                            spec::SnapshotReferenceCreateMode::CreateIfNotExists => {
                                SnapshotReferenceCreateModeCmd::CreateIfNotExists
                            }
                            spec::SnapshotReferenceCreateMode::CreateOrReplace => {
                                SnapshotReferenceCreateModeCmd::CreateOrReplace
                            }
                            spec::SnapshotReferenceCreateMode::Replace => {
                                SnapshotReferenceCreateModeCmd::Replace
                            }
                        },
                        snapshot_id: *snapshot_id,
                        max_ref_age_ms: *max_ref_age_ms,
                        min_snapshots_to_keep: *min_snapshots_to_keep,
                        max_snapshot_age_ms: *max_snapshot_age_ms,
                    },
                    spec::SnapshotReferenceOperation::Drop {
                        name,
                        kind,
                        if_exists,
                    } => SnapshotReferenceOpCmd::Drop {
                        name: self.intern(name)?,
                        reference_type: match kind {
                            spec::SnapshotReferenceType::Branch => SnapshotReferenceTypeCmd::Branch,
                            spec::SnapshotReferenceType::Tag => SnapshotReferenceTypeCmd::Tag,
                        },
                        if_exists: *if_exists,
                    },
                };
                Ok(AlterTableOpCmd::AlterSnapshotReference { operation: mapped })
            }
            spec::AlterTableOperation::AlterIdentifierFields { names, drop } => {
                let mut mapped = Vec::with_capacity(names.len());
                for n in names {
                    mapped.push(self.intern_object_name(n)?);
                }
                Ok(AlterTableOpCmd::AlterIdentifierFields {
                    names: mapped,
                    drop: *drop,
                })
            }
            spec::AlterTableOperation::AlterPartitionSpec { add, drop } => {
                let mapped_add = match add {
                    Some((expr, name)) => Some((
                        self.translate_partition_transform(expr)?,
                        self.intern_opt_str(name.as_deref())?,
                    )),
                    None => None,
                };
                let mapped_drop = drop
                    .as_ref()
                    .map(|e| self.translate_partition_transform(e))
                    .transpose()?;
                Ok(AlterTableOpCmd::AlterPartitionSpec {
                    add: mapped_add,
                    drop: mapped_drop,
                })
            }
            spec::AlterTableOperation::SetWriteOrder {
                order,
                distribution,
            } => {
                let mut items = Vec::with_capacity(order.len());
                for item in order {
                    let field = self.translate_partition_transform(&item.child)?;
                    let ascending = !matches!(item.direction, spec::SortDirection::Descending);
                    let nulls_first = match item.null_ordering {
                        spec::NullOrdering::NullsFirst => true,
                        spec::NullOrdering::NullsLast => false,
                        spec::NullOrdering::Unspecified => ascending,
                    };
                    items.push(CommandSortOrder {
                        field,
                        ascending,
                        nulls_first,
                    });
                }
                Ok(AlterTableOpCmd::SetWriteOrder {
                    order: items,
                    distribution: self.intern_opt_str(distribution.as_deref())?,
                })
            }
            spec::AlterTableOperation::SetLocation { location } => {
                Ok(AlterTableOpCmd::SetLocation {
                    location: self.intern(location)?,
                })
            }
            spec::AlterTableOperation::RenameTable { name } => Ok(AlterTableOpCmd::RenameTable {
                name: self.intern_object_name(name)?,
            }),
            spec::AlterTableOperation::Unknown => Ok(AlterTableOpCmd::Unknown),
            spec::AlterTableOperation::ReplaceColumns { columns } => {
                let mut out = Vec::with_capacity(columns.len());
                for c in columns {
                    out.push(self.translate_column_change(c)?);
                }
                Ok(AlterTableOpCmd::ReplaceColumns { columns: out })
            }
            spec::AlterTableOperation::AlterColumns { changes } => {
                let mut out = Vec::with_capacity(changes.len());
                for c in changes {
                    out.push(self.translate_column_change(c)?);
                }
                Ok(AlterTableOpCmd::AlterColumns { changes: out })
            }
            spec::AlterTableOperation::SetTableProperties { properties } => {
                Ok(AlterTableOpCmd::SetTableProperties {
                    properties: self.intern_command_options(properties)?,
                })
            }
            spec::AlterTableOperation::UnsetTableProperties { keys, if_exists } => {
                let mut out = Vec::with_capacity(keys.len());
                for k in keys {
                    out.push(self.intern(k)?);
                }
                Ok(AlterTableOpCmd::UnsetTableProperties {
                    keys: out,
                    if_exists: *if_exists,
                })
            }
            spec::AlterTableOperation::AlterColumnType { name, data_type } => {
                let col_name = name.parts().last().map(AsRef::as_ref).unwrap_or("");
                let (dt_id, meta) =
                    self.resolve_spec_field_type_and_meta(col_name, data_type, true, &[])?;
                Ok(AlterTableOpCmd::AlterColumnType {
                    name: self.intern_object_name(name)?,
                    data_type: dt_id,
                    metadata: meta,
                })
            }
            spec::AlterTableOperation::AlterColumnDefault { name, default } => {
                Ok(AlterTableOpCmd::AlterColumnDefault {
                    name: self.intern_object_name(name)?,
                    default_sql: self.intern_opt_str(default.as_deref())?,
                })
            }
            spec::AlterTableOperation::SyncIdentity { name } => Ok(AlterTableOpCmd::SyncIdentity {
                name: self.intern_object_name(name)?,
            }),
            spec::AlterTableOperation::DropCheckConstraint { name, if_exists } => {
                Ok(AlterTableOpCmd::DropCheckConstraint {
                    name: self.intern(name.as_ref())?,
                    if_exists: *if_exists,
                })
            }
            spec::AlterTableOperation::AddCheckConstraint { name, expression } => {
                let expr_id = self.translate_expression(&expression.expr, plan_id)?;
                let source = self.intern_opt_str(expression.source.as_deref())?;
                Ok(AlterTableOpCmd::AddCheckConstraint {
                    name: self.intern(name.as_ref())?,
                    expression: expr_id,
                    source,
                })
            }
            spec::AlterTableOperation::ClusterBy { columns } => {
                let mut out = Vec::with_capacity(columns.len());
                for col in columns {
                    out.push(self.intern_object_name(col)?);
                }
                Ok(AlterTableOpCmd::ClusterBy { columns: out })
            }
        }
    }

    fn set_root_command(&mut self, kind: CommandKind, origin: Origin) -> PlanServiceResult<()> {
        let cmd_id = self
            .graph
            .add_command(Command::new(kind, origin))
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        self.graph
            .set_command_root(cmd_id)
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        Ok(())
    }

    /// Exhaustively translates every `spec::CommandNode` variant into a native `PlanGraph`
    /// command representation with zero generic action payloads or spec fallbacks.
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
                    CommandKind::ShowString {
                        input,
                        num_rows: show.num_rows as u32,
                        truncate: show.truncate as u32,
                        vertical: show.vertical,
                    },
                    origin,
                )
            }
            spec::CommandNode::HtmlString(html) => {
                let origin = self.origins.record("HtmlString", plan_id);
                let input = self.translate_query(&html.input)?;
                self.set_root_command(
                    CommandKind::HtmlString {
                        input,
                        num_rows: html.num_rows as u32,
                        truncate: html.truncate as u32,
                    },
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
                    CommandKind::Explain {
                        mode: convert_explain_mode(mode),
                        target,
                    },
                    origin,
                )
            }
            spec::CommandNode::WithRelations { root, references } => {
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
                    wrapped_def.input =
                        Box::new(spec::QueryPlan::new(spec::QueryNode::WithRelations {
                            root: wrapped_def.input,
                            references: references.clone(),
                        }));
                    let rewritten =
                        spec::CommandPlan::new(spec::CommandNode::CreateTemporaryView {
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
                                references: references.clone(),
                            })),
                            alias,
                        },
                        spec::MergeSource::Table { name, alias } => {
                            let read = spec::QueryPlan::new(spec::QueryNode::Read {
                                read_type: spec::ReadType::NamedTable(Box::new(
                                    spec::ReadNamedTable {
                                        name,
                                        temporal: None,
                                        sample: None,
                                        options: Vec::new(),
                                    },
                                )),
                                is_streaming: false,
                            });
                            spec::MergeSource::Query {
                                input: Box::new(spec::QueryPlan::new(
                                    spec::QueryNode::WithRelations {
                                        root: Box::new(read),
                                        references: references.clone(),
                                    },
                                )),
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
                        let mut rel_map: Vec<Option<sail_plan_core::graph::RelationId>> = (0
                            ..rel_count)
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
                            cmd_mut.kind = remapped;
                        }
                    }
                }
                Ok(())
            }

            // --- Native DML ---
            spec::CommandNode::Delete {
                table,
                table_alias,
                condition,
            } => {
                let origin = self.origins.record("Delete", plan_id);
                let table_syms = self.intern_object_name(table)?;
                let alias_sym = self.intern_opt_str(table_alias.as_ref().map(AsRef::as_ref))?;
                let target = self.translate_dml_named_table(table, table_alias.as_ref(), origin)?;
                let cond_expr = condition
                    .as_ref()
                    .map(|c| self.translate_expression(&c.expr, plan_id))
                    .transpose()?;
                let cond_source =
                    self.intern_opt_str(condition.as_ref().and_then(|c| c.source.as_deref()))?;
                let site = self.alloc_site()?;
                self.set_root_command(
                    CommandKind::Dml(DmlCommand::Delete {
                        site,
                        table: table_syms,
                        table_alias: alias_sym,
                        target,
                        condition: cond_expr,
                        condition_source: cond_source,
                    }),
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
                let table_syms = self.intern_object_name(table)?;
                let alias_sym = self.intern_opt_str(table_alias.as_ref().map(AsRef::as_ref))?;
                let target = self.translate_dml_named_table(table, table_alias.as_ref(), origin)?;
                let cond_expr = condition
                    .as_ref()
                    .map(|c| self.translate_expression(&c.expr, plan_id))
                    .transpose()?;
                let cond_source =
                    self.intern_opt_str(condition.as_ref().and_then(|c| c.source.as_deref()))?;
                let dml_assignments = self.translate_dml_assignments(assignments, plan_id)?;
                let site = self.alloc_site()?;
                self.set_root_command(
                    CommandKind::Dml(DmlCommand::Update {
                        site,
                        table: table_syms,
                        table_alias: alias_sym,
                        target,
                        condition: cond_expr,
                        condition_source: cond_source,
                        assignments: dml_assignments,
                    }),
                    origin,
                )
            }
            spec::CommandNode::MergeInto(merge) => {
                let origin = self.origins.record("MergeInto", plan_id);
                let target_table = self.intern_object_name(&merge.target)?;
                let target_alias =
                    self.intern_opt_str(merge.target_alias.as_ref().map(AsRef::as_ref))?;
                let target = self.translate_dml_named_table(
                    &merge.target,
                    merge.target_alias.as_ref(),
                    origin,
                )?;
                let (source, source_alias) = match &merge.source {
                    spec::MergeSource::Table { name, alias } => {
                        let rel = self.translate_dml_named_table(name, alias.as_ref(), origin)?;
                        let sa = self.intern_opt_str(alias.as_ref().map(AsRef::as_ref))?;
                        (rel, sa)
                    }
                    spec::MergeSource::Query { input, alias } => {
                        let q = self.translate_query(input)?;
                        let effective_alias = alias.as_ref().map(AsRef::as_ref).or_else(|| {
                            if let spec::QueryNode::SubqueryAlias { alias: inner, .. } = &input.node
                            {
                                Some(inner.as_ref())
                            } else {
                                None
                            }
                        });
                        let sa = self.intern_opt_str(effective_alias)?;
                        let rel = if let Some(alias_id) = alias {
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
                        (rel, sa)
                    }
                };
                let match_condition =
                    self.translate_expression(&merge.on_condition.expr, plan_id)?;
                let match_condition_source =
                    self.intern_opt_str(merge.on_condition.source.as_deref())?;
                let mut clauses = Vec::with_capacity(merge.clauses.len());
                for clause in &merge.clauses {
                    let translated = match clause {
                        spec::MergeClause::Matched(c) => {
                            let cond = c
                                .condition
                                .as_ref()
                                .map(|cond| self.translate_expression(&cond.expr, plan_id))
                                .transpose()?;
                            let cond_src = self.intern_opt_str(
                                c.condition.as_ref().and_then(|x| x.source.as_deref()),
                            )?;
                            let action = match &c.action {
                                spec::MergeMatchedAction::Delete => MergeActionKind::Delete,
                                spec::MergeMatchedAction::UpdateAll => MergeActionKind::UpdateAll,
                                spec::MergeMatchedAction::UpdateSet(assignments) => {
                                    MergeActionKind::UpdateSet(
                                        self.translate_dml_assignments(assignments, plan_id)?,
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
                            let cond_src = self.intern_opt_str(
                                c.condition.as_ref().and_then(|x| x.source.as_deref()),
                            )?;
                            let action = match &c.action {
                                spec::MergeNotMatchedByTargetAction::InsertAll => {
                                    MergeActionKind::InsertAll
                                }
                                spec::MergeNotMatchedByTargetAction::InsertColumns {
                                    columns,
                                    values,
                                } => {
                                    let mut col_syms = Vec::with_capacity(columns.len());
                                    for col in columns {
                                        col_syms.push(self.intern_object_name(col)?);
                                    }
                                    let mut val_exprs = Vec::with_capacity(values.len());
                                    for val in values {
                                        val_exprs.push(self.translate_expression(val, plan_id)?);
                                    }
                                    MergeActionKind::InsertColumns {
                                        columns: col_syms,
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
                            let cond_src = self.intern_opt_str(
                                c.condition.as_ref().and_then(|x| x.source.as_deref()),
                            )?;
                            let action = match &c.action {
                                spec::MergeNotMatchedBySourceAction::Delete => {
                                    MergeActionKind::Delete
                                }
                                spec::MergeNotMatchedBySourceAction::UpdateSet(assignments) => {
                                    MergeActionKind::UpdateSet(
                                        self.translate_dml_assignments(assignments, plan_id)?,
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
                let site = self.alloc_site()?;
                self.set_root_command(
                    CommandKind::Dml(DmlCommand::Merge {
                        site,
                        target_table,
                        target_alias,
                        source_alias,
                        target,
                        source,
                        match_condition,
                        match_condition_source,
                        clauses,
                        with_schema_evolution: merge.with_schema_evolution,
                    }),
                    origin,
                )
            }

            // --- Session Commands ---
            spec::CommandNode::CurrentCatalog => {
                let origin = self.origins.record("CurrentCatalog", plan_id);
                let site = self.alloc_site()?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::CurrentCatalog { site }),
                    origin,
                )
            }
            spec::CommandNode::SetCurrentCatalog { catalog } => {
                let origin = self.origins.record("SetCurrentCatalog", plan_id);
                let site = self.alloc_site()?;
                let catalog = self.intern(catalog.as_ref())?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::SetCurrentCatalog { site, catalog }),
                    origin,
                )
            }
            spec::CommandNode::CurrentDatabase => {
                let origin = self.origins.record("CurrentDatabase", plan_id);
                let site = self.alloc_site()?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::CurrentDatabase { site }),
                    origin,
                )
            }
            spec::CommandNode::SetCurrentDatabase { database } => {
                let origin = self.origins.record("SetCurrentDatabase", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::SetCurrentDatabase { site, database }),
                    origin,
                )
            }
            spec::CommandNode::SetCurrentNamespace { name } => {
                let origin = self.origins.record("SetCurrentNamespace", plan_id);
                let site = self.alloc_site()?;
                let name = self.intern_object_name(name)?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::SetCurrentNamespace { site, name }),
                    origin,
                )
            }
            spec::CommandNode::SetVariable { variable, value } => {
                let origin = self.origins.record("SetVariable", plan_id);
                let site = self.alloc_site()?;
                let variable = self.intern(variable)?;
                let value = self.intern(value)?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::SetVariable {
                        site,
                        variable,
                        value,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ResetVariable { variable } => {
                let origin = self.origins.record("ResetVariable", plan_id);
                let site = self.alloc_site()?;
                let variable = self.intern_opt_str(variable.as_deref())?;
                self.set_root_command(
                    CommandKind::Session(SessionCommand::ResetVariable { site, variable }),
                    origin,
                )
            }

            // --- Catalog / Database / Table / View / Function Commands ---
            spec::CommandNode::ListCatalogs { pattern } => {
                let origin = self.origins.record("ListCatalogs", plan_id);
                let site = self.alloc_site()?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ListCatalogs { site, pattern }),
                    origin,
                )
            }
            spec::CommandNode::CreateCatalog {
                catalog,
                definition,
            } => {
                let origin = self.origins.record("CreateCatalog", plan_id);
                let site = self.alloc_site()?;
                let catalog = self.intern(catalog.as_ref())?;
                let options = self.intern_command_options(&definition.options)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateCatalog {
                        site,
                        catalog,
                        options,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DescribeCatalog { catalog, extended } => {
                let origin = self.origins.record("DescribeCatalog", plan_id);
                let site = self.alloc_site()?;
                let catalog = self.intern_object_name(catalog)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DescribeCatalog {
                        site,
                        catalog,
                        extended: *extended,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CommentOnCatalog { catalog, value } => {
                let origin = self.origins.record("CommentOnCatalog", plan_id);
                let site = self.alloc_site()?;
                let catalog = self.intern_object_name(catalog)?;
                let value = self.intern_opt_str(value.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnCatalog {
                        site,
                        catalog,
                        value,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ListDatabases { qualifier, pattern } => {
                let origin = self.origins.record("ListDatabases", plan_id);
                let site = self.alloc_site()?;
                let qualifier = self.intern_opt_object_name(qualifier.as_ref())?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ListDatabases {
                        site,
                        qualifier,
                        pattern,
                    }),
                    origin,
                )
            }
            spec::CommandNode::GetDatabase { database } => {
                let origin = self.origins.record("GetDatabase", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::GetDatabase { site, database }),
                    origin,
                )
            }
            spec::CommandNode::DatabaseExists { database } => {
                let origin = self.origins.record("DatabaseExists", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DatabaseExists { site, database }),
                    origin,
                )
            }
            spec::CommandNode::CreateDatabase {
                database,
                definition,
            } => {
                let origin = self.origins.record("CreateDatabase", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                let comment = self.intern_opt_str(definition.comment.as_deref())?;
                let location = self.intern_opt_str(definition.location.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateDatabase {
                        site,
                        database,
                        if_not_exists: definition.if_not_exists,
                        comment,
                        location,
                        properties,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DropDatabase {
                database,
                if_exists,
                cascade,
            } => {
                let origin = self.origins.record("DropDatabase", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DropDatabase {
                        site,
                        database,
                        if_exists: *if_exists,
                        cascade: *cascade,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DescribeDatabase { database, extended } => {
                let origin = self.origins.record("DescribeDatabase", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DescribeDatabase {
                        site,
                        database,
                        extended: *extended,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CommentOnDatabase { database, value } => {
                let origin = self.origins.record("CommentOnDatabase", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_object_name(database)?;
                let value = self.intern_opt_str(value.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnDatabase {
                        site,
                        database,
                        value,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ShowTables { database, pattern } => {
                let origin = self.origins.record("ShowTables", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_opt_object_name(database.as_ref())?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ShowTables {
                        site,
                        database,
                        pattern,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ShowTableExtended { database, pattern } => {
                let origin = self.origins.record("ShowTableExtended", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_opt_object_name(database.as_ref())?;
                let pattern = self.intern(pattern)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ShowTableExtended {
                        site,
                        database,
                        pattern,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ListTables { database, pattern } => {
                let origin = self.origins.record("ListTables", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_opt_object_name(database.as_ref())?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ListTables {
                        site,
                        database,
                        pattern,
                    }),
                    origin,
                )
            }
            spec::CommandNode::GetTable { table } => {
                let origin = self.origins.record("GetTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::GetTable { site, table }),
                    origin,
                )
            }
            spec::CommandNode::TableExists { table } => {
                let origin = self.origins.record("TableExists", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::TableExists { site, table }),
                    origin,
                )
            }
            spec::CommandNode::ListColumns { table } => {
                let origin = self.origins.record("ListColumns", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ListColumns { site, table }),
                    origin,
                )
            }
            spec::CommandNode::ShowPartitions { table, partition } => {
                let origin = self.origins.record("ShowPartitions", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ShowPartitions {
                        site,
                        table,
                        partition,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ShowTableProperties { table, property } => {
                let origin = self.origins.record("ShowTableProperties", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let property = self.intern_opt_str(property.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ShowTableProperties {
                        site,
                        table,
                        property,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ShowCreateTable { table, as_serde } => {
                let origin = self.origins.record("ShowCreateTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ShowCreateTable {
                        site,
                        table,
                        as_serde: *as_serde,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DescribeTable {
                table,
                extended,
                partition,
                column,
            } => {
                let origin = self.origins.record("DescribeTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                let column = self.intern_opt_object_name(column.as_ref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DescribeTable {
                        site,
                        table,
                        extended: *extended,
                        partition,
                        column,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DescribeQuery { query } => {
                let origin = self.origins.record("DescribeQuery", plan_id);
                let site = self.alloc_site()?;
                let query = self.translate_query(query)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DescribeQuery { site, query }),
                    origin,
                )
            }
            spec::CommandNode::CreateTable { table, definition } => {
                let origin = self.origins.record("CreateTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let definition = self.translate_table_definition(definition)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateTable {
                        site,
                        table,
                        definition,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CreateTableAsSelect {
                table,
                definition,
                query,
            } => {
                let origin = self.origins.record("CreateTableAsSelect", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let definition = self.translate_table_definition(definition)?;
                let query = self.translate_query(query)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateTableAsSelect {
                        site,
                        table,
                        definition,
                        query,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CreateTableLike {
                table,
                source,
                definition,
            } => {
                let origin = self.origins.record("CreateTableLike", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let source = self.intern_object_name(source)?;
                let definition = self.translate_table_definition(definition)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateTableLike {
                        site,
                        table,
                        source,
                        definition,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CloneTable {
                table,
                source,
                temporal,
                definition,
            } => {
                let origin = self.origins.record("CloneTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let source = self.intern_object_name(source)?;
                let temporal = match temporal.as_deref() {
                    Some(spec::TableTemporal::Version { value }) => {
                        Some(CommandTemporal::Version {
                            value: self.translate_expression(value, plan_id)?,
                        })
                    }
                    Some(spec::TableTemporal::Timestamp { value }) => {
                        Some(CommandTemporal::Timestamp {
                            value: self.translate_expression(value, plan_id)?,
                        })
                    }
                    None => None,
                };
                let definition = self.translate_table_definition(definition)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CloneTable {
                        site,
                        table,
                        source,
                        temporal,
                        definition,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ConvertToDelta {
                table,
                collect_stats,
                partition_by,
            } => {
                let origin = self.origins.record("ConvertToDelta", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let mut cols = Vec::with_capacity(partition_by.len());
                for c in partition_by {
                    cols.push(self.translate_table_column_def(c)?);
                }
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ConvertToDelta {
                        site,
                        table,
                        collect_stats: *collect_stats,
                        partition_by: cols,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DropTable {
                table,
                if_exists,
                purge,
            } => {
                let origin = self.origins.record("DropTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DropTable {
                        site,
                        table,
                        if_exists: *if_exists,
                        purge: *purge,
                    }),
                    origin,
                )
            }
            spec::CommandNode::TruncateTable { table, partition } => {
                let origin = self.origins.record("TruncateTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::TruncateTable {
                        site,
                        table,
                        partition,
                    }),
                    origin,
                )
            }
            spec::CommandNode::AlterTable {
                table,
                if_exists,
                operation,
            } => {
                let origin = self.origins.record("AlterTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let operation = self.translate_alter_table_op(operation, plan_id)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::AlterTable {
                        site,
                        table,
                        if_exists: *if_exists,
                        operation,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CommentOnTable { table, value } => {
                let origin = self.origins.record("CommentOnTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let value = self.intern_opt_str(value.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnTable { site, table, value }),
                    origin,
                )
            }
            spec::CommandNode::CommentOnColumn { column, value } => {
                let origin = self.origins.record("CommentOnColumn", plan_id);
                let site = self.alloc_site()?;
                let column = self.intern_object_name(column)?;
                let value = self.intern_opt_str(value.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnColumn {
                        site,
                        column,
                        value,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ListViews { database, pattern } => {
                let origin = self.origins.record("ListViews", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_opt_object_name(database.as_ref())?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ListViews {
                        site,
                        database,
                        pattern,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CreateView { view, definition } => {
                let origin = self.origins.record("CreateView", plan_id);
                let site = self.alloc_site()?;
                let view = self.intern_object_name(view)?;
                let definition_sql = self.intern(&definition.definition)?;
                let input = self.translate_query(&definition.input)?;
                let columns = self.translate_view_columns(definition.columns.as_deref())?;
                let comment = self.intern_opt_str(definition.comment.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateView {
                        site,
                        view,
                        definition_sql,
                        input,
                        columns,
                        if_not_exists: definition.if_not_exists,
                        replace: definition.replace,
                        comment,
                        properties,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DropView { view, if_exists } => {
                let origin = self.origins.record("DropView", plan_id);
                let site = self.alloc_site()?;
                let view = self.intern_object_name(view)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DropView {
                        site,
                        view,
                        if_exists: *if_exists,
                    }),
                    origin,
                )
            }
            spec::CommandNode::AlterView {
                view,
                if_exists,
                operation,
            } => {
                let origin = self.origins.record("AlterView", plan_id);
                let site = self.alloc_site()?;
                let view = self.intern_object_name(view)?;
                let operation = match operation {
                    spec::AlterViewOperation::Unknown => AlterViewOpCmd::Unknown,
                };
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::AlterView {
                        site,
                        view,
                        if_exists: *if_exists,
                        operation,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CreateTemporaryView {
                view,
                is_global,
                definition,
            } => {
                let origin = self.origins.record("CreateTemporaryView", plan_id);
                let site = self.alloc_site()?;
                let view = self.intern(view.as_ref())?;
                let input = self.translate_query(&definition.input)?;
                let columns = self.translate_view_columns(definition.columns.as_deref())?;
                let comment = self.intern_opt_str(definition.comment.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::CreateTemporaryView {
                        site,
                        view,
                        is_global: *is_global,
                        input,
                        columns,
                        if_not_exists: definition.if_not_exists,
                        replace: definition.replace,
                        comment,
                        properties,
                    }),
                    origin,
                )
            }
            spec::CommandNode::DropTemporaryView {
                view,
                is_global,
                if_exists,
            } => {
                let origin = self.origins.record("DropTemporaryView", plan_id);
                let site = self.alloc_site()?;
                let view = self.intern(view.as_ref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DropTemporaryView {
                        site,
                        view,
                        is_global: *is_global,
                        if_exists: *if_exists,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ShowFunctions {
                database,
                pattern,
                show_user_functions,
                show_system_functions,
            } => {
                let origin = self.origins.record("ShowFunctions", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_opt_object_name(database.as_ref())?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ShowFunctions {
                        site,
                        database,
                        pattern,
                        show_user_functions: *show_user_functions,
                        show_system_functions: *show_system_functions,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ListFunctions { database, pattern } => {
                let origin = self.origins.record("ListFunctions", plan_id);
                let site = self.alloc_site()?;
                let database = self.intern_opt_object_name(database.as_ref())?;
                let pattern = self.intern_opt_str(pattern.as_deref())?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::ListFunctions {
                        site,
                        database,
                        pattern,
                    }),
                    origin,
                )
            }
            spec::CommandNode::GetFunction { function } => {
                let origin = self.origins.record("GetFunction", plan_id);
                let site = self.alloc_site()?;
                let function = self.intern_object_name(function)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::GetFunction { site, function }),
                    origin,
                )
            }
            spec::CommandNode::FunctionExists { function } => {
                let origin = self.origins.record("FunctionExists", plan_id);
                let site = self.alloc_site()?;
                let function = self.intern_object_name(function)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::FunctionExists { site, function }),
                    origin,
                )
            }
            spec::CommandNode::DescribeFunction { function, extended } => {
                let origin = self.origins.record("DescribeFunction", plan_id);
                let site = self.alloc_site()?;
                let function = self.intern_object_name(function)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DescribeFunction {
                        site,
                        function,
                        extended: *extended,
                    }),
                    origin,
                )
            }
            spec::CommandNode::RegisterFunction(udf) => {
                let origin = self.origins.record("RegisterFunction", plan_id);
                let site = self.alloc_site()?;
                let name = self.intern(udf.function_name.as_ref())?;
                let host_udf = convert_host_inline_udf(udf)?;
                let output_type = match &host_udf.kind {
                    crate::operation::HostUdfKind::Python { output_type, .. } => {
                        Some(self.add_arrow_data_type(output_type)?)
                    }
                    crate::operation::HostUdfKind::Unsupported { .. } => None,
                };
                let handle = self
                    .catalog_state
                    .register_function_registration(HostFunctionRegistration::Scalar(host_udf));
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::RegisterFunction {
                        site,
                        name,
                        deterministic: udf.deterministic,
                        output_type,
                        registration_handle: handle.0,
                    }),
                    origin,
                )
            }
            spec::CommandNode::RegisterTableFunction(udtf) => {
                let origin = self.origins.record("RegisterTableFunction", plan_id);
                let site = self.alloc_site()?;
                let name = self.intern(udtf.function_name.as_ref())?;
                let host_udtf = convert_host_table_udf(udtf, self.graph.context().clone())?;
                let output_type = host_udtf
                    .return_type
                    .as_ref()
                    .map(|dt| self.add_arrow_data_type(dt))
                    .transpose()?;
                let handle = self
                    .catalog_state
                    .register_function_registration(HostFunctionRegistration::Table(host_udtf));
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::RegisterTableFunction {
                        site,
                        name,
                        deterministic: udtf.deterministic,
                        output_type,
                        registration_handle: handle.0,
                    }),
                    origin,
                )
            }
            spec::CommandNode::RefreshFunction { function } => {
                let origin = self.origins.record("RefreshFunction", plan_id);
                let site = self.alloc_site()?;
                let function = self.intern_object_name(function)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::RefreshFunction { site, function }),
                    origin,
                )
            }
            spec::CommandNode::DropFunction {
                function,
                if_exists,
                is_temporary,
            } => {
                let origin = self.origins.record("DropFunction", plan_id);
                let site = self.alloc_site()?;
                let function = self.intern_object_name(function)?;
                self.set_root_command(
                    CommandKind::Catalog(CatalogCommand::DropFunction {
                        site,
                        function,
                        if_exists: *if_exists,
                        is_temporary: *is_temporary,
                    }),
                    origin,
                )
            }

            // --- Write / Insert / Streaming / Checkpoint Commands ---
            spec::CommandNode::Write(write) => {
                let origin = self.origins.record("Write", plan_id);
                let site = self.alloc_site()?;
                let input = self.translate_query(&write.input)?;
                let source = self.intern_opt_str(write.source.as_deref())?;
                let save_type = match &write.save_type {
                    spec::SaveType::Path(p) => SaveTypeCmd::Path(self.intern(p)?),
                    spec::SaveType::Sink => SaveTypeCmd::Sink,
                    spec::SaveType::Table { table, save_method } => SaveTypeCmd::Table {
                        table: self.intern_object_name(table)?,
                        save_method: match save_method {
                            spec::TableSaveMethod::SaveAsTable => TableSaveMethodCmd::SaveAsTable,
                            spec::TableSaveMethod::InsertInto => TableSaveMethodCmd::InsertInto,
                        },
                    },
                };
                let mode = write.mode.as_ref().map(|m| match m {
                    spec::SaveMode::Append => SaveModeCmd::Append,
                    spec::SaveMode::Overwrite => SaveModeCmd::Overwrite,
                    spec::SaveMode::ErrorIfExists => SaveModeCmd::ErrorIfExists,
                    spec::SaveMode::IgnoreIfExists => SaveModeCmd::Ignore,
                });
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
                self.set_root_command(
                    CommandKind::Write(WriteCommand::Write {
                        site,
                        input,
                        source,
                        save_type,
                        mode,
                        sort_columns,
                        partitioning_columns,
                        clustering_columns,
                        bucket_by,
                        options,
                    }),
                    origin,
                )
            }
            spec::CommandNode::WriteTo(write_to) => {
                let origin = self.origins.record("WriteTo", plan_id);
                let site = self.alloc_site()?;
                let input = self.translate_query(&write_to.input)?;
                let provider = self.intern_opt_str(write_to.provider.as_deref())?;
                let table = self.intern_object_name(&write_to.table)?;
                let mode = match &write_to.mode {
                    spec::WriteToMode::Append => WriteToModeCmd::Append,
                    spec::WriteToMode::Create => WriteToModeCmd::Create,
                    spec::WriteToMode::CreateOrReplace => WriteToModeCmd::CreateOrReplace,
                    spec::WriteToMode::Overwrite { condition } => WriteToModeCmd::Overwrite {
                        condition: self.translate_expression(condition, plan_id)?,
                    },
                    spec::WriteToMode::OverwritePartitions => WriteToModeCmd::OverwritePartitions,
                    spec::WriteToMode::Replace => WriteToModeCmd::Replace,
                };
                let mut partitioning_columns =
                    Vec::with_capacity(write_to.partitioning_columns.len());
                for p in &write_to.partitioning_columns {
                    partitioning_columns.push(self.translate_partition_transform(p)?);
                }
                let mut clustering_columns = Vec::with_capacity(write_to.clustering_columns.len());
                for c in &write_to.clustering_columns {
                    clustering_columns.push(self.intern(c.as_ref())?);
                }
                let options = self.intern_command_options(&write_to.options)?;
                let table_properties = self.intern_command_options(&write_to.table_properties)?;
                self.set_root_command(
                    CommandKind::Write(WriteCommand::WriteTo {
                        site,
                        input,
                        provider,
                        table,
                        mode,
                        partitioning_columns,
                        clustering_columns,
                        options,
                        table_properties,
                    }),
                    origin,
                )
            }
            spec::CommandNode::WriteStream(ws) => {
                let origin = self.origins.record("WriteStream", plan_id);
                let site = self.alloc_site()?;
                let input = self.translate_query(&ws.input)?;
                let format = self.intern(&ws.format)?;
                let options = self.intern_command_options(&ws.options)?;
                let mut partitioning_column_names =
                    Vec::with_capacity(ws.partitioning_column_names.len());
                for c in &ws.partitioning_column_names {
                    partitioning_column_names.push(self.intern(c.as_ref())?);
                }
                let query_name = self.intern(&ws.query_name)?;
                let mut clustering_column_names =
                    Vec::with_capacity(ws.clustering_column_names.len());
                for c in &ws.clustering_column_names {
                    clustering_column_names.push(self.intern(c.as_ref())?);
                }
                let sink_destination = match &ws.sink_destination {
                    Some(spec::WriteStreamSinkDestination::Path { path }) => {
                        Some(WriteStreamSinkCmd::Path(self.intern(path)?))
                    }
                    Some(spec::WriteStreamSinkDestination::Table { table }) => {
                        Some(WriteStreamSinkCmd::Table(self.intern_object_name(table)?))
                    }
                    None => None,
                };
                self.set_root_command(
                    CommandKind::Write(WriteCommand::WriteStream {
                        site,
                        input,
                        format,
                        options,
                        partitioning_column_names,
                        query_name,
                        has_foreach_writer: ws.foreach_writer.is_some(),
                        has_foreach_batch: ws.foreach_batch.is_some(),
                        clustering_column_names,
                        sink_destination,
                    }),
                    origin,
                )
            }
            spec::CommandNode::InsertInto {
                input,
                table,
                mode,
                partition,
                if_not_exists,
            } => {
                let origin = self.origins.record("InsertInto", plan_id);
                let site = self.alloc_site()?;
                let input = self.translate_query(input)?;
                let table = self.intern_object_name(table)?;
                let mode = match mode {
                    spec::InsertMode::InsertByPosition { overwrite } => {
                        InsertModeCmd::InsertByPosition {
                            overwrite: *overwrite,
                        }
                    }
                    spec::InsertMode::InsertByName { overwrite } => InsertModeCmd::InsertByName {
                        overwrite: *overwrite,
                    },
                    spec::InsertMode::InsertByColumns { columns, overwrite } => {
                        let mut cols = Vec::with_capacity(columns.len());
                        for c in columns {
                            cols.push(self.intern(c.as_ref())?);
                        }
                        InsertModeCmd::InsertByColumns {
                            columns: cols,
                            overwrite: *overwrite,
                        }
                    }
                    spec::InsertMode::Replace { condition } => InsertModeCmd::Replace {
                        condition: self.translate_expression(&condition.expr, plan_id)?,
                        condition_source: self.intern_opt_str(condition.source.as_deref())?,
                    },
                    spec::InsertMode::ReplaceOn {
                        condition,
                        target_alias,
                        by_name,
                    } => InsertModeCmd::ReplaceOn {
                        condition: self.translate_expression(&condition.expr, plan_id)?,
                        condition_source: self.intern_opt_str(condition.source.as_deref())?,
                        target_alias: self
                            .intern_opt_str(target_alias.as_ref().map(AsRef::as_ref))?,
                        by_name: *by_name,
                    },
                    spec::InsertMode::ReplaceUsing { columns, by_name } => {
                        let mut cols = Vec::with_capacity(columns.len());
                        for c in columns {
                            cols.push(self.intern(c.as_ref())?);
                        }
                        InsertModeCmd::ReplaceUsing {
                            columns: cols,
                            by_name: *by_name,
                        }
                    }
                };
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_command(
                    CommandKind::Write(WriteCommand::InsertInto {
                        site,
                        input,
                        table,
                        mode,
                        partition,
                        if_not_exists: *if_not_exists,
                    }),
                    origin,
                )
            }
            spec::CommandNode::InsertOverwriteDirectory {
                input,
                local,
                location,
                file_format,
                row_format,
                options,
            } => {
                let origin = self.origins.record("InsertOverwriteDirectory", plan_id);
                let site = self.alloc_site()?;
                let input = self.translate_query(input)?;
                let location = self.intern_opt_str(location.as_deref())?;
                let file_format = self.translate_table_file_format(file_format.as_ref())?;
                let row_format = self.translate_table_row_format(row_format.as_ref())?;
                let options = self.intern_command_options(options)?;
                self.set_root_command(
                    CommandKind::Write(WriteCommand::InsertOverwriteDirectory {
                        site,
                        input,
                        local: *local,
                        location,
                        file_format,
                        row_format,
                        options,
                    }),
                    origin,
                )
            }
            spec::CommandNode::RemoteCheckpoint { relation_id, input } => {
                let origin = self.origins.record("RemoteCheckpoint", plan_id);
                let site = self.alloc_site()?;
                let relation_id = self.intern(relation_id)?;
                let input = self.translate_query(input)?;
                self.set_root_command(
                    CommandKind::Write(WriteCommand::RemoteCheckpoint {
                        site,
                        relation_id,
                        input,
                    }),
                    origin,
                )
            }

            // --- Procedure Commands ---
            spec::CommandNode::CallProcedure {
                procedure,
                arguments,
                named_arguments,
            } => {
                let origin = self.origins.record("CallProcedure", plan_id);
                let site = self.alloc_site()?;
                let procedure = self.intern_object_name(procedure)?;
                let mut args = Vec::with_capacity(arguments.len());
                for a in arguments {
                    args.push(self.translate_expression(a, plan_id)?);
                }
                let mut named = Vec::with_capacity(named_arguments.len());
                for (k, v) in named_arguments {
                    named.push((
                        self.intern(k.as_ref())?,
                        self.translate_expression(v, plan_id)?,
                    ));
                }
                self.set_root_command(
                    CommandKind::Procedure(ProcedureCommand::CallProcedure {
                        site,
                        procedure,
                        arguments: args,
                        named_arguments: named,
                    }),
                    origin,
                )
            }
            spec::CommandNode::CallTableProcedure {
                format,
                procedure,
                target,
                arguments,
            } => {
                let origin = self.origins.record("CallTableProcedure", plan_id);
                let site = self.alloc_site()?;
                let format = self.intern(format)?;
                let procedure = self.intern(procedure)?;
                let target = match target {
                    spec::LakehouseCommandTarget::Table(t) => {
                        LakehouseTargetCmd::Table(self.intern_object_name(t)?)
                    }
                    spec::LakehouseCommandTarget::Path(p) => {
                        LakehouseTargetCmd::Path(self.intern(p)?)
                    }
                };
                let mut args = Vec::with_capacity(arguments.len());
                for (k, v) in arguments {
                    args.push((
                        self.intern(k.as_ref())?,
                        self.translate_expression(v, plan_id)?,
                    ));
                }
                self.set_root_command(
                    CommandKind::Procedure(ProcedureCommand::CallTableProcedure {
                        site,
                        format,
                        procedure,
                        target,
                        arguments: args,
                    }),
                    origin,
                )
            }

            // --- Maintenance / Cache / Load / Analyze Commands ---
            spec::CommandNode::RecoverPartitions { table } => {
                let origin = self.origins.record("RecoverPartitions", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::RecoverPartitions { site, table }),
                    origin,
                )
            }
            spec::CommandNode::IsCached { table } => {
                let origin = self.origins.record("IsCached", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::IsCached { site, table }),
                    origin,
                )
            }
            spec::CommandNode::CacheTable {
                table,
                lazy,
                storage_level,
                query,
            } => {
                let origin = self.origins.record("CacheTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let storage_level = storage_level.as_ref().map(|s| StorageLevelCmd {
                    use_disk: s.use_disk,
                    use_memory: s.use_memory,
                    use_off_heap: s.use_off_heap,
                    deserialized: s.deserialized,
                    replication: s.replication as u32,
                });
                let query = query
                    .as_deref()
                    .map(|q| self.translate_query(q))
                    .transpose()?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::CacheTable {
                        site,
                        table,
                        lazy: *lazy,
                        storage_level,
                        query,
                    }),
                    origin,
                )
            }
            spec::CommandNode::UncacheTable { table, if_exists } => {
                let origin = self.origins.record("UncacheTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::UncacheTable {
                        site,
                        table,
                        if_exists: *if_exists,
                    }),
                    origin,
                )
            }
            spec::CommandNode::ClearCache => {
                let origin = self.origins.record("ClearCache", plan_id);
                let site = self.alloc_site()?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::ClearCache { site }),
                    origin,
                )
            }
            spec::CommandNode::RefreshTable { table } => {
                let origin = self.origins.record("RefreshTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::RefreshTable { site, table }),
                    origin,
                )
            }
            spec::CommandNode::RefreshByPath { path } => {
                let origin = self.origins.record("RefreshByPath", plan_id);
                let site = self.alloc_site()?;
                let path = self.intern(path)?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::RefreshByPath { site, path }),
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
                let site = self.alloc_site()?;
                let location = self.intern(location)?;
                let table = self.intern_object_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::LoadData {
                        site,
                        local: *local,
                        location,
                        table,
                        overwrite: *overwrite,
                        partition,
                    }),
                    origin,
                )
            }
            spec::CommandNode::AnalyzeTable {
                table,
                partition,
                columns,
                no_scan,
            } => {
                let origin = self.origins.record("AnalyzeTable", plan_id);
                let site = self.alloc_site()?;
                let table = self.intern_object_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                let mut cols = Vec::with_capacity(columns.len());
                for c in columns {
                    cols.push(self.intern_object_name(c)?);
                }
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::AnalyzeTable {
                        site,
                        table,
                        partition,
                        columns: cols,
                        no_scan: *no_scan,
                    }),
                    origin,
                )
            }
            spec::CommandNode::AnalyzeTables { from, no_scan } => {
                let origin = self.origins.record("AnalyzeTables", plan_id);
                let site = self.alloc_site()?;
                let from = self.intern_opt_object_name(from.as_ref())?;
                self.set_root_command(
                    CommandKind::Maintenance(MaintenanceCommand::AnalyzeTables {
                        site,
                        from,
                        no_scan: *no_scan,
                    }),
                    origin,
                )
            }
        }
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
        DataType::Dictionary { key, value } => {
            Ok(DataType::Dictionary {
                key: dt_map.get(key.0 as usize).copied().ok_or_else(|| {
                    PlanServiceError::InvalidInput("invalid data type".to_string())
                })?,
                value: dt_map.get(value.0 as usize).copied().ok_or_else(|| {
                    PlanServiceError::InvalidInput("invalid data type".to_string())
                })?,
            })
        }
        other => Ok(other.clone()),
    }
}

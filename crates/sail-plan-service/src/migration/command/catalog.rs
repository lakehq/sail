// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    AlterDatabase, AlterDatabaseOperation, AlterTable, AlterTableOperation, AlterView,
    AlterViewOperation, BucketBy, CatalogCommand, CloneTable, ColumnChange, ColumnMapping,
    ColumnPath, ColumnPosition, CommandKind, CommandSortOrder, CommentOnCatalog, CommentOnColumn,
    CommentOnDatabase, CommentOnTable, ConvertTable, CreateCatalog, CreateDatabase, CreateTable,
    CreateTableMode, CreateTemporaryView, CreateView, DatabaseExists, DescribeCatalog,
    DescribeDatabase, DescribeFunction, DescribeQuery, DescribeTable, DropDatabase, DropFunction,
    DropTable, DropTemporaryView, DropView, FunctionExists, GetDatabase, GetFunction, GetTable,
    ListCatalogs, ListColumns, ListDatabases, ListFunctions, ListTables, ListViews,
    PartitionColumn, PartitionTransform, RefreshFunction, RegisterFunction, RegisterTableFunction,
    ShowCreateTable, ShowFunctions, ShowPartitions, ShowTableExtended, ShowTableProperties,
    ShowTables, SnapshotReferenceCreateMode, SnapshotReferenceOperation, SnapshotReferenceType,
    SymbolId, TableColumnDefinition, TableColumnIdentity, TableConstraint, TableContents,
    TableDefinition, TableExists, TableFileFormat, TableLike, TableRowFormat, TableTemporal,
    ViewColumnDefinition, WriteInput, WriteOptions, WriteSortColumn,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::{
    SpecTranslator, convert_host_inline_udf, convert_host_table_udf,
};
use crate::operation::{HostFunctionRegistration, HostUdfKind};

impl SpecTranslator<'_> {
    pub(super) fn translate_partition_transform(
        &mut self,
        expr: &spec::Expr,
    ) -> PlanServiceResult<PartitionTransform> {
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
                PartitionTransform::Identity(ColumnPath::new(self.intern_object_name(name)?)),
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
                            return Ok(PartitionTransform::Year(ColumnPath::new(
                                self.intern_object_name(col)?,
                            )));
                        }
                    }
                    "month" | "months" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransform::Month(ColumnPath::new(
                                self.intern_object_name(col)?,
                            )));
                        }
                    }
                    "day" | "days" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransform::Day(ColumnPath::new(
                                self.intern_object_name(col)?,
                            )));
                        }
                    }
                    "hour" | "hours" => {
                        if let Some(col) = func.arguments.first().and_then(extract_col) {
                            return Ok(PartitionTransform::Hour(ColumnPath::new(
                                self.intern_object_name(col)?,
                            )));
                        }
                    }
                    "bucket" => {
                        if let (Some(n), Some(col)) = (
                            func.arguments.first().and_then(extract_u32),
                            func.arguments.get(1).and_then(extract_col),
                        ) {
                            return Ok(PartitionTransform::Bucket {
                                num_buckets: n,
                                column: ColumnPath::new(self.intern_object_name(col)?),
                            });
                        }
                    }
                    "truncate" => {
                        if let (Some(col), Some(w)) = (
                            func.arguments.first().and_then(extract_col),
                            func.arguments.get(1).and_then(extract_u32),
                        ) {
                            return Ok(PartitionTransform::Truncate {
                                width: w,
                                column: ColumnPath::new(self.intern_object_name(col)?),
                            });
                        }
                        if let (Some(w), Some(col)) = (
                            func.arguments.first().and_then(extract_u32),
                            func.arguments.get(1).and_then(extract_col),
                        ) {
                            return Ok(PartitionTransform::Truncate {
                                width: w,
                                column: ColumnPath::new(self.intern_object_name(col)?),
                            });
                        }
                    }
                    _ => {}
                }
                let raw = self.intern(&format!("{expr:?}"))?;
                Ok(PartitionTransform::Unsupported { name: raw })
            }
            _ => {
                let raw = self.intern(&format!("{expr:?}"))?;
                Ok(PartitionTransform::Unsupported { name: raw })
            }
        }
    }

    pub(super) fn translate_table_column_def(
        &mut self,
        col: &spec::TableColumnDefinition,
    ) -> PlanServiceResult<TableColumnDefinition> {
        let name = self.intern(&col.name)?;
        let (data_type, metadata) =
            self.resolve_spec_field_type_and_meta(&col.name, &col.data_type, col.nullable, &[])?;
        let comment = self.intern_optional_str(col.comment.as_deref())?;
        let default_sql = self.intern_optional_str(col.default.as_deref())?;
        let generated_always_as = self.intern_optional_str(col.generated_always_as.as_deref())?;
        let identity = col.identity.as_ref().map(|id| TableColumnIdentity {
            start: id.start,
            step: id.step,
            allow_explicit_insert: id.allow_explicit_insert,
        });
        Ok(TableColumnDefinition {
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

    pub(super) fn translate_write_sort_columns(
        &mut self,
        sort_orders: &[spec::SortOrder],
    ) -> PlanServiceResult<Vec<WriteSortColumn>> {
        let mut out = Vec::with_capacity(sort_orders.len());
        for order in sort_orders {
            let column = match &*order.child {
                spec::Expr::UnresolvedAttribute { name, .. } if !name.parts().is_empty() => {
                    ColumnPath::new(self.intern_object_name(name)?)
                }
                other => ColumnPath::new(vec![self.intern(&format!("{other:?}"))?]),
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

    pub(super) fn translate_table_file_format(
        &mut self,
        format: Option<&spec::TableFileFormat>,
    ) -> PlanServiceResult<Option<TableFileFormat>> {
        match format {
            Some(spec::TableFileFormat::General { format }) => Ok(Some(TableFileFormat::General {
                format: self.intern(format)?,
            })),
            Some(spec::TableFileFormat::Table {
                input_format,
                output_format,
            }) => Ok(Some(TableFileFormat::Table {
                input_format: self.intern(input_format)?,
                output_format: self.intern(output_format)?,
            })),
            None => Ok(None),
        }
    }

    pub(super) fn translate_table_row_format(
        &mut self,
        format: Option<&spec::TableRowFormat>,
    ) -> PlanServiceResult<Option<TableRowFormat>> {
        match format {
            Some(spec::TableRowFormat::Serde { name, properties }) => {
                Ok(Some(TableRowFormat::Serde {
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
            }) => Ok(Some(TableRowFormat::Delimited {
                fields_terminated_by: self.intern_optional_str(fields_terminated_by.as_deref())?,
                fields_escaped_by: self.intern_optional_str(fields_escaped_by.as_deref())?,
                collection_items_terminated_by: self
                    .intern_optional_str(collection_items_terminated_by.as_deref())?,
                map_keys_terminated_by: self
                    .intern_optional_str(map_keys_terminated_by.as_deref())?,
                lines_terminated_by: self.intern_optional_str(lines_terminated_by.as_deref())?,
                null_defined_as: self.intern_optional_str(null_defined_as.as_deref())?,
            })),
            None => Ok(None),
        }
    }

    pub(super) fn translate_bucket_by(
        &mut self,
        bucket_by: Option<&spec::SaveBucketBy>,
    ) -> PlanServiceResult<Option<BucketBy>> {
        let Some(b) = bucket_by else {
            return Ok(None);
        };
        let mut bucket_column_names = Vec::with_capacity(b.bucket_column_names.len());
        for col in &b.bucket_column_names {
            bucket_column_names.push(self.intern(col.as_ref())?);
        }
        Ok(Some(BucketBy {
            bucket_column_names,
            num_buckets: b.num_buckets as u32,
        }))
    }

    fn translate_table_definition(
        &mut self,
        def: &spec::TableDefinition,
    ) -> PlanServiceResult<(TableDefinition, CreateTableMode)> {
        let mut columns = Vec::with_capacity(def.columns.len());
        for col in &def.columns {
            columns.push(self.translate_table_column_def(col)?);
        }
        let comment = self.intern_optional_str(def.comment.as_deref())?;
        let mut constraints = Vec::with_capacity(def.constraints.len());
        for c in &def.constraints {
            match c {
                spec::TableConstraint::Unique { name, columns } => {
                    let mut cols = Vec::with_capacity(columns.len());
                    for col in columns {
                        cols.push(self.intern(col.as_ref())?);
                    }
                    constraints.push(TableConstraint::Unique {
                        name: self.intern_optional_str(name.as_ref().map(AsRef::as_ref))?,
                        columns: cols,
                    });
                }
                spec::TableConstraint::PrimaryKey { name, columns } => {
                    let mut cols = Vec::with_capacity(columns.len());
                    for col in columns {
                        cols.push(self.intern(col.as_ref())?);
                    }
                    constraints.push(TableConstraint::PrimaryKey {
                        name: self.intern_optional_str(name.as_ref().map(AsRef::as_ref))?,
                        columns: cols,
                    });
                }
            }
        }
        let location = self.intern_optional_str(def.location.as_deref())?;
        let file_format = self.translate_table_file_format(def.file_format.as_ref())?;
        let row_format = self.translate_table_row_format(def.row_format.as_ref())?;
        let mut partition_by = Vec::with_capacity(def.partition_by.len());
        for p in &def.partition_by {
            match p {
                spec::PartitionColumn::Expression(e) => {
                    partition_by.push(PartitionColumn::Transform(
                        self.translate_partition_transform(e)?,
                    ));
                }
                spec::PartitionColumn::Definition(c) => {
                    partition_by.push(PartitionColumn::Definition(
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
                    .map(|c| Ok(ColumnPath::new(self.intern_object_name(c)?)))
                    .collect::<PlanServiceResult<Vec<_>>>()
            })
            .transpose()?;
        let mode = match def.mode {
            spec::CreateTableMode::Create => CreateTableMode::Create,
            spec::CreateTableMode::CreateIfNotExists => CreateTableMode::CreateIfNotExists,
            spec::CreateTableMode::Replace => CreateTableMode::Replace,
            spec::CreateTableMode::CreateOrReplace => CreateTableMode::CreateOrReplace,
        };
        let options = self.intern_command_options(&def.options)?;
        let properties = self.intern_command_options(&def.properties)?;
        Ok((
            TableDefinition {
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
                options,
                properties,
            },
            mode,
        ))
    }

    fn translate_view_columns(
        &mut self,
        cols: Option<&[spec::ViewColumnDefinition]>,
    ) -> PlanServiceResult<Option<Vec<ViewColumnDefinition>>> {
        let Some(cols) = cols else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(cols.len());
        for col in cols {
            out.push(ViewColumnDefinition {
                name: self.intern(&col.name)?,
                comment: self.intern_optional_str(col.comment.as_deref())?,
            });
        }
        Ok(Some(out))
    }

    fn translate_column_position(
        &mut self,
        pos: &spec::ColumnPosition,
    ) -> PlanServiceResult<ColumnPosition> {
        match pos {
            spec::ColumnPosition::First => Ok(ColumnPosition::First),
            spec::ColumnPosition::After(name) => Ok(ColumnPosition::After(self.intern(name)?)),
        }
    }

    fn translate_column_change(
        &mut self,
        change: &spec::ColumnChange,
    ) -> PlanServiceResult<ColumnChange> {
        let intern_path = |this: &mut Self, path: &[String]| -> PlanServiceResult<ColumnPath> {
            let mut out = Vec::with_capacity(path.len());
            for p in path {
                out.push(this.intern(p)?);
            }
            Ok(ColumnPath::new(out))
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
                Ok(ColumnChange::Add {
                    path: intern_path(self, path)?,
                    data_type: dt_id,
                    metadata: meta,
                    nullable: *nullable,
                    comment: self.intern_optional_str(comment.as_deref())?,
                    default_sql: self.intern_optional_str(default.as_deref())?,
                    position: pos,
                })
            }
            spec::ColumnChange::Rename { path, name } => Ok(ColumnChange::Rename {
                path: intern_path(self, path)?,
                new_name: self.intern(name)?,
            }),
            spec::ColumnChange::Comment { path, comment } => Ok(ColumnChange::UpdateComment {
                path: intern_path(self, path)?,
                comment: self.intern_optional_str(comment.as_deref())?,
            }),
            spec::ColumnChange::Nullability { path, nullable } => {
                Ok(ColumnChange::UpdateNullability {
                    path: intern_path(self, path)?,
                    nullable: *nullable,
                })
            }
            spec::ColumnChange::Position { path, position } => {
                let pos = self.translate_column_position(position)?;
                Ok(ColumnChange::UpdatePosition {
                    path: intern_path(self, path)?,
                    position: pos,
                })
            }
            spec::ColumnChange::Drop { path, if_exists } => Ok(ColumnChange::Drop {
                path: intern_path(self, path)?,
                if_exists: *if_exists,
            }),
        }
    }

    fn translate_alter_table_op(
        &mut self,
        op: &spec::AlterTableOperation,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<AlterTableOperation> {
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
                    } => SnapshotReferenceOperation::Create {
                        name: self.intern(name)?,
                        reference_type: match kind {
                            spec::SnapshotReferenceType::Branch => SnapshotReferenceType::Branch,
                            spec::SnapshotReferenceType::Tag => SnapshotReferenceType::Tag,
                        },
                        mode: match mode {
                            spec::SnapshotReferenceCreateMode::Create => {
                                SnapshotReferenceCreateMode::Create
                            }
                            spec::SnapshotReferenceCreateMode::CreateIfNotExists => {
                                SnapshotReferenceCreateMode::CreateIfNotExists
                            }
                            spec::SnapshotReferenceCreateMode::CreateOrReplace => {
                                SnapshotReferenceCreateMode::CreateOrReplace
                            }
                            spec::SnapshotReferenceCreateMode::Replace => {
                                SnapshotReferenceCreateMode::Replace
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
                    } => SnapshotReferenceOperation::Drop {
                        name: self.intern(name)?,
                        reference_type: match kind {
                            spec::SnapshotReferenceType::Branch => SnapshotReferenceType::Branch,
                            spec::SnapshotReferenceType::Tag => SnapshotReferenceType::Tag,
                        },
                        if_exists: *if_exists,
                    },
                };
                Ok(AlterTableOperation::AlterSnapshotReference { operation: mapped })
            }
            spec::AlterTableOperation::AlterIdentifierFields { names, drop } => {
                let mut mapped = Vec::with_capacity(names.len());
                for n in names {
                    mapped.push(ColumnPath::new(self.intern_object_name(n)?));
                }
                Ok(AlterTableOperation::AlterIdentifierFields {
                    names: mapped,
                    drop: *drop,
                })
            }
            spec::AlterTableOperation::AlterPartitionSpec { add, drop } => {
                let mapped_add = match add {
                    Some((expr, name)) => Some((
                        self.translate_partition_transform(expr)?,
                        self.intern_optional_str(name.as_deref())?,
                    )),
                    None => None,
                };
                let mapped_drop = drop
                    .as_ref()
                    .map(|e| self.translate_partition_transform(e))
                    .transpose()?;
                Ok(AlterTableOperation::AlterPartitionSpec {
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
                Ok(AlterTableOperation::SetWriteOrder {
                    order: items,
                    distribution: self.intern_optional_str(distribution.as_deref())?,
                })
            }
            spec::AlterTableOperation::SetLocation { location } => {
                Ok(AlterTableOperation::SetLocation {
                    location: self.intern(location)?,
                })
            }
            spec::AlterTableOperation::RenameTable { name } => {
                Ok(AlterTableOperation::RenameTable {
                    name: self.intern_name(name)?,
                })
            }
            spec::AlterTableOperation::Unknown => Ok(AlterTableOperation::Unknown),
            spec::AlterTableOperation::ReplaceColumns { columns } => {
                let mut out = Vec::with_capacity(columns.len());
                for c in columns {
                    out.push(self.translate_column_change(c)?);
                }
                Ok(AlterTableOperation::ReplaceColumns { columns: out })
            }
            spec::AlterTableOperation::AlterColumns { changes } => {
                let mut out = Vec::with_capacity(changes.len());
                for c in changes {
                    out.push(self.translate_column_change(c)?);
                }
                Ok(AlterTableOperation::AlterColumns { changes: out })
            }
            spec::AlterTableOperation::SetTableProperties { properties } => {
                Ok(AlterTableOperation::SetTableProperties {
                    properties: self.intern_command_options(properties)?,
                })
            }
            spec::AlterTableOperation::UnsetTableProperties { keys, if_exists } => {
                let mut out: Vec<SymbolId> = Vec::with_capacity(keys.len());
                for k in keys {
                    out.push(self.intern(k)?);
                }
                Ok(AlterTableOperation::UnsetTableProperties {
                    keys: out,
                    if_exists: *if_exists,
                })
            }
            spec::AlterTableOperation::AlterColumnType { name, data_type } => {
                let col_name = name.parts().last().map(AsRef::as_ref).unwrap_or("");
                let (dt_id, meta) =
                    self.resolve_spec_field_type_and_meta(col_name, data_type, true, &[])?;
                Ok(AlterTableOperation::AlterColumnType {
                    name: ColumnPath::new(self.intern_object_name(name)?),
                    data_type: dt_id,
                    metadata: meta,
                })
            }
            spec::AlterTableOperation::AlterColumnDefault { name, default } => {
                Ok(AlterTableOperation::AlterColumnDefault {
                    name: ColumnPath::new(self.intern_object_name(name)?),
                    default_sql: self.intern_optional_str(default.as_deref())?,
                })
            }
            spec::AlterTableOperation::SyncIdentity { name } => {
                Ok(AlterTableOperation::SyncIdentity {
                    name: ColumnPath::new(self.intern_object_name(name)?),
                })
            }
            spec::AlterTableOperation::DropCheckConstraint { name, if_exists } => {
                Ok(AlterTableOperation::DropCheckConstraint {
                    name: self.intern(name.as_ref())?,
                    if_exists: *if_exists,
                })
            }
            spec::AlterTableOperation::AddCheckConstraint { name, expression } => {
                let expr_id = self.translate_expression(&expression.expr, plan_id)?;
                let source = self.intern_optional_str(expression.source.as_deref())?;
                Ok(AlterTableOperation::AddCheckConstraint {
                    name: self.intern(name.as_ref())?,
                    expression: expr_id,
                    source,
                })
            }
            spec::AlterTableOperation::ClusterBy { columns } => {
                let mut out = Vec::with_capacity(columns.len());
                for col in columns {
                    out.push(ColumnPath::new(self.intern_object_name(col)?));
                }
                Ok(AlterTableOperation::ClusterBy { columns: out })
            }
        }
    }

    pub(super) fn translate_catalog_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            // --- Catalogs & Databases ---
            spec::CommandNode::ListCatalogs { pattern } => {
                let origin = self.origins.record("ListCatalogs", plan_id);
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListCatalogs(ListCatalogs { pattern })),
                    origin,
                )
            }
            spec::CommandNode::CreateCatalog {
                catalog,
                definition,
            } => {
                let origin = self.origins.record("CreateCatalog", plan_id);
                let catalog = self.intern(catalog.as_ref())?;
                let options = self.intern_command_options(&definition.options)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateCatalog(CreateCatalog {
                        catalog,
                        options,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeCatalog { catalog, extended } => {
                let origin = self.origins.record("DescribeCatalog", plan_id);
                let catalog = self.intern_name(catalog)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeCatalog(DescribeCatalog {
                        catalog,
                        extended: *extended,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CommentOnCatalog { catalog, value } => {
                let origin = self.origins.record("CommentOnCatalog", plan_id);
                let catalog = self.intern_name(catalog)?;
                let value = self.intern_optional_str(value.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnCatalog(CommentOnCatalog {
                        catalog,
                        value,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ListDatabases { qualifier, pattern } => {
                let origin = self.origins.record("ListDatabases", plan_id);
                let qualifier = self.intern_optional_name(qualifier.as_ref())?;
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListDatabases(ListDatabases {
                        qualifier,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::GetDatabase { database } => {
                let origin = self.origins.record("GetDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::GetDatabase(GetDatabase { database })),
                    origin,
                )
            }
            spec::CommandNode::DatabaseExists { database } => {
                let origin = self.origins.record("DatabaseExists", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DatabaseExists(DatabaseExists {
                        database,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateDatabase {
                database,
                definition,
            } => {
                let origin = self.origins.record("CreateDatabase", plan_id);
                let database = self.intern_name(database)?;
                let comment = self.intern_optional_str(definition.comment.as_deref())?;
                let location = self.intern_optional_str(definition.location.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateDatabase(CreateDatabase {
                        database,
                        if_not_exists: definition.if_not_exists,
                        comment,
                        location,
                        properties,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AlterDatabase {
                database,
                operation,
            } => {
                let origin = self.origins.record("AlterDatabase", plan_id);
                let database = self.intern_name(database)?;
                let operation = match operation {
                    spec::AlterDatabaseOperation::SetProperties { properties } => {
                        AlterDatabaseOperation::SetProperties {
                            properties: self.intern_command_options(properties)?,
                        }
                    }
                    spec::AlterDatabaseOperation::UnsetProperties { keys, if_exists } => {
                        let mut mapped = Vec::with_capacity(keys.len());
                        for key in keys {
                            mapped.push(self.intern(key)?);
                        }
                        AlterDatabaseOperation::UnsetProperties {
                            keys: mapped,
                            if_exists: *if_exists,
                        }
                    }
                    spec::AlterDatabaseOperation::SetLocation { location } => {
                        AlterDatabaseOperation::SetLocation {
                            location: self.intern(location)?,
                        }
                    }
                };
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::AlterDatabase(AlterDatabase {
                        database,
                        operation,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropDatabase {
                database,
                if_exists,
                cascade,
            } => {
                let origin = self.origins.record("DropDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropDatabase(DropDatabase {
                        database,
                        if_exists: *if_exists,
                        cascade: *cascade,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeDatabase { database, extended } => {
                let origin = self.origins.record("DescribeDatabase", plan_id);
                let database = self.intern_name(database)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeDatabase(DescribeDatabase {
                        database,
                        extended: *extended,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CommentOnDatabase { database, value } => {
                let origin = self.origins.record("CommentOnDatabase", plan_id);
                let database = self.intern_name(database)?;
                let value = self.intern_optional_str(value.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnDatabase(CommentOnDatabase {
                        database,
                        value,
                    })),
                    origin,
                )
            }

            // --- Tables ---
            spec::CommandNode::ShowTables { database, pattern } => {
                let origin = self.origins.record("ShowTables", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowTables(ShowTables {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ShowTableExtended { database, pattern } => {
                let origin = self.origins.record("ShowTableExtended", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern(pattern)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowTableExtended(ShowTableExtended {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ListTables { database, pattern } => {
                let origin = self.origins.record("ListTables", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListTables(ListTables {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::GetTable { table } => {
                let origin = self.origins.record("GetTable", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::GetTable(GetTable { table })),
                    origin,
                )
            }
            spec::CommandNode::TableExists { table } => {
                let origin = self.origins.record("TableExists", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::TableExists(TableExists { table })),
                    origin,
                )
            }
            spec::CommandNode::ListColumns { table } => {
                let origin = self.origins.record("ListColumns", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListColumns(ListColumns { table })),
                    origin,
                )
            }
            spec::CommandNode::ShowPartitions { table, partition } => {
                let origin = self.origins.record("ShowPartitions", plan_id);
                let table = self.intern_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowPartitions(ShowPartitions {
                        table,
                        partition,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ShowTableProperties { table, property } => {
                let origin = self.origins.record("ShowTableProperties", plan_id);
                let table = self.intern_name(table)?;
                let property = self.intern_optional_str(property.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowTableProperties(
                        ShowTableProperties { table, property },
                    )),
                    origin,
                )
            }
            spec::CommandNode::ShowCreateTable { table, as_serde } => {
                let origin = self.origins.record("ShowCreateTable", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowCreateTable(ShowCreateTable {
                        table,
                        as_serde: *as_serde,
                    })),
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
                let table = self.intern_name(table)?;
                let partition = self.translate_partition_items(partition, plan_id)?;
                let column = column
                    .as_ref()
                    .map(|c| -> PlanServiceResult<_> {
                        Ok(ColumnPath::new(self.intern_object_name(c)?))
                    })
                    .transpose()?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeTable(DescribeTable {
                        table,
                        extended: *extended,
                        partition,
                        column,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeQuery { query } => {
                let origin = self.origins.record("DescribeQuery", plan_id);
                let query = self.translate_query(query)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeQuery(DescribeQuery { query })),
                    origin,
                )
            }
            spec::CommandNode::CreateTable { table, definition } => {
                let origin = self.origins.record("CreateTable", plan_id);
                let name = self.intern_name(table)?;
                let (definition, mode) = self.translate_table_definition(definition)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                        name,
                        definition,
                        mode,
                        contents: TableContents::Empty,
                        empty_result: false,
                        allow_format_path_write: false,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateTableAsSelect {
                table,
                definition,
                query,
            } => {
                let origin = self.origins.record("CreateTableAsSelect", plan_id);
                let name = self.intern_name(table)?;
                let (definition, mode) = self.translate_table_definition(definition)?;
                let relation = self.translate_query(query)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                        name,
                        definition,
                        mode,
                        contents: TableContents::Query(WriteInput {
                            relation,
                            mapping: ColumnMapping::ByPosition,
                            options: WriteOptions::default(),
                        }),
                        empty_result: false,
                        allow_format_path_write: false,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateTableLike {
                table,
                source,
                definition,
            } => {
                let origin = self.origins.record("CreateTableLike", plan_id);
                let name = self.intern_name(table)?;
                let source = self.intern_name(source)?;
                let (definition, mode) = self.translate_table_definition(definition)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateTable(CreateTable {
                        name,
                        definition,
                        mode,
                        contents: TableContents::Like(TableLike { source }),
                        empty_result: false,
                        allow_format_path_write: false,
                    })),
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
                let table = self.intern_name(table)?;
                let source = self.intern_name(source)?;
                let temporal = match temporal.as_deref() {
                    Some(spec::TableTemporal::Version { value }) => Some(TableTemporal::Version {
                        value: self.translate_expression(value, plan_id)?,
                    }),
                    Some(spec::TableTemporal::Timestamp { value }) => {
                        Some(TableTemporal::Timestamp {
                            value: self.translate_expression(value, plan_id)?,
                        })
                    }
                    None => None,
                };
                let (definition, mode) = self.translate_table_definition(definition)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CloneTable(CloneTable {
                        table,
                        source,
                        temporal,
                        mode,
                        definition,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ConvertToDelta {
                table,
                collect_stats,
                partition_by,
            } => {
                let origin = self.origins.record("ConvertToDelta", plan_id);
                let table = self.intern_name(table)?;
                let target_format = self.intern("delta")?;
                let mut cols = Vec::with_capacity(partition_by.len());
                for c in partition_by {
                    cols.push(self.translate_table_column_def(c)?);
                }
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ConvertTable(ConvertTable {
                        table,
                        target_format,
                        collect_stats: *collect_stats,
                        partition_by: cols,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropTable {
                table,
                if_exists,
                purge,
            } => {
                let origin = self.origins.record("DropTable", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropTable(DropTable {
                        table,
                        if_exists: *if_exists,
                        purge: *purge,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AlterTable {
                table,
                if_exists,
                operation,
            } => {
                let origin = self.origins.record("AlterTable", plan_id);
                let table = self.intern_name(table)?;
                let operation = self.translate_alter_table_op(operation, plan_id)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::AlterTable(AlterTable {
                        table,
                        if_exists: *if_exists,
                        operation,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CommentOnTable { table, value } => {
                let origin = self.origins.record("CommentOnTable", plan_id);
                let table = self.intern_name(table)?;
                let value = self.intern_optional_str(value.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnTable(CommentOnTable {
                        table,
                        value,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CommentOnColumn { column, value } => {
                let origin = self.origins.record("CommentOnColumn", plan_id);
                let column = ColumnPath::new(self.intern_object_name(column)?);
                let value = self.intern_optional_str(value.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CommentOnColumn(CommentOnColumn {
                        column,
                        value,
                    })),
                    origin,
                )
            }

            // --- Views ---
            spec::CommandNode::ListViews { database, pattern } => {
                let origin = self.origins.record("ListViews", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListViews(ListViews {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateView { view, definition } => {
                let origin = self.origins.record("CreateView", plan_id);
                let view = self.intern_name(view)?;
                let definition_sql = self.intern(&definition.definition)?;
                let input = self.translate_query(&definition.input)?;
                let columns = self.translate_view_columns(definition.columns.as_deref())?;
                let comment = self.intern_optional_str(definition.comment.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateView(CreateView {
                        view,
                        definition_sql,
                        input,
                        columns,
                        if_not_exists: definition.if_not_exists,
                        replace: definition.replace,
                        comment,
                        properties,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropView { view, if_exists } => {
                let origin = self.origins.record("DropView", plan_id);
                let view = self.intern_name(view)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropView(DropView {
                        view,
                        if_exists: *if_exists,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AlterView {
                view,
                if_exists,
                operation,
            } => {
                let origin = self.origins.record("AlterView", plan_id);
                let view = self.intern_name(view)?;
                let operation = match operation {
                    spec::AlterViewOperation::RenameView { name } => {
                        AlterViewOperation::RenameView {
                            name: self.intern_name(name)?,
                        }
                    }
                    spec::AlterViewOperation::Unknown => AlterViewOperation::Unknown,
                };
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::AlterView(AlterView {
                        view,
                        if_exists: *if_exists,
                        operation,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateTemporaryView {
                view,
                is_global,
                definition,
            } => {
                let origin = self.origins.record("CreateTemporaryView", plan_id);
                let view = self.intern(view.as_ref())?;
                let input = self.translate_query(&definition.input)?;
                let columns = self.translate_view_columns(definition.columns.as_deref())?;
                let comment = self.intern_optional_str(definition.comment.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateTemporaryView(
                        CreateTemporaryView {
                            view,
                            is_global: *is_global,
                            input,
                            columns,
                            if_not_exists: definition.if_not_exists,
                            replace: definition.replace,
                            comment,
                            properties,
                        },
                    )),
                    origin,
                )
            }
            spec::CommandNode::DropTemporaryView {
                view,
                is_global,
                if_exists,
            } => {
                let origin = self.origins.record("DropTemporaryView", plan_id);
                let view = self.intern(view.as_ref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropTemporaryView(DropTemporaryView {
                        view,
                        is_global: *is_global,
                        if_exists: *if_exists,
                    })),
                    origin,
                )
            }

            // --- Functions ---
            spec::CommandNode::ShowFunctions {
                database,
                pattern,
                show_user_functions,
                show_system_functions,
            } => {
                let origin = self.origins.record("ShowFunctions", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ShowFunctions(ShowFunctions {
                        database,
                        pattern,
                        show_user_functions: *show_user_functions,
                        show_system_functions: *show_system_functions,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ListFunctions { database, pattern } => {
                let origin = self.origins.record("ListFunctions", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_str(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListFunctions(ListFunctions {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::GetFunction { function } => {
                let origin = self.origins.record("GetFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::GetFunction(GetFunction { function })),
                    origin,
                )
            }
            spec::CommandNode::FunctionExists { function } => {
                let origin = self.origins.record("FunctionExists", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::FunctionExists(FunctionExists {
                        function,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DescribeFunction { function, extended } => {
                let origin = self.origins.record("DescribeFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DescribeFunction(DescribeFunction {
                        function,
                        extended: *extended,
                    })),
                    origin,
                )
            }
            spec::CommandNode::RegisterFunction(udf) => {
                let origin = self.origins.record("RegisterFunction", plan_id);
                let name = self.intern(udf.function_name.as_ref())?;
                let host_udf = convert_host_inline_udf(udf, self.graph.context())?;
                let output_type = match &host_udf.kind {
                    HostUdfKind::Python { output_type, .. } => {
                        Some(self.add_arrow_data_type(output_type)?)
                    }
                    HostUdfKind::Unsupported { .. } => None,
                };
                let handle = self
                    .catalog_state
                    .register_function_registration(HostFunctionRegistration::Scalar(host_udf))?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::RegisterFunction(RegisterFunction {
                        name,
                        deterministic: udf.deterministic,
                        output_type,
                        registration_handle: handle.0,
                    })),
                    origin,
                )
            }
            spec::CommandNode::RegisterTableFunction(udtf) => {
                let origin = self.origins.record("RegisterTableFunction", plan_id);
                let name = self.intern(udtf.function_name.as_ref())?;
                let host_udtf =
                    convert_host_table_udf(udtf, self.graph.context().clone(), self.catalog_state)?;
                let output_type = host_udtf
                    .return_type
                    .as_ref()
                    .map(|dt| self.add_arrow_data_type(dt))
                    .transpose()?;
                let handle = self
                    .catalog_state
                    .register_function_registration(HostFunctionRegistration::Table(host_udtf))?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::RegisterTableFunction(
                        RegisterTableFunction {
                            name,
                            deterministic: udtf.deterministic,
                            output_type,
                            registration_handle: handle.0,
                        },
                    )),
                    origin,
                )
            }
            spec::CommandNode::RefreshFunction { function } => {
                let origin = self.origins.record("RefreshFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::RefreshFunction(RefreshFunction {
                        function,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropFunction {
                function,
                if_exists,
                is_temporary,
            } => {
                let origin = self.origins.record("DropFunction", plan_id);
                let function = self.intern_name(function)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropFunction(DropFunction {
                        function,
                        if_exists: *if_exists,
                        is_temporary: *is_temporary,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in catalog translation".to_string(),
            )),
        }
    }
}

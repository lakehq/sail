// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion_expr::LogicalPlan;
use sail_catalog::command::{CatalogCommand, CloneTarget};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    AlterTableOptions, CatalogPartitionField, CreateTableColumnOptions, CreateTableOptions,
    PartitionTransform,
};
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

#[derive(Debug, Clone)]
pub(in super::super) struct UnresolvedPartitionField {
    pub(in super::super) column: Vec<String>,
    pub(in super::super) transform: Option<PartitionTransform>,
}

impl UnresolvedPartitionField {
    pub(in super::super) fn into_catalog_field(self) -> CatalogPartitionField {
        CatalogPartitionField {
            column: self.column.join("."),
            column_path: self.column,
            transform: self.transform,
        }
    }
}

#[derive(Clone, Copy)]
pub(in super::super) enum LayoutClause {
    Partition,
    Bucket,
    Sort,
}

impl LayoutClause {
    fn lower(self) -> &'static str {
        match self {
            Self::Partition => "partition",
            Self::Bucket => "bucket",
            Self::Sort => "sort",
        }
    }

    fn capitalized(self) -> &'static str {
        match self {
            Self::Partition => "Partition",
            Self::Bucket => "Bucket",
            Self::Sort => "Sort",
        }
    }
}

pub(in super::super) fn layout_names_match(left: &str, right: &str, case_sensitive: bool) -> bool {
    left == right || (!case_sensitive && spark_case_insensitive_name_eq(left, right))
}

pub(in super::super) fn layout_parts_match(
    left: &[String],
    right: &[String],
    case_sensitive: bool,
) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(l, r)| layout_names_match(l, r, case_sensitive))
}

pub(in super::super) fn normalize_partition_transform(
    transform: Option<PartitionTransform>,
) -> Option<PartitionTransform> {
    match transform {
        None | Some(PartitionTransform::Identity) => None,
        Some(other) => Some(other),
    }
}

#[derive(Clone, Copy)]
pub(in super::super) enum LayoutColumnLookup<'a> {
    None,
    Strict(&'a [(&'a str, &'a DataType)]),
    /// Canonicalize unambiguous matches against `columns`, while keeping unresolved names intact
    /// so path-based `SaveMode::IgnoreIfExists` writes can short-circuit when the target exists.
    BestEffort(&'a [(&'a str, &'a DataType)]),
}

impl<'a> LayoutColumnLookup<'a> {
    pub(in super::super) fn from_optional(columns: Option<&'a [(&'a str, &'a DataType)]>) -> Self {
        match columns {
            Some(columns) => Self::Strict(columns),
            None => Self::None,
        }
    }

    fn resolve(
        self,
        parts: &[String],
        case_sensitive: bool,
        clause: LayoutClause,
    ) -> PlanResult<Vec<String>> {
        match self {
            Self::None => Ok(parts.to_vec()),
            Self::Strict(columns) => {
                resolve_layout_column_path(columns.iter().copied(), parts, case_sensitive, clause)
            }
            Self::BestEffort(columns) => Ok(resolve_layout_column_path(
                columns.iter().copied(),
                parts,
                case_sensitive,
                clause,
            )
            .unwrap_or_else(|_| parts.to_vec())),
        }
    }
}

pub(in super::super) fn resolve_layout_column_path<'a, I>(
    top_fields: I,
    parts: &[String],
    case_sensitive: bool,
    clause: LayoutClause,
) -> PlanResult<Vec<String>>
where
    I: IntoIterator<Item = (&'a str, &'a DataType)>,
{
    let [first, rest @ ..] = parts else {
        return Err(PlanError::invalid(format!(
            "{} column name cannot be empty",
            clause.lower()
        )));
    };
    let display = parts.join(".");
    let mut matches = top_fields
        .into_iter()
        .filter(|(name, _)| layout_names_match(name, first, case_sensitive));
    let (top_name, mut current_type) = match (matches.next(), matches.next()) {
        (Some(matched), None) => matched,
        (Some(_), Some(_)) => {
            return Err(PlanError::analysis(format!(
                "Ambiguous {} column: {display}",
                clause.lower()
            )));
        }
        (None, _) => {
            return Err(PlanError::analysis(format!(
                "{} column not found: {display}",
                clause.capitalized()
            )));
        }
    };
    let mut resolved = Vec::with_capacity(parts.len());
    resolved.push(top_name.to_string());
    for part in rest {
        let DataType::Struct(fields) = current_type else {
            return Err(PlanError::analysis(format!(
                "{} column not found: {display}",
                clause.capitalized()
            )));
        };
        let mut child_matches = fields
            .iter()
            .filter(|f| layout_names_match(f.name(), part, case_sensitive));
        let field = match (child_matches.next(), child_matches.next()) {
            (Some(field), None) => field,
            (Some(_), Some(_)) => {
                return Err(PlanError::analysis(format!(
                    "Ambiguous {} column: {display}",
                    clause.lower()
                )));
            }
            (None, _) => {
                return Err(PlanError::analysis(format!(
                    "{} column not found: {display}",
                    clause.capitalized()
                )));
            }
        };
        resolved.push(field.name().clone());
        current_type = field.data_type();
    }
    Ok(resolved)
}

impl PlanResolver<'_> {
    fn resolve_column_change(
        &self,
        change: spec::ColumnChange,
        state: &mut PlanResolverState,
    ) -> PlanResult<spec::ColumnChange<DataType>> {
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
                let field = self.resolve_field(
                    &spec::Field {
                        name: path.last().cloned().unwrap_or_default(),
                        data_type,
                        nullable,
                        metadata: metadata.into_iter().collect(),
                    },
                    state,
                )?;
                Ok(spec::ColumnChange::Add {
                    path,
                    data_type: field.data_type().clone(),
                    metadata: field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    nullable,
                    comment,
                    default,
                    position,
                })
            }
            change => change.try_map_type(|ty| self.resolve_data_type(&ty, state)),
        }
    }

    pub(in super::super) async fn resolve_catalog_clone_table(
        &self,
        table: spec::ObjectName,
        source: spec::ObjectName,
        definition: spec::TableDefinition,
    ) -> PlanResult<LogicalPlan> {
        if !definition.columns.is_empty()
            || definition.comment.is_some()
            || !definition.constraints.is_empty()
            || definition.file_format.is_some()
            || definition.row_format.is_some()
            || !definition.partition_by.is_empty()
            || !definition.sort_by.is_empty()
            || definition.bucket_by.is_some()
            || !definition.cluster_by.is_empty()
            || !definition.options.is_empty()
            || !definition.properties.is_empty()
        {
            return Err(PlanError::unsupported(
                "SHALLOW CLONE supports only LOCATION; schema, properties and layout are inherited from the source",
            ));
        }
        let manager = self.ctx.extension::<CatalogManager>()?;
        let target = if let Some(path) = manager.delta_table_path(table.parts()).await? {
            CloneTarget::Path(path.into())
        } else {
            let default_location = self.resolve_default_table_location(&table).await?;
            CloneTarget::Table {
                name: table.into(),
                default_location,
            }
        };
        self.resolve_catalog_command(CatalogCommand::CloneTable {
            target,
            source: source.into(),
            location: definition.location,
            mode: definition.mode,
            is_external: definition.external,
        })
    }

    pub(in super::super) async fn resolve_catalog_create_table(
        &self,
        table: spec::ObjectName,
        definition: spec::TableDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TableDefinition {
            external,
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
        } = definition;

        let is_external = external || spec::has_path_or_location(location.as_deref(), &options);
        if row_format.is_some() {
            return Err(PlanError::todo("ROW FORMAT in CREATE TABLE statement"));
        }
        if !cluster_by.is_empty() {
            return Err(PlanError::todo("CLUSTER BY in CREATE TABLE statement"));
        }
        let mut columns = self.resolve_table_columns(columns, state)?;
        let constraints = self.resolve_table_constraints(constraints)?;
        let location = if let Some(location) = location {
            location
        } else {
            self.resolve_default_table_location(&table).await?
        };
        let format = self.resolve_catalog_data_source_format(file_format)?;
        let partition_by =
            self.resolve_catalog_table_partition_by(partition_by, &mut columns, state)?;
        for partition in &partition_by {
            if columns.iter().any(|column| {
                column.identity.is_some()
                    && partition.effective_column_path().as_ref()
                        == std::slice::from_ref(&column.name)
            }) {
                return Err(PlanError::invalid(format!(
                    "PARTITIONED BY IDENTITY column `{}` is not supported",
                    partition.column
                )));
            }
        }
        let column_fields = (!columns.is_empty()).then(|| {
            columns
                .iter()
                .map(|c| (c.name.as_str(), &c.data_type))
                .collect::<Vec<_>>()
        });
        let lookup = LayoutColumnLookup::from_optional(column_fields.as_deref());
        let sort_by = self.resolve_catalog_table_sort(sort_by, lookup)?;
        let bucket_by = self.resolve_catalog_table_bucket_by(bucket_by, lookup)?;
        if format.eq_ignore_ascii_case("iceberg") {
            sail_common_datafusion::catalog::validate_iceberg_partition_field_names(
                &partition_by,
                bucket_by.as_ref(),
            )
            .map_err(PlanError::analysis)?;
        }
        let properties = properties
            .into_iter()
            .chain(options.into_iter().map(|(k, v)| (format!("option.{k}"), v)))
            .collect();

        let command = CatalogCommand::CreateTable {
            table: table.into(),
            options: CreateTableOptions {
                columns,
                comment,
                constraints,
                location: Some(location),
                format,
                partition_by,
                sort_by,
                bucket_by,
                mode,
                properties,
                is_external,
                is_write_precondition: false,
            },
        };
        self.resolve_catalog_command(command)
    }

    pub(in super::super) async fn resolve_catalog_create_table_as_select(
        &self,
        table: spec::ObjectName,
        definition: spec::TableDefinition,
        query: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use super::super::write::{WriteColumnMatch, WriteMode, WritePlanBuilder, WriteTarget};
        let spec::TableDefinition {
            external,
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
        } = definition;

        let is_external = external || spec::has_path_or_location(location.as_deref(), &options);
        if row_format.is_some() {
            return Err(PlanError::todo(
                "ROW FORMAT in CREATE TABLE AS SELECT statement",
            ));
        }
        if !cluster_by.is_empty() {
            return Err(PlanError::todo(
                "CLUSTER BY in CREATE TABLE AS SELECT statement",
            ));
        }
        if !sort_by.is_empty() {
            return Err(PlanError::todo(
                "SORT_BY in CREATE TABLE AS SELECT statement",
            ));
        }
        if bucket_by.is_some() {
            return Err(PlanError::todo(
                "BUCKET_BY in CREATE TABLE AS SELECT statement",
            ));
        }
        if !constraints.is_empty() {
            return Err(PlanError::todo(
                "CONSTRAINTS in CREATE TABLE AS SELECT statement",
            ));
        }

        if !columns.is_empty() {
            // Follow Spark's semantics here, do not allow columns in CTAS
            return Err(PlanError::invalid(
                "Schema may not be specified in a Create Table As Select (CTAS) statement.",
            ));
        }

        // Column definitions are not allowed in PARTITIONED BY for CTAS.
        let partition_by_exprs = partition_by
            .into_iter()
            .map(|item| match item {
                spec::PartitionColumn::Definition(_) => Err(PlanError::invalid(
                    "column definitions are not allowed in PARTITIONED BY \
                     for CREATE TABLE AS SELECT statement",
                )),
                spec::PartitionColumn::Expression(expr) => Ok(expr),
            })
            .collect::<PlanResult<Vec<_>>>()?;

        // Rename the input using names in the PlanResolverState, opaque field ID -> fieldInfo.name
        let input = self.resolve_query_plan(query, state).await?;
        let column_names = PlanResolver::get_field_names(input.schema(), state)?;
        let input = rename_logical_plan(input, &column_names)?;
        let format = self.resolve_catalog_data_source_format(file_format)?;
        let mut write_options = options;
        if let Some(location) = location {
            write_options.push(("path".to_string(), location));
        }

        // Set write mode based on create-or-replace / if-not-exists semantics.
        let write_mode = match mode {
            spec::CreateTableMode::Create => WriteMode::ErrorIfExists,
            spec::CreateTableMode::CreateIfNotExists => WriteMode::IgnoreIfExists,
            spec::CreateTableMode::CreateOrReplace => WriteMode::Replace {
                error_if_absent: false,
            },
            spec::CreateTableMode::Replace => WriteMode::Replace {
                error_if_absent: true,
            },
        };
        let partition_by = self.resolve_write_partition_by_expressions(partition_by_exprs)?;
        let builder = WritePlanBuilder::new()
            .with_target(WriteTarget::Table {
                table,
                column_match: WriteColumnMatch::ByName,
            })
            .with_mode(write_mode)
            .with_format(format)
            .with_partition_by(partition_by)
            .with_table_properties(properties)
            .with_table_comment(comment)
            .with_table_is_external(is_external)
            .with_options(write_options);

        self.resolve_write_with_builder(input, builder, state).await
    }

    pub(in super::super) async fn resolve_default_table_location(
        &self,
        table: &spec::ObjectName,
    ) -> PlanResult<String> {
        let [qualifier @ .., last] = table.parts() else {
            return Err(PlanError::invalid("missing table name"));
        };
        let name: String = last.clone().into();
        // For characters in the table name that are not alphanumeric, `-`, or `_`,
        // replace with a fixed-width hex encoding of the Unicode code point:
        // `u+XXXX` for U+0000..U+FFFF and `U+XXXXXXXX` for U+10000..U+10FFFF.
        let name: String = name
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '-' || c == '_' {
                    c.to_string()
                } else {
                    let v = c as u32;
                    if v <= 0xFFFF {
                        format!("u+{v:04X}")
                    } else {
                        format!("U+{v:08X}")
                    }
                }
            })
            .collect();
        // We use our own logic to map tables to locations. This avoids conflicts
        // and avoids issues with special characters in table names.
        // Note that this is different from how Spark handles table locations
        // for the default catalog.
        let catalog_manager = self.ctx.extension::<CatalogManager>()?;
        let location = catalog_manager
            .get_database_by_qualifier(qualifier)
            .await?
            .location;
        // FIXME: Avoid reusing a renamed table's directory when recreating its
        // old name, while preserving the default location naming scheme.
        let (base, suffix) = match &location {
            Some(loc) => (
                loc.trim_end_matches(object_store::path::DELIMITER),
                String::new(),
            ),
            None => (
                self.config
                    .default_warehouse_directory
                    .trim_end_matches(object_store::path::DELIMITER),
                format!("-{}", uuid::Uuid::new_v4()),
            ),
        };
        Ok(format!(
            "{}{}{}{}",
            base,
            object_store::path::DELIMITER,
            name,
            suffix,
        ))
    }

    fn resolve_catalog_table_partition_by(
        &self,
        partition_by: Vec<spec::PartitionColumn>,
        columns: &mut Vec<CreateTableColumnOptions>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        let case_sensitive = self.config.case_sensitive;
        let mut unresolved = Vec::with_capacity(partition_by.len());
        for item in partition_by {
            match item {
                spec::PartitionColumn::Expression(expr) => {
                    unresolved.push(self.resolve_partition_by_expression_raw(expr)?);
                }
                spec::PartitionColumn::Definition(column) => {
                    let resolved = self.resolve_table_columns(vec![column], state)?.one()?;
                    let mut matches = columns
                        .iter()
                        .filter(|c| layout_names_match(&c.name, &resolved.name, case_sensitive));
                    let column_name = match (matches.next(), matches.next()) {
                        (Some(existing), None) => {
                            if existing.data_type != resolved.data_type {
                                return Err(PlanError::invalid(format!(
                                    "partition column '{}' has incompatible type: \
                                     column definition has {:?} but PARTITIONED BY clause has {:?}",
                                    resolved.name, existing.data_type, resolved.data_type
                                )));
                            }
                            existing.name.clone()
                        }
                        (Some(_), Some(_)) => {
                            return Err(PlanError::analysis(format!(
                                "Ambiguous partition column: {}",
                                resolved.name
                            )));
                        }
                        (None, _) => {
                            let name = resolved.name.clone();
                            columns.push(resolved);
                            name
                        }
                    };
                    unresolved.push(UnresolvedPartitionField {
                        column: vec![column_name],
                        transform: None,
                    });
                }
            }
        }
        let column_fields = (!columns.is_empty()).then(|| {
            columns
                .iter()
                .map(|c| (c.name.as_str(), &c.data_type))
                .collect::<Vec<_>>()
        });
        self.resolve_partition_fields(
            unresolved,
            LayoutColumnLookup::from_optional(column_fields.as_deref()),
        )
    }

    pub(in super::super) fn resolve_partition_fields(
        &self,
        partition_by: Vec<UnresolvedPartitionField>,
        columns: LayoutColumnLookup<'_>,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        let case_sensitive = self.config.case_sensitive;
        let mut seen: Vec<(Vec<String>, Option<PartitionTransform>)> =
            Vec::with_capacity(partition_by.len());
        let mut result = Vec::with_capacity(partition_by.len());
        for field in partition_by {
            let norm_transform = normalize_partition_transform(field.transform);
            if seen.iter().any(|(prev_parts, prev_transform)| {
                *prev_transform == norm_transform
                    && layout_parts_match(prev_parts, &field.column, case_sensitive)
            }) {
                return Err(PlanError::analysis(format!(
                    "Duplicate partition column: {}",
                    field.column.join(".")
                )));
            }
            let column_path =
                columns.resolve(&field.column, case_sensitive, LayoutClause::Partition)?;
            seen.push((field.column, norm_transform));
            result.push(CatalogPartitionField {
                column: column_path.join("."),
                column_path,
                transform: field.transform,
            });
        }
        Ok(result)
    }

    /// Resolves a table file format clause to the concrete format name to write.
    fn resolve_catalog_data_source_format(
        &self,
        file_format: Option<spec::TableFileFormat>,
    ) -> PlanResult<String> {
        use spec::TableFileFormat;

        if let Some(file_format) = file_format {
            match file_format {
                TableFileFormat::General { format } => Ok(format),
                TableFileFormat::Table { .. } => Err(PlanError::todo(
                    "STORED AS INPUTFORMAT ... OUTPUTFORMAT ... in CREATE TABLE statement",
                )),
            }
        } else {
            Ok(self.config.default_table_file_format.clone())
        }
    }

    fn resolve_table_columns(
        &self,
        columns: Vec<spec::TableColumnDefinition>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<CreateTableColumnOptions>> {
        columns
            .into_iter()
            .map(|x| {
                let spec::TableColumnDefinition {
                    name,
                    data_type,
                    nullable,
                    default,
                    comment,
                    generated_always_as,
                    identity,
                } = x;
                let field = self.resolve_field(
                    &spec::Field {
                        name: name.clone(),
                        data_type,
                        nullable,
                        metadata: vec![],
                    },
                    state,
                )?;
                let data_type = field.data_type().clone();
                let identity = Self::resolve_table_column_identity(&name, identity)?;
                if identity.is_some() && data_type != datafusion::arrow::datatypes::DataType::Int64
                {
                    return Err(PlanError::invalid(format!(
                        "identity column `{name}` must be BIGINT"
                    )));
                }
                Ok(CreateTableColumnOptions {
                    metadata: field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    name,
                    data_type,
                    nullable,
                    comment,
                    default,
                    generated_always_as,
                    identity,
                })
            })
            .collect()
    }

    fn resolve_table_column_identity(
        _name: &str,
        identity: Option<spec::TableColumnIdentity>,
    ) -> PlanResult<Option<CatalogTableColumnIdentity>> {
        identity
            .map(|identity| {
                let step = identity.step.unwrap_or(1);
                if step == 0 {
                    return Err(PlanError::invalid(
                        "INCREMENT BY value for identity column cannot be 0",
                    ));
                }
                Ok(CatalogTableColumnIdentity {
                    start: identity.start.unwrap_or(1),
                    step,
                    allow_explicit_insert: identity.allow_explicit_insert,
                    high_water_mark: None,
                })
            })
            .transpose()
    }

    fn resolve_table_constraints(
        &self,
        constraints: Vec<spec::TableConstraint>,
    ) -> PlanResult<Vec<CatalogTableConstraint>> {
        Ok(constraints
            .into_iter()
            .map(|x| match x {
                spec::TableConstraint::PrimaryKey { name, columns } => {
                    let name = name.map(|x| x.into());
                    let columns = columns.into_iter().map(|x| x.into()).collect();
                    CatalogTableConstraint::PrimaryKey { name, columns }
                }
                spec::TableConstraint::Unique { name, columns } => {
                    let name = name.map(|x| x.into());
                    let columns = columns.into_iter().map(|x| x.into()).collect();
                    CatalogTableConstraint::Unique { name, columns }
                }
            })
            .collect())
    }

    pub(in super::super) fn resolve_catalog_table_sort(
        &self,
        sort: Vec<spec::SortOrder>,
        columns: LayoutColumnLookup<'_>,
    ) -> PlanResult<Vec<CatalogTableSort>> {
        let case_sensitive = self.config.case_sensitive;
        let mut seen: Vec<(Vec<String>, Option<PartitionTransform>)> =
            Vec::with_capacity(sort.len());
        let mut result = Vec::with_capacity(sort.len());
        for x in sort {
            let spec::SortOrder {
                child,
                direction,
                null_ordering,
            } = x;
            let (parts, transform, function_name_lower) = match *child {
                spec::Expr::UnresolvedAttribute {
                    name,
                    plan_id: None,
                    is_metadata_column: false,
                } => {
                    let parts: Vec<String> = name.into();
                    if parts.is_empty() {
                        return Err(PlanError::invalid("sort column name cannot be empty"));
                    }
                    (parts, None, None)
                }
                spec::Expr::UnresolvedFunction(function) => {
                    let (parts, transform, fn_name) =
                        resolve_catalog_sort_transform_function(function)?;
                    (parts, Some(transform), Some(fn_name))
                }
                _ => {
                    return Err(PlanError::unsupported(
                        "sort column must be a column reference or transform function in CREATE TABLE statement",
                    ));
                }
            };
            let ascending = match direction {
                spec::SortDirection::Ascending | spec::SortDirection::Unspecified => true,
                spec::SortDirection::Descending => false,
            };
            if !matches!(null_ordering, spec::NullOrdering::Unspecified) {
                return Err(PlanError::unsupported(
                    "sort column null ordering in CREATE TABLE statement",
                ));
            }
            let norm_transform = normalize_partition_transform(transform);
            if seen.iter().any(|(prev_parts, prev_transform)| {
                *prev_transform == norm_transform
                    && layout_parts_match(prev_parts, &parts, case_sensitive)
            }) {
                return Err(PlanError::analysis(format!(
                    "Duplicate sort column: {}",
                    parts.join(".")
                )));
            }
            let column_path = columns.resolve(&parts, case_sensitive, LayoutClause::Sort)?;
            let resolved_col = column_path.join(".");
            seen.push((parts, norm_transform));
            let column = match transform {
                None | Some(PartitionTransform::Identity) => resolved_col,
                Some(
                    PartitionTransform::Year
                    | PartitionTransform::Month
                    | PartitionTransform::Day
                    | PartitionTransform::Hour,
                ) => {
                    let fn_name = function_name_lower.as_deref().unwrap_or("years");
                    format!("{fn_name}({resolved_col})")
                }
                Some(PartitionTransform::Bucket(num_buckets)) => {
                    format!("bucket({num_buckets}, {resolved_col})")
                }
                Some(PartitionTransform::Truncate(width)) => {
                    format!("truncate({width}, {resolved_col})")
                }
            };
            result.push(CatalogTableSort {
                column,
                column_path,
                ascending,
            });
        }
        Ok(result)
    }

    pub(in super::super) fn resolve_catalog_table_bucket_by(
        &self,
        bucket_by: Option<spec::SaveBucketBy>,
        columns: LayoutColumnLookup<'_>,
    ) -> PlanResult<Option<CatalogTableBucketBy>> {
        let Some(spec::SaveBucketBy {
            bucket_column_names,
            num_buckets,
        }) = bucket_by
        else {
            return Ok(None);
        };
        let case_sensitive = self.config.case_sensitive;
        let mut seen: Vec<String> = Vec::with_capacity(bucket_column_names.len());
        let mut resolved_columns = Vec::with_capacity(bucket_column_names.len());
        for raw_col in bucket_column_names {
            let col: String = raw_col.into();
            if seen
                .iter()
                .any(|prev| layout_names_match(prev, &col, case_sensitive))
            {
                return Err(PlanError::analysis(format!(
                    "Duplicate bucket column: {col}"
                )));
            }
            let resolved = columns
                .resolve(
                    std::slice::from_ref(&col),
                    case_sensitive,
                    LayoutClause::Bucket,
                )?
                .one()?;
            seen.push(col);
            resolved_columns.push(resolved);
        }
        Ok(Some(CatalogTableBucketBy {
            columns: resolved_columns,
            num_buckets,
        }))
    }

    pub(in super::super) async fn resolve_catalog_alter_table(
        &self,
        table: spec::ObjectName,
        if_exists: bool,
        operation: spec::AlterTableOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let options = match operation {
            spec::AlterTableOperation::AlterIdentifierFields { names, drop } => {
                AlterTableOptions::AlterIdentifierFields {
                    names: names.into_iter().map(|name| name.into()).collect(),
                    drop,
                }
            }
            spec::AlterTableOperation::AlterPartitionSpec { add, drop } => {
                AlterTableOptions::AlterPartitionSpec {
                    add: add
                        .map(|(field, name)| {
                            self.resolve_partition_by_expression(field)
                                .map(|field| (field, name))
                        })
                        .transpose()?,
                    drop: drop
                        .map(|field| self.resolve_partition_by_expression(field))
                        .transpose()?,
                }
            }
            spec::AlterTableOperation::SetWriteOrder {
                order,
                distribution,
            } => AlterTableOptions::SetWriteOrder {
                order: order
                    .into_iter()
                    .map(|order| {
                        let ascending = order.direction != spec::SortDirection::Descending;
                        let nulls_first = match order.null_ordering {
                            spec::NullOrdering::NullsFirst => true,
                            spec::NullOrdering::NullsLast => false,
                            spec::NullOrdering::Unspecified => ascending,
                        };
                        Ok(sail_common_datafusion::catalog::CatalogSortField {
                            field: self.resolve_partition_by_expression(*order.child)?,
                            ascending,
                            nulls_first,
                        })
                    })
                    .collect::<PlanResult<Vec<_>>>()?,
                distribution,
                case_sensitive: self.config.case_sensitive,
            },
            spec::AlterTableOperation::SetLocation { location } => {
                AlterTableOptions::SetLocation { location }
            }
            spec::AlterTableOperation::AlterSnapshotReference { operation } => {
                AlterTableOptions::AlterSnapshotReference { operation }
            }
            spec::AlterTableOperation::RenameTable { name } => {
                return self.resolve_catalog_command(CatalogCommand::RenameTable {
                    table: table.into(),
                    destination: name.into(),
                    if_exists,
                });
            }
            spec::AlterTableOperation::ReplaceColumns { columns } => {
                let columns = columns
                    .into_iter()
                    .map(|column| self.resolve_column_change(column, state))
                    .collect::<PlanResult<Vec<_>>>()?;
                let schema = sail_common_datafusion::column_change::replacement_schema(&columns)?;
                self.validate_delta_replacement_generated_columns(&table, &schema, state)
                    .await?;
                AlterTableOptions::ReplaceColumns {
                    fields: schema.fields().clone(),
                    case_sensitive: self.config.case_sensitive,
                }
            }
            spec::AlterTableOperation::AlterColumns { changes } => {
                AlterTableOptions::AlterColumns {
                    case_sensitive: self.config.case_sensitive,
                    changes: changes
                        .into_iter()
                        .map(|change| self.resolve_column_change(change, state))
                        .collect::<PlanResult<Vec<_>>>()?,
                }
            }
            spec::AlterTableOperation::SetTableProperties { properties } => {
                AlterTableOptions::SetTableProperties { properties }
            }
            spec::AlterTableOperation::UnsetTableProperties { keys, if_exists } => {
                AlterTableOptions::UnsetTableProperties { keys, if_exists }
            }
            spec::AlterTableOperation::AlterColumnType { name, data_type } => {
                let field = self.resolve_field(
                    &spec::Field {
                        name: String::new(),
                        data_type,
                        nullable: true,
                        metadata: vec![],
                    },
                    state,
                )?;
                AlterTableOptions::AlterColumnType {
                    name: name.into(),
                    data_type: field.data_type().clone(),
                    metadata: field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    case_sensitive: self.config.case_sensitive,
                }
            }
            spec::AlterTableOperation::AlterColumnDefault { name, default } => {
                AlterTableOptions::AlterColumnDefault {
                    name: name.into(),
                    default,
                }
            }
            spec::AlterTableOperation::DropCheckConstraint { name, if_exists } => {
                AlterTableOptions::DropCheckConstraint {
                    name: String::from(name).to_lowercase(),
                    if_exists,
                }
            }
            spec::AlterTableOperation::AddCheckConstraint { .. } => {
                return Err(PlanError::unsupported(
                    "ALTER TABLE ADD CONSTRAINT is only supported for Delta Lake tables",
                ));
            }
            spec::AlterTableOperation::Unknown => {
                return Err(PlanError::todo("unsupported ALTER TABLE operation"));
            }
        };
        self.resolve_catalog_command(CatalogCommand::AlterTable {
            table: table.into(),
            if_exists,
            options,
        })
    }
}

/// Resolves a CREATE TABLE sort transform into its column path, transform, and lowercase function name.
///
/// Supported transforms are year/month/day/hour (singular or plural), bucket(count, column),
/// and truncate(width, column) or truncate(column, width).
fn resolve_catalog_sort_transform_function(
    func: spec::UnresolvedFunction,
) -> PlanResult<(Vec<String>, PartitionTransform, String)> {
    let function_name: Vec<String> = func.function_name.into();
    let function_name = function_name.one()?;
    let function_name_lower = function_name.to_lowercase();

    match function_name_lower.as_str() {
        "year" | "years" | "month" | "months" | "day" | "days" | "hour" | "hours" => {
            if func.arguments.len() != 1 {
                return Err(PlanError::invalid(format!(
                    "{function_name} sort transform expects a single column"
                )));
            }
            let transform = match function_name_lower.as_str() {
                "year" | "years" => PartitionTransform::Year,
                "month" | "months" => PartitionTransform::Month,
                "day" | "days" => PartitionTransform::Day,
                "hour" | "hours" => PartitionTransform::Hour,
                _ => unreachable!(),
            };
            let column = extract_sort_column_from_args(&func.arguments, 0)?;
            Ok((column, transform, function_name_lower))
        }
        "bucket" => {
            let num_buckets = extract_sort_int_arg(&func.arguments, 0, "bucket count")?;
            let column = extract_sort_column_from_args(&func.arguments, 1)?;
            Ok((
                column,
                PartitionTransform::Bucket(num_buckets),
                function_name_lower,
            ))
        }
        "truncate" => {
            let (column, width) = extract_sort_truncate_args(&func.arguments)?;
            Ok((
                column,
                PartitionTransform::Truncate(width),
                function_name_lower,
            ))
        }
        _ => Err(PlanError::invalid(format!(
            "unsupported sort transform function: {function_name}"
        ))),
    }
}

fn extract_sort_truncate_args(args: &[spec::Expr]) -> PlanResult<(Vec<String>, u32)> {
    if let (Ok(column), Ok(width)) = (
        extract_sort_column_from_args(args, 0),
        extract_sort_int_arg(args, 1, "truncate width"),
    ) {
        return Ok((column, width));
    }
    if let (Ok(width), Ok(column)) = (
        extract_sort_int_arg(args, 0, "truncate width"),
        extract_sort_column_from_args(args, 1),
    ) {
        return Ok((column, width));
    }
    Err(PlanError::invalid(
        "truncate sort transform expects a column reference and an integer literal width",
    ))
}

fn extract_sort_column_from_args(args: &[spec::Expr], index: usize) -> PlanResult<Vec<String>> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "sort transform function requires argument at index {index}"
        ))
    })?;
    match arg {
        spec::Expr::UnresolvedAttribute {
            name,
            plan_id: None,
            is_metadata_column: false,
        } => {
            let name: Vec<String> = name.clone().into();
            if name.is_empty() {
                return Err(PlanError::invalid("sort column name cannot be empty"));
            }
            Ok(name)
        }
        _ => Err(PlanError::invalid(
            "sort transform function argument must be a column reference",
        )),
    }
}

fn extract_sort_int_arg(args: &[spec::Expr], index: usize, description: &str) -> PlanResult<u32> {
    let arg = args.get(index).ok_or_else(|| {
        PlanError::invalid(format!(
            "sort transform function requires {description} at index {index}"
        ))
    })?;
    let value = match arg {
        spec::Expr::Literal(lit) => match lit {
            spec::Literal::Int8 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int16 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int32 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::Int64 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            spec::Literal::UInt8 { value: Some(v) } => Ok(u32::from(*v)),
            spec::Literal::UInt16 { value: Some(v) } => Ok(u32::from(*v)),
            spec::Literal::UInt32 { value: Some(v) } => Ok(*v),
            spec::Literal::UInt64 { value: Some(v) } => u32::try_from(*v).map_err(|_| {
                PlanError::invalid(format!("{description} must be a positive integer"))
            }),
            _ => Err(PlanError::invalid(format!(
                "{description} must be an integer literal"
            ))),
        },
        _ => Err(PlanError::invalid(format!(
            "{description} must be an integer literal"
        ))),
    }?;
    if value == 0 {
        return Err(PlanError::invalid(format!(
            "{description} must be a positive integer"
        )));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{Field, Fields};
    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::config::PlanConfig;

    fn resolver_with_case_sensitivity<'a>(
        ctx: &'a SessionContext,
        case_sensitive: bool,
    ) -> PlanResult<PlanResolver<'a>> {
        let mut config = PlanConfig::new()?;
        config.case_sensitive = case_sensitive;
        Ok(PlanResolver::new(ctx, Arc::new(config)))
    }

    fn attr_expr(parts: &[&str]) -> spec::Expr {
        spec::Expr::UnresolvedAttribute {
            name: spec::ObjectName::from(
                parts.iter().map(|s| (*s).to_string()).collect::<Vec<_>>(),
            ),
            plan_id: None,
            is_metadata_column: false,
        }
    }

    fn transform_expr(func: &str, args: Vec<spec::Expr>) -> spec::Expr {
        spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
            function_name: spec::ObjectName::bare(func),
            arguments: args,
            named_arguments: vec![],
            is_distinct: false,
            is_user_defined_function: false,
            is_internal: None,
            ignore_nulls: None,
            filter: None,
            order_by: None,
        })
    }

    fn assert_err_contains<T: std::fmt::Debug>(res: PlanResult<T>, needle: &str) {
        assert!(
            matches!(&res, Err(err) if err.to_string().contains(needle)),
            "expected error containing {needle:?}, got {res:?}"
        );
    }

    #[test]
    fn resolves_layout_columns_respecting_case_sensitivity_and_nesting() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let nested_type =
            DataType::Struct(Fields::from(vec![Field::new("id", DataType::Int32, true)]));
        let dotted_type = DataType::Utf8;
        let int_type = DataType::Int32;
        let columns = [
            ("id", &int_type),
            ("nested", &nested_type),
            ("p.x", &dotted_type),
        ];

        let ci = resolver_with_case_sensitivity(&ctx, false)?;
        let part = ci.resolve_partition_fields(
            vec![
                UnresolvedPartitionField {
                    column: vec!["ID".into()],
                    transform: Some(PartitionTransform::Bucket(4)),
                },
                UnresolvedPartitionField {
                    column: vec!["NESTED".into(), "ID".into()],
                    transform: None,
                },
                UnresolvedPartitionField {
                    column: vec!["P.X".into()],
                    transform: None,
                },
            ],
            LayoutColumnLookup::Strict(&columns),
        )?;
        assert_eq!(part[0].column, "id");
        assert_eq!(part[0].transform, Some(PartitionTransform::Bucket(4)));
        assert_eq!(part[1].column, "nested.id");
        assert_eq!(part[2].column, "p.x");

        let bucket = ci.resolve_catalog_table_bucket_by(
            Some(spec::SaveBucketBy {
                bucket_column_names: vec!["ID".into()],
                num_buckets: 4,
            }),
            LayoutColumnLookup::Strict(&columns),
        )?;
        assert_eq!(bucket.map(|b| b.columns), Some(vec!["id".to_string()]));

        let sort = ci.resolve_catalog_table_sort(
            vec![
                spec::SortOrder {
                    child: Box::new(attr_expr(&["NESTED", "ID"])),
                    direction: spec::SortDirection::Descending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
                spec::SortOrder {
                    child: Box::new(transform_expr(
                        "bucket",
                        vec![
                            spec::Expr::Literal(spec::Literal::Int32 { value: Some(8) }),
                            attr_expr(&["ID"]),
                        ],
                    )),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
            ],
            LayoutColumnLookup::Strict(&columns),
        )?;
        assert_eq!(sort[0].column, "nested.id");
        assert!(!sort[0].ascending);
        assert_eq!(sort[1].column, "bucket(8, id)");

        let cs = resolver_with_case_sensitivity(&ctx, true)?;
        assert_err_contains(
            cs.resolve_partition_fields(
                vec![UnresolvedPartitionField {
                    column: vec!["ID".into()],
                    transform: None,
                }],
                LayoutColumnLookup::Strict(&columns),
            ),
            "Partition column not found: ID",
        );
        assert_err_contains(
            cs.resolve_catalog_table_bucket_by(
                Some(spec::SaveBucketBy {
                    bucket_column_names: vec!["ID".into()],
                    num_buckets: 4,
                }),
                LayoutColumnLookup::Strict(&columns),
            ),
            "Bucket column not found: ID",
        );
        assert_err_contains(
            cs.resolve_catalog_table_sort(
                vec![spec::SortOrder {
                    child: Box::new(attr_expr(&["ID"])),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                }],
                LayoutColumnLookup::Strict(&columns),
            ),
            "Sort column not found: ID",
        );
        Ok(())
    }

    #[test]
    fn rejects_unknown_ambiguous_and_duplicate_layout_columns() -> PlanResult<()> {
        let ctx = SessionContext::new();
        let int_type = DataType::Int32;
        let ts_type =
            DataType::Timestamp(datafusion::arrow::datatypes::TimeUnit::Microsecond, None);
        let ambig_columns = [("id", &int_type), ("ID", &int_type), ("ts", &ts_type)];

        let ci = resolver_with_case_sensitivity(&ctx, false)?;
        assert_err_contains(
            ci.resolve_partition_fields(
                vec![UnresolvedPartitionField {
                    column: vec!["id".into()],
                    transform: None,
                }],
                LayoutColumnLookup::Strict(&ambig_columns),
            ),
            "Ambiguous partition column: id",
        );
        assert_err_contains(
            ci.resolve_partition_fields(
                vec![UnresolvedPartitionField {
                    column: vec!["nope".into()],
                    transform: None,
                }],
                LayoutColumnLookup::Strict(&ambig_columns),
            ),
            "Partition column not found: nope",
        );

        // Duplicate checks apply even without declared columns (`columns = None`).
        assert_err_contains(
            ci.resolve_partition_fields(
                vec![
                    UnresolvedPartitionField {
                        column: vec!["p".into()],
                        transform: None,
                    },
                    UnresolvedPartitionField {
                        column: vec!["P".into()],
                        transform: Some(PartitionTransform::Identity),
                    },
                ],
                LayoutColumnLookup::None,
            ),
            "Duplicate partition column: P",
        );
        assert_err_contains(
            ci.resolve_catalog_table_bucket_by(
                Some(spec::SaveBucketBy {
                    bucket_column_names: vec!["b".into(), "B".into()],
                    num_buckets: 4,
                }),
                LayoutColumnLookup::None,
            ),
            "Duplicate bucket column: B",
        );
        assert_err_contains(
            ci.resolve_catalog_table_sort(
                vec![
                    spec::SortOrder {
                        child: Box::new(transform_expr("years", vec![attr_expr(&["ts"])])),
                        direction: spec::SortDirection::Ascending,
                        null_ordering: spec::NullOrdering::Unspecified,
                    },
                    spec::SortOrder {
                        child: Box::new(transform_expr("year", vec![attr_expr(&["TS"])])),
                        direction: spec::SortDirection::Descending,
                        null_ordering: spec::NullOrdering::Unspecified,
                    },
                ],
                LayoutColumnLookup::Strict(&ambig_columns),
            ),
            "Duplicate sort column: TS",
        );

        // Distinct temporal transforms on the same column remain valid.
        let distinct_transforms = ci.resolve_catalog_table_sort(
            vec![
                spec::SortOrder {
                    child: Box::new(transform_expr("years", vec![attr_expr(&["TS"])])),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
                spec::SortOrder {
                    child: Box::new(transform_expr("months", vec![attr_expr(&["TS"])])),
                    direction: spec::SortDirection::Descending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
            ],
            LayoutColumnLookup::Strict(&ambig_columns),
        )?;
        assert_eq!(distinct_transforms[0].column, "years(ts)");
        assert_eq!(distinct_transforms[1].column, "months(ts)");

        // Under case_sensitive=true, exact match among ("id", "ID") resolves unambiguously.
        let cs = resolver_with_case_sensitivity(&ctx, true)?;
        let exact = cs.resolve_partition_fields(
            vec![UnresolvedPartitionField {
                column: vec!["ID".into()],
                transform: None,
            }],
            LayoutColumnLookup::Strict(&ambig_columns),
        )?;
        assert_eq!(exact[0].column, "ID");
        Ok(())
    }

    #[test]
    fn distinguishes_dotted_top_level_column_from_nested_struct_field_and_builds_sort_expr()
    -> PlanResult<()> {
        let ctx = SessionContext::new();
        let struct_p = DataType::Struct(Fields::from(vec![Field::new("x", DataType::Int32, true)]));
        let int_type = DataType::Int32;
        let columns = [("p.x", &int_type), ("p", &struct_p)];

        let ci = resolver_with_case_sensitivity(&ctx, false)?;
        let part = ci.resolve_partition_fields(
            vec![
                UnresolvedPartitionField {
                    column: vec!["P.X".into()],
                    transform: None,
                },
                UnresolvedPartitionField {
                    column: vec!["P".into(), "X".into()],
                    transform: None,
                },
            ],
            LayoutColumnLookup::Strict(&columns),
        )?;
        assert_eq!(part[0].column, "p.x");
        assert_eq!(part[0].column_path, vec!["p.x".to_string()]);
        assert_eq!(part[1].column, "p.x");
        assert_eq!(part[1].column_path, vec!["p".to_string(), "x".to_string()]);
        assert_ne!(part[0], part[1]);

        let sort = ci.resolve_catalog_table_sort(
            vec![
                spec::SortOrder {
                    child: Box::new(attr_expr(&["P.X"])),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
                spec::SortOrder {
                    child: Box::new(attr_expr(&["P", "X"])),
                    direction: spec::SortDirection::Descending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
            ],
            LayoutColumnLookup::Strict(&columns),
        )?;
        assert_eq!(sort[0].column_path, vec!["p.x".to_string()]);
        assert_eq!(sort[1].column_path, vec!["p".to_string(), "x".to_string()]);
        assert_ne!(sort[0], sort[1]);

        let dotted_expr = sort[0].clone().into_sort_expr(true);
        assert!(dotted_expr.asc);
        assert!(dotted_expr.nulls_first);
        assert!(matches!(
            &dotted_expr.expr,
            datafusion_expr::Expr::Column(col) if col.name == "p.x"
        ));

        let nested_expr = sort[1].clone().into_sort_expr(false);
        assert!(!nested_expr.asc);
        assert!(!nested_expr.nulls_first);
        assert!(matches!(
            &nested_expr.expr,
            datafusion_expr::Expr::ScalarFunction(func) if func.name() == "get_field"
        ));

        let best_effort = ci.resolve_partition_fields(
            vec![
                UnresolvedPartitionField {
                    column: vec!["P.X".into()],
                    transform: None,
                },
                UnresolvedPartitionField {
                    column: vec!["missing".into()],
                    transform: None,
                },
            ],
            LayoutColumnLookup::BestEffort(&columns),
        )?;
        assert_eq!(best_effort[0].column_path, vec!["p.x".to_string()]);
        assert_eq!(best_effort[1].column_path, vec!["missing".to_string()]);
        Ok(())
    }
}

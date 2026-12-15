// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use datafusion::arrow::datatypes::DataType;
use datafusion_expr::LogicalPlan;
use sail_catalog::command::{CatalogCommand, CloneTarget, ConvertTarget};
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    AlterTableOptions, CatalogPartitionField, CreateTableColumnOptions, CreateTableOptions,
    PartitionTransform,
};
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_eq;
use sail_common_datafusion::catalog::delta::is_delta_coordinated_property;
use sail_common_datafusion::catalog::display::is_user_table_property;
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
    TableKind,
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

impl From<CatalogPartitionField> for UnresolvedPartitionField {
    fn from(field: CatalogPartitionField) -> Self {
        let column = field.effective_column_path().into_owned();
        Self {
            column,
            transform: field.transform,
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

async fn occupied_table_directory(dir: &std::path::Path) -> std::io::Result<bool> {
    match tokio::fs::symlink_metadata(dir).await {
        Ok(meta) => Ok(!meta.is_dir()
            || tokio::fs::read_dir(dir)
                .await?
                .next_entry()
                .await?
                .is_some()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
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

    pub(in super::super) async fn resolve_catalog_create_table_like(
        &self,
        table: spec::ObjectName,
        source: spec::ObjectName,
        definition: spec::TableDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use sail_common_datafusion::datasource::{DataSourceRegistry, is_lakehouse_format};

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

        if !columns.is_empty() {
            return Err(PlanError::invalid(
                "Columns cannot be specified with CREATE TABLE ... LIKE",
            ));
        }
        if !constraints.is_empty() {
            return Err(PlanError::invalid(
                "Constraints cannot be specified with CREATE TABLE ... LIKE",
            ));
        }
        if !partition_by.is_empty() {
            return Err(PlanError::invalid(
                "PARTITIONED BY cannot be specified with CREATE TABLE ... LIKE",
            ));
        }
        if !sort_by.is_empty() {
            return Err(PlanError::invalid(
                "SORT BY cannot be specified with CREATE TABLE ... LIKE",
            ));
        }
        if bucket_by.is_some() {
            return Err(PlanError::invalid(
                "CLUSTERED BY cannot be specified with CREATE TABLE ... LIKE",
            ));
        }
        if cluster_by.is_some() {
            return Err(PlanError::invalid(
                "CLUSTER BY cannot be specified with CREATE TABLE ... LIKE",
            ));
        }
        if row_format.is_some() {
            return Err(PlanError::todo(
                "ROW FORMAT in CREATE TABLE ... LIKE statement",
            ));
        }
        if matches!(
            mode,
            spec::CreateTableMode::CreateOrReplace | spec::CreateTableMode::Replace
        ) {
            return Err(PlanError::invalid(
                "OR REPLACE is not allowed with CREATE TABLE ... LIKE",
            ));
        }

        let manager = self.ctx.extension::<CatalogManager>()?;
        let source_ref: Vec<String> = source.into();
        let source_kind = sail_catalog::command::resolve_table_like_source(
            &self.ctx.task_ctx(),
            &manager,
            &source_ref,
            self.config.case_sensitive,
        )
        .await?;

        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let format = if let Some(file_format) = file_format {
            let format = self.resolve_catalog_data_source_format(Some(file_format))?;
            let target = manager.resolve_fully_qualified_object_name(table.parts())?;
            if let Some(catalog) = target.first()
                && manager.session_local_catalog_provider(catalog)?.is_some()
            {
                registry.get_data_source(&format)?;
            }
            format
        } else if let Some(source_format) = source_kind.format() {
            source_format.to_owned()
        } else {
            self.resolve_catalog_data_source_format(None)?
        };
        let mut inherited_properties = Vec::new();
        let mut comment = comment;
        let (
            source_columns,
            source_constraints,
            source_partition_by,
            source_sort_by,
            source_bucket_by,
        ) = match source_kind {
            TableKind::Table {
                columns,
                constraints,
                format: source_format,
                partition_by,
                sort_by,
                bucket_by,
                properties: source_properties,
                comment: source_comment,
                ..
            } => {
                // Delta targets inherit user configuration, including CHECK constraints.
                if format.eq_ignore_ascii_case("delta")
                    && (source_format.eq_ignore_ascii_case("delta")
                        || !is_lakehouse_format(&source_format))
                {
                    comment = comment.or(source_comment);
                    inherited_properties = source_properties;
                    inherited_properties.retain(|(key, _)| {
                        !key.starts_with("option.")
                            && !key.starts_with("__sail.")
                            && !key.eq_ignore_ascii_case("path")
                            && is_user_table_property(key)
                            && !is_delta_coordinated_property(key)
                            && !properties.iter().any(|(k, _)| k.eq_ignore_ascii_case(key))
                    });
                } else if let Some(target) = registry.get_data_source_if_registered(&format)?
                    && let Some(source) = registry.get_data_source_if_registered(&source_format)?
                {
                    // USING can switch formats. Carry over only options understood
                    // by both readers and writers, excluding paths and credentials.
                    inherited_properties = source_properties;
                    inherited_properties.retain(|(key, _)| {
                        sail_data_source::options::is_file_table_option(source.name(), key)
                            && sail_data_source::options::is_file_table_option(target.name(), key)
                            && !options.iter().any(|(k, _)| {
                                key.strip_prefix("option.")
                                    .is_some_and(|option| option.eq_ignore_ascii_case(k))
                            })
                    });
                }
                (columns, constraints, partition_by, sort_by, bucket_by)
            }
            TableKind::View { columns, .. }
            | TableKind::TemporaryView { columns, .. }
            | TableKind::GlobalTemporaryView { columns, .. } => {
                (columns, vec![], vec![], vec![], None)
            }
        };

        let target_columns: Vec<_> = source_columns
            .into_iter()
            .map(|col| CreateTableColumnOptions {
                name: col.name,
                data_type: col.data_type,
                nullable: col.nullable,
                comment: col.comment,
                default: col.default,
                generated_always_as: col.generated_always_as,
                identity: col.identity,
                metadata: col.metadata.into_iter().collect(),
            })
            .collect();

        inherited_properties.extend(properties);
        if let Some(path) = manager.delta_table_path(table.parts()).await? {
            if location.is_some() {
                return Err(PlanError::invalid(
                    "Cannot specify LOCATION when creating a path-based Delta table",
                ));
            }
            if !format.eq_ignore_ascii_case("delta") {
                return Err(PlanError::invalid(format!(
                    "Path-based Delta table requires USING DELTA, got `{format}`"
                )));
            }
            if !source_constraints.is_empty() {
                return Err(PlanError::todo(
                    "CONSTRAINTS in path-based Delta CREATE TABLE statement",
                ));
            }
            let builder = super::super::write::WritePlanBuilder::new()
                .with_partition_by(
                    source_partition_by
                        .into_iter()
                        .map(UnresolvedPartitionField::from)
                        .collect(),
                )
                .with_table_properties(inherited_properties)
                .with_table_comment(comment)
                .with_options(options);
            return self
                .resolve_create_delta_path(path, &target_columns, mode, builder, state)
                .await;
        }
        let is_external = external || spec::has_path_or_location(location.as_deref(), &options);
        let (location, location_reservation) = if let Some(location) = location {
            (location, None)
        } else {
            self.resolve_default_table_location(&table).await?
        };
        let properties = inherited_properties
            .into_iter()
            .chain(options.into_iter().map(|(k, v)| (format!("option.{k}"), v)))
            .collect();

        let (target_sort_by, target_bucket_by) = if is_lakehouse_format(&format) {
            (vec![], None)
        } else {
            (source_sort_by, source_bucket_by)
        };

        let command = CatalogCommand::CreateTable {
            table: table.into(),
            options: CreateTableOptions {
                columns: target_columns,
                comment,
                constraints: source_constraints,
                location: Some(location),
                format,
                partition_by: source_partition_by,
                sort_by: target_sort_by,
                bucket_by: target_bucket_by,
                cluster_by: None,
                mode,
                properties,
                is_external,
                is_write_precondition: false,
            },
        };
        self.resolve_catalog_command_with_reservation(command, location_reservation)
    }

    pub(in super::super) async fn resolve_catalog_clone_table(
        &self,
        table: spec::ObjectName,
        source: spec::ObjectName,
        temporal: Option<spec::TableTemporal>,
        definition: spec::TableDefinition,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !definition.columns.is_empty()
            || definition.comment.is_some()
            || !definition.constraints.is_empty()
            || definition.file_format.is_some()
            || definition.row_format.is_some()
            || !definition.partition_by.is_empty()
            || !definition.sort_by.is_empty()
            || definition.bucket_by.is_some()
            || definition.cluster_by.is_some()
            || !definition.options.is_empty()
        {
            return Err(PlanError::unsupported(
                "SHALLOW CLONE supports only LOCATION and TBLPROPERTIES; schema and layout are inherited from the source",
            ));
        }
        // Delta checks exact property names before resolving the target or normalizing Delta keys.
        let mut keys = HashSet::new();
        for (key, _) in &definition.properties {
            if !keys.insert(key) {
                let key = key.replace('`', "``").replace('.', "`.`");
                return Err(PlanError::invalid(format!(
                    "[DUPLICATE_KEY] Found duplicate keys `{key}`."
                )));
            }
        }
        let (version_as_of, timestamp_as_of) = self
            .resolve_delta_time_travel_target(temporal, state)
            .await?;
        let manager = self.ctx.extension::<CatalogManager>()?;
        let (target, location_reservation) =
            if let Some(path) = manager.delta_table_path(table.parts()).await? {
                (CloneTarget::Path(path.into()), None)
            } else {
                let (default_location, reservation) = match &definition.location {
                    Some(location) => (location.clone(), None),
                    None => self.resolve_default_table_location(&table).await?,
                };
                (
                    CloneTarget::Table {
                        name: table.into(),
                        default_location,
                    },
                    reservation,
                )
            };
        self.resolve_catalog_command_with_reservation(
            CatalogCommand::CloneTable {
                target,
                source: source.into(),
                version_as_of,
                timestamp_as_of,
                properties: definition.properties,
                location: definition.location,
                mode: definition.mode,
                is_external: definition.external,
            },
            location_reservation,
        )
    }

    pub(in super::super) async fn resolve_catalog_convert_to_delta(
        &self,
        table: spec::ObjectName,
        collect_stats: bool,
        partition_by: Vec<spec::TableColumnDefinition>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let manager = self.ctx.extension::<CatalogManager>()?;
        let target = if let Some(path) = manager.format_table_path(table.parts(), "parquet").await?
        {
            ConvertTarget::Path(path.into())
        } else if let [format, _] = table.parts()
            && matches!(
                format.as_ref().to_ascii_lowercase().as_str(),
                "csv" | "json" | "orc" | "avro" | "text" | "binaryfile" | "iceberg" | "delta"
            )
            && manager
                .format_table_path(table.parts(), format.as_ref())
                .await?
                .is_some()
        {
            return Err(PlanError::unsupported(format!(
                "CONVERT TO DELTA only supports Parquet tables, got '{}'",
                format.as_ref()
            )));
        } else {
            ConvertTarget::Table(table.into())
        };

        let partition_by = partition_by
            .into_iter()
            .map(|col| {
                let field = self.resolve_field(
                    &spec::Field {
                        name: col.name.clone(),
                        data_type: col.data_type,
                        nullable: col.nullable,
                        metadata: vec![],
                    },
                    state,
                )?;
                Ok(CreateTableColumnOptions {
                    metadata: field
                        .metadata()
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                    name: col.name,
                    data_type: field.data_type().clone(),
                    nullable: col.nullable,
                    comment: col.comment,
                    default: col.default,
                    generated_always_as: col.generated_always_as,
                    identity: None,
                })
            })
            .collect::<PlanResult<Vec<_>>>()?;

        self.resolve_catalog_command(CatalogCommand::ConvertToDelta {
            target,
            collect_stats,
            partition_by,
        })
    }

    async fn resolve_create_delta_path(
        &self,
        path: &str,
        columns: &[CreateTableColumnOptions],
        mode: spec::CreateTableMode,
        builder: super::super::write::WritePlanBuilder,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let arrow_fields: Vec<datafusion::arrow::datatypes::Field> = columns
            .iter()
            .map(|col| {
                let mut metadata: std::collections::HashMap<String, String> = col
                    .metadata
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if let Some(default) = &col.default {
                    metadata.insert("CURRENT_DEFAULT".to_string(), default.clone());
                }
                if let Some(gen_expr) = &col.generated_always_as {
                    metadata.insert("delta.generationExpression".to_string(), gen_expr.clone());
                }
                if let Some(comment) = &col.comment {
                    metadata.insert("comment".to_string(), comment.clone());
                }
                if let Some(identity) = &col.identity {
                    let identity_meta =
                        sail_common_datafusion::column_features::ColumnFeaturesBuilder::new()
                            .with_identity(identity)
                            .build();
                    metadata.extend(identity_meta);
                }
                datafusion::arrow::datatypes::Field::new(
                    col.name.clone(),
                    col.data_type.clone(),
                    col.nullable,
                )
                .with_metadata(metadata)
            })
            .collect();
        let empty_schema = datafusion_common::DFSchema::try_from(
            datafusion::arrow::datatypes::Schema::new(arrow_fields),
        )?;
        let empty_input = LogicalPlan::EmptyRelation(datafusion_expr::EmptyRelation {
            produce_one_row: false,
            schema: std::sync::Arc::new(empty_schema),
        });
        let write_mode = match mode {
            spec::CreateTableMode::Create => super::super::write::WriteMode::ErrorIfExists,
            spec::CreateTableMode::CreateIfNotExists => {
                super::super::write::WriteMode::IgnoreIfExists
            }
            spec::CreateTableMode::CreateOrReplace => super::super::write::WriteMode::Replace {
                error_if_absent: false,
            },
            spec::CreateTableMode::Replace => super::super::write::WriteMode::Replace {
                error_if_absent: true,
            },
        };
        let builder = builder
            .with_target(super::super::write::WriteTarget::DeltaPath {
                path: path.to_string(),
                overwrite_predicate: None,
            })
            .with_mode(write_mode)
            .with_format("delta".to_string())
            .with_table_is_external(true);
        self.resolve_write_with_builder(empty_input, builder, state)
            .await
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
        let mut columns = self.resolve_table_columns(columns, state)?;
        let constraints = self.resolve_table_constraints(constraints)?;
        let manager = self.ctx.extension::<CatalogManager>()?;
        if let Some(path) = manager.delta_table_path(table.parts()).await? {
            if location.is_some() {
                return Err(PlanError::invalid(
                    "Cannot specify LOCATION when creating a path-based Delta table",
                ));
            }
            if !constraints.is_empty() {
                return Err(PlanError::todo(
                    "CONSTRAINTS in path-based Delta CREATE TABLE statement",
                ));
            }
            if !sort_by.is_empty() {
                return Err(PlanError::todo(
                    "SORT BY in path-based Delta CREATE TABLE statement",
                ));
            }
            if bucket_by.is_some() {
                return Err(PlanError::todo(
                    "BUCKET BY in path-based Delta CREATE TABLE statement",
                ));
            }
            match file_format {
                Some(spec::TableFileFormat::General { format })
                    if !format.eq_ignore_ascii_case("delta") =>
                {
                    return Err(PlanError::invalid(format!(
                        "Path-based Delta table requires USING DELTA, got `{format}`"
                    )));
                }
                Some(spec::TableFileFormat::Table { .. }) => {
                    return Err(PlanError::invalid(
                        "Path-based Delta table requires USING DELTA",
                    ));
                }
                _ => {}
            }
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
            if columns.is_empty() {
                if matches!(
                    mode,
                    spec::CreateTableMode::Create | spec::CreateTableMode::CreateIfNotExists
                ) {
                    let registry = self
                        .ctx
                        .extension::<sail_common_datafusion::datasource::DataSourceRegistry>(
                    )?;
                    let lake_source = registry.get_lake_source("delta")?;
                    let exists = lake_source
                        .infer_metadata(
                            &self.ctx.state(),
                            sail_common_datafusion::datasource::SourceInfo {
                                paths: vec![path.to_string()],
                                lakehouse_table: None,
                                schema: None,
                                constraints: Default::default(),
                                partition_by: vec![],
                                bucket_by: None,
                                sort_order: vec![],
                                options: vec![],
                                read_case_sensitive: self.config.case_sensitive,
                                snapshot_pins: state.existing_lake_snapshot_pins(),
                            },
                        )
                        .await
                        .is_ok();
                    if exists {
                        return if matches!(mode, spec::CreateTableMode::CreateIfNotExists) {
                            Ok(datafusion_expr::LogicalPlanBuilder::empty(false).build()?)
                        } else {
                            Err(PlanError::analysis(format!(
                                "Delta table already exists at path `{path}`"
                            )))
                        };
                    }
                }
                return Err(PlanError::invalid(
                    "CREATE TABLE for a Delta path requires column definitions or AS SELECT",
                ));
            }
            let builder = super::super::write::WritePlanBuilder::new()
                .with_partition_by(
                    partition_by
                        .into_iter()
                        .map(UnresolvedPartitionField::from)
                        .collect(),
                )
                .with_table_properties(properties)
                .with_table_comment(comment)
                .with_options(options);
            return self
                .resolve_create_delta_path(path, &columns, mode, builder, state)
                .await;
        }
        let (location, location_reservation) = if let Some(location) = location {
            (location, None)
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
        let cluster_by = cluster_by.map(|cols| {
            cols.into_iter()
                .map(Vec::<String>::from)
                .collect::<Vec<_>>()
        });
        if cluster_by.is_some() {
            if !partition_by.is_empty() {
                return Err(PlanError::invalid(
                    "Cannot specify both PARTITIONED BY and CLUSTER BY in CREATE TABLE",
                ));
            }
            if bucket_by.is_some() {
                return Err(PlanError::invalid(
                    "Cannot specify both CLUSTERED BY and CLUSTER BY in CREATE TABLE",
                ));
            }
            if !format.eq_ignore_ascii_case("delta") {
                return Err(PlanError::unsupported(
                    "CLUSTER BY is only supported for Delta Lake tables",
                ));
            }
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
                cluster_by,
                mode,
                properties,
                is_external,
                is_write_precondition: false,
            },
        };
        self.resolve_catalog_command_with_reservation(command, location_reservation)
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
        let manager = self.ctx.extension::<CatalogManager>()?;
        let delta_path = manager
            .delta_table_path(table.parts())
            .await?
            .map(str::to_string);
        if delta_path.is_some() && location.is_some() {
            return Err(PlanError::invalid(
                "Cannot specify LOCATION when creating a path-based Delta table",
            ));
        }
        let format = if delta_path.is_some() {
            match file_format {
                Some(spec::TableFileFormat::General { format }) => {
                    if !format.eq_ignore_ascii_case("delta") {
                        return Err(PlanError::invalid(format!(
                            "Path-based Delta table requires USING DELTA, got `{format}`"
                        )));
                    }
                    "delta".to_string()
                }
                Some(spec::TableFileFormat::Table { .. }) => {
                    return Err(PlanError::invalid(
                        "Path-based Delta table requires USING DELTA",
                    ));
                }
                None => "delta".to_string(),
            }
        } else {
            self.resolve_catalog_data_source_format(file_format)?
        };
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
        let is_delta_path = delta_path.is_some();
        let target = if let Some(path) = delta_path {
            WriteTarget::DeltaPath {
                path,
                overwrite_predicate: None,
            }
        } else {
            WriteTarget::Table {
                table,
                column_match: WriteColumnMatch::ByName,
            }
        };
        let builder = WritePlanBuilder::new()
            .with_target(target)
            .with_mode(write_mode)
            .with_format(format)
            .with_partition_by(partition_by)
            .with_cluster_by(cluster_by)
            .with_table_properties(properties)
            .with_table_comment(comment)
            .with_table_is_external(is_external || is_delta_path)
            .with_options(write_options);

        self.resolve_write_with_builder(input, builder, state).await
    }

    pub(in super::super) async fn resolve_default_table_location(
        &self,
        table: &spec::ObjectName,
    ) -> PlanResult<(
        String,
        Option<sail_common_datafusion::catalog::ManagedLocationReservation>,
    )> {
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
        let database = catalog_manager.get_database_by_qualifier(qualifier).await?;
        let base = database
            .location
            .as_deref()
            .unwrap_or(&self.config.default_warehouse_directory);
        let delimiter = object_store::path::DELIMITER;
        let location = format!("{}{delimiter}{name}", base.trim_end_matches(delimiter));
        let unique_location = || format!("{location}-{}", uuid::Uuid::new_v4());
        if database.location.is_none() {
            return Ok((unique_location(), None));
        }
        let Some(provider) = catalog_manager.session_local_catalog_provider(&database.catalog)?
        else {
            return Ok((location, None));
        };
        // Uncertain commits must block access to their own table only.
        let namespace = database.database.try_into()?;
        match provider.get_table(&namespace, last.as_ref()).await {
            Ok(existing) => {
                return Ok((
                    match existing.kind {
                        TableKind::Table {
                            location: Some(current),
                            is_external: false,
                            ..
                        } => current,
                        // A refresh keeps the external table's own location.
                        // Its unused default must not block IF NOT EXISTS.
                        _ => unique_location(),
                    },
                    None,
                ));
            }
            Err(CatalogError::NotFound(CatalogObject::Table, _)) => {}
            Err(error) => return Err(error.into()),
        }
        let dir = sail_catalog::utils::resolve_local_table_dir(&location, "CREATE TABLE")?
            .map(sail_catalog::utils::normalize_local_table_dir);
        let occupied = match dir.as_deref() {
            Some(dir) => occupied_table_directory(dir)
                .await
                .map_err(datafusion_common::DataFusionError::IoError)?,
            None => false,
        };
        // Session-local renames retain their original location. A new table
        // with the old name must not share that directory, and concurrent
        // creates in databases sharing a location must reserve atomically.
        let empty_dir = dir.as_deref().filter(|_| !occupied);
        let Some(reservation) = provider
            .reserve_managed_table_location(
                &namespace,
                last.as_ref(),
                &location,
                empty_dir,
                !occupied,
            )
            .await?
        else {
            return Ok((unique_location(), None));
        };
        // An implicit managed location can later be truncated or purged.
        if occupied {
            return Err(PlanError::analysis(format!(
                "[LOCATION_ALREADY_EXISTS] Cannot create managed table `{name}` at non-empty location '{location}'."
            )));
        }
        Ok((location, Some(reservation)))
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
            spec::AlterTableOperation::ClusterBy { columns } => AlterTableOptions::ClusterBy {
                columns: columns.into_iter().map(Vec::<String>::from).collect(),
                case_sensitive: self.config.case_sensitive,
            },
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

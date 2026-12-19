// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use datafusion::arrow::datatypes::DataType;
use datafusion_expr::LogicalPlan;
use sail_catalog::command::{CatalogCommand, CloneTarget, ConvertTarget};
use sail_catalog::error::{CatalogError, CatalogObject};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::{
    AlterTableOptions, CatalogPartitionField, CreateTableColumnOptions, CreateTableOptions,
};
use sail_common::spec;
use sail_common::utils::string::{spark_case_insensitive_name_eq, spark_case_insensitive_name_key};
use sail_common_datafusion::catalog::delta::is_delta_coordinated_property;
use sail_common_datafusion::catalog::display::is_user_table_property;
use sail_common_datafusion::catalog::{
    CatalogTableBucketBy, CatalogTableColumnIdentity, CatalogTableConstraint, CatalogTableSort,
    PartitionTransform, TableKind,
};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::rename::logical_plan::rename_logical_plan;
use sail_common_datafusion::utils::items::ItemTaker;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::state::PlanResolverState;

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
                .with_partition_by(source_partition_by)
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
            spec::CreateTableMode::CreateOrReplace => {
                return Err(PlanError::internal(
                    "path CREATE OR REPLACE must verify existing Delta metadata",
                ));
            }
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
            .with_table_is_external(true)
            .with_metadata_only();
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
        let partition_by =
            self.resolve_catalog_table_partition_by(partition_by, &mut columns, state)?;
        for partition in &partition_by {
            if columns.iter().any(|column| {
                column.identity.is_some() && column.name.eq_ignore_ascii_case(&partition.column)
            }) {
                return Err(PlanError::invalid(format!(
                    "PARTITIONED BY IDENTITY column `{}` is not supported",
                    partition.column
                )));
            }
        }
        let delta_path = manager.delta_table_path(table.parts()).await?;
        if let Some(path) = delta_path {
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
            match &file_format {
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
            // A schema-only CREATE OR REPLACE without a catalog entry verifies the
            // existing Delta log. An empty overwrite would instead delete every row.
            if mode != spec::CreateTableMode::CreateOrReplace {
                let builder = super::super::write::WritePlanBuilder::new()
                    .with_partition_by(partition_by)
                    .with_table_properties(properties)
                    .with_table_comment(comment)
                    .with_options(options);
                return self
                    .resolve_create_delta_path(path, &columns, mode, builder, state)
                    .await;
            }
        }
        let (location, location_reservation, format) = if let Some(path) = delta_path {
            (path.to_string(), None, "delta".to_string())
        } else {
            let (location, reservation) = if let Some(location) = location {
                (location, None)
            } else {
                self.resolve_default_table_location(&table).await?
            };
            (
                location,
                reservation,
                self.resolve_catalog_data_source_format(file_format)?,
            )
        };
        let is_external = is_external || delta_path.is_some();
        let sort_by = self.resolve_catalog_table_sort_for_columns(sort_by, &columns)?;
        let bucket_by = self.resolve_catalog_table_bucket_by_for_columns(bucket_by, &columns)?;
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
        if format.eq_ignore_ascii_case("delta") {
            if mode == spec::CreateTableMode::CreateOrReplace && columns.is_empty() {
                return Err(PlanError::invalid("schema is not provided"));
            }
            self.validate_delta_create_checks(&table, mode, &columns, &options, &properties, state)
                .await?;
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

    fn find_unique_named<'a, T>(
        &self,
        items: &'a [T],
        name_of: impl Fn(&T) -> &str,
        target: &str,
        clause: &str,
        full_name: &str,
    ) -> PlanResult<Option<&'a T>> {
        let mut exact = items.iter().filter(|item| name_of(item) == target);
        match (exact.next(), exact.next()) {
            (Some(item), None) => return Ok(Some(item)),
            (Some(_), Some(_)) => {
                return Err(PlanError::analysis(format!(
                    "ambiguous {clause} column: {full_name}"
                )));
            }
            (None, _) => {}
        }
        if !self.config.case_sensitive {
            let mut matches = items
                .iter()
                .filter(|item| spark_case_insensitive_name_eq(name_of(item), target));
            return match (matches.next(), matches.next()) {
                (Some(item), None) => Ok(Some(item)),
                (Some(_), Some(_)) => Err(PlanError::analysis(format!(
                    "ambiguous {clause} column: {full_name}"
                ))),
                (None, _) => Ok(None),
            };
        }
        Ok(None)
    }

    fn resolve_declared_table_column(
        &self,
        clause: &str,
        name: &str,
        columns: &[CreateTableColumnOptions],
        allow_nested: bool,
    ) -> PlanResult<String> {
        if columns.is_empty() {
            return Ok(name.to_string());
        }
        if let Some(column) = self.find_unique_named(columns, |c| &c.name, name, clause, name)? {
            return Ok(column.name.clone());
        }
        // Support nested struct field paths (e.g. `PARTITIONED BY (s.part)` in Iceberg),
        // where `resolve_partition_by_expression` encodes multi-part references as dot-joined.
        if allow_nested && name.contains('.') {
            let segments: Vec<&str> = name.split('.').collect();
            if let Some(root_col) =
                self.find_unique_named(columns, |c| &c.name, segments[0], clause, name)?
            {
                let mut resolved_segments = Vec::with_capacity(segments.len());
                resolved_segments.push(root_col.name.clone());
                let mut current_type = &root_col.data_type;
                let mut matched_all = true;
                for &seg in &segments[1..] {
                    let DataType::Struct(fields) = current_type else {
                        matched_all = false;
                        break;
                    };
                    let Some(field) =
                        self.find_unique_named(fields, |f| f.name(), seg, clause, name)?
                    else {
                        matched_all = false;
                        break;
                    };
                    resolved_segments.push(field.name().clone());
                    current_type = field.data_type();
                }
                if matched_all {
                    return Ok(resolved_segments.join("."));
                }
            }
        }
        Err(PlanError::analysis(format!(
            "{clause} column not found: {name}"
        )))
    }

    fn layout_column_dedup_key(&self, name: &str) -> String {
        if self.config.case_sensitive {
            name.to_string()
        } else {
            spark_case_insensitive_name_key(name)
        }
    }

    fn resolve_catalog_table_partition_by(
        &self,
        partition_by: Vec<spec::PartitionColumn>,
        columns: &mut Vec<CreateTableColumnOptions>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<CatalogPartitionField>> {
        let mut result = Vec::with_capacity(partition_by.len());
        let mut seen: HashSet<(String, PartitionTransform)> = HashSet::new();
        for item in partition_by {
            let field = match item {
                spec::PartitionColumn::Expression(expr) => {
                    let mut field = self.resolve_partition_by_expression(expr)?;
                    field.column = self.resolve_declared_table_column(
                        "PARTITIONED BY",
                        &field.column,
                        columns,
                        true,
                    )?;
                    field
                }
                spec::PartitionColumn::Definition(column) => {
                    let resolved = self.resolve_table_columns(vec![column], state)?.one()?;
                    let existing = self.find_unique_named(
                        columns,
                        |c| &c.name,
                        &resolved.name,
                        "PARTITIONED BY",
                        &resolved.name,
                    )?;
                    let column_name = if let Some(existing) = existing {
                        if existing.data_type != resolved.data_type {
                            return Err(PlanError::invalid(format!(
                                "partition column '{}' has incompatible type: \
                                 column definition has {:?} but PARTITIONED BY clause has {:?}",
                                resolved.name, existing.data_type, resolved.data_type
                            )));
                        }
                        existing.name.clone()
                    } else {
                        columns.push(resolved.clone());
                        resolved.name
                    };
                    CatalogPartitionField {
                        column: column_name,
                        transform: None,
                    }
                }
            };
            let normalized_transform = field.transform.unwrap_or(PartitionTransform::Identity);
            let dedup_key = (
                self.layout_column_dedup_key(&field.column),
                normalized_transform,
            );
            if !seen.insert(dedup_key) {
                return Err(PlanError::analysis(format!(
                    "duplicate PARTITIONED BY field: {} ({normalized_transform:?})",
                    field.column
                )));
            }
            result.push(field);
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
    ) -> PlanResult<Vec<CatalogTableSort>> {
        self.resolve_catalog_table_sort_for_columns(sort, &[])
    }

    fn resolve_catalog_table_sort_for_columns(
        &self,
        sort: Vec<spec::SortOrder>,
        columns: &[CreateTableColumnOptions],
    ) -> PlanResult<Vec<CatalogTableSort>> {
        let mut seen = HashSet::new();
        sort.into_iter()
            .map(|x| {
                let spec::SortOrder {
                    child,
                    direction,
                    null_ordering,
                } = x;
                let (column, dedup_key) = match *child {
                    spec::Expr::UnresolvedAttribute {
                        name,
                        plan_id: None,
                        is_metadata_column: false,
                    } => {
                        let name: Vec<String> = name.into();
                        let raw = name.one()?;
                        let resolved =
                            self.resolve_declared_table_column("SORTED BY", &raw, columns, false)?;
                        let key = format!("col:{}", self.layout_column_dedup_key(&resolved));
                        (resolved, key)
                    }
                    spec::Expr::UnresolvedFunction(function) => {
                        resolve_catalog_sort_transform_function(
                            function,
                            |col| {
                                self.resolve_declared_table_column("SORTED BY", col, columns, false)
                            },
                            |col| self.layout_column_dedup_key(col),
                        )?
                    }
                    _ => {
                        return Err(PlanError::unsupported(
                            "sort column must be a column reference or transform function in CREATE TABLE statement",
                        ));
                    }
                };
                if !seen.insert(dedup_key) {
                    return Err(PlanError::analysis(format!(
                        "duplicate SORTED BY column: {column}"
                    )));
                }
                let ascending = match direction {
                    spec::SortDirection::Ascending | spec::SortDirection::Unspecified => true,
                    spec::SortDirection::Descending => false,
                };
                if !matches!(null_ordering, spec::NullOrdering::Unspecified) {
                    return Err(PlanError::unsupported(
                        "sort column null ordering in CREATE TABLE statement",
                    ));
                }
                Ok(CatalogTableSort { column, ascending })
            })
            .collect()
    }

    pub(in super::super) fn resolve_catalog_table_bucket_by(
        &self,
        bucket_by: Option<spec::SaveBucketBy>,
    ) -> PlanResult<Option<CatalogTableBucketBy>> {
        self.resolve_catalog_table_bucket_by_for_columns(bucket_by, &[])
    }

    fn resolve_catalog_table_bucket_by_for_columns(
        &self,
        bucket_by: Option<spec::SaveBucketBy>,
        columns: &[CreateTableColumnOptions],
    ) -> PlanResult<Option<CatalogTableBucketBy>> {
        bucket_by
            .map(|x| {
                let spec::SaveBucketBy {
                    bucket_column_names,
                    num_buckets,
                } = x;
                let mut seen = HashSet::new();
                let resolved_columns = bucket_column_names
                    .into_iter()
                    .map(|col| {
                        let raw: String = col.into();
                        let resolved = self.resolve_declared_table_column(
                            "CLUSTERED BY",
                            &raw,
                            columns,
                            false,
                        )?;
                        if !seen.insert(self.layout_column_dedup_key(&resolved)) {
                            return Err(PlanError::analysis(format!(
                                "duplicate CLUSTERED BY column: {resolved}"
                            )));
                        }
                        Ok(resolved)
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(CatalogTableBucketBy {
                    columns: resolved_columns,
                    num_buckets,
                })
            })
            .transpose()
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
            spec::AlterTableOperation::SyncIdentity { name } => AlterTableOptions::SyncIdentity {
                name: name.into(),
                case_sensitive: self.config.case_sensitive,
            },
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

/// Resolves a CREATE TABLE sort transform into the string format consumed by catalogs,
/// returning `(formatted_expression, canonical_dedup_key)`.
///
/// Supported transforms are year/month/day/hour (singular or plural), bucket(count, column),
/// and truncate(width, column) or truncate(column, width).
fn resolve_catalog_sort_transform_function(
    func: spec::UnresolvedFunction,
    resolve_column: impl Fn(&str) -> PlanResult<String>,
    dedup_key: impl Fn(&str) -> String,
) -> PlanResult<(String, String)> {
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
            let column = resolve_column(&extract_sort_column_from_args(&func.arguments, 0)?)?;
            let canonical_fn = match function_name_lower.as_str() {
                "year" | "years" => "years",
                "month" | "months" => "months",
                "day" | "days" => "days",
                "hour" | "hours" => "hours",
                _ => {
                    return Err(PlanError::invalid(format!(
                        "unsupported sort transform function: {function_name}"
                    )));
                }
            };
            Ok((
                format!("{function_name_lower}({column})"),
                format!("fn:{canonical_fn}({})", dedup_key(&column)),
            ))
        }
        "bucket" => {
            let num_buckets = extract_sort_int_arg(&func.arguments, 0, "bucket count")?;
            let column = resolve_column(&extract_sort_column_from_args(&func.arguments, 1)?)?;
            Ok((
                format!("bucket({num_buckets}, {column})"),
                format!("fn:bucket({num_buckets}, {})", dedup_key(&column)),
            ))
        }
        "truncate" => {
            let (column, width) = extract_sort_truncate_args(&func.arguments)?;
            let column = resolve_column(&column)?;
            Ok((
                format!("truncate({width}, {column})"),
                format!("fn:truncate({width}, {})", dedup_key(&column)),
            ))
        }
        _ => Err(PlanError::invalid(format!(
            "unsupported sort transform function: {function_name}"
        ))),
    }
}

fn extract_sort_truncate_args(args: &[spec::Expr]) -> PlanResult<(String, u32)> {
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

fn extract_sort_column_from_args(args: &[spec::Expr], index: usize) -> PlanResult<String> {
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
            Ok(name.one()?)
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

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::prelude::SessionContext;

    use super::*;
    use crate::config::PlanConfig;

    fn make_col(name: &str) -> CreateTableColumnOptions {
        CreateTableColumnOptions {
            metadata: Default::default(),
            name: name.to_string(),
            data_type: DataType::Int32,
            nullable: true,
            comment: None,
            default: None,
            generated_always_as: None,
            identity: None,
        }
    }

    fn make_resolver(ctx: &SessionContext, case_sensitive: bool) -> PlanResolver<'_> {
        let config = PlanConfig {
            case_sensitive,
            ..Default::default()
        };
        PlanResolver::new(ctx, Arc::new(config))
    }

    fn attr_expr(name: &str) -> spec::Expr {
        spec::Expr::UnresolvedAttribute {
            name: spec::ObjectName::bare(name),
            plan_id: None,
            is_metadata_column: false,
        }
    }

    #[test]
    fn resolve_partition_by_normalizes_case_and_rejects_missing_or_duplicate() {
        let ctx = SessionContext::new();
        let resolver = make_resolver(&ctx, false);
        let mut state = PlanResolverState::new();
        let mut cols = vec![make_col("id"), make_col("s")];

        // Case-insensitive match normalizes `ID` -> `id`
        let fields = resolver
            .resolve_catalog_table_partition_by(
                vec![spec::PartitionColumn::Expression(attr_expr("ID"))],
                &mut cols,
                &mut state,
            )
            .unwrap();
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].column, "id");

        // Missing column fails
        let err = resolver
            .resolve_catalog_table_partition_by(
                vec![spec::PartitionColumn::Expression(attr_expr("nope"))],
                &mut cols,
                &mut state,
            )
            .unwrap_err();
        assert!(err.to_string().contains("PARTITIONED BY column not found"));

        // Duplicate partition field (even differing in case) fails
        let err = resolver
            .resolve_catalog_table_partition_by(
                vec![
                    spec::PartitionColumn::Expression(attr_expr("id")),
                    spec::PartitionColumn::Expression(attr_expr("ID")),
                ],
                &mut cols,
                &mut state,
            )
            .unwrap_err();
        assert!(err.to_string().contains("duplicate PARTITIONED BY field"));

        // Case-sensitive mode rejects `ID`
        let cs_resolver = make_resolver(&ctx, true);
        let err = cs_resolver
            .resolve_catalog_table_partition_by(
                vec![spec::PartitionColumn::Expression(attr_expr("ID"))],
                &mut cols,
                &mut state,
            )
            .unwrap_err();
        assert!(err.to_string().contains("PARTITIONED BY column not found"));
    }

    #[test]
    fn resolve_declared_column_prefers_exact_match_and_detects_ambiguity() {
        let ctx = SessionContext::new();
        let resolver = make_resolver(&ctx, false);
        let cols = vec![make_col("Id"), make_col("id")];

        // Exact match wins
        assert_eq!(
            resolver
                .resolve_declared_table_column("PARTITIONED BY", "id", &cols, false)
                .unwrap(),
            "id"
        );
        // Non-exact match against two case-variants is ambiguous
        let err = resolver
            .resolve_declared_table_column("PARTITIONED BY", "ID", &cols, false)
            .unwrap_err();
        assert!(err.to_string().contains("ambiguous PARTITIONED BY column"));
    }

    #[test]
    fn resolve_declared_column_supports_spark_unicode_case_folding_and_nested_struct_paths() {
        use datafusion::arrow::datatypes::{Field, Fields};

        let ctx = SessionContext::new();
        let resolver = make_resolver(&ctx, false);

        // Greek final sigma (`ςdate` -> `ΣDate`) and JDK 17 Vithkuqi distinct columns.
        let unicode_cols = vec![make_col("ΣDate"), make_col("𐕰Date"), make_col("𐖗Date")];
        assert_eq!(
            resolver
                .resolve_declared_table_column("PARTITIONED BY", "ςdate", &unicode_cols, true)
                .unwrap(),
            "ΣDate"
        );
        assert_eq!(
            resolver.layout_column_dedup_key("ςdate"),
            resolver.layout_column_dedup_key("ΣDate")
        );
        // Case-insensitive lookup on lowercase Vithkuqi resolves uniquely to `𐖗Date`
        // (distinct from `𐕰Date` under Spark's JDK 17 Unicode case folding).
        assert_eq!(
            resolver
                .resolve_declared_table_column("PARTITIONED BY", "𐖗date", &unicode_cols, true)
                .unwrap(),
            "𐖗Date"
        );

        // Nested struct partition path (`s.part` and case-insensitive `S.PART`).
        let mut struct_col = make_col("s");
        struct_col.data_type = DataType::Struct(Fields::from(vec![Field::new(
            "part",
            DataType::Int32,
            true,
        )]));
        let nested_cols = vec![make_col("id"), struct_col];
        assert_eq!(
            resolver
                .resolve_declared_table_column("PARTITIONED BY", "s.part", &nested_cols, true)
                .unwrap(),
            "s.part"
        );
        assert_eq!(
            resolver
                .resolve_declared_table_column("PARTITIONED BY", "S.PART", &nested_cols, true)
                .unwrap(),
            "s.part"
        );
        // Non-nested clauses (e.g. CLUSTERED BY / SORTED BY) reject nested struct paths.
        assert!(
            resolver
                .resolve_declared_table_column("CLUSTERED BY", "s.part", &nested_cols, false)
                .is_err()
        );
        for invalid in ["s.missing", "id.part", "s.", ".part", "s..part"] {
            assert!(
                resolver
                    .resolve_declared_table_column("PARTITIONED BY", invalid, &nested_cols, true)
                    .is_err(),
                "expected error for invalid path {invalid:?}"
            );
        }
    }

    #[test]
    fn resolve_bucket_and_sort_by_normalize_case_and_reject_missing_or_duplicate() {
        let ctx = SessionContext::new();
        let resolver = make_resolver(&ctx, false);
        let cols = vec![make_col("id"), make_col("ts")];

        // CLUSTERED BY normalizes `ID` -> `id`
        let bucket = resolver
            .resolve_catalog_table_bucket_by_for_columns(
                Some(spec::SaveBucketBy {
                    bucket_column_names: vec![spec::Identifier::from("ID")],
                    num_buckets: 4,
                }),
                &cols,
            )
            .unwrap()
            .unwrap();
        assert_eq!(bucket.columns, vec!["id"]);

        // Duplicate CLUSTERED BY column fails
        let err = resolver
            .resolve_catalog_table_bucket_by_for_columns(
                Some(spec::SaveBucketBy {
                    bucket_column_names: vec![
                        spec::Identifier::from("id"),
                        spec::Identifier::from("ID"),
                    ],
                    num_buckets: 4,
                }),
                &cols,
            )
            .unwrap_err();
        assert!(err.to_string().contains("duplicate CLUSTERED BY column"));

        // SORTED BY plain column normalizes `ID` -> `id`
        let sort = resolver
            .resolve_catalog_table_sort_for_columns(
                vec![spec::SortOrder {
                    child: Box::new(attr_expr("ID")),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                }],
                &cols,
            )
            .unwrap();
        assert_eq!(sort[0].column, "id");

        // SORTED BY missing column fails
        let err = resolver
            .resolve_catalog_table_sort_for_columns(
                vec![spec::SortOrder {
                    child: Box::new(attr_expr("nope")),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                }],
                &cols,
            )
            .unwrap_err();
        assert!(err.to_string().contains("SORTED BY column not found"));

        // Duplicate SORTED BY column fails (even without declared columns)
        let err = resolver
            .resolve_catalog_table_sort(vec![
                spec::SortOrder {
                    child: Box::new(attr_expr("id")),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
                spec::SortOrder {
                    child: Box::new(attr_expr("ID")),
                    direction: spec::SortDirection::Descending,
                    null_ordering: spec::NullOrdering::Unspecified,
                },
            ])
            .unwrap_err();
        assert!(err.to_string().contains("duplicate SORTED BY column"));

        // SORTED BY transform normalizes column case and deduplicates year(TS) vs years(ts)
        let fn_expr = |name: &str, col: &str| {
            spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(name),
                arguments: vec![attr_expr(col)],
                named_arguments: vec![],
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            })
        };
        let sort_fn = resolver
            .resolve_catalog_table_sort_for_columns(
                vec![spec::SortOrder {
                    child: Box::new(fn_expr("year", "TS")),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                }],
                &cols,
            )
            .unwrap();
        assert_eq!(sort_fn[0].column, "year(ts)");

        let err = resolver
            .resolve_catalog_table_sort_for_columns(
                vec![
                    spec::SortOrder {
                        child: Box::new(fn_expr("year", "TS")),
                        direction: spec::SortDirection::Ascending,
                        null_ordering: spec::NullOrdering::Unspecified,
                    },
                    spec::SortOrder {
                        child: Box::new(fn_expr("years", "ts")),
                        direction: spec::SortDirection::Descending,
                        null_ordering: spec::NullOrdering::Unspecified,
                    },
                ],
                &cols,
            )
            .unwrap_err();
        assert!(err.to_string().contains("duplicate SORTED BY column"));

        // Case-sensitive mode rejects mismatched case in CLUSTERED BY and SORTED BY
        let cs_resolver = make_resolver(&ctx, true);
        let err = cs_resolver
            .resolve_catalog_table_bucket_by_for_columns(
                Some(spec::SaveBucketBy {
                    bucket_column_names: vec![spec::Identifier::from("ID")],
                    num_buckets: 4,
                }),
                &cols,
            )
            .unwrap_err();
        assert!(err.to_string().contains("CLUSTERED BY column not found"));

        let err = cs_resolver
            .resolve_catalog_table_sort_for_columns(
                vec![spec::SortOrder {
                    child: Box::new(attr_expr("ID")),
                    direction: spec::SortDirection::Ascending,
                    null_ordering: spec::NullOrdering::Unspecified,
                }],
                &cols,
            )
            .unwrap_err();
        assert!(err.to_string().contains("SORTED BY column not found"));
    }
}

// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::TableFunctionArgs;
use datafusion::datasource::{TableProvider, provider_as_source, source_as_provider};
use datafusion::optimizer::AnalyzerRule;
use datafusion_common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion_expr::expr::FieldMetadata;
use datafusion_expr::{
    Expr, LogicalPlan, Projection, SubqueryAlias, TableScanBuilder, TableSource, UNNAMED_TABLE,
};
use rand::{RngExt, rng};
use sail_catalog::error::CatalogError;
use sail_catalog::lakehouse::{
    LakehouseResolvedTable, ResolveLakehouseTableRequest, TableAccessPurpose,
};
use sail_catalog::manager::CatalogManager;
use sail_catalog::provider::CatalogProvider;
use sail_common::spec;
use sail_common::utils::string::spark_case_insensitive_name_key;
use sail_common_datafusion::catalog::{
    LakehouseOperation, TableColumnStatus, TableKind, TableStatus,
};
use sail_common_datafusion::datasource::{DataSourceRegistry, OptionLayer, SourceInfo};
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::lakerelation::{
    LakeRelation, LakeRelationAccess, LakeRelationProvider, LakeRelationResolution,
    LakeRelationTimeTravel,
};
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_common_datafusion::rename::logical_plan::{
    rename_logical_plan, rename_logical_plan_reusing_projection, rename_logical_plan_with_qualifier,
};
use sail_common_datafusion::rename::table_provider::RenameTableProvider;
use sail_common_datafusion::utils::items::ItemTaker;
use sail_data_source::reuse::is_reusable_source;
use sail_logical_optimizer::type_coercion::TypeCoercion;
use sail_python_udf::udf::pyspark_unresolved_udf::PySparkUnresolvedUDF;
use url::Url;

use super::sample::SAMPLE_ROUNDING_EPSILON;
use super::temp_view::{CatalogTableOrigin, LakePathOrigin, TableOrigin, has_time_travel_option};
use crate::error::{PlanError, PlanResult};
use crate::function::{
    TABLE_CHANGES, TABLE_CHANGES_BY_PATH, get_built_in_table_function,
    is_built_in_generator_function,
};
use crate::resolver::PlanResolver;
use crate::resolver::function::PythonUdtf;
use crate::resolver::state::{
    CatalogTableLookup, LakePathSourceKey, PlanResolverState, TableSourceKey, WrittenLookupKey,
    arc_id,
};

mod delta_cdf;

impl PlanResolver<'_> {
    // Box the read future so every level of a nested query can poll the resolver
    // without reserving stack space for catalog lookup and partition planning.
    #[async_recursion]
    pub(super) async fn resolve_query_read(
        &self,
        read_type: spec::ReadType,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        match read_type {
            spec::ReadType::NamedTable(table) => {
                self.resolve_query_read_named_table(*table, state).await
            }
            spec::ReadType::Udtf(udtf) => self.resolve_query_read_udtf(*udtf, state).await,
            spec::ReadType::DataSource(source) => {
                self.resolve_query_read_data_source(*source, state).await
            }
            spec::ReadType::DynamicTable(table) => {
                self.resolve_query_read_dynamic_table(*table, state).await
            }
        }
    }

    /// Resolves a named table or view reference into a logical plan node.
    /// Looks up the name in the catalog and produces the appropriate plan
    /// depending on whether it's a table, view, or temporary view.
    async fn resolve_query_read_named_table(
        &self,
        table: spec::ReadNamedTable,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadNamedTable {
            name,
            temporal,
            sample,
            options,
        } = table;

        // Check if the name is in the form `<format>.<path>` where `<format>` is a
        // registered data source. In that case, treat it as a direct data source read.
        if let [format, path] = name.parts() {
            let format = format.as_ref().to_ascii_lowercase();
            let registry = self.ctx.extension::<DataSourceRegistry>()?;
            if registry.get_data_source(&format).is_ok() {
                let temporal_options = self
                    .resolve_time_travel_options(&format, temporal, state)
                    .await?;
                let source = spec::ReadDataSource {
                    format: Some(format),
                    schema: None,
                    options: options.into_iter().chain(temporal_options).collect(),
                    paths: vec![path.as_ref().to_string()],
                    predicates: vec![],
                };
                let plan = self
                    .resolve_query_read_data_source_by_path(source, state)
                    .await?;
                return if let Some(table_sample) = sample {
                    self.apply_table_sample(plan, table_sample, state).await
                } else {
                    Ok(plan)
                };
            }
        }

        let table_reference = self.resolve_table_reference(&name);
        if let Ok(table_reference) = &table_reference
            && let Some(cte) = state.get_cte(table_reference)
        {
            if cte.is_parameter_view()
                && let Some((view, _)) = &state.config().persistent_view
            {
                return Err(PlanError::analysis(format!(
                    "Cannot create view {view} that references temporary view: [{table_reference}]"
                )));
            }
            if temporal.is_some() {
                return Err(PlanError::unsupported(
                    "SQL time travel is not supported for CTEs",
                ));
            }
            let mut plan = cte.plan.as_ref().clone();
            if let Some(names) = cte.renew_reference(state)? {
                plan = match cte.scan(false, state)? {
                    // The scan is renamed below an alias, as the definition is.
                    Some(scan) => LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(
                        Arc::new(rename_logical_plan_reusing_projection(scan, &names)?),
                        table_reference.clone(),
                    )?),
                    None => rename_logical_plan_reusing_projection(plan, &names)?,
                };
                state.register_missing_input_boundary(&plan);
            } else if let Some(scan) = cte.scan(true, state)? {
                // The scan keeps the names of the definition.
                plan = scan;
            }
            return if let Some(table_sample) = sample {
                self.apply_table_sample(plan, table_sample, state).await
            } else {
                Ok(plan)
            };
        }

        self.resolve_query_read_catalog_table(
            spec::ReadNamedTable {
                name,
                temporal,
                sample,
                options,
            },
            None,
            state,
        )
        .await
    }

    /// Canonical catalog table lookup request shared by reads and write targets in one statement.
    pub(super) fn catalog_table_lookup_request(table: &[String]) -> ResolveLakehouseTableRequest {
        ResolveLakehouseTableRequest {
            catalog_table: table.to_vec(),
            operation: LakehouseOperation::Read,
            requested_format: None,
            options: vec![],
        }
    }

    fn qualify_catalog_read(
        manager: &CatalogManager,
        reference: &[String],
        state: &PlanResolverState,
    ) -> Result<Vec<String>, CatalogError> {
        match &state.config().persistent_view {
            Some((_, context)) => manager.resolve_view_dependency(context, reference),
            None => manager.resolve_fully_qualified_object_name(reference),
        }
    }

    /// Looks up a temporary view, catalog table, or catalog view, reusing earlier lookups in
    /// the statement regardless of how the table name was qualified (`t`, `db.t`, `cat.db.t`,
    /// or case variants in case-insensitive catalogs).
    pub(in crate::resolver) async fn lookup_catalog_table_or_view(
        manager: &CatalogManager,
        reference: &[String],
        state: &mut PlanResolverState,
    ) -> Result<CatalogTableLookup, CatalogError> {
        let key = WrittenLookupKey::new(reference, false);
        if let Some(lookup) = state.get_written_lookup(&key) {
            return Ok(lookup);
        }
        let lookup = match manager.find_temporary_view(reference).await? {
            Some(view) => Arc::new((view, None)),
            None => {
                if let Some(lookup) =
                    state.get_written_lookup(&WrittenLookupKey::new(reference, true))
                {
                    lookup
                } else {
                    let table = Self::qualify_catalog_read(manager, reference, state)?;
                    Self::lookup_catalog_object(manager, table, state).await?
                }
            }
        };
        state.insert_written_lookup(key, Arc::clone(&lookup));
        Ok(lookup)
    }

    /// Looks up a fully qualified catalog table or view in the reading session's catalogs,
    /// reusing earlier lookups in the statement.
    pub(super) async fn lookup_catalog_object(
        manager: &CatalogManager,
        table: Vec<String>,
        state: &mut PlanResolverState,
    ) -> Result<CatalogTableLookup, CatalogError> {
        if let Some(lookup) = state.get_catalog_table_lookup(None, &table) {
            return Ok(lookup);
        }
        let lookup = manager
            .get_catalog_lakehouse_table_or_view(&table, Self::catalog_table_lookup_request(&table))
            .await?;
        match lookup {
            (status, Some(resolved)) => {
                Ok(state.share_catalog_table(None, table, status, resolved))
            }
            (status, None) => {
                let lookup = Arc::new((status, None));
                state.insert_catalog_table_lookup(None, table, Arc::clone(&lookup));
                Ok(lookup)
            }
        }
    }

    /// Looks up a catalog table only (skipping temporary views and catalog views), sharing
    /// the per-statement lookup cache with reads and write targets.
    pub(in crate::resolver) async fn lookup_catalog_table(
        manager: &CatalogManager,
        reference: &[String],
        state: &mut PlanResolverState,
    ) -> Result<CatalogTableLookup, CatalogError> {
        let key = WrittenLookupKey::new(reference, true);
        if let Some(lookup) = state.get_written_lookup(&key)
            && lookup.1.is_some()
        {
            return Ok(lookup);
        }
        if let Some(lookup) = state.get_written_lookup(&WrittenLookupKey::new(reference, false))
            && lookup.1.is_some()
        {
            state.insert_written_lookup(key, Arc::clone(&lookup));
            return Ok(lookup);
        }
        let table = Self::qualify_catalog_read(manager, reference, state)?;
        let lookup = match state.get_catalog_table_lookup(None, &table) {
            Some(lookup) if lookup.1.is_some() => lookup,
            _ => {
                let (status, resolved) = manager
                    .get_lakehouse_table(&table, Self::catalog_table_lookup_request(&table))
                    .await?;
                state.share_catalog_table(None, table, status, resolved)
            }
        };
        state.insert_written_lookup(key, Arc::clone(&lookup));
        Ok(lookup)
    }

    async fn lookup_catalog_read(
        manager: &CatalogManager,
        reference: &[String],
        required_format: Option<&str>,
        state: &mut PlanResolverState,
    ) -> Result<CatalogTableLookup, CatalogError> {
        if let Some(context) = state.view_context() {
            // Caller temporary views and unqualified lookup cache entries must not
            // shadow dependencies resolved in the view's namespace.
            let table = manager.resolve_view_dependency(context, reference)?;
            return if required_format.is_some() {
                Self::lookup_catalog_table(manager, &table, state).await
            } else {
                Self::lookup_catalog_object(manager, table, state).await
            };
        }
        if required_format.is_some() {
            Self::lookup_catalog_table(manager, reference, state).await
        } else {
            Self::lookup_catalog_table_or_view(manager, reference, state).await
        }
    }

    async fn resolve_query_read_catalog_table(
        &self,
        table: spec::ReadNamedTable,
        required_format: Option<&str>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadNamedTable {
            name,
            temporal,
            sample,
            options,
        } = table;
        let table_reference = self.resolve_table_reference(&name);
        let reference: Vec<String> = name.clone().into();
        let manager = self.ctx.extension::<CatalogManager>()?;
        let data_source_registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lookup = Self::lookup_catalog_read(&manager, &reference, required_format, state).await;
        let (lookup, catalog_reference, lake_relation) = match lookup {
            Ok(lookup) => (lookup, reference.clone(), None),
            Err(error @ CatalogError::NotFound(_, _))
            | Err(error @ CatalogError::NotSupported(_))
            | Err(error @ CatalogError::InvalidNamespace(_)) => {
                let Some((candidate_name, base_reference)) = reference.split_last() else {
                    return Err(error.into());
                };
                if base_reference.is_empty() {
                    return Err(error.into());
                }
                let base_lookup =
                    Self::lookup_catalog_read(&manager, base_reference, required_format, state)
                        .await;
                let base_lookup = match base_lookup {
                    Ok(lookup) => lookup,
                    // A base that names no table, such as `catalog.database` left by
                    // `catalog.database.table`, is not a lake relation either: the
                    // table is what is missing.
                    Err(
                        CatalogError::NotFound(_, _)
                        | CatalogError::NotSupported(_)
                        | CatalogError::InvalidNamespace(_)
                        | CatalogError::InvalidArgument(_),
                    ) => {
                        return Err(error.into());
                    }
                    Err(base_error) => return Err(base_error.into()),
                };
                let TableKind::Table { format, .. } = &base_lookup.0.kind else {
                    return Err(error.into());
                };
                let Some(lake_source) =
                    data_source_registry.get_lake_source_if_supported(format)?
                else {
                    return Err(error.into());
                };
                let Some(relation_provider) = lake_source.relation_provider() else {
                    return Err(error.into());
                };
                match relation_provider.resolve_relation(candidate_name) {
                    LakeRelationResolution::Unrecognized => return Err(error.into()),
                    LakeRelationResolution::Unsupported { reason } => {
                        return Err(PlanError::unsupported(reason));
                    }
                    LakeRelationResolution::Supported(relation) => (
                        base_lookup,
                        base_reference.to_vec(),
                        Some((relation_provider, relation)),
                    ),
                }
            }
            Err(error) => return Err(error.into()),
        };
        let (status, resolved) = lookup.as_ref();
        if let Some(required_format) = required_format
            && !matches!(
                &status.kind,
                TableKind::Table { format, .. } if format.eq_ignore_ascii_case(required_format)
            )
        {
            return Err(not_format_table_error(
                &reference.join("."),
                required_format,
            ));
        }
        let table_reference = match table_reference {
            Ok(table_reference) => table_reference,
            Err(_) if reference.len() > 3 => state.register_relation_name(reference.clone()),
            Err(error) => return Err(error),
        };
        let plan = match &status.kind {
            TableKind::Table { format, .. } => {
                if let Some((_, relation)) = lake_relation.as_ref()
                    && relation.time_travel() == LakeRelationTimeTravel::Unsupported
                    && temporal.is_some()
                {
                    if let Some(reason) = relation.time_travel_error() {
                        return Err(PlanError::invalid(reason));
                    }
                    return Err(PlanError::unsupported(format!(
                        "SQL time travel is not supported for lake relation '{}'",
                        relation.name()
                    )));
                }
                let has_temporal = temporal.is_some();
                let temporal_options = self
                    .resolve_time_travel_options(format, temporal, state)
                    .await?;
                let origin = if let Some(reads) = state.view_definition_mut() {
                    let is_global = reads.is_global();
                    let lake_source = data_source_registry.get_lake_source_if_supported(format)?;
                    let is_pinned_version = has_temporal
                        || lake_relation
                            .as_ref()
                            .is_some_and(|(_, relation)| relation.selects_table_version())
                        || match lake_source {
                            Some(source) => source.selects_table_version(&options),
                            None => has_time_travel_option(&options),
                        };
                    if is_pinned_version {
                        None
                    } else {
                        let fqn = match resolved {
                            Some(resolved) => resolved.execution.catalog_table.clone(),
                            None => match &status.catalog {
                                Some(catalog) => std::iter::once(catalog.clone())
                                    .chain(status.database.iter().cloned())
                                    .chain(std::iter::once(status.name.clone()))
                                    .collect(),
                                None => manager
                                    .resolve_fully_qualified_object_name(&catalog_reference)?,
                            },
                        };
                        let session_catalog = if is_global {
                            fqn.first()
                                .map(|cat| manager.session_local_catalog_provider(cat))
                                .transpose()?
                                .flatten()
                        } else {
                            None
                        };
                        Some(TableOrigin::CatalogTable(CatalogTableOrigin {
                            name: fqn,
                            session_catalog,
                            lake_relation: lake_relation
                                .as_ref()
                                .map(|(_, relation)| relation.name().to_string()),
                            format: format.clone(),
                            format_required: required_format.is_some(),
                            options: options.clone(),
                            read_case_sensitive: self.config.case_sensitive,
                        }))
                    }
                } else {
                    None
                };
                let sources = Box::pin(self.resolve_catalog_table_sources(
                    CatalogTableRead {
                        status,
                        resolved: resolved.as_ref(),
                        options: &options,
                        temporal_options: &temporal_options,
                        read_case_sensitive: self.config.case_sensitive,
                        session_catalog: None,
                        lake_relation,
                    },
                    state,
                ))
                .await?;
                self.resolve_catalog_table_scans(sources, table_reference, origin, state)?
            }
            TableKind::View {
                definition,
                columns,
                resolution_context,
                ..
            } => {
                if temporal.is_some() {
                    return Err(PlanError::unsupported(
                        "SQL time travel is not supported for views",
                    ));
                }
                let mut scope = state.enter_view_scope(&lookup)?;
                // Keep metadata operations available for views with a schema
                // policy we cannot execute. Scope saved defaults to this view.
                let mut config = Arc::clone(&self.config);
                if let Some(context) = resolution_context {
                    if let Some(mode) = &context.schema_mode
                        && !mode.eq_ignore_ascii_case("COMPENSATION")
                    {
                        return Err(PlanError::unsupported(format!("View schema mode {mode}")));
                    }
                    if !context.sql_configs.is_empty() {
                        config = Arc::new(
                            self.config
                                .as_ref()
                                .clone()
                                .with_view_sql_configs(&context.sql_configs)?,
                        );
                    }
                }
                PlanResolver {
                    ctx: self.ctx,
                    view_timezone: self.view_timezone
                        || config.session_timezone != self.config.session_timezone,
                    config,
                    share_ctes: self.share_ctes,
                }
                .resolve_table_view(
                    definition.clone(),
                    columns.clone(),
                    table_reference.clone(),
                    scope.state(),
                )
                .await?
            }
            TableKind::TemporaryView { plan, .. } | TableKind::GlobalTemporaryView { plan, .. } => {
                if let Some((view, _)) = &state.config().persistent_view {
                    return Err(PlanError::analysis(format!(
                        "Cannot create view {view} that references temporary view: [{}]",
                        reference.join(".")
                    )));
                }
                if temporal.is_some() {
                    return Err(PlanError::unsupported(
                        "SQL time travel is not supported for temporary views",
                    ));
                }
                let plan = plan.as_logical().cloned().ok_or_else(|| {
                    PlanError::unsupported(
                        "unified temporary view cannot be read by legacy planner",
                    )
                })?;
                let plan = Box::pin(self.resolve_stored_view_plan(&plan, status, state)).await?;
                let names = state.register_fields(plan.schema().inner().fields());
                let plan = rename_logical_plan_with_qualifier(plan, &names, table_reference)?;
                // The stored plan's internal field IDs belong to another resolver
                // state. Missing-reference recovery must see only the fresh output.
                state.register_missing_input_boundary(&plan);
                plan
            }
        };

        if let Some(table_sample) = sample {
            self.apply_table_sample(plan, table_sample, state).await
        } else {
            Ok(plan)
        }
    }

    /// Resolves the `TableSource`(s) for a catalog table read, sharing sources and per-statement
    /// `LakeSnapshotPins` across repeated references.
    pub(super) async fn resolve_catalog_table_sources(
        &self,
        read: CatalogTableRead<'_>,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Arc<dyn TableSource>>> {
        let CatalogTableRead {
            status,
            resolved,
            options,
            temporal_options,
            read_case_sensitive,
            session_catalog,
            lake_relation,
        } = read;
        let TableKind::Table {
            columns,
            comment: _,
            constraints,
            format,
            location,
            partition_by,
            sort_by,
            bucket_by,
            properties,
            is_external: _,
        } = &status.kind
        else {
            return Err(PlanError::internal("catalog table read of a view"));
        };
        let data_source_registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = data_source_registry.get_lake_source_if_supported(format)?;
        let is_lake_source = lake_source.is_some();
        let lake_pins_snapshot = lake_source
            .as_ref()
            .is_some_and(|source| source.pins_snapshot(options));
        let cache_table_source = lake_relation.is_none()
            && (!is_lake_source
                || lake_pins_snapshot
                || lake_source
                    .as_ref()
                    .is_some_and(|source| source.selects_table_version(options)));
        let source_key = cache_table_source.then(|| TableSourceKey {
            catalog: status.catalog.clone(),
            database: status.database.clone(),
            name: status.name.clone(),
            format: format.clone(),
            location: location.clone(),
            // Table properties have unique keys, but some catalogs return them in arbitrary order.
            properties: {
                let mut properties = properties.clone();
                properties.sort_by(|a, b| a.0.cmp(&b.0));
                properties
            },
            options: options.to_vec(),
            temporal_options: temporal_options.to_vec(),
            read_case_sensitive,
            session_catalog: session_catalog.map(arc_id),
        });
        if let Some(sources) = source_key
            .as_ref()
            .and_then(|key| state.get_table_sources(key))
        {
            return Ok(sources);
        }
        let schema = Schema::new(columns.iter().map(|x| x.field()).collect::<Vec<_>>());
        let constraints = self.resolve_catalog_table_constraints(constraints.clone(), &schema)?;
        let access_purpose = match lake_relation.as_ref() {
            Some((_, relation)) => lake_relation_access_purpose(relation.access()),
            None => TableAccessPurpose::DataRead,
        };
        let resolved = resolved
            .ok_or_else(|| PlanError::internal("catalog table without lakehouse resolution"))?;
        let lakehouse_table = self
            .begin_lakehouse_table_access(
                &resolved.execution.catalog_table,
                session_catalog,
                resolved.execution.clone(),
                access_purpose,
                resolved.initial_credentials.clone(),
            )
            .await?;
        let info = SourceInfo {
            paths: location.clone().map(|x| vec![x]).unwrap_or_default(),
            lakehouse_table: Some(lakehouse_table),
            schema: Some(schema),
            constraints,
            partition_by: partition_by
                .iter()
                .map(|field| field.column.clone())
                .collect(),
            bucket_by: bucket_by.clone().map(|x| x.into()),
            sort_order: sort_by.iter().cloned().map(|x| x.into()).collect(),
            // TODO: detect duplicated keys in each set of options
            options: vec![
                OptionLayer::TablePropertyList {
                    items: properties.clone(),
                },
                OptionLayer::OptionList {
                    items: options.to_vec(),
                },
                OptionLayer::OptionList {
                    items: temporal_options.to_vec(),
                },
            ],
            read_case_sensitive,
            snapshot_pins: (lake_pins_snapshot
                && lake_relation.as_ref().is_none_or(|(_, relation)| {
                    relation.access() == LakeRelationAccess::DataRead
                        && !relation.selects_table_version()
                })
                && temporal_options.is_empty())
            .then(|| state.lake_snapshot_pins()),
        };
        let sources = match lake_relation {
            Some((relation_provider, relation)) => vec![
                relation_provider
                    .create_relation(&self.ctx.state(), info, relation)
                    .await?,
            ],
            None => {
                let manager = self.ctx.extension::<CatalogManager>()?;
                self.create_catalog_table_sources(
                    &manager,
                    &data_source_registry,
                    &resolved.execution.catalog_table,
                    format,
                    resolved.registered_file_table.clone(),
                    info,
                )
                .await?
            }
        };
        if let Some(key) = source_key
            && sources.iter().all(is_reusable_source)
        {
            state.insert_table_sources(key, sources.clone());
        }
        Ok(sources)
    }

    async fn resolve_query_read_dynamic_table(
        &self,
        table: spec::ReadDynamicTable,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadDynamicTable {
            name,
            sample,
            options,
        } = table;
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(name, &schema, state).await?;
        let name_str = self.evaluate_identifier_expr(resolved, state)?;
        let name = sail_sql_analyzer::expression::from_ast_object_name(
            sail_sql_analyzer::parser::parse_object_name(&name_str)?,
        )?;
        self.resolve_query_read_named_table(
            spec::ReadNamedTable {
                name,
                temporal: None,
                sample,
                options,
            },
            state,
        )
        .await
    }

    // SELECT * may now produce different columns. Match the original query
    // outputs by name and occurrence before applying the declared aliases.
    fn project_view_columns(
        &self,
        plan: LogicalPlan,
        state: &PlanResolverState,
        view: &TableReference,
        columns: &[TableColumnStatus],
    ) -> PlanResult<LogicalPlan> {
        let Some(context) = state.view_context() else {
            return Ok(plan);
        };
        let expected = &context.query_column_names;
        if expected.is_empty() {
            return Ok(plan);
        }
        let actual = Self::get_field_names(plan.schema(), state)?;
        if expected.len() != columns.len() {
            return Err(PlanError::analysis(format!(
                "Invalid query column count for view {view}"
            )));
        }
        // Arrow represents all day-time qualifiers as the same duration type.
        let same_type = |field: &Field, target: &TableColumnStatus| {
            field.data_type() == &target.data_type
                && field.metadata().get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    == target.metadata.get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
        };
        if actual == *expected
            && plan
                .schema()
                .fields()
                .iter()
                .zip(columns)
                .all(|(f, c)| same_type(f, c))
        {
            return Ok(plan);
        }
        let normalize = |name: &str| {
            if self.config.case_sensitive {
                name.to_string()
            } else {
                spark_case_insensitive_name_key(name)
            }
        };
        let mut available = HashMap::<_, VecDeque<_>>::new();
        for (name, field) in actual.iter().zip(plan.schema().iter()) {
            available
                .entry(normalize(name))
                .or_default()
                .push_back(field);
        }
        let incompatible = |name: &str| {
            PlanError::analysis(format!(
                "View {view} has an incompatible schema change for query column {name}"
            ))
        };
        let mut expressions = Vec::with_capacity(expected.len());
        for (name, target) in expected.iter().zip(columns) {
            let (qualifier, field) = available
                .get_mut(&normalize(name))
                .and_then(VecDeque::pop_front)
                .ok_or_else(|| incompatible(name))?;
            let mut expr = Expr::Column(Column::from((qualifier, field)));
            if !same_type(field, target) {
                let metadata = target
                    .metadata
                    .get(spec::SAIL_SPARK_INTERVAL_METADATA_KEY)
                    .map(|value| {
                        FieldMetadata::from(std::collections::BTreeMap::from([(
                            spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                            value.clone(),
                        )]))
                    });
                expr = self
                    .cast_view_column(expr, target, plan.schema())?
                    .alias_qualified_with_metadata(qualifier.cloned(), field.name(), metadata);
            }
            expressions.push(expr);
        }
        for name in expected {
            if available
                .get(&normalize(name))
                .is_some_and(|remaining| !remaining.is_empty())
            {
                return Err(incompatible(name));
            }
        }
        Ok(LogicalPlan::Projection(Projection::try_new(
            expressions,
            Arc::new(plan),
        )?))
    }

    /// Resolves a persistent view by re-parsing its SQL definition into a logical plan.
    async fn resolve_table_view(
        &self,
        definition: String,
        columns: Vec<TableColumnStatus>,
        table_reference: TableReference,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let ast = sail_sql_analyzer::parser::parse_one_statement(&definition)?;
        let spec_plan = sail_sql_analyzer::statement::from_ast_statement(ast)?;
        let plan = match spec_plan {
            spec::Plan::Query(query_plan) => self.resolve_query_plan(query_plan, state).await?,
            _ => {
                return Err(PlanError::invalid("view definition must be a query"));
            }
        };
        let mut plan = self.project_view_columns(plan, state, &table_reference, &columns)?;
        if self.view_timezone {
            // Resolve implicit timestamp conversions (e.g. LTZ = NTZ) before the
            // outer query's analyzer can apply the reader's time zone.
            let options = self.coercion_options()?;
            plan = TypeCoercion::new().analyze(plan, &options)?;
            plan = sail_logical_optimizer::bind_view_dates(plan, &self.config.session_timezone)?;
        }
        let plan =
            LogicalPlan::SubqueryAlias(SubqueryAlias::try_new(Arc::new(plan), table_reference)?);
        if columns.is_empty() {
            Ok(plan)
        } else {
            let names = state.register_field_names(columns.iter().map(|c| &c.name));
            let plan = rename_logical_plan(plan, &names)?;
            // Spark renames view columns below the view's alias, so missing-reference
            // recovery must not see the definition's column names under this output.
            state.register_missing_input_boundary(&plan);
            Ok(plan)
        }
    }

    /// Apply TABLESAMPLE clause to a LogicalPlan
    pub(super) async fn apply_table_sample(
        &self,
        plan: LogicalPlan,
        table_sample: spec::TableSample,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TableSample { method, seed } = table_sample;

        // Convert TableSampleMethod to sample bounds
        let (lower_bound, upper_bound) = match method {
            spec::TableSampleMethod::Percent { value } => {
                let percent = self.evaluate_sample_expr_to_f64(value, state).await?;
                let fraction = percent / 100.0;
                if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
                    return Err(PlanError::invalid(format!(
                        "Sampling fraction ({fraction}) must be on interval [0, 1]"
                    )));
                }
                (0.0, fraction)
            }
            spec::TableSampleMethod::Rows { value: _ } => {
                return Err(PlanError::todo("TABLESAMPLE with ROWS"));
            }
            spec::TableSampleMethod::Bucket {
                numerator,
                denominator,
            } => {
                let fraction = numerator as f64 / denominator as f64;
                if !(-SAMPLE_ROUNDING_EPSILON..=1.0 + SAMPLE_ROUNDING_EPSILON).contains(&fraction) {
                    return Err(PlanError::invalid(format!(
                        "Sampling fraction ({fraction}) must be on interval [0, 1]"
                    )));
                }
                (0.0, fraction)
            }
        };

        // Use random seed if not provided
        let seed: i64 = seed.unwrap_or_else(|| {
            let mut r = rng();
            r.random::<i64>()
        });

        // TABLESAMPLE is without replacement
        Self::apply_sample_to_plan(plan, lower_bound, upper_bound, false, seed, state)
    }

    /// Evaluate a sample expression to get a float value.
    /// Resolves the spec expression using an empty schema and uses [LiteralEvaluator]
    /// to support constant expressions beyond just literals.
    async fn evaluate_sample_expr_to_f64(
        &self,
        expr: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<f64> {
        let schema = Arc::new(DFSchema::empty());
        let resolved = self.resolve_expression(expr, &schema, state).await?;
        let cast_expr = Expr::Cast(datafusion_expr::expr::Cast::new(
            Box::new(resolved),
            DataType::Float64,
        ));
        let evaluator = LiteralEvaluator::new();
        let scalar = evaluator
            .evaluate(&cast_expr)
            .map_err(|e| PlanError::invalid(e.to_string()))?;
        match scalar {
            ScalarValue::Float64(Some(v)) => Ok(v),
            _ => Err(PlanError::invalid(
                "TABLESAMPLE requires a numeric expression",
            )),
        }
    }

    async fn resolve_query_read_udtf(
        &self,
        udtf: spec::ReadUdtf,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut scope = state.enter_config_scope();
        let state = scope.state();
        state.config_mut().arrow_allow_large_var_types = true;
        let spec::ReadUdtf {
            name,
            arguments,
            named_arguments,
            options,
        } = udtf;
        if !options.is_empty() {
            return Err(PlanError::todo("ReadType::UDTF options"));
        }
        let Ok(function_name) = <Vec<String>>::from(name).one() else {
            return Err(PlanError::unsupported("qualified table function name"));
        };
        let canonical_function_name = function_name.to_ascii_lowercase();
        if is_built_in_generator_function(&canonical_function_name) {
            let expr = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                function_name: spec::ObjectName::bare(function_name),
                arguments,
                named_arguments,
                is_distinct: false,
                is_user_defined_function: false,
                is_internal: None,
                ignore_nulls: None,
                filter: None,
                order_by: None,
            });
            self.resolve_query_project(None, vec![expr], false, false, state)
                .await
        } else {
            let catalog_manager = self.ctx.extension::<CatalogManager>()?;
            let udf = state.visible_temporary_function(
                &function_name,
                catalog_manager.get_function(&canonical_function_name)?,
            )?;
            if let Some(f) = udf
                .as_ref()
                .and_then(|x| x.inner().downcast_ref::<PySparkUnresolvedUDF>())
            {
                if f.eval_type().is_table_function() {
                    let udtf = PythonUdtf {
                        python_version: f.python_version().to_string(),
                        eval_type: f.eval_type(),
                        command: f.command().to_vec(),
                        return_type: f.output_type().cloned(),
                    };
                    let input = self.resolve_query_empty(true)?;
                    // Combine positional arguments with named_arguments (SQL kwargs like a => 10).
                    // Named arguments are appended after positional ones, wrapped as NamedArgument
                    // expressions so that extract_kwargs can process them uniformly.
                    let all_arguments: Vec<spec::Expr> = arguments
                        .into_iter()
                        .chain(named_arguments.into_iter().map(|(key, value)| {
                            spec::Expr::NamedArgument {
                                key: key.into(),
                                value: Box::new(value),
                            }
                        }))
                        .collect();
                    let (positional_args, kwarg_names) = Self::extract_kwargs(all_arguments);
                    // Validate: no duplicate kwarg names and no positional arg after a named arg.
                    {
                        let mut seen_kwarg_names = std::collections::HashSet::new();
                        let mut seen_named = false;
                        for kwarg in &kwarg_names {
                            match kwarg {
                                Some(name) => {
                                    if !seen_kwarg_names.insert(name.as_str()) {
                                        return Err(PlanError::AnalysisError(format!(
                                            "[DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT.DOUBLE_NAMED_ARGUMENT_REFERENCE] \
                                             Duplicate named argument: '{name}' is assigned more than once."
                                        )));
                                    }
                                    seen_named = true;
                                }
                                None => {
                                    if seen_named {
                                        return Err(PlanError::AnalysisError(
                                            "[UNEXPECTED_POSITIONAL_ARGUMENT] \
                                             Positional argument follows a named (keyword) argument."
                                                .to_string(),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    let arguments = self
                        .resolve_named_expressions(positional_args, input.schema(), state)
                        .await?;
                    self.resolve_python_udtf_plan(
                        udtf,
                        &function_name,
                        input,
                        arguments,
                        &kwarg_names,
                        None,
                        None,
                        f.deterministic(),
                        state,
                    )
                } else {
                    Err(PlanError::invalid(format!(
                        "user-defined function is not a table function: {function_name}"
                    )))
                }
            } else if matches!(
                canonical_function_name.as_str(),
                TABLE_CHANGES | TABLE_CHANGES_BY_PATH
            ) {
                if !named_arguments.is_empty() {
                    return Err(PlanError::invalid(format!(
                        "{function_name} requires positional arguments"
                    )));
                }
                self.resolve_delta_cdf(&canonical_function_name, arguments, state)
                    .await
            } else {
                let schema = Arc::new(DFSchema::empty());
                let arguments = self.resolve_expressions(arguments, &schema, state).await?;
                let table_function = match self.ctx.table_function(&canonical_function_name) {
                    Ok(f) => f,
                    _ => match get_built_in_table_function(&canonical_function_name) {
                        Ok(f) => f,
                        _ => {
                            return Err(PlanError::unsupported(format!(
                                "unknown table function: {function_name}"
                            )));
                        }
                    },
                };
                let session_state = self.ctx.state();
                let table_provider = table_function.create_table_provider_with_args(
                    TableFunctionArgs::new(&arguments, &session_state),
                )?;
                self.resolve_table_provider_with_rename(
                    table_provider,
                    function_name,
                    None,
                    vec![],
                    None,
                    state,
                )
            }
        }
    }

    async fn resolve_query_read_data_source(
        &self,
        mut source: spec::ReadDataSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if !source.predicates.is_empty() {
            return Err(PlanError::todo("data source predicates"));
        }
        let format = source
            .format
            .as_deref()
            .unwrap_or(&self.config.default_table_file_format);
        if format.eq_ignore_ascii_case("iceberg") {
            if source.schema.is_some() {
                return Err(PlanError::unsupported(
                    "iceberg does not support user specified schema",
                ));
            }
            // Connect options have no stable ordering, so conflicting aliases cannot use
            // last-option-wins semantics without choosing an unpredictable table.
            let mut paths = source
                .options
                .iter()
                .filter(|(key, _)| key.eq_ignore_ascii_case("path"))
                .map(|(_, value)| value);
            if let Some(path) = paths.next().cloned() {
                if paths.any(|value| value != &path) {
                    return Err(PlanError::invalid(
                        "Conflicting case-insensitive path options",
                    ));
                }
                if !source.paths.is_empty() {
                    return Err(PlanError::invalid(
                        "Cannot specify both a path option and load paths",
                    ));
                }
                source.paths.push(path);
                source
                    .options
                    .retain(|(key, _)| !key.eq_ignore_ascii_case("path"));
            }
            // Iceberg's Spark source treats locations containing '/' as paths and
            // parses other inputs as identifiers. Also retain Windows paths and URLs.
            if let [path] = source.paths.as_slice()
                && !path.contains(['/', '\\'])
                && !Url::parse(path).is_ok_and(|url| url.scheme().len() > 1)
            {
                let name = sail_sql_analyzer::expression::from_ast_object_name(
                    sail_sql_analyzer::parser::parse_object_name(path)?,
                )?;
                // Catalog-only resolution excludes CTEs and format.`path` rewrites.
                return self
                    .resolve_query_read_catalog_table(
                        spec::ReadNamedTable {
                            name,
                            temporal: None,
                            sample: None,
                            options: source.options,
                        },
                        Some("iceberg"),
                        state,
                    )
                    .await;
            }
        }
        self.resolve_query_read_data_source_by_path(source, state)
            .await
    }

    async fn resolve_query_read_data_source_by_path(
        &self,
        source: spec::ReadDataSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadDataSource {
            format,
            schema,
            options,
            paths,
            predicates,
        } = source;
        if !predicates.is_empty() {
            return Err(PlanError::todo("data source predicates"));
        }
        let format = format.unwrap_or_else(|| self.config.default_table_file_format.clone());
        let schema = match schema {
            Some(schema) => Some(self.resolve_schema(schema, state)?),
            None => None,
        };
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = registry.get_lake_source_if_supported(&format)?;
        let is_lake = lake_source.is_some();
        let record_lake_origin = lake_source.as_ref().is_some_and(|source| {
            state.view_definition_mut().is_some() && !source.selects_table_version(&options)
        });
        let origin = LakePathOrigin {
            format,
            schema,
            options,
            paths,
            read_case_sensitive: self.config.case_sensitive,
        };
        let table_source = self.create_path_source(&origin, is_lake, state).await?;
        let record_origin = record_lake_origin.then_some(TableOrigin::LakePath(origin));
        self.resolve_table_source_with_rename(
            table_source,
            UNNAMED_TABLE,
            None,
            vec![],
            None,
            record_origin,
            state,
        )
    }

    /// Creates a path-based `TableSource`, sharing sources and `LakeSnapshotPins` across
    /// repeated Delta Lake / Iceberg path reads in the same statement.
    pub(super) async fn create_path_source(
        &self,
        origin: &LakePathOrigin,
        is_lake: bool,
        state: &mut PlanResolverState,
    ) -> PlanResult<Arc<dyn TableSource>> {
        let registry = self.ctx.extension::<DataSourceRegistry>()?;
        let lake_source = if is_lake {
            registry.get_lake_source_if_supported(&origin.format)?
        } else {
            None
        };
        let pins_snapshot = lake_source
            .as_ref()
            .is_some_and(|source| source.pins_snapshot(&origin.options));
        let cache_path_source = pins_snapshot
            || lake_source
                .as_ref()
                .is_some_and(|source| source.selects_table_version(&origin.options));
        let source_key = cache_path_source.then(|| LakePathSourceKey {
            format: origin.format.to_ascii_lowercase(),
            paths: origin.paths.clone(),
            options: origin.options.clone(),
            schema: origin.schema.clone(),
            read_case_sensitive: origin.read_case_sensitive,
        });
        if let Some(source) = source_key
            .as_ref()
            .and_then(|key| state.get_lake_path_source(key))
        {
            return Ok(source);
        }
        let info = SourceInfo {
            paths: origin.paths.clone(),
            lakehouse_table: None,
            schema: origin.schema.clone(),
            constraints: Default::default(),
            partition_by: vec![],
            bucket_by: None,
            sort_order: vec![],
            // TODO: detect duplicated keys in the set of options
            options: vec![OptionLayer::OptionList {
                items: origin.options.clone(),
            }],
            read_case_sensitive: origin.read_case_sensitive,
            snapshot_pins: pins_snapshot.then(|| state.lake_snapshot_pins()),
        };
        let source = registry
            .get_data_source(&origin.format)?
            .create_source(&self.ctx.state(), info)
            .await?;
        if let Some(key) = source_key
            && is_reusable_source(&source)
        {
            state.insert_lake_path_source(key, Arc::clone(&source));
        }
        Ok(source)
    }

    pub(super) fn resolve_table_provider_with_rename(
        &self,
        table_provider: Arc<dyn TableProvider>,
        table_reference: impl Into<TableReference>,
        projection: Option<Vec<usize>>,
        filters: Vec<datafusion_expr::expr::Expr>,
        fetch: Option<usize>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        self.resolve_table_source_with_rename(
            provider_as_source(table_provider),
            table_reference,
            projection,
            filters,
            fetch,
            None,
            state,
        )
    }

    pub(super) fn resolve_table_source_with_rename(
        &self,
        table_source: Arc<dyn TableSource>,
        table_reference: impl Into<TableReference>,
        projection: Option<Vec<usize>>,
        filters: Vec<datafusion_expr::expr::Expr>,
        fetch: Option<usize>,
        origin: Option<TableOrigin>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let table_reference = table_reference.into();
        let schema = table_source.schema();
        let metadata = self.metadata_scan(&table_source, &table_reference, state)?;
        let through_projection = metadata.as_ref().map(|scan| scan.through_projection);
        let table_source = metadata.map_or(table_source, |scan| scan.source);

        let has_duplicates = {
            let mut seen = HashSet::new();
            schema.fields().iter().any(|f| !seen.insert(f.name()))
        };

        let table_source: Arc<dyn TableSource> = if has_duplicates {
            // Preserve existing behavior by wrapping the underlying TableProvider with renaming,
            // but only if this TableSource is DataFusion's DefaultTableSource.
            // TODO: support duplicate column names for other `TableSource` implementations
            let names = state.register_fields(schema.fields());
            rename_source(&table_source, names)?
        } else {
            table_source
        };
        if let (Some(origin), Some(reads)) = (origin, state.view_definition_mut()) {
            let metadata = table_source
                .schema()
                .fields()
                .iter()
                .skip(schema.fields().len())
                .cloned()
                .collect();
            reads.record_table_origin(&table_source, Arc::new(origin), None, metadata);
        }

        let table_scan = LogicalPlan::TableScan(
            TableScanBuilder::new(table_reference, table_source)
                .with_projection(projection)
                .with_filters(filters)
                .with_fetch(fetch)
                .build()?,
        );

        if !has_duplicates {
            let mut names = Vec::new();
            for (index, field) in table_scan.schema().fields().iter().enumerate() {
                if let Some(preserve) = through_projection
                    && index >= schema.fields().len()
                {
                    names.push(state.register_metadata_field(field.name(), preserve));
                } else {
                    names.push(state.register_field(field));
                }
            }
            let plan = rename_logical_plan(table_scan, &names)?;
            // Physical column names (including names such as "#0") are not
            // resolver field IDs. Only the renamed output is a resolution input.
            state.register_missing_input_boundary(&plan);
            Ok(plan)
        } else {
            Ok(table_scan)
        }
    }
}

/// Returns an invalid-plan error when `name` does not have `required_format`.
pub(super) fn not_format_table_error(name: &str, required_format: &str) -> PlanError {
    let article = if required_format
        .chars()
        .next()
        .is_some_and(|c| matches!(c.to_ascii_lowercase(), 'a' | 'e' | 'i' | 'o' | 'u'))
    {
        "an"
    } else {
        "a"
    };
    PlanError::invalid(format!("{name} is not {article} {required_format} table"))
}

/// Wraps a `DefaultTableSource` in a `RenameTableProvider` to disambiguate duplicate columns.
pub(super) fn rename_source(
    source: &Arc<dyn TableSource>,
    names: Vec<String>,
) -> PlanResult<Arc<dyn TableSource>> {
    let provider = source_as_provider(source).map_err(|e| {
        PlanError::unsupported(format!(
            "duplicate column names require DefaultTableSource-backed TableProvider: {e}"
        ))
    })?;
    Ok(provider_as_source(Arc::new(RenameTableProvider::try_new(
        provider, names,
    )?)))
}

pub(super) struct CatalogTableRead<'a> {
    pub status: &'a TableStatus,
    pub resolved: Option<&'a LakehouseResolvedTable>,
    pub options: &'a [(String, String)],
    pub temporal_options: &'a [(String, String)],
    pub read_case_sensitive: bool,
    pub session_catalog: Option<&'a Arc<dyn CatalogProvider>>,
    pub lake_relation: Option<(Arc<dyn LakeRelationProvider>, LakeRelation)>,
}

fn lake_relation_access_purpose(access: LakeRelationAccess) -> TableAccessPurpose {
    match access {
        LakeRelationAccess::MetadataRead => TableAccessPurpose::MetadataRead,
        LakeRelationAccess::DataRead => TableAccessPurpose::DataRead,
    }
}
